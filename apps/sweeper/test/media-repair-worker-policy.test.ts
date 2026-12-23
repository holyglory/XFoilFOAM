import { describe, expect, it, vi } from "vitest";

import { runBoundedClaimBatch } from "../src/media-repair";
import {
  configuredMediaRepairConcurrency,
  MEDIA_REPAIR_ACTIVE_DELAY_MS,
  MEDIA_REPAIR_IDLE_DELAY_MS,
  MEDIA_REPAIR_MAINTENANCE_DELAY_MS,
  MEDIA_REPAIR_RECENT_DISCOVERY_DELAY_MS,
  nextMediaRepairDelayMs,
  runUntilAborted,
} from "../src/media-repair-worker-policy";

describe("durable media repair worker policy", () => {
  it("keeps a bounded number of independently claimed repairs in flight", async () => {
    const available = [1, 2, 3, 4];
    const claimed: number[] = [];
    let active = 0;
    let maxActive = 0;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let bothStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      bothStarted = resolve;
    });

    const batch = runBoundedClaimBatch({
      concurrency: 2,
      claim: async () => {
        const value = available.shift() ?? null;
        if (value != null) claimed.push(value);
        return value;
      },
      run: async (value) => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        if (active === 2) bothStarted();
        await gate;
        active -= 1;
        return value * 10;
      },
    });

    await started;
    expect(claimed).toEqual([1, 2]);
    expect(maxActive).toBe(2);
    expect(available).toEqual([3, 4]);
    release();
    await expect(batch).resolves.toEqual([10, 20]);
  });

  it("drains again immediately after work and sleeps only after an idle batch", () => {
    expect(nextMediaRepairDelayMs({ claimedCount: 2 })).toBe(
      MEDIA_REPAIR_ACTIVE_DELAY_MS,
    );
    expect(nextMediaRepairDelayMs({ claimedCount: 0 })).toBe(
      MEDIA_REPAIR_IDLE_DELAY_MS,
    );
  });

  it("keeps broad discovery scans on a background cadence", () => {
    expect(MEDIA_REPAIR_MAINTENANCE_DELAY_MS).toBe(120_000);
  });

  it("enrolls fresh output on 15-second ticks while catalog maintenance and both render lanes are still busy", async () => {
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    vi.setSystemTime(new Date(0));
    const ticks: number[] = [];
    let freshOutput = false;
    let enrolledAt: number | undefined;
    const discover = vi.fn(async (_connection: unknown) => {
      ticks.push(Date.now());
      if (!freshOutput) return 0;
      freshOutput = false;
      enrolledAt = Date.now();
      return 1;
    });
    let releaseMaintenance!: () => void;
    const maintenanceGate = new Promise<void>(resolve => { releaseMaintenance = resolve; });
    const maintenance = vi.fn(async () => {
      await maintenanceGate;
      return { discovered: 0, finalized: 0, retrying: 0, blocked: 0 };
    });
    let releaseRendering!: () => void;
    const renderGate = new Promise<void>(resolve => { releaseRendering = resolve; });
    const render = vi.fn(async () => {
      await renderGate;
      return { claimed: false, finalized: 0, retrying: 0, blocked: 0 };
    });
    const close = vi.fn(async () => undefined);
    let contextStarted!: () => void;
    const started = new Promise<void>(resolve => { contextStarted = resolve; });
    const connection = {};
    const engine = { baseUrl: "http://media-repair-worker.fixture.invalid" };
    const signals = new Map<string, () => void>();
    const originalOn = process.on.bind(process);
    const signalSpy = vi.spyOn(process, "on").mockImplementation((event, listener) => {
      if (event === "SIGTERM" || event === "SIGINT") signals.set(event, listener as () => void);
      else originalOn(event, listener);
      return process;
    });
    const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const previousConcurrency = process.env.AIRFOILFOAM_MEDIA_REPAIR_CONCURRENCY;
    process.env.AIRFOILFOAM_MEDIA_REPAIR_CONCURRENCY = "2";
    vi.doMock("../src/config", () => ({ makeContext: () => {
      contextStarted();
      return { db: connection, sql: { end: close }, engine };
    } }));
    vi.doMock("../src/media-repair", () => ({
      discoverRecentlyIngestedResultMediaRepairs: discover,
      prepareResultMediaRepairPass: maintenance,
      repairNextResultMediaClaim: render,
    }));
    // Import the actual executable so this catches a discovery loop accidentally
    // placed behind maintenance, rendering, or the two-minute sleep.
    const worker = import("../src/media-repair-worker");
    try {
      await Promise.race([started, worker.then(() => { throw new Error("worker exited before starting"); })]);
      await vi.advanceTimersByTimeAsync(0);
      expect(ticks).toEqual([0]);
      expect(maintenance).toHaveBeenCalledTimes(1);
      expect(render).toHaveBeenCalledTimes(2);
      expect(render).toHaveBeenNthCalledWith(1, connection, engine, { preferNewestLive: true, preferUnavailable: false,
        retainedFailedFastSql:expect.objectContaining({end:close}) });
      expect(render).toHaveBeenNthCalledWith(2, connection, engine, { preferNewestLive: false, preferUnavailable: true,
        retainedFailedFastSql:expect.objectContaining({end:close}) });
      await vi.advanceTimersByTimeAsync(1);
      freshOutput = true;
      await vi.advanceTimersByTimeAsync(14_998);
      expect(enrolledAt).toBeUndefined();
      await vi.advanceTimersByTimeAsync(1);
      expect(enrolledAt).toBe(15_000);
      expect(enrolledAt! - 1).toBeLessThan(60_000);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(ticks).toEqual([0, 15_000, 30_000, 45_000]);
      expect(MEDIA_REPAIR_RECENT_DISCOVERY_DELAY_MS).toBe(15_000);
      expect(maintenance).toHaveBeenCalledTimes(1);
      expect(render).toHaveBeenCalledTimes(2);
      expect(discover.mock.calls.every(args => args.length === 1 && args[0] === connection)).toBe(true);
      expect(error).not.toHaveBeenCalled();
    } finally {
      releaseMaintenance();
      releaseRendering();
      await vi.advanceTimersByTimeAsync(0);
      signals.get("SIGTERM")?.();
      await vi.runOnlyPendingTimersAsync();
      try {
        await worker;
        expect(close).toHaveBeenCalledTimes(1);
      } finally {
        vi.doUnmock("../src/config");
        vi.doUnmock("../src/media-repair");
        signalSpy.mockRestore();
        log.mockRestore();
        error.mockRestore();
        if (previousConcurrency === undefined) delete process.env.AIRFOILFOAM_MEDIA_REPAIR_CONCURRENCY;
        else process.env.AIRFOILFOAM_MEDIA_REPAIR_CONCURRENCY = previousConcurrency;
        vi.useRealTimers();
      }
    }
  });

  it("accepts only the bounded production concurrency range", () => {
    expect(configuredMediaRepairConcurrency(undefined)).toBe(2);
    expect(configuredMediaRepairConcurrency("1")).toBe(1);
    expect(configuredMediaRepairConcurrency("4")).toBe(4);
    for (const value of ["0", "5", "1.5", "many"]) {
      expect(() => configuredMediaRepairConcurrency(value)).toThrow(
        "must be an integer from 1 through 4",
      );
    }
  });

  it("refills a fast lane without waiting for a slow peer", async () => {
    const ac = new AbortController();
    let releaseSlow!: () => void;
    const slowGate = new Promise<void>((resolve) => {
      releaseSlow = resolve;
    });
    let fastRuns = 0;
    let secondFastRun!: () => void;
    const fastRefilled = new Promise<void>((resolve) => {
      secondFastRun = resolve;
    });
    const slowLane = runUntilAborted(ac.signal, async () => {
      await slowGate;
    });
    const fastLane = runUntilAborted(ac.signal, async () => {
      fastRuns += 1;
      if (fastRuns === 2) {
        secondFastRun();
        ac.abort();
      }
    });

    await fastRefilled;
    expect(fastRuns).toBe(2);
    releaseSlow();
    await expect(Promise.all([slowLane, fastLane])).resolves.toEqual([
      undefined,
      undefined,
    ]);
  });
});
