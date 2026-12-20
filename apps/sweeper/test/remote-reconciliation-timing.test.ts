import { afterEach, expect, it, vi } from "vitest";
import type { WorkerReportReadPhase } from "@aerodb/db/progressive-report-reader";
import { measureRemoteReconciliationStep, RemoteStartTiming } from "../src/remote-reconciliation-timing";

const workerReportReadPhases = [
  "worker_report_catalog", "worker_report_owner", "worker_report_restore",
  "worker_report_verify", "worker_report_sql", "worker_report_prepared",
  "worker_report_pending", "worker_report_freeze", "worker_report_clone",
] as const satisfies readonly WorkerReportReadPhase[];

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

it("reports a timed out intent queue once even when the abandoned turn drains later", () => {
  let now = 0;
  vi.spyOn(performance, "now").mockImplementation(() => now);
  const log = vi.spyOn(console, "log").mockImplementation(() => {});
  const timing = new RemoteStartTiming();
  timing.enter("authorization");
  now += 90;
  timing.remainingMs = 45_000;
  const enter = timing.permit("intent");
  now += 20_000;
  timing.permitResult = "check_failed";
  timing.finish("observe");
  enter("connection");
  timing.finish("error");
  expect(log).toHaveBeenCalledOnce();
  expect(JSON.parse(log.mock.calls[0][0])).toEqual({
    component: "progressive-remote-start", phase: "intent_queue", outcome: "observe",
    lastPermit: "intent", permitResult: "check_failed",
    durationMs: 20_090, remainingMs: 45_000, checkedAt: expect.any(String),
    phasesMs: { owner: 0, authorization: 90, intent_queue: 20_000 },
  });
  log.mockImplementation(() => { throw new Error("unavailable"); });
  expect(() => new RemoteStartTiming().finish("submitted")).not.toThrow();
});

it("measures a real completed step without including its payload", async () => {
  const value = { credential: "not-telemetry", identifiers: ["private"] };
  const report = vi.fn();
  expect(
    await measureRemoteReconciliationStep(
      "assignment_intake",
      async () => value,
      report,
    ),
  ).toBe(value);
  expect(report).toHaveBeenCalledTimes(1);
  const measurement = report.mock.calls[0][0];
  expect(measurement).toMatchObject({
    component: "remote-reconciliation-step",
    step: "assignment_intake",
    succeeded: true,
  });
  expect(Object.keys(measurement).sort()).toEqual([
    "checkedAt",
    "component",
    "durationMs",
    "step",
    "succeeded",
  ]);
  expect(measurement.durationMs).toBeGreaterThanOrEqual(0);
  expect(Number.isFinite(Date.parse(measurement.checkedAt))).toBe(true);
  expect(JSON.stringify(measurement)).not.toContain("not-telemetry");
});

it("keeps the original failure and emits no raw error content", async () => {
  const failure = new Error("private response");
  const report = vi.fn();
  await expect(
    measureRemoteReconciliationStep(
      "fleet_heartbeat",
      async () => {
        throw failure;
      },
      report,
    ),
  ).rejects.toBe(failure);
  expect(report.mock.calls[0][0]).toMatchObject({
    step: "fleet_heartbeat",
    succeeded: false,
  });
  expect(JSON.stringify(report.mock.calls)).not.toContain("private response");
});

it("cannot change the operation outcome when telemetry output fails", async () => {
  const report = () => {
    throw new Error("logging unavailable");
  };
  expect(
    await measureRemoteReconciliationStep(
      "capabilities",
      async () => 3,
      report,
    ),
  ).toBe(3);
  const failure = new Error("original failure");
  await expect(
    measureRemoteReconciliationStep(
      "lease_renewal",
      async () => {
        throw failure;
      },
      report,
    ),
  ).rejects.toBe(failure);
});

it.each(["promise_expiry", ...workerReportReadPhases] as const)(
  "does not report unfinished %s work as a completed stage", async (step) => {
    let release: (value: number) => void = () => {};
    const report = vi.fn();
    const result = measureRemoteReconciliationStep(
      step,
      () =>
        new Promise<number>((resolve) => {
          release = resolve;
        }),
      report,
    );
    try {
      await Promise.resolve();
      expect(report).not.toHaveBeenCalled();
    } finally {
      release(7);
    }
    expect(await result).toBe(7);
    expect(report).toHaveBeenCalledTimes(1);
    if (step === "promise_expiry") expect(report.mock.calls[0][0]).not.toHaveProperty("count");
    else expect(report.mock.calls[0][0]).toMatchObject({ step, count: 1 });
  },
);

it.each(workerReportReadPhases.flatMap(step => [false, true].map(failed => ({ step, failed }))))(
  "reports one settled $step attempt with only fixed names, counts and timings (failed=$failed)",
  async ({ step, failed }) => {
    vi.useFakeTimers();
    const checkedAt = "2026-12-17T07:00:00.000Z";
    vi.setSystemTime(checkedAt);
    let elapsed = 500;
    vi.spyOn(performance, "now").mockImplementation(() => elapsed);
    const payload = {
      executionId: "private-execution", sequence: 63,
      objectKey: "private-object-key", checksum: "private-checksum",
      sql: "private-SQL", params: ["private-bound-value"],
    };
    const failure = Object.assign(new Error("private-driver-message", {
      cause: new Error("private-cause"),
    }), payload);
    const operation = vi.fn(async () => {
      elapsed += 37.5;
      // Wall-clock corrections must not make a measured duration negative.
      vi.setSystemTime(Date.now() - 60_000);
      if (failed) throw failure;
      return payload;
    });
    const report = vi.fn();
    const result = measureRemoteReconciliationStep(step, operation, report);
    if (failed) await expect(result).rejects.toBe(failure);
    else await expect(result).resolves.toBe(payload);
    expect(operation).toHaveBeenCalledOnce();
    expect(report.mock.calls).toEqual([[{
      component: "remote-reconciliation-step", step, succeeded: !failed,
      durationMs: 37.5, checkedAt: "2026-12-17T06:59:00.000Z", count: 1,
    }]]);
    expect(JSON.stringify(report.mock.calls)).not.toContain("private-");
    expect(vi.getTimerCount()).toBe(0);
  },
);

it.each(workerReportReadPhases)("preserves %s outcomes when timing output fails", async (step) => {
  const report = vi.fn<NonNullable<Parameters<typeof measureRemoteReconciliationStep>[2]>>(
    () => { throw new Error("private-telemetry-failure"); },
  );
  const value = { payload: "private-success" };
  await expect(measureRemoteReconciliationStep(step, async () => value, report)).resolves.toBe(value);
  const failure = new Error("private-operation-failure");
  await expect(measureRemoteReconciliationStep(step, () => { throw failure; }, report)).rejects.toBe(failure);
  expect(report).toHaveBeenCalledTimes(2);
  expect(report.mock.calls.map(([measurement]) => measurement)).toEqual([
    expect.objectContaining({ step, succeeded: true, count: 1 }),
    expect.objectContaining({ step, succeeded: false, count: 1 }),
  ]);
  expect(JSON.stringify(report.mock.calls)).not.toContain("private-");
});
