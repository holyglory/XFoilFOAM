import type { DB, Sql } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { afterEach, expect, it, vi } from "vitest";
import { runProgressiveArchiveService } from "../src/progressive-archive-service";
import {
  archiveAdmissionRetry, checkArchiveAdmission, nextProgressiveArchiveWakeAt,
} from "../src/progressive-worker-archive-delivery";
import { analysisContentHash } from "@aerodb/db";
import {
  ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
  progressiveReportReadTimeoutRetryEligible,
} from "../src/progressive-worker-read-timeout";
import { deliverNextProgressiveWorkerArchive } from "../src/remote-solver";

vi.mock("../src/remote-solver", () => ({
  deliverNextProgressiveWorkerArchive: vi.fn(),
}));

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
  vi.resetAllMocks();
});

it("preserves fractional-millisecond input dates at JavaScript clock precision", async () => {
  const date = new Date("2026-09-09T12:00:00.723Z");
  for (const value of [date, "2026-09-09 12:00:00.723891+00"]) {
    const db = {
      execute: vi.fn().mockResolvedValue([{ wake_at: value }]),
    } as unknown as DB;
    expect(await nextProgressiveArchiveWakeAt(db)).toEqual(date);
  }
});

it("shares two short waits across an archive claim and stops on lost ownership", async () => {
  const owner = new AbortController();
  const request = archiveAdmissionRetry({ signal: owner.signal, throwIfFailed: vi.fn() });
  const refused = () => {
    const body = JSON.stringify({ code: "sync_capacity_busy", retryAfterMs: 1000 });
    return new Response(body, { status: 503, headers: {
      "content-type": "application/json",
      "content-length": String(Buffer.byteLength(body)),
      "retry-after": "1",
    } });
  };
  for (const step of ["issue", "verify"] as const) {
    const send = vi.fn()
      .mockImplementationOnce(() => checkArchiveAdmission(refused(), step))
      .mockResolvedValueOnce("ok");
    await expect(request(send)).resolves.toBe("ok");
    expect(send).toHaveBeenCalledTimes(2);
  }
  const custody = vi.fn(() => checkArchiveAdmission(refused(), "custody"));
  await expect(request(custody)).rejects.toMatchObject({ retryAfterMs: 1000 });
  expect(custody).toHaveBeenCalledTimes(1);

  const retry = archiveAdmissionRetry({ signal: owner.signal, throwIfFailed: vi.fn() });
  const send = vi.fn(async () => {
    setTimeout(() => owner.abort(), 20);
    await checkArchiveAdmission(refused(), "issue");
  });
  await expect(retry(send)).rejects.toMatchObject({ name: "AbortError" });
  expect(send).toHaveBeenCalledTimes(1);
});

it("extends only repeated exact archived report timeout pins", () => {
  const identity = {
    sourceKind: "worker" as const,
    memberKind: "report" as const,
    executionId: "01234567-89ab-cdef-0123-456789abcdef",
    sequence: 3,
    signature: "a".repeat(64),
    reportSha256: "b".repeat(64),
    reportByteSize: 20,
    bucket: "reports",
    objectKey: "worker/archive",
    generation: "7",
    mimeType: "application/gzip",
    compression: "gzip",
    archiveFormat: "jsonl",
    storedSha256: "c".repeat(64),
    storedByteSize: 10,
    crc32c: "AAAAAA==",
    memberCount: 1,
    firstSequence: 3,
    lastSequence: 3,
  };
  const bundle = "fedcba98-7654-3210-fedc-ba9876543210";
  const error = `${ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT} [bundle=${bundle}; archive=${analysisContentHash(identity)}; format=jsonl; storedBytes=10; memberBytes=20]`;
  expect(progressiveReportReadTimeoutRetryEligible(1, error, { archiveBundleId: bundle, identity })).toBe(false);
  expect(progressiveReportReadTimeoutRetryEligible(2, error, { archiveBundleId: bundle, identity })).toBe(true);
  expect(progressiveReportReadTimeoutRetryEligible(2, `${error} changed`, { archiveBundleId: bundle, identity })).toBe(false);
  expect(progressiveReportReadTimeoutRetryEligible(2, error, { archiveBundleId: bundle, identity: { ...identity, generation: "8" } })).toBe(false);
  expect(progressiveReportReadTimeoutRetryEligible(2, ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT)).toBe(true);
  expect(progressiveReportReadTimeoutRetryEligible(2, ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT, { archiveBundleId: bundle, identity })).toBe(false);
});

it.each([
  [undefined, undefined, 8],
  [undefined, "1", 1],
  [undefined, "16", 16],
  [undefined, "32", 32],
  ["2", "32", 2],
  ["32", "1", 32],
] as const)(
  "uses archive lanes %s with upload limit %s",
  async (configured, uploads, expected) => {
    vi.useFakeTimers();
    vi.stubEnv("REMOTE_EVIDENCE_ARCHIVE_LANES", configured);
    vi.stubEnv("REMOTE_EVIDENCE_MAX_ACTIVE_UPLOADS_PER_SOLVER", uploads);
    const channel = notificationFixture();
    const owner = new AbortController();
    const drain = vi.fn().mockResolvedValue(false);
    const running = runProgressiveArchiveService(
      {} as DB,
      channel.connection,
      {} as EngineClient,
      owner.signal,
      { drain, nextWakeAt: async () => null },
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(drain).toHaveBeenCalledTimes(expected);
    owner.abort();
    await running;
    expect(channel.unlisten).toHaveBeenCalledTimes(expected);
    expect(vi.getTimerCount()).toBe(0);
  },
);

it.each(["", "0", "-1", "1.5", "33", "NaN", "Infinity", "unlimited"].flatMap(configured => [
  { name: "REMOTE_EVIDENCE_ARCHIVE_LANES", configured },
  { name: "REMOTE_EVIDENCE_MAX_ACTIVE_UPLOADS_PER_SOLVER", configured },
]))(
  "rejects invalid $name=$configured before claiming work",
  async ({ name, configured }) => {
    vi.stubEnv("REMOTE_EVIDENCE_ARCHIVE_LANES", undefined);
    vi.stubEnv("REMOTE_EVIDENCE_MAX_ACTIVE_UPLOADS_PER_SOLVER", "8");
    vi.stubEnv(name, configured);
    const channel = notificationFixture();
    const drain = vi.fn();
    await expect(
      runProgressiveArchiveService(
        {} as DB,
        channel.connection,
        {} as EngineClient,
        new AbortController().signal,
        { drain },
      ),
    ).rejects.toThrow("integer from 1 through 32");
    expect(channel.connection.listen).not.toHaveBeenCalled();
    expect(drain).not.toHaveBeenCalled();
  },
);

function notificationFixture() {
  const listeners = new Set<() => void>();
  const unlisten = vi.fn(async () => {});
  const listen = vi.fn(async (channel: string, callback: () => void) => {
    expect(channel).toBe("progressive_worker_archive_changed");
    listeners.add(callback);
    return {
      unlisten: async () => {
        listeners.delete(callback);
        await unlisten();
      },
    };
  });
  return {
    connection: { listen } as unknown as Pick<Sql, "listen">,
    notify: () => {
      for (const listener of listeners) listener();
    },
    unlisten,
  };
}

it("retains the remote evidence configuration guard before an upload", async () => {
  vi.useFakeTimers();
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "not-a-remote-worker-bucket");
  const channel = notificationFixture();
  const owner = new AbortController();
  const reportError = vi.fn();
  const where = vi.fn().mockResolvedValue([
    {
      upstreamBaseUrl: "https://hub.example/api/sync/v1",
      remoteSolverEnabled: true,
    },
  ]);
  const db = { select: () => ({ from: () => ({ where }) }) } as unknown as DB;
  const running = runProgressiveArchiveService(
    db,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { reportError },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(reportError).toHaveBeenCalledTimes(8);
  expect(String(reportError.mock.calls[0][0])).toContain(
    "configuration is unsafe",
  );
  owner.abort();
  await running;
});

it("drains retained archives immediately without waiting for another controller tick", async () => {
  vi.useFakeTimers();
  const channel = notificationFixture();
  const owner = new AbortController();
  const drain = vi
    .fn()
    .mockResolvedValueOnce(true)
    .mockResolvedValueOnce(true)
    .mockResolvedValue(false);
  const running = runProgressiveArchiveService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { drain, nextWakeAt: async () => null },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(drain).toHaveBeenCalledTimes(10);
  await vi.advanceTimersByTimeAsync(10000);
  expect(drain).toHaveBeenCalledTimes(10);
  channel.notify();
  await vi.advanceTimersByTimeAsync(0);
  expect(drain).toHaveBeenCalledTimes(18);
  owner.abort();
  await running;
  expect(channel.unlisten).toHaveBeenCalledTimes(8);
});

it("waits for durable retry deadlines without spinning idle lanes", async () => {
  vi.useFakeTimers();
  const channel = notificationFixture();
  const owner = new AbortController();
  const retryAt = new Date(Date.now() + 2500);
  const drain = vi.fn().mockResolvedValue(false);
  const nextWakeAt = vi.fn(async () =>
    Date.now() < retryAt.getTime() ? retryAt : null,
  );
  const running = runProgressiveArchiveService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { drain, nextWakeAt },
  );
  await vi.advanceTimersByTimeAsync(0);
  expect(drain).toHaveBeenCalledTimes(8);
  await vi.advanceTimersByTimeAsync(2499);
  expect(drain).toHaveBeenCalledTimes(8);
  await vi.advanceTimersByTimeAsync(1);
  expect(drain).toHaveBeenCalledTimes(16);
  await vi.advanceTimersByTimeAsync(10000);
  expect(drain).toHaveBeenCalledTimes(16);
  owner.abort();
  await running;
});

it("keeps a failed archive lane backed off while a sibling retains its transfer", async () => {
  vi.useFakeTimers();
  vi.stubEnv("REMOTE_EVIDENCE_ARCHIVE_LANES", "2");
  const channel = notificationFixture();
  const owner = new AbortController();
  let releaseSlow: () => void = () => {};
  const slow = new Promise<void>(resolve => { releaseSlow = resolve; });
  const failure = new Error("isolated archive restoration failure");
  const reportError = vi.fn();
  let calls = 0, active = 0, maximum = 0;
  const drain = vi.fn(async () => {
    const ordinal = calls++;
    active++;
    maximum = Math.max(maximum, active);
    try {
      if (ordinal === 0) await slow;
      else if (ordinal === 1) throw failure;
      return false;
    } finally {
      active--;
    }
  });
  const running = runProgressiveArchiveService(
    {} as DB, channel.connection, {} as EngineClient, owner.signal,
    { drain, nextWakeAt: async () => null, reportError },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(drain).toHaveBeenCalledTimes(2);
    expect(reportError.mock.calls).toEqual([[failure]]);
    expect(active).toBe(1);
    channel.notify();
    channel.notify();
    await vi.advanceTimersByTimeAsync(99);
    expect(drain).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(drain).toHaveBeenCalledTimes(3);
    expect(active).toBe(1);
    expect(maximum).toBe(2);
    expect(channel.unlisten).not.toHaveBeenCalled();
    expect(reportError).toHaveBeenCalledOnce();
  } finally {
    owner.abort();
    releaseSlow();
    await running;
  }
  expect(active).toBe(0);
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

it("refills actual delivery lanes while a sibling is slow and drains all owned transfers on shutdown", async () => {
  vi.useFakeTimers();
  vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "");
  vi.stubEnv("AIRFOILFOAM_EVIDENCE_REMOTE_ONLY", "false");
  vi.stubEnv(
    "ENGINE_CONTROL_PLANE_TOKEN",
    "isolated-archive-test-token-32-characters",
  );
  const channel = notificationFixture();
  const owner = new AbortController();
  const where = vi.fn().mockResolvedValue([
    {
      upstreamBaseUrl: "https://hub.example/api/sync/v1",
      remoteSolverEnabled: true,
    },
  ]);
  const db = { select: () => ({ from: () => ({ where }) }) } as unknown as DB;
  const releases: Array<(result: boolean) => void> = [];
  const signals: AbortSignal[] = [];
  let active = 0;
  let maximum = 0;
  vi.mocked(deliverNextProgressiveWorkerArchive).mockImplementation(
    async (_db, _engine, options) => {
      if (!options?.signal) throw new Error("Archive delivery cancellation was not supplied");
      signals.push(options.signal);
      active += 1;
      maximum = Math.max(active, maximum);
      return new Promise<boolean>((resolve) => {
        let released = false;
        releases.push((result) => {
          if (released) return;
          released = true;
          active -= 1;
          resolve(result);
        });
      });
    },
  );
  let finished = false;
  const running = runProgressiveArchiveService(
    db,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { nextWakeAt: async () => null },
  ).then(() => {
    finished = true;
  });
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(active).toBe(8);
    expect(releases).toHaveLength(8);
    expect(signals.every(signal => !signal.aborted)).toBe(true);
    releases[0](true);
    await vi.advanceTimersByTimeAsync(0);
    expect(releases).toHaveLength(9);
    expect(active).toBe(8);
    channel.notify();
    channel.notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(releases).toHaveLength(9);
    owner.abort();
    await vi.advanceTimersByTimeAsync(0);
    expect(signals.every(signal => signal.aborted)).toBe(true);
    expect(finished).toBe(false);
    expect(active).toBe(8);
    channel.notify();
    await vi.advanceTimersByTimeAsync(15_000);
    expect(releases).toHaveLength(9);
    expect(finished).toBe(false);
  } finally {
    owner.abort();
    for (const release of releases) release(true);
    await running;
  }
  expect(active).toBe(0);
  expect(maximum).toBe(8);
  expect(releases).toHaveLength(9);
  expect(channel.unlisten).toHaveBeenCalledTimes(8);
  expect(vi.getTimerCount()).toBe(0);
});
