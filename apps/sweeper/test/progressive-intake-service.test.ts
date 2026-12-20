import { afterEach, expect, it, vi } from "vitest";
import type { DB } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { receiveProgressiveAssignmentPage } from "../src/progressive-remote-intake";
import { receiveProgressiveCampaignAssignments } from "../src/remote-solver";
import { runProgressiveAssignmentIntakeService } from "../src/progressive-intake-service";
import { reconcileProgressiveRemoteWorker } from "../src/progressive-remote-reconciliation";
import { runProgressiveRemoteObservationService } from "../src/progressive-observation-service";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { ProgressivePriorStagingPriority } from "../src/progressive-prior-staging";
import {
  activeReconcileConcurrency,
  activeReconcileJobLimit,
  MAX_ACTIVE_RECONCILE_JOB_LIMIT,
} from "../src/reconcile";

vi.mock("../src/progressive-remote-reconciliation", () => ({
  reconcileProgressiveRemoteWorker: vi.fn(),
}));

vi.mock("../src/remote-solver", () => ({
  receiveProgressiveCampaignAssignments: vi.fn(),
}));
vi.mock("../src/progressive-terminal-mirror", () => ({
  reconcileTerminalProgressiveMirror: vi.fn(),
}));
vi.mock("node:timers/promises", () => ({
  setTimeout: (
    milliseconds: number,
    value: unknown,
    options: { signal: AbortSignal },
  ) =>
    new Promise((resolve, reject) => {
      const finish = () => {
        clearTimeout(timer);
        options.signal.removeEventListener("abort", finish);
        if (options.signal.aborted) reject(new Error("aborted"));
        else resolve(value);
      };
      const timer = setTimeout(finish, milliseconds);
      options.signal.addEventListener("abort", finish, { once: true });
      if (options.signal.aborted) finish();
    }),
}));

afterEach(() => {
  vi.restoreAllMocks();
  vi.resetAllMocks();
  vi.useRealTimers();
});

it("observes obsolete execution independently and drains its active proof before shutdown", async () => {
  vi.useFakeTimers();
  let release!: () => void;
  const observe = vi.mocked(reconcileProgressiveRemoteWorker);
  observe.mockImplementation(
    () =>
      new Promise((resolve) => {
        release = () =>
          resolve({ inspected: 0, reported: 0, stopped: 0, errors: [] });
      }),
  );
  vi.mocked(reconcileTerminalProgressiveMirror).mockResolvedValue({
    outcome: "no-candidate",
  });
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveRemoteObservationService(
    {} as DB,
    {} as EngineClient,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(15000);
  expect(observe).toHaveBeenCalledOnce();
  expect(observe.mock.calls[0][2]).toEqual({
    limit: MAX_ACTIVE_RECONCILE_JOB_LIMIT,
    concurrency: 8,
  });
  expect(MAX_ACTIVE_RECONCILE_JOB_LIMIT).toBe(64);
  expect(activeReconcileJobLimit("")).toBe(8);
  expect(activeReconcileConcurrency("")).toBe(4);
  owner.abort();
  expect(finished).toBe(false);
  release();
  await running;
  expect(finished).toBe(true);
  await vi.advanceTimersByTimeAsync(5000);
  expect(observe).toHaveBeenCalledOnce();
});

it("keeps live observation moving while a terminal mirror is slow and joins it on shutdown", async () => {
  vi.useFakeTimers();
  let releaseMirror!: () => void;
  const mirror = vi.mocked(reconcileTerminalProgressiveMirror);
  mirror.mockImplementation(
    () =>
      new Promise((resolve) => {
        releaseMirror = () => resolve({ outcome: "no-candidate" });
      }),
  );
  const observe = vi.mocked(reconcileProgressiveRemoteWorker);
  observe.mockResolvedValue({ inspected: 0, reported: 0, stopped: 0, errors: [] });
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveRemoteObservationService(
    {} as DB,
    {} as EngineClient,
    owner.signal,
  ).then(() => {
    finished = true;
  });

  await vi.advanceTimersByTimeAsync(0);
  expect(observe).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(5000);
  expect(observe).toHaveBeenCalledTimes(2);
  expect(mirror).toHaveBeenCalledOnce();

  owner.abort();
  expect(finished).toBe(false);
  releaseMirror();
  await running;
  expect(finished).toBe(true);
});

it("keeps terminal observation independent during a delayed hot round without overlap or spin", async () => {
  vi.useFakeTimers();
  let releaseHot!: () => void;
  let releaseMirror!: () => void;
  const observe = vi.mocked(reconcileProgressiveRemoteWorker);
  observe.mockImplementation(
    () =>
      new Promise((resolve) => {
        releaseHot = () =>
          resolve({ inspected: 0, reported: 0, stopped: 0, errors: [] });
      }),
  );
  const mirror = vi.mocked(reconcileTerminalProgressiveMirror);
  mirror.mockImplementation(
    () =>
      new Promise((resolve) => {
        releaseMirror = () => resolve({ outcome: "no-candidate" });
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveRemoteObservationService(
    {} as DB,
    {} as EngineClient,
    owner.signal,
  ).then(() => {
    finished = true;
  });

  await vi.advanceTimersByTimeAsync(0);
  expect(observe).toHaveBeenCalledOnce();
  expect(mirror).not.toHaveBeenCalled();
  await vi.advanceTimersByTimeAsync(5000);
  expect(observe).toHaveBeenCalledOnce();
  expect(mirror).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(15000);
  expect(observe).toHaveBeenCalledOnce();
  expect(mirror).toHaveBeenCalledOnce();

  owner.abort();
  expect(finished).toBe(false);
  releaseMirror();
  releaseHot();
  await running;
  expect(finished).toBe(true);
  expect(mirror).toHaveBeenCalledOnce();
});

it("shares a slow intake between the independent service and controller", async () => {
  let release!: (rows: unknown[]) => void;
  const execute = vi.fn().mockImplementation(
    () =>
      new Promise((resolve) => {
        release = resolve;
      }),
  );
  const db = { execute } as unknown as DB;
  const receive = vi.fn();
  const first = receiveProgressiveAssignmentPage(db, receive);
  const second = receiveProgressiveAssignmentPage(db, receive);
  expect(execute).toHaveBeenCalledOnce();
  release([]);
  expect(await first).toEqual(await second);
  expect(receive).not.toHaveBeenCalled();
  execute.mockResolvedValue([]);
  await receiveProgressiveAssignmentPage(db, receive);
  expect(execute).toHaveBeenCalledTimes(2);
});

it("drains a held recovery independently while normal intake keeps receiving", async () => {
  vi.useFakeTimers();
  const owner = new AbortController();
  let release!: () => void;
  const receipt = {
    seen: 0,
    mirrored: 0,
    existing: 0,
    stopped: 0,
    cursorAdvanced: false,
    errors: [],
  };
  const intake = vi.mocked(receiveProgressiveCampaignAssignments);
  intake.mockImplementation(async (_db, _engine, _fetcher, options) => {
    if (options?.expiredPending)
      await new Promise<void>((resolve) => {
        release = resolve;
      });
    return receipt;
  });
  const db = {} as DB;
  const engine = {} as EngineClient;
  let recovered = false;
  const recovery = runProgressiveAssignmentIntakeService(
    db,
    engine,
    owner.signal,
    { expiredPending: true },
  ).then(() => {
    recovered = true;
  });
  const normal = runProgressiveAssignmentIntakeService(
    db,
    engine,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(15_000);
  expect(
    intake.mock.calls.filter((call) => call[3]?.expiredPending),
  ).toHaveLength(1);
  expect(
    intake.mock.calls.filter((call) => !call[3]?.expiredPending),
  ).toHaveLength(4);
  owner.abort();
  await normal;
  expect(recovered).toBe(false);
  release();
  await recovery;
  expect(recovered).toBe(true);
});

it("queues a named rolled-back conflict for independent bounded reconciliation and ordinary intake retry", async () => {
  vi.useFakeTimers();
  const db = {} as DB;
  const engine = {} as EngineClient;
  const owner = new AbortController();
  const promiseId = "10000000-0000-4000-8000-000000000001";
  const empty = {
    seen: 0,
    mirrored: 0,
    existing: 0,
    stopped: 0,
    cursorAdvanced: false,
    errors: [],
  };
  let offered = false;
  const intake = vi.mocked(receiveProgressiveCampaignAssignments);
  intake.mockImplementation(async (_db, _engine, _fetcher, options) => {
    if (!options?.expiredPending && !offered) {
      offered = true;
      return {
        ...empty,
        errors: [
          {
            executionId: "replacement",
            error: "previous promise",
            deferred: "unreconciled_promise",
            conflictingPromiseId: promiseId,
          },
        ],
      };
    }
    return empty;
  });
  let release!: () => void;
  const reconcile = vi.mocked(reconcileTerminalProgressiveMirror);
  reconcile.mockImplementation(async () => {
    await new Promise<void>((resolve) => {
      release = resolve;
    });
    throw new Error("retained HTTP failure");
  });
  vi.spyOn(console, "log").mockImplementation(() => {});
  vi.spyOn(console, "error").mockImplementation(() => {});
  const normal = runProgressiveAssignmentIntakeService(
    db,
    engine,
    owner.signal,
  );
  const recovery = runProgressiveAssignmentIntakeService(
    db,
    engine,
    owner.signal,
    { expiredPending: true },
  );
  await vi.advanceTimersByTimeAsync(15_000);
  expect(reconcile).toHaveBeenCalledOnce();
  expect(reconcile).toHaveBeenCalledWith(db, {
    promiseId,
    bounded: true,
  });
  expect(
    intake.mock.calls.filter((call) => !call[3]?.expiredPending),
  ).toHaveLength(4);
  release();
  await vi.advanceTimersByTimeAsync(0);
  await vi.advanceTimersByTimeAsync(30_000);
  expect(reconcile).toHaveBeenCalledOnce();
  owner.abort();
  await Promise.all([normal, recovery]);
});

it.each([false, true])("advances named checks without blocking intake or losing concurrent conflicts (contended handoff %s)", async (contended) => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-12-15T16:00:00Z"));
  vi.spyOn(console, "log").mockImplementation(() => {});
  const started = Date.now();
  const db = {} as DB;
  const engine = {} as EngineClient;
  const owner = new AbortController();
  const first = "10000000-0000-4000-8000-000000000001";
  const second = "10000000-0000-4000-8000-000000000002";
  const empty = { seen: 0, mirrored: 0, existing: 0, stopped: 0, cursorAdvanced: false, errors: [] };
  let release = () => {};
  let checking = 0;
  let held = false;
  const retired = new Set<string>();
  const intake = vi.mocked(receiveProgressiveCampaignAssignments);
  intake.mockImplementation(async (_db, _engine, _fetcher, options) => ({
    ...empty,
    errors: options?.expiredPending ? [] : [first, ...(held ? [second] : [])]
      .filter(id => !retired.has(id))
      .map(conflictingPromiseId => ({
        executionId: "replacement",
        error: "previous promise",
        deferred: "unreconciled_promise" as const,
        conflictingPromiseId,
      })),
  }));
  const turns: Array<{ id: string; at: number }> = [];
  const reconcile = vi.mocked(reconcileTerminalProgressiveMirror);
  reconcile.mockImplementation(async (_db, options) => {
    expect(options?.bounded).toBe(true);
    const id = options!.promiseId!;
    turns.push({ id, at: Date.now() - started });
    if (contended && turns.length === 2) return { outcome: "busy", retryNextPass: true };
    if (id === first && ++checking <= 12) {
      if (checking === 1) {
        held = true;
        await new Promise<void>(resolve => { release = resolve; });
      }
      return { promiseId: id, executionId: "original", sequence: 1538, outcome: "checking", progressed: true };
    }
    expect([first, second]).toContain(id);
    retired.add(id);
    if (id === first)
      return {
        promiseId: id, executionId: "original", sequence: 1538,
        outcome: "reconciled", reports: 1538, distinctResults: 0, provedResults: 0,
        reportBinding: "a".repeat(64),
      };
    return { outcome: "no-candidate" };
  });
  const normal = runProgressiveAssignmentIntakeService(db, engine, owner.signal);
  const recovery = runProgressiveAssignmentIntakeService(db, engine, owner.signal, { expiredPending: true });
  try {
    await vi.advanceTimersByTimeAsync(20_000);
    expect(reconcile).toHaveBeenCalledOnce();
    expect(intake.mock.calls.filter(call => !call[3]?.expiredPending)).toHaveLength(5);
    release();
    await vi.advanceTimersByTimeAsync(0);
    await vi.advanceTimersByTimeAsync(90_000);
    const firstTurns = turns.filter(turn => turn.id === first);
    expect(firstTurns).toHaveLength(contended ? 14 : 13);
    expect(firstTurns[1]!.at).toBe(25_000);
    if (contended) expect(firstTurns[2]!.at).toBe(35_000);
    expect(firstTurns.at(-1)!.at).toBeLessThan(120_000);
    expect(turns.filter(turn => turn.id === second)).toEqual([{ id: second, at: 30_000 }]);
    expect(retired).toEqual(new Set([first, second]));
    expect(intake.mock.calls.filter(call => !call[3]?.expiredPending)).toHaveLength(23);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reconcile).toHaveBeenCalledTimes(contended ? 15 : 14);
  } finally {
    owner.abort();
    release();
    await Promise.all([normal, recovery]);
  }
  await vi.advanceTimersByTimeAsync(60_000);
  expect(reconcile).toHaveBeenCalledTimes(contended ? 15 : 14);
});

it("keeps at most 64 outstanding prior conflicts and admits overflow after cleanup", async () => {
  vi.useFakeTimers();
  vi.spyOn(console, "log").mockImplementation(() => {});
  const db = {} as DB;
  const owner = new AbortController();
  const ids = Array.from({ length: 65 }, (_, i) => `10000000-0000-4000-8000-${(i + 1).toString(16).padStart(12, "0")}`);
  const retired = new Set<string>();
  let drain = false;
  const empty = { seen: 0, mirrored: 0, existing: 0, stopped: 0, cursorAdvanced: false, errors: [] };
  vi.mocked(receiveProgressiveCampaignAssignments).mockImplementation(async (_db, _engine, _fetcher, options) => ({
    ...empty,
    errors: options?.expiredPending ? [] : ids.filter(id => !retired.has(id)).map(conflictingPromiseId => ({
      executionId: "replacement", error: "previous promise", deferred: "unreconciled_promise" as const, conflictingPromiseId,
    })),
  }));
  const reconcile = vi.mocked(reconcileTerminalProgressiveMirror);
  reconcile.mockImplementation(async (_db, options) => {
    const promiseId = options!.promiseId!;
    expect(options!.bounded).toBe(true);
    if (!drain) return { promiseId, executionId: "original", sequence: 1538, outcome: "checking", progressed: true };
    retired.add(promiseId);
    return { outcome: "no-candidate" };
  });
  const normal = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal);
  const recovery = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal, { expiredPending: true });
  try {
    await vi.advanceTimersByTimeAsync(325_000);
    expect(reconcile.mock.calls.slice(0, 64).map(call => call[1]!.promiseId)).toEqual(ids.slice(0, 64));
    expect(new Set(reconcile.mock.calls.map(call => call[1]!.promiseId)).size).toBe(64);
    expect(reconcile.mock.calls.some(call => call[1]!.promiseId === ids[64])).toBe(false);
    drain = true;
    await vi.advanceTimersByTimeAsync(325_000);
    expect(retired).toEqual(new Set(ids));
    const calls = reconcile.mock.calls.length;
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reconcile).toHaveBeenCalledTimes(calls);
  } finally {
    owner.abort();
    await Promise.all([normal, recovery]);
  }
});

const priorPromiseBackoffIdentity = {
  promiseId: "10000000-0000-4000-8000-000000000001",
  executionId: "original",
  sequence: 130,
};

it.each(["unsettled", "unsettled-reports"] as const)("offers a named %s owner and retries verification only after native staging progress", async (outcome) => {
  vi.useFakeTimers();
  vi.spyOn(console, "log").mockImplementation(() => {});
  const priority = new ProgressivePriorStagingPriority();
  const owner = new AbortController();
  const identity = {
    promiseId: "10000000-0000-4000-8000-000000000001",
    executionId: "20000000-0000-4000-8000-000000000001",
    sequence: 63,
  };
  const execute = vi.fn().mockResolvedValue([{
    solver_id: "30000000-0000-4000-8000-000000000001",
    upstream_base_url: "https://registered.invalid",
    assignment_signature: "a".repeat(64),
  }]);
  const db = { execute } as unknown as DB;
  const empty = { seen: 0, mirrored: 0, existing: 0, stopped: 0, cursorAdvanced: false, errors: [] };
  const reconcile = vi.mocked(reconcileTerminalProgressiveMirror);
  reconcile.mockResolvedValueOnce(outcome === "unsettled"
    ? { ...identity, outcome: "unsettled" }
    : { ...identity, outcome: "unsettled-reports" })
    .mockResolvedValue({ outcome: "no-candidate" });
  vi.mocked(receiveProgressiveCampaignAssignments).mockImplementation(async (_db, _engine, _fetcher, options) => ({
    ...empty,
    errors: options?.expiredPending || reconcile.mock.calls.length >= 2 ? [] : [{
      executionId: "replacement", error: "previous promise", deferred: "unreconciled_promise" as const,
      conflictingPromiseId: identity.promiseId,
    }],
  }));
  const normal = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal, { priorStaging: priority });
  const recovery = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal, { expiredPending: true, priorStaging: priority });
  try {
    await vi.advanceTimersByTimeAsync(5000);
    expect(reconcile).toHaveBeenCalledOnce();
    expect(execute).toHaveBeenCalledOnce();
    expect(reconcile).toHaveBeenCalledWith(db, { promiseId: identity.promiseId, bounded: true });
    expect(priority.next(true)).toBeUndefined();
    for (let turn = 0; turn < 3; turn++) expect(priority.next(false)).toBeUndefined();
    expect(priority.next(false)).toMatchObject(identity);
    await vi.advanceTimersByTimeAsync(25_000);
    expect(reconcile).toHaveBeenCalledOnce();
    priority.progressed("unrelated");
    await vi.advanceTimersByTimeAsync(5000);
    expect(reconcile).toHaveBeenCalledOnce();
    priority.progressed(identity.executionId);
    await vi.advanceTimersByTimeAsync(5000);
    expect(reconcile).toHaveBeenCalledTimes(2);
    for (let turn = 0; turn < 8; turn++) expect(priority.next(false)).toBeUndefined();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reconcile).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await Promise.all([normal, recovery]);
  }
});

it.each([
  { ...priorPromiseBackoffIdentity, outcome: "checking", progressed: false },
  { outcome: "busy" },
  { ...priorPromiseBackoffIdentity, outcome: "unsettled" },
  { ...priorPromiseBackoffIdentity, outcome: "unsettled-reports" },
  { ...priorPromiseBackoffIdentity, promiseId: "10000000-0000-4000-8000-000000000002", outcome: "unsettled" },
  { ...priorPromiseBackoffIdentity, promiseId: "10000000-0000-4000-8000-000000000002", outcome: "unsettled-reports" },
  { ...priorPromiseBackoffIdentity, outcome: "no-terminal-proof", httpStatus: 503 },
  { ...priorPromiseBackoffIdentity, outcome: "recently-inspected" },
  {
    ...priorPromiseBackoffIdentity,
    outcome: "changed",
    reports: 130,
    distinctResults: 0,
    provedResults: 0,
    reportBinding: "a".repeat(64),
  },
] as const satisfies readonly Awaited<ReturnType<typeof reconcileTerminalProgressiveMirror>>[])("keeps prior-promise backoff for $outcome without advancing proof", async report => {
  vi.useFakeTimers();
  vi.spyOn(console, "log").mockImplementation(() => {});
  const execute = vi.fn().mockResolvedValue([]);
  const db = { execute } as unknown as DB;
  const priority = new ProgressivePriorStagingPriority();
  const owner = new AbortController();
  const { promiseId } = priorPromiseBackoffIdentity;
  const empty = { seen: 0, mirrored: 0, existing: 0, stopped: 0, cursorAdvanced: false, errors: [] };
  const reconcile = vi.mocked(reconcileTerminalProgressiveMirror);
  reconcile.mockResolvedValueOnce(report)
    .mockResolvedValue({ outcome: "no-candidate" });
  vi.mocked(receiveProgressiveCampaignAssignments).mockImplementation(async (_db, _engine, _fetcher, options) => ({
    ...empty,
    errors: options?.expiredPending || reconcile.mock.calls.length >= 2 ? [] : [{
      executionId: "replacement", error: "previous promise", deferred: "unreconciled_promise" as const, conflictingPromiseId: promiseId,
    }],
  }));
  const normal = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal, { priorStaging: priority });
  const recovery = runProgressiveAssignmentIntakeService(db, {} as EngineClient, owner.signal, { expiredPending: true, priorStaging: priority });
  try {
    await vi.advanceTimersByTimeAsync(5000);
    expect(reconcile).toHaveBeenCalledOnce();
    expect(execute).toHaveBeenCalledTimes(
      (report.outcome === "unsettled" || report.outcome === "unsettled-reports") &&
        report.promiseId === promiseId ? 1 : 0,
    );
    for (let turn = 0; turn < 8; turn++) expect(priority.next(false)).toBeUndefined();
    priority.progressed(priorPromiseBackoffIdentity.executionId);
    await vi.advanceTimersByTimeAsync(59_999);
    expect(reconcile).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(1);
    expect(reconcile).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(reconcile).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await Promise.all([normal, recovery]);
  }
});

it.each([
  { remote_solver_enabled: false },
  { remote_solver_enabled: true, remote_solver_transfer_paused: true },
])(
  "does not fetch or mirror while intake is disabled or under maintenance",
  async (settings) => {
    const receive = vi.fn();
    const fetcher = vi.fn();
    const db = {
      execute: vi.fn().mockResolvedValue([settings]),
    } as unknown as DB;
    const result = await receiveProgressiveAssignmentPage(db, receive, fetcher);
    expect(result.seen).toBe(0);
    expect(fetcher).not.toHaveBeenCalled();
    expect(receive).not.toHaveBeenCalled();
  },
);

it("continues receiving pages without waiting for controller work and drains shutdown", async () => {
  vi.useFakeTimers();
  let release!: () => void;
  const intake = vi.mocked(receiveProgressiveCampaignAssignments);
  const receipt = {
    seen: 0,
    mirrored: 0,
    existing: 0,
    stopped: 0,
    cursorAdvanced: false,
    errors: [],
  };
  intake.mockResolvedValueOnce(receipt).mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        release = () => resolve(receipt);
      }),
  );
  const owner = new AbortController();
  let finished = false;
  const running = runProgressiveAssignmentIntakeService(
    {} as DB,
    {} as EngineClient,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(0);
  expect(intake).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(5000);
  expect(intake).toHaveBeenCalledTimes(2);
  await vi.advanceTimersByTimeAsync(15000);
  expect(intake).toHaveBeenCalledTimes(2);
  owner.abort();
  expect(finished).toBe(false);
  release();
  await running;
  expect(finished).toBe(true);
});

it("retries a failed page and clears failed single-flight ownership", async () => {
  vi.useFakeTimers();
  vi.spyOn(console, "error").mockImplementation(() => {});
  const owner = new AbortController();
  const intake = vi.mocked(receiveProgressiveCampaignAssignments);
  intake
    .mockRejectedValueOnce(new Error("bounded request timeout"))
    .mockImplementationOnce(async () => {
      owner.abort();
      return {
        seen: 0,
        mirrored: 0,
        existing: 0,
        stopped: 0,
        cursorAdvanced: false,
        errors: [],
      };
    });
  const running = runProgressiveAssignmentIntakeService(
    {} as DB,
    {} as EngineClient,
    owner.signal,
  );
  await vi.advanceTimersByTimeAsync(5000);
  await running;
  expect(intake).toHaveBeenCalledTimes(2);
  const execute = vi
    .fn()
    .mockRejectedValueOnce(new Error("database unavailable"))
    .mockResolvedValue([]);
  const db = { execute } as unknown as DB;
  await expect(receiveProgressiveAssignmentPage(db, vi.fn())).rejects.toThrow(
    "database unavailable",
  );
  await expect(
    receiveProgressiveAssignmentPage(db, vi.fn()),
  ).resolves.toMatchObject({ seen: 0 });
});
