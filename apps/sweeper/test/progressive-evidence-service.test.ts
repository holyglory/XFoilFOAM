import type { DB, Sql } from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import type { SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { afterEach, expect, it, vi } from "vitest";
import {
  drainProgressiveWorkerEvidencePass,
  runProgressiveEvidenceService,
} from "../src/progressive-evidence-service";
import {
  stageNextProgressiveWorkerEvidence,
  withPeriodicIngestLeaseRenewal,
} from "../src/progressive-worker-evidence";
import * as coldStaging from "../src/progressive-worker-cold-staging-copies";
import { withStagingSelection } from "../src/progressive-staging-selection";
import { ProgressivePriorStagingPriority } from "../src/progressive-prior-staging";
import * as evidenceDelivery from "../src/progressive-worker-evidence-delivery";

function notifications() {
  const callbacks = new Map<string, Set<() => void>>();
  const unlisten = vi.fn(async () => {});
  const listen = vi.fn(async (channel: string, callback: () => void) => {
    const listeners = callbacks.get(channel) ?? new Set();
    listeners.add(callback);
    callbacks.set(channel, listeners);
    return {
      unlisten: async () => {
        listeners.delete(callback);
        await unlisten();
      },
    };
  });
  return {
    connection: { listen } as unknown as Pick<Sql, "listen">,
    notify: (channel: string) =>
      callbacks.get(channel)?.forEach((callback) => callback()),
    unlisten,
    listen,
  };
}

function gate() {
  let release: () => void = () => {};
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { pending, release };
}

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

it("bounds prior-report turns, rotates owners and expires hints independently per service instance", () => {
  const priority = new ProgressivePriorStagingPriority();
  const unrelated = new ProgressivePriorStagingPriority();
  const progress = vi.fn();
  const identity = (id: string) => ({
    promiseId: id,
    executionId: `job-${id}`,
    sequence: 63,
    solverId: "solver",
    upstreamBaseUrl: "https://registered.invalid",
    assignmentSignature: "a".repeat(64),
  });
  priority.request(identity("first"), progress, 1000);
  priority.request(identity("second"), progress, 1000);
  for (const id of ["first", "second", "first"]) {
    for (let turn = 0; turn < 3; turn++) {
      expect(priority.next(true, 1001)).toBeUndefined();
      expect(priority.next(false, 1001)).toBeUndefined();
      expect(unrelated.next(false, 1001)).toBeUndefined();
    }
    expect(priority.next(false, 1001)?.promiseId).toBe(id);
    expect(unrelated.next(false, 1001)).toBeUndefined();
  }
  expect(progress).not.toHaveBeenCalled();
  priority.progressed("unrelated", 1001);
  expect(progress).not.toHaveBeenCalled();
  priority.progressed("job-first", 1001);
  expect(progress).toHaveBeenCalledOnce();
  priority.clear("first");
  priority.progressed("job-first", 1001);
  priority.progressed("job-second", 121_000);
  expect(progress).toHaveBeenCalledOnce();
  for (let turn = 0; turn < 8; turn++)
    expect(priority.next(false, 121_000)).toBeUndefined();
  for (let id = 0; id < 65; id++)
    priority.request(identity(String(id)), progress, 122_000);
  const owners = Array.from({ length: 64 * 4 }, () => priority.next(false, 122_001))
    .filter((hint) => hint !== undefined).map((hint) => hint.promiseId);
  expect(owners).toEqual(Array.from({ length: 64 }, (_, id) => String(id)));
  priority.clear("0");
  priority.request(identity("overflow"), progress, 122_001);
  expect(Array.from({ length: 64 * 4 }, () => priority.next(false, 122_002))
    .some((hint) => hint?.promiseId === "overflow")).toBe(true);
});

it("returns idle when no staging candidate is available", async () => {
  const execute = vi.fn(async () => []);
  const db = {
    execute,
    transaction: async (run: (connection: DB) => Promise<unknown>) =>
      run({ execute } as unknown as DB),
  } as unknown as DB;

  await expect(
    stageNextProgressiveWorkerEvidence(db, {} as EngineClient),
  ).resolves.toBe(false);
  expect(execute).toHaveBeenCalledOnce();
});

it("defers a timed-out cold preparation without claiming, then permits ordinary fallback", async () => {
  vi.useFakeTimers();
  const executionId = "20000000-0000-4000-8000-000000000091";
  const selected = {
    sim_job_id: executionId,
    sequence: 19,
    closed_history: true,
    cold_history: true,
  };
  const other = {
    sim_job_id: "20000000-0000-4000-8000-000000000092",
    sequence: 3,
    closed_history: false,
    cold_history: false,
  };
  const selectionRows: unknown[] = [selected];
  const selectorQueries: unknown[] = [];
  const selector = {
    execute: vi.fn(async (query: unknown) => {
      selectorQueries.push(query);
      return selectorQueries.length % 2 === 1 ? [] : [selectionRows.shift()];
    }),
  } as unknown as DB;
  const claimConnection = {
    execute: vi.fn(async () => []),
  } as unknown as DB;
  let transactionCount = 0;
  const dbExecute = vi.fn(async () => [{ covered: 0 }]);
  const transaction = vi.fn(async (run: (connection: DB) => Promise<unknown>) => {
    transactionCount++;
    return run(transactionCount === 1 ? selector : claimConnection);
  });
  const db = { execute: dbExecute, transaction } as unknown as DB;
  const timeout = Object.assign(
    new Error("Historical preparation deadline exceeded"),
    { reason: "deadline" },
  );
  const cold = vi
    .spyOn(coldStaging, "coverIsolatedHistoricalWorkerStagingCopies")
    .mockRejectedValue(timeout);

  try {
    await expect(
      stageNextProgressiveWorkerEvidence(db, {} as EngineClient),
    ).resolves.toBe(false);
    expect(cold).toHaveBeenCalledOnce();
    expect(claimConnection.execute).not.toHaveBeenCalled();
    expect(selectorQueries).toHaveLength(2);

    transactionCount = 0;
    selectorQueries.length = 0;
    selectionRows.push(other);
    await expect(
      stageNextProgressiveWorkerEvidence(db, {} as EngineClient),
    ).resolves.toBe(false);
    expect(cold).toHaveBeenCalledOnce();
    expect(claimConnection.execute).toHaveBeenCalled();
    const deferredQuery = new PgDialect().sqlToQuery(
      selectorQueries[1] as SQL,
    );
    expect(deferredQuery.sql).toContain("NOT EXISTS");
    expect(deferredQuery.params).toContain(executionId);

    await vi.advanceTimersByTimeAsync(2_000);
    transactionCount = 0;
    selectorQueries.length = 0;
    selectionRows.push(selected);
    await expect(
      stageNextProgressiveWorkerEvidence(db, {} as EngineClient),
    ).resolves.toBe(false);
    expect(cold).toHaveBeenCalledOnce();
    expect(claimConnection.execute).toHaveBeenCalled();

    // The due marker survives a quiet polling gap; it cannot re-open the
    // optional 30-second preparation merely because the worker was idle.
    await vi.advanceTimersByTimeAsync(120_000);
    transactionCount = 0;
    selectorQueries.length = 0;
    selectionRows.push(selected);
    await expect(
      stageNextProgressiveWorkerEvidence(db, {} as EngineClient),
    ).resolves.toBe(false);
    expect(cold).toHaveBeenCalledOnce();
  } finally {
    cold.mockRestore();
  }
});

it("keeps prior verification backed off when the selected owner or report changes before its lease claim", async () => {
  const priority = new ProgressivePriorStagingPriority();
  const progressed = vi.fn(), staged = vi.fn();
  const executionId = "20000000-0000-4000-8000-000000000001";
  priority.request({
    promiseId: "10000000-0000-4000-8000-000000000001", executionId, sequence: 63,
    solverId: "30000000-0000-4000-8000-000000000001",
    upstreamBaseUrl: "https://registered.invalid", assignmentSignature: "a".repeat(64),
  }, progressed);
  for (let turn=0;turn<3;turn++) expect(priority.next(false)).toBeUndefined();
  const execute = vi.fn().mockResolvedValueOnce([{}]);
  // The selector has its own transaction so its JIT setting never reaches
  // the claim, where another owner can have changed the binding.
  const selected = vi.fn().mockResolvedValueOnce([]).mockResolvedValueOnce([{
    sim_job_id: executionId, sequence: 15, closed_history: false, cold_history: false,
  }]);
  const claimed = vi.fn().mockResolvedValueOnce([{ sequence: 15 }]).mockResolvedValueOnce([]);
  const transaction = vi.fn()
    .mockImplementationOnce(run => run({ execute: selected }))
    .mockImplementationOnce(run => run({ execute: claimed }));
  const db = { execute, transaction } as unknown as DB;
  expect(await stageNextProgressiveWorkerEvidence(db,{} as EngineClient,{
    priorStaging: priority,afterEvidenceClaimed:staged,
  })).toBe(false);
  expect(execute).toHaveBeenCalledOnce();
  expect(transaction).toHaveBeenCalledTimes(2);
  expect(selected).toHaveBeenCalledTimes(2);
  const dialect = new PgDialect();
  expect(dialect.sqlToQuery(selected.mock.calls[0]![0]).sql).toBe("SET LOCAL jit = off");
  expect(dialect.sqlToQuery(selected.mock.calls[1]![0]).sql).toContain("SELECT pick.*");
  expect(claimed).toHaveBeenCalledTimes(2);
  expect(staged).not.toHaveBeenCalled();
  expect(progressed).not.toHaveBeenCalled();
});

it("does not query or claim evidence after abort", async () => {
  const priority = new ProgressivePriorStagingPriority(), owner = new AbortController();
  const execute = vi.fn();
  owner.abort();
  expect(await stageNextProgressiveWorkerEvidence({ execute } as unknown as DB,{} as EngineClient,{
    signal:owner.signal,priorStaging:priority,
  })).toBe(false);
  expect(execute).not.toHaveBeenCalled();
});

it("shares an empty staging lookup only with callers that preceded its snapshot", async () => {
  const db = {} as DB;
  const first = gate(),
    second = gate();
  const started = gate();
  const scans = vi
    .fn()
    .mockImplementationOnce(async () => {
      await first.pending;
    })
    .mockImplementationOnce(async () => {
      started.release();
      await second.pending;
    })
    .mockResolvedValueOnce("new report");
  const stage = () => withStagingSelection(db, true, scans);
  const initial = stage();
  const waiting = Array.from({ length: 14 }, stage);
  first.release();
  await started.pending;
  const arrivedAfterSnapshot = stage();
  second.release();
  expect(await initial).toBeUndefined();
  expect(await Promise.all(waiting)).toEqual(Array(14).fill(undefined));
  expect(await arrivedAfterSnapshot).toBe("new report");
  expect(scans).toHaveBeenCalledTimes(3);
});

it("gives each positive staging claim one owner and keeps the historical lane independent", async () => {
  const db = {} as DB;
  const started = gate();
  const scans = vi
    .fn()
    .mockImplementationOnce(async () => {
      await started.pending;
      return "first";
    })
    .mockRejectedValueOnce(new Error("lost transaction"))
    .mockResolvedValueOnce(null)
    .mockResolvedValueOnce("second");
  const active = () => withStagingSelection(db, true, scans);
  const results = Promise.allSettled([active(), active(), active(), active()]);
  await expect(
    withStagingSelection(db, false, async () => "historical"),
  ).resolves.toBe("historical");
  started.release();
  expect(await results).toEqual([
    { status: "fulfilled", value: "first" },
    { status: "rejected", reason: new Error("lost transaction") },
    { status: "fulfilled", value: null },
    { status: "fulfilled", value: "second" },
  ]);
});

it("renews a delayed ingest without overlap and cleans up its timer", async () => {
  vi.useFakeTimers();
  const stagePointGate = gate();
  const renewalGate = gate();
  let activeRenewals = 0;
  let peakRenewals = 0;
  const stagePoint = vi.fn(async () => {
    await stagePointGate.pending;
  });
  const renew = vi.fn(async () => {
    activeRenewals += 1;
    peakRenewals = Math.max(peakRenewals, activeRenewals);
    try {
      await renewalGate.pending;
    } finally {
      activeRenewals -= 1;
    }
  });
  let settled = false;
  const running = withPeriodicIngestLeaseRenewal(async () => {
    await stagePoint();
    return "staged";
  }, renew).then((result) => {
    settled = true;
    return result;
  });

  await vi.advanceTimersByTimeAsync(20_000);
  expect(stagePoint).toHaveBeenCalledTimes(1);
  expect(renew).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(20_000);
  expect(renew).toHaveBeenCalledTimes(1);
  expect(peakRenewals).toBe(1);

  stagePointGate.release();
  await vi.advanceTimersByTimeAsync(0);
  expect(settled).toBe(false);
  renewalGate.release();
  await expect(running).resolves.toBe("staged");
  expect(activeRenewals).toBe(0);
  expect(vi.getTimerCount()).toBe(0);
});

it("bounds serial deliveries and stops when no eligible evidence remains", async () => {
  const deliver = vi
    .fn()
    .mockResolvedValueOnce(true)
    .mockResolvedValueOnce(true)
    .mockResolvedValue(false);
  expect(await drainProgressiveWorkerEvidencePass(deliver, true)).toBe(true);
  expect(deliver.mock.calls).toEqual([[true], [true], [true]]);
  const busy = vi.fn().mockResolvedValue(true);
  expect(await drainProgressiveWorkerEvidencePass(busy, false)).toBe(true);
  expect(busy).toHaveBeenCalledTimes(8);
});

it("refills a free staging slot while other imports and delivery remain pending", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const imports = Array.from({ length: 4 }, gate);
  const network = gate();
  let active = 0;
  let peak = 0;
  let started = 0;
  const stage = vi.fn(async (_preferActive: boolean) => {
    const ordinal = started++;
    active += 1;
    peak = Math.max(peak, active);
    try {
      if (ordinal < imports.length) {
        await imports[ordinal].pending;
        return true;
      }
      return false;
    } finally {
      active -= 1;
    }
  });
  const deliver = vi.fn(async () => {
    await network.pending;
    return false;
  });
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt: async () => null },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(4);
    expect(deliver).toHaveBeenCalledTimes(4);
    imports[0].release();
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(5);
    expect(active).toBe(3);
    expect(peak).toBe(4);
    expect(stage.mock.calls.slice(0, 4).map((call) => call[0])).toEqual([
      true,
      false,
      true,
      false,
    ]);
    expect(stage.mock.calls[4][0]).toBe(false);
  } finally {
    owner.abort();
    imports.forEach((importing) => importing.release());
    network.release();
    await running;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(8);
});

it.each([0, 1, 2])("keeps configured backlog staging lanes separate from alternating delivery lanes (%s)", async (backlogLanes) => {
  vi.useFakeTimers();
  const previousStageLanes = process.env.REMOTE_EVIDENCE_STAGE_LANES;
  const previousBacklogLanes = process.env.REMOTE_EVIDENCE_STAGE_BACKLOG_LANES;
  const previousDeliveryLanes = process.env.REMOTE_EVIDENCE_DELIVERY_LANES;
  process.env.REMOTE_EVIDENCE_STAGE_LANES = "2";
  process.env.REMOTE_EVIDENCE_STAGE_BACKLOG_LANES = String(backlogLanes);
  process.env.REMOTE_EVIDENCE_DELIVERY_LANES = "3";
  const channel = notifications();
  const owner = new AbortController();
  const imports = Array.from({ length: 2 }, gate);
  const network = gate();
  const stage = vi.fn(async (_preferActive: boolean) => {
    await imports[0].pending;
    return false;
  });
  const deliver = vi.fn(async (_preferActive: boolean) => {
    await network.pending;
    return false;
  });
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt: async () => null },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(2);
    const stagingPreferences = [0, 1].map((lane) => lane >= backlogLanes);
    expect(stage.mock.calls.map((call) => call[0])).toEqual(stagingPreferences);
    expect(deliver).toHaveBeenCalledTimes(3);
    expect(deliver.mock.calls.map((call) => call[0])).toEqual([true, false, true]);
    imports.forEach((pending) => pending.release());
    network.release();
    await vi.advanceTimersByTimeAsync(0);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(stage.mock.calls.map((call) => call[0])).toEqual([
      ...stagingPreferences, ...stagingPreferences,
    ]);
    expect(deliver.mock.calls.map((call) => call[0])).toEqual([
      true, false, true, false, true, false,
    ]);
  } finally {
    owner.abort();
    imports.forEach((pending) => pending.release());
    network.release();
    await running;
    if (previousStageLanes === undefined)
      delete process.env.REMOTE_EVIDENCE_STAGE_LANES;
    else process.env.REMOTE_EVIDENCE_STAGE_LANES = previousStageLanes;
    if (previousBacklogLanes === undefined)
      delete process.env.REMOTE_EVIDENCE_STAGE_BACKLOG_LANES;
    else process.env.REMOTE_EVIDENCE_STAGE_BACKLOG_LANES = previousBacklogLanes;
    if (previousDeliveryLanes === undefined)
      delete process.env.REMOTE_EVIDENCE_DELIVERY_LANES;
    else process.env.REMOTE_EVIDENCE_DELIVERY_LANES = previousDeliveryLanes;
  }
});

it("continues delivery while all four staging slots wait", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const imports = gate();
  const stage = vi.fn(async () => {
    await imports.pending;
    return false;
  });
  const deliver = vi.fn().mockResolvedValue(false);
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt: async () => null },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(4);
    expect(deliver.mock.calls).toEqual([[true], [false], [true], [false]]);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(deliver.mock.calls).toEqual([
      [true],
      [false],
      [true],
      [false],
      [false],
      [true],
      [false],
      [true],
    ]);
    expect(stage).toHaveBeenCalledTimes(4);
  } finally {
    owner.abort();
    imports.release();
    await running;
  }
});

it("keeps staging moving during delivery failures without bypassing delivery backoff", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const reportError = vi.fn();
  let staged = 0;
  const stage = vi.fn(async () => staged++ < 4);
  const deliver = vi.fn(async () => {
    channel.notify("progressive_worker_evidence_changed");
    throw new Error("isolated network failure");
  });
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt: async () => null, reportError },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(8);
    expect(deliver).toHaveBeenCalledTimes(4);
    await vi.advanceTimersByTimeAsync(99);
    expect(deliver).toHaveBeenCalledTimes(4);
    await vi.advanceTimersByTimeAsync(1);
    expect(deliver).toHaveBeenCalledTimes(8);
    expect(reportError).toHaveBeenCalledTimes(8);
  } finally {
    owner.abort();
    await running;
  }
  expect(vi.getTimerCount()).toBe(0);
});

it("keeps retry deadlines independent and wakes all slots for acknowledged evidence", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const deadlines = { staging: Date.now() + 2057, delivery: Date.now() + 1033 };
  const stage = vi.fn().mockResolvedValue(false);
  const deliver = vi.fn().mockResolvedValue(false);
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    {
      stage,
      deliver,
      nextWakeAt: async (scope) =>
        Date.now() < deadlines[scope] ? new Date(deadlines[scope]) : null,
    },
  );
  try {
    await vi.advanceTimersByTimeAsync(1032);
    expect(stage).toHaveBeenCalledTimes(4);
    expect(deliver).toHaveBeenCalledTimes(4);
    await vi.advanceTimersByTimeAsync(1);
    expect(stage).toHaveBeenCalledTimes(4);
    expect(deliver).toHaveBeenCalledTimes(8);
    await vi.advanceTimersByTimeAsync(1024);
    expect(stage).toHaveBeenCalledTimes(8);
    expect(deliver).toHaveBeenCalledTimes(8);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(12);
    expect(deliver).toHaveBeenCalledTimes(12);
    await vi.advanceTimersByTimeAsync(10000);
    // Two bounded fallback polls recover notifications missed by a listener.
    expect(stage).toHaveBeenCalledTimes(20);
    expect(deliver).toHaveBeenCalledTimes(20);
  } finally {
    owner.abort();
    await running;
  }
  expect(vi.getTimerCount()).toBe(0);
});

it("awaits every in-flight operation on shutdown and never restarts after abort", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const imports = gate();
  const network = gate();
  const stage = vi.fn(async () => {
    await imports.pending;
    return true;
  });
  const deliver = vi.fn(async () => {
    await network.pending;
    return true;
  });
  let finished = false;
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt: async () => null },
  ).then(() => {
    finished = true;
  });
  try {
    await vi.advanceTimersByTimeAsync(0);
    owner.abort();
    imports.release();
    await vi.advanceTimersByTimeAsync(0);
    expect(finished).toBe(false);
    expect(channel.unlisten).toHaveBeenCalledTimes(4);
    expect(stage).toHaveBeenCalledTimes(4);
  } finally {
    owner.abort();
    imports.release();
    network.release();
    await running;
  }
  expect(finished).toBe(true);
  expect(channel.unlisten).toHaveBeenCalledTimes(8);
  expect(deliver).toHaveBeenCalledTimes(4);
});

it.each(["caller", "sibling"] as const)(
  "cancels actual evidence deliveries on %s shutdown and waits for their cleanup without refilling lanes",
  async (shutdown) => {
    vi.useFakeTimers();
    vi.stubEnv("REMOTE_EVIDENCE_STAGE_LANES", "1");
    vi.stubEnv("REMOTE_EVIDENCE_STAGE_BACKLOG_LANES", undefined);
    vi.stubEnv("REMOTE_EVIDENCE_DELIVERY_LANES", "2");
    const channel = notifications();
    const owner = new AbortController();
    const siblingFailed = gate(), reaped = gate();
    const failure = new Error("staging listener failed");
    if (shutdown === "sibling") channel.listen.mockImplementationOnce(async () => {
      await siblingFailed.pending;
      throw failure;
    });
    const db = {} as DB;
    const signals: AbortSignal[] = [];
    const releaseReads: Array<() => void> = [];
    let active = 0;
    const deliver = vi.spyOn(evidenceDelivery, "deliverNextProgressiveWorkerEvidence")
      .mockImplementation(async (_db, _fetcher, selection) => {
        const signal = selection?.signal;
        if (!signal) throw new Error("Evidence delivery cancellation was not supplied");
        signals.push(signal);
        active++;
        try {
          await new Promise<void>((resolve) => {
            const release = () => {
              signal.removeEventListener("abort", release);
              resolve();
            };
            releaseReads.push(release);
            signal.addEventListener("abort", release, { once: true });
            if (signal.aborted) release();
          });
          // A cancelled read still owns its slot until child/SQL cleanup ends.
          await reaped.pending;
          return true;
        } finally {
          active--;
        }
      });
    let finished = false;
    let serviceFailure: unknown;
    const running = runProgressiveEvidenceService(
      db, channel.connection, {} as EngineClient, owner.signal,
      { stage: async () => false, nextWakeAt: async () => null, reportError: vi.fn() },
    ).then(
      () => { finished = true; },
      error => { finished = true; serviceFailure = error; },
    );
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(deliver).toHaveBeenCalledTimes(2);
      expect(deliver.mock.calls.map(([connection, fetcher, selection]) => [connection, fetcher, selection?.preferActive]))
        .toEqual([[db, fetch, true], [db, fetch, false]]);
      expect(signals.every(signal => !signal.aborted)).toBe(true);
      if (shutdown === "caller") owner.abort();
      else siblingFailed.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(signals.every(signal => signal.aborted)).toBe(true);
      expect(owner.signal.aborted).toBe(shutdown === "caller");
      expect(active).toBe(2);
      expect(finished).toBe(false);
      channel.notify("progressive_worker_evidence_changed");
      await vi.advanceTimersByTimeAsync(10_000);
      expect(deliver).toHaveBeenCalledTimes(2);
      expect(finished).toBe(false);
      reaped.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(finished).toBe(true);
      await running;
      expect(serviceFailure).toBe(shutdown === "sibling" ? failure : undefined);
    } finally {
      owner.abort();
      siblingFailed.release();
      releaseReads.forEach(release => release());
      reaped.release();
      await running;
    }
    expect(active).toBe(0);
    expect(channel.unlisten).toHaveBeenCalledTimes(shutdown === "caller" ? 3 : 2);
    expect(vi.getTimerCount()).toBe(0);
  },
);

it("shares only pending wake lookups per scope and retains notifications received during lookup", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const staging = gate();
  const delivery = gate();
  const stage = vi.fn().mockResolvedValue(false);
  const deliver = vi.fn().mockResolvedValue(false);
  const nextWakeAt = vi.fn(async (scope: "staging" | "delivery") => {
    await (scope === "staging" ? staging.pending : delivery.pending);
    return null;
  });
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(nextWakeAt.mock.calls).toEqual([["staging"], ["delivery"]]);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(nextWakeAt).toHaveBeenCalledTimes(2);
    staging.release();
    await vi.advanceTimersByTimeAsync(0);
    expect(stage).toHaveBeenCalledTimes(8);
    expect(deliver).toHaveBeenCalledTimes(4);
    expect(nextWakeAt.mock.calls).toEqual([
      ["staging"],
      ["delivery"],
      ["staging"],
    ]);
    delivery.release();
    await vi.advanceTimersByTimeAsync(0);
    expect(deliver).toHaveBeenCalledTimes(8);
    expect(nextWakeAt).toHaveBeenCalledTimes(4);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(nextWakeAt).toHaveBeenCalledTimes(6);
  } finally {
    owner.abort();
    staging.release();
    delivery.release();
    await running;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(8);
  expect(vi.getTimerCount()).toBe(0);
});

it("clears rejected shared wake lookups and retries without retaining their failure", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  const firstLookup = gate();
  const reportError = vi.fn();
  let stagingLookups = 0;
  const nextWakeAt = vi.fn(async (scope: "staging" | "delivery") => {
    if (scope === "staging" && stagingLookups++ === 0) {
      await firstLookup.pending;
      throw new Error("wake lookup failed");
    }
    return null;
  });
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    {
      stage: async () => false,
      deliver: async () => false,
      nextWakeAt,
      reportError,
    },
  );
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(stagingLookups).toBe(1);
    firstLookup.release();
    await vi.advanceTimersByTimeAsync(0);
    expect(reportError).toHaveBeenCalledTimes(4);
    await vi.advanceTimersByTimeAsync(99);
    expect(stagingLookups).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(stagingLookups).toBeGreaterThan(1);
    expect(reportError).toHaveBeenCalledTimes(4);
    channel.notify("progressive_worker_evidence_changed");
    await vi.advanceTimersByTimeAsync(0);
    expect(reportError).toHaveBeenCalledTimes(4);
  } finally {
    owner.abort();
    firstLookup.release();
    await running;
  }
  expect(vi.getTimerCount()).toBe(0);
});

it("polls at bounded intervals while awaiting a live claim and clears its expired deadline", async () => {
  vi.useFakeTimers();
  const channel = notifications();
  const owner = new AbortController();
  // Keep the deadline separate from the five-second fallback poll boundary.
  const deadline = Date.now() + 60_037;
  const stage = vi.fn().mockResolvedValue(false);
  const deliver = vi.fn().mockResolvedValue(false);
  const nextWakeAt = vi.fn(async () =>
    Date.now() < deadline ? new Date(deadline) : null,
  );
  const running = runProgressiveEvidenceService(
    {} as DB,
    channel.connection,
    {} as EngineClient,
    owner.signal,
    { stage, deliver, nextWakeAt },
  );
  try {
    await vi.advanceTimersByTimeAsync(59_999);
    expect(stage).toHaveBeenCalledTimes(48);
    expect(deliver).toHaveBeenCalledTimes(48);
    await vi.advanceTimersByTimeAsync(38);
    expect(stage).toHaveBeenCalledTimes(56);
    expect(deliver).toHaveBeenCalledTimes(56);
    await vi.advanceTimersByTimeAsync(4999);
    expect(stage).toHaveBeenCalledTimes(60);
    expect(deliver).toHaveBeenCalledTimes(60);
    const settledLookups = nextWakeAt.mock.calls.length;
    await vi.advanceTimersByTimeAsync(1);
    expect(stage).toHaveBeenCalledTimes(60);
    expect(deliver).toHaveBeenCalledTimes(60);
    expect(nextWakeAt).toHaveBeenCalledTimes(settledLookups);
  } finally {
    owner.abort();
    await running;
  }
  expect(vi.getTimerCount()).toBe(0);
});
