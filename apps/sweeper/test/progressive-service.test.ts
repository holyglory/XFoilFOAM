import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { DB, Sql } from "@aerodb/db";
import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";

const mocks = vi.hoisted(() => ({
  reconcileScope: vi.fn(),
  initialize: vi.fn(),
  fastPass: vi.fn(),
  reuse: vi.fn(),
  unbound: vi.fn(),
  inactive: vi.fn(),
  terminal: vi.fn(),
  expiredDeliveries: vi.fn(),
  spent: vi.fn(),
  diagnosticReviews: vi.fn(),
  classifyRetained: vi.fn(),
  invalidate: vi.fn(),
  baseline: vi.fn(),
  fit: vi.fn(),
  stages: vi.fn(),
}));

vi.mock("@aerodb/db", () => ({
  reconcileProgressiveGenerationRequest: mocks.reconcileScope,
  initializeProgressiveCfdWork: mocks.initialize,
  advanceProgressiveCfdStages: mocks.stages,
  recoverUnboundProgressiveCfdLeases: mocks.unbound,
  recoverInactiveProgressiveRemoteGaps: mocks.inactive,
  retryTerminalProgressiveNoEvidenceGaps: mocks.terminal,
  settleSpentProgressiveMaterialGaps: mocks.spent,
  refreshPolarClassificationsForJob: mocks.classifyRetained,
  invalidateProgressiveFitPolicy: mocks.invalidate,
}));
vi.mock("@aerodb/db/progressive-execution-policy", () => ({
  effectiveProgressiveStageSql: () => "stage",
}));
vi.mock("@aerodb/db/progressive-cfd-reuse", () => ({
  reconcileAcceptedProgressiveCfdEvidence: mocks.reuse,
}));
vi.mock("@aerodb/db/progressive-fast-pass-planner", () => ({
  refreshFastPassTargets: mocks.fastPass,
}));
vi.mock("@aerodb/db/progressive-diagnostic-retry-reviews", () => ({
  processDiagnosticRetryReviews: mocks.diagnosticReviews,
}));
vi.mock("../src/progressive-baselines", () => ({
  runProgressiveBaselineBatch: mocks.baseline,
}));
vi.mock("../src/progressive-expired-evidence-retry", () => ({
  requeueExpiredProgressiveDeliveries: mocks.expiredDeliveries,
}));
vi.mock("../src/progressive-fitting", () => ({
  PROGRESSIVE_FIT_POLICY_ID: "test-policy",
  runProgressiveFitBatch: mocks.fit,
}));
vi.mock("../src/progressive-fit-concurrency", () => ({
  runProgressiveFitBatches: mocks.fit,
}));

import { classifyRetainedProgressiveEvidence, runProgressiveBaselineService } from "../src/progressive-service";
import { RETAINED_CLASSIFICATION_CHANNEL, runRetainedProgressiveClassificationService,
  type RetainedProgressiveClassificationCursor } from "../src/progressive-retained-classification";

function notifications() {
  const unlisten = vi.fn(async () => {});
  return {
    listen: vi.fn(async () => ({ unlisten })),
    unlisten,
  } as unknown as Pick<Sql, "listen"> & { unlisten: typeof unlisten };
}

beforeEach(() => {
  mocks.fastPass.mockResolvedValue(0);
  mocks.expiredDeliveries.mockResolvedValue(0);
  mocks.diagnosticReviews.mockResolvedValue({ inspected: 0, inserted: 0, deferred: 0, stale: 0 });
});

afterEach(() => {
  vi.useRealTimers();
  vi.resetAllMocks();
});

it("runs stage maintenance again without a solver notification and cleans its wake", async () => {
  vi.useFakeTimers();
  mocks.spent.mockResolvedValue({ settled: 0, busy: false });
  mocks.reconcileScope.mockResolvedValue(null);
  mocks.initialize.mockResolvedValue(0);
  mocks.reuse.mockResolvedValue(0);
  mocks.unbound.mockResolvedValue({ retried: 0, gaps: 0 });
  mocks.inactive.mockResolvedValue(0);
  mocks.terminal.mockResolvedValue(0);
  mocks.classifyRetained.mockResolvedValue([]);
  mocks.invalidate.mockResolvedValue(0);
  mocks.baseline.mockResolvedValue({
    claimed: 0,
    stored: 0,
    reused: 0,
    errors: [],
  });
  mocks.fit.mockResolvedValue({ claimed: 0, stored: 0, errors: [] });
  mocks.stages.mockResolvedValue({
    admitted: 0,
    closed: 0,
    waiting: 0,
    campaignsCompleted: 0,
  });
  const dialect = new PgDialect();
  let fastEpoch: string | null = null;
  const db = {
    execute: vi.fn(async (query: SQL) =>
      dialect.sqlToQuery(query).sql.includes("FROM sweeper_state")
        ? [{ enabled: true, remote: false, fast_epoch: fastEpoch }] : []),
  } as unknown as DB;
  const channel = notifications();
  const owner = new AbortController();
  const reports: Record<string, unknown>[] = [];
  const running = runProgressiveBaselineService(
    db,
    channel,
    {} as never,
    owner.signal,
    receipt => reports.push(receipt),
  );

  await vi.advanceTimersByTimeAsync(0);
  expect(mocks.initialize).toHaveBeenCalledOnce();
  expect(mocks.stages).toHaveBeenCalledOnce();

  await vi.advanceTimersByTimeAsync(120_000);
  expect(mocks.initialize).toHaveBeenCalledTimes(2);
  expect(mocks.stages).toHaveBeenCalledTimes(2);
  expect(mocks.diagnosticReviews).toHaveBeenCalledTimes(2);
  expect(mocks.fastPass).not.toHaveBeenCalled();
  fastEpoch = "11111111-1111-4111-8111-111111111111";
  mocks.fastPass.mockResolvedValueOnce(16).mockResolvedValueOnce(3);
  await vi.advanceTimersByTimeAsync(120_000);
  expect(mocks.fastPass.mock.calls).toEqual([[db, fastEpoch], [db, fastEpoch], [db, fastEpoch]]);
  expect(mocks.fastPass.mock.invocationCallOrder[2]).toBeLessThan(mocks.stages.mock.invocationCallOrder.at(-1)!);
  expect(mocks.initialize).toHaveBeenCalledTimes(3);
  expect(reports.filter(r => r.component === "progressive-fast-passes").map(r => r.targets)).toEqual([16, 3]);
  expect(mocks.classifyRetained).not.toHaveBeenCalled();
  expect(mocks.expiredDeliveries).not.toHaveBeenCalled();
  expect(reports.filter(receipt => "error" in receipt)).toEqual([]);

  owner.abort();
  await running;
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

it("keeps retained evidence classification on the maintenance cadence", async () => {
  vi.useFakeTimers();
  mocks.spent.mockResolvedValue({ settled: 0, busy: false });
  mocks.reconcileScope.mockResolvedValue(null);
  mocks.initialize.mockResolvedValue(0);
  mocks.reuse.mockResolvedValue(0);
  mocks.unbound.mockResolvedValue({ retried: 0, gaps: 0 });
  mocks.inactive.mockResolvedValue(0);
  mocks.terminal.mockResolvedValue(0);
  mocks.classifyRetained
    .mockResolvedValueOnce([{}])
    .mockResolvedValueOnce([]);
  mocks.invalidate.mockResolvedValue(0);
  mocks.baseline.mockResolvedValue({
    claimed: 0,
    stored: 0,
    reused: 0,
    errors: [],
  });
  mocks.fit.mockResolvedValue({ claimed: 0, stored: 0, errors: [] });
  mocks.stages.mockResolvedValue({
    admitted: 0,
    closed: 0,
    waiting: 0,
    campaignsCompleted: 0,
  });
  const dialect = new PgDialect();
  const db = {
    execute: vi.fn(async (query: SQL) => {
      const text = dialect.sqlToQuery(query).sql;
      if (text.includes("FROM sweeper_state"))
        return [{ enabled: true, remote: true, fast_epoch: "11111111-1111-4111-8111-111111111111" }];
      if (text.includes("SELECT DISTINCT receipt.sim_job_id")) return [{ id: "11111111-1111-4111-8111-111111111111" }];
      if (text.includes("FROM sim_jobs job"))
        return [{ id: "job-1", airfoil_id: "airfoil-1", simulation_preset_revision_id: "preset-1" }];
      return [];
    }),
  } as unknown as DB;
  const reports: Record<string, unknown>[] = [];
  const owner = new AbortController();
  const running = runProgressiveBaselineService(
    db,
    notifications(),
    {} as never,
    owner.signal,
    (receipt) => reports.push(receipt),
  );

  await vi.advanceTimersByTimeAsync(0);
  expect(mocks.classifyRetained).toHaveBeenCalledWith(
    db,
    "airfoil-1",
    "preset-1",
    "job-1",
  );
  expect(mocks.classifyRetained).toHaveBeenCalledOnce();
  expect(mocks.fastPass).not.toHaveBeenCalled();
  expect(reports).toContainEqual({
    component: "progressive-terminal-evidence-classification",
    classified: 1,
  });
  expect(mocks.diagnosticReviews).toHaveBeenCalledWith(db);
  expect(mocks.expiredDeliveries).toHaveBeenCalledOnce();
  expect(mocks.expiredDeliveries).toHaveBeenCalledWith(db);
  expect(reports.filter(receipt => "error" in receipt)).toEqual([]);

  // Remote mode stays idle in the foreground lane but keeps the same
  // maintenance cadence for expired delivery pages.
  await vi.advanceTimersByTimeAsync(120_000);
  expect(mocks.expiredDeliveries).toHaveBeenCalledTimes(2);

  owner.abort();
  await running;
});

it("keeps remote expiry cadence after a notification wake without duplicating timers", async () => {
  vi.useFakeTimers();
  mocks.spent.mockResolvedValue({ settled: 0, busy: false });
  mocks.reconcileScope.mockResolvedValue(null);
  mocks.initialize.mockResolvedValue(0);
  mocks.reuse.mockResolvedValue(0);
  mocks.unbound.mockResolvedValue({ retried: 0, gaps: 0 });
  mocks.inactive.mockResolvedValue(0);
  mocks.terminal.mockResolvedValue(0);
  mocks.diagnosticReviews.mockResolvedValue({ inspected: 0, inserted: 0, deferred: 0, stale: 0 });
  mocks.stages.mockResolvedValue({ admitted: 0, closed: 0, waiting: 0, campaignsCompleted: 0 });
  const dialect = new PgDialect();
  const db = {
    execute: vi.fn(async (query: SQL) =>
      dialect.sqlToQuery(query).sql.includes("FROM sweeper_state")
        ? [{ enabled: false, remote: true }]
        : []),
  } as unknown as DB;
  let notify!: () => void;
  const unlisten = [vi.fn(async () => {}), vi.fn(async () => {})];
  let subscription = 0;
  const channel = {
    listen: vi.fn(async (_name: string, callback: () => void) => {
      notify = callback;
      return { unlisten: unlisten[subscription++] };
    }),
  } as unknown as Pick<Sql, "listen">;
  const owner = new AbortController();
  const running = runProgressiveBaselineService(db, channel, {} as never, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(mocks.expiredDeliveries).toHaveBeenCalledOnce();
    notify();
    await vi.advanceTimersByTimeAsync(0);
    expect(mocks.expiredDeliveries).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(119_999);
    expect(mocks.expiredDeliveries).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(1);
    expect(mocks.expiredDeliveries).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await running;
  }
  expect(channel.listen).toHaveBeenCalledTimes(2);
  expect(unlisten[0]).toHaveBeenCalledOnce();
  expect(unlisten[1]).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(0);
});

it.each([false, true])("continues committed spent pages through contention and a slow recovery (remote=%s)", async (remote) => {
  vi.useFakeTimers();
  mocks.spent.mockResolvedValueOnce({ settled: 64, busy: false })
    .mockResolvedValueOnce({ settled: 0, busy: true })
    .mockResolvedValueOnce({ settled: 0, busy: true })
    .mockResolvedValueOnce({ settled: 64, busy: false })
    .mockResolvedValueOnce({ settled: 2, busy: false })
    .mockResolvedValue({ settled: 0, busy: false });
  mocks.reconcileScope.mockResolvedValue(null);
  mocks.initialize.mockResolvedValue(0);
  mocks.reuse.mockResolvedValue(0);
  mocks.unbound.mockResolvedValue({retried:0,gaps:0});
  mocks.inactive.mockResolvedValue(0);
  let finishRead!: () => void;
  const slowArchiveRead = new Promise<void>(resolve => { finishRead = resolve; });
  mocks.terminal.mockResolvedValue(0);
  mocks.invalidate.mockResolvedValue(0);
  mocks.baseline.mockResolvedValue({claimed:0,stored:0,reused:0,errors:[]});
  mocks.fit.mockResolvedValue({claimed:0,stored:0,errors:[]});
  mocks.stages.mockResolvedValue({admitted:0,closed:0,waiting:0,campaignsCompleted:0});
  if (remote) {
    mocks.reuse.mockImplementationOnce(async () => { await slowArchiveRead; return 0; });
  } else {
    mocks.fit.mockImplementationOnce(async () => {
      await slowArchiveRead;
      return {claimed:0,stored:0,errors:[]};
    });
  }
  const dialect = new PgDialect();
  const db = {execute: vi.fn(async (q: SQL) =>
    dialect.sqlToQuery(q).sql.includes("FROM sweeper_state") ? [{enabled:true,remote}] : [])} as unknown as DB;
  const channel = notifications(), owner = new AbortController();
  const reports: Record<string, unknown>[] = [];
  const run = runProgressiveBaselineService(db, channel, {} as never, owner.signal, row => reports.push(row));
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(remote ? mocks.reuse : mocks.fit).toHaveBeenCalledOnce();
    for (const [elapsed, calls] of [[999,1],[1,2],[1_999,2],[1,3],[3_999,3],[2_001,6]] as const) {
      await vi.advanceTimersByTimeAsync(elapsed);
      expect(mocks.spent).toHaveBeenCalledTimes(calls);
    }
    expect(reports.filter(r=>r.component==="progressive-spent-material-gaps").map(r=>r.settled)).toEqual([64,64,2]);
    expect(mocks.reconcileScope).toHaveBeenCalledOnce();
    finishRead();
    await vi.advanceTimersByTimeAsync(120_000);
    expect(mocks.spent).toHaveBeenCalledTimes(7);
    expect(mocks.diagnosticReviews).toHaveBeenCalledTimes(7);
    expect(reports.filter(receipt => "error" in receipt)).toEqual([]);
    expect(mocks.terminal).toHaveBeenCalledTimes(remote ? 1 : 2);
    if (remote) {
      expect(mocks.baseline).not.toHaveBeenCalled();
      expect(mocks.fit).not.toHaveBeenCalled();
    } else {
      expect(mocks.baseline).toHaveBeenCalledTimes(2);
      expect(mocks.stages).toHaveBeenCalledTimes(2);
    }
  } finally {
    finishRead();
    owner.abort();
    await run;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

// Keep foreground work idle while exercising the real maintenance lifecycle.
function maintenanceFixture(remote = false) {
  mocks.reconcileScope.mockResolvedValue(null);
  mocks.initialize.mockResolvedValue(0);
  mocks.reuse.mockResolvedValue(0);
  mocks.unbound.mockResolvedValue({ retried: 0, gaps: 0 });
  mocks.inactive.mockResolvedValue(0);
  mocks.terminal.mockResolvedValue(0);
  const dialect = new PgDialect();
  const db = { execute: vi.fn(async (query: SQL) =>
    dialect.sqlToQuery(query).sql.includes("FROM sweeper_state") ? [{ enabled: false, remote }] : []) } as unknown as DB;
  const channel = notifications(), owner = new AbortController();
  const reports: Record<string, unknown>[] = [];
  const run = runProgressiveBaselineService(db, channel, {} as never, owner.signal, row => reports.push(row));
  return { db, channel, owner, reports, run };
}

it.each([false, true])("keeps committed pages and campaign cursors while diagnostic reviews back off (remote=%s)", async remote => {
  vi.useFakeTimers();
  const first = "11111111-1111-4111-8111-111111111111";
  const second = "22222222-2222-4222-8222-222222222222";
  mocks.spent.mockResolvedValueOnce({ settled: 64, busy: false })
    .mockResolvedValueOnce({ settled: 0, busy: true })
    .mockResolvedValueOnce({ settled: 0, busy: true })
    .mockResolvedValueOnce({ settled: 0, busy: false, continueAfter: first })
    .mockResolvedValueOnce({ settled: 64, busy: false, continueAfter: first })
    .mockResolvedValueOnce({ settled: 2, busy: false, continueAfter: first })
    .mockResolvedValueOnce({ settled: 0, busy: false, continueAfter: second })
    .mockResolvedValue({ settled: 0, busy: false });
  mocks.diagnosticReviews.mockRejectedValueOnce(new Error("diagnostic review unavailable"));
  const { db, channel, owner, reports, run } = maintenanceFixture(remote);
  try {
    await vi.advanceTimersByTimeAsync(0);
    for (const [elapsed, pages, reviews] of [
      [999, 1, 1], [1, 2, 1], [1_999, 2, 1], [1, 3, 1], [3_999, 3, 1], [1, 4, 1],
      [999, 4, 1], [1, 5, 1], [999, 5, 1], [1, 6, 1],
      [999, 6, 1], [1, 7, 1], [999, 7, 1], [1, 8, 1],
      [18_999, 8, 1], [1, 9, 2], [119_999, 9, 2], [1, 10, 3],
    ] as const) {
      await vi.advanceTimersByTimeAsync(elapsed);
      expect(mocks.spent).toHaveBeenCalledTimes(pages);
      expect(mocks.diagnosticReviews).toHaveBeenCalledTimes(reviews);
    }
    expect(mocks.spent.mock.calls.map(([connection, after]) => {
      expect(connection).toBe(db);
      return after;
    })).toEqual([undefined, undefined, undefined, undefined, first, first, first, second, undefined, undefined]);
    expect(reports.filter(row => row.component === "progressive-spent-material-gaps").map(row => row.settled))
      .toEqual([64, 64, 2]);
    expect(reports.filter(row => "error" in row)).toEqual([{
      component: "progressive-diagnostic-retry-reviews", error: "Error: diagnostic review unavailable",
    }]);
    expect(mocks.reconcileScope).toHaveBeenCalledOnce();
  } finally {
    owner.abort();
    await run;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

it("keeps contention delays capped at thirty seconds while diagnostic retries wait", async () => {
  vi.useFakeTimers();
  mocks.spent.mockResolvedValue({ settled: 0, busy: true });
  mocks.diagnosticReviews.mockResolvedValueOnce({ inspected: 0, inserted: 0, deferred: 0, stale: 0 })
    .mockRejectedValueOnce(new Error("diagnostic review unavailable"));
  const { channel, owner, reports, run } = maintenanceFixture();
  try {
    await vi.advanceTimersByTimeAsync(0);
    for (const [elapsed, pages, reviews] of [
      [1_999, 1, 1], [1, 2, 2], [3_999, 2, 2], [1, 3, 2],
      [7_999, 3, 2], [1, 4, 2], [15_999, 4, 2], [1, 5, 2],
      [29_999, 5, 2], [1, 6, 3], [29_999, 6, 3], [1, 7, 4],
    ] as const) {
      await vi.advanceTimersByTimeAsync(elapsed);
      expect(mocks.spent).toHaveBeenCalledTimes(pages);
      expect(mocks.diagnosticReviews).toHaveBeenCalledTimes(reviews);
    }
    expect(reports.filter(row => "error" in row)).toEqual([{
      component: "progressive-diagnostic-retry-reviews", error: "Error: diagnostic review unavailable",
    }]);
  } finally {
    owner.abort();
    await run;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

it.each(["spent", "diagnostic"] as const)("waits for the other maintenance operation after a %s failure, including on shutdown", async failed => {
  vi.useFakeTimers();
  let finish!: () => void;
  const slow = new Promise<void>(resolve => { finish = resolve; });
  const review = { inspected: 1, inserted: 0, deferred: 1, stale: 0 };
  const page = { settled: 64, busy: false };
  mocks.spent.mockResolvedValue(page);
  mocks.diagnosticReviews.mockResolvedValue(review);
  if (failed === "spent") {
    mocks.spent.mockRejectedValueOnce(new Error("spent page unavailable"));
    mocks.diagnosticReviews.mockImplementationOnce(async () => { await slow; return review; });
  } else {
    mocks.diagnosticReviews.mockRejectedValueOnce(new Error("diagnostic review unavailable"));
    mocks.spent.mockImplementationOnce(async () => { await slow; return page; });
  }
  const { channel, owner, reports, run } = maintenanceFixture();
  let finished = false;
  const completion = run.then(() => { finished = true; });
  try {
    await vi.advanceTimersByTimeAsync(30_000);
    expect(mocks.spent).toHaveBeenCalledOnce();
    expect(mocks.diagnosticReviews).toHaveBeenCalledOnce();
    expect(mocks.reconcileScope).not.toHaveBeenCalled();
    owner.abort();
    await vi.advanceTimersByTimeAsync(0);
    expect(finished).toBe(false);
    finish();
    await completion;
    expect(reports).toContainEqual(failed === "spent"
      ? { component: "progressive-diagnostic-retry-reviews", ...review }
      : { component: "progressive-spent-material-gaps", settled: 64 });
    expect(reports.filter(row => "error" in row)).toEqual([failed === "spent"
      ? { component: "progressive-spent-material-gaps", error: "Error: spent page unavailable" }
      : { component: "progressive-diagnostic-retry-reviews", error: "Error: diagnostic review unavailable" }]);
  } finally {
    finish();
    owner.abort();
    await completion;
  }
  expect(mocks.spent).toHaveBeenCalledOnce();
  expect(mocks.diagnosticReviews).toHaveBeenCalledOnce();
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

it("keeps the spent-page error delay when diagnostic reviews have inspected work", async () => {
  vi.useFakeTimers();
  mocks.spent.mockRejectedValueOnce(new Error("spent page unavailable"))
    .mockResolvedValue({ settled: 0, busy: false });
  mocks.diagnosticReviews.mockResolvedValue({ inspected: 1, inserted: 0, deferred: 1, stale: 0 });
  const { channel, owner, reports, run } = maintenanceFixture();
  try {
    await vi.advanceTimersByTimeAsync(0);
    await vi.advanceTimersByTimeAsync(29_999);
    expect(mocks.spent).toHaveBeenCalledOnce();
    expect(mocks.diagnosticReviews).toHaveBeenCalledOnce();
    await vi.advanceTimersByTimeAsync(1);
    expect(mocks.spent).toHaveBeenCalledTimes(2);
    expect(mocks.diagnosticReviews).toHaveBeenCalledTimes(2);
    expect(reports.filter(row => "error" in row)).toEqual([{
      component: "progressive-spent-material-gaps", error: "Error: spent page unavailable",
    }]);
  } finally {
    owner.abort();
    await run;
  }
  expect(channel.unlisten).toHaveBeenCalledTimes(2);
  expect(vi.getTimerCount()).toBe(0);
});

const classificationJobs = [
  "11111111-1111-4111-8111-111111111111",
  "22222222-2222-4222-8222-222222222222",
];

function classificationDatabase() {
  const dialect = new PgDialect();
  const execute = vi.fn(async (query: SQL) => {
    const text = dialect.sqlToQuery(query).sql;
    if (text.includes("SELECT DISTINCT receipt.sim_job_id"))
      return classificationJobs.map(id => ({ id }));
    return classificationJobs.map(id => ({ id, airfoil_id: "airfoil", simulation_preset_revision_id: "revision" }));
  });
  return { db: { execute } as unknown as DB, execute, dialect };
}

it.each([undefined, "57014", "55P03"])("rotates a broken background candidate while classifying its healthy sibling with a safe job diagnostic (%s)", async code => {
  const { db, execute, dialect } = classificationDatabase();
  const failure = Object.assign(new Error("private-source-url-and-secret-must-not-be-logged"), { code });
  mocks.classifyRetained.mockRejectedValueOnce(failure).mockResolvedValueOnce([{}]);
  const diagnostic = vi.spyOn(console, "error").mockImplementation(() => {});
  const cursor: RetainedProgressiveClassificationCursor = {};
  try {
    expect(await classifyRetainedProgressiveEvidence(db, { cursor, limit: 2 })).toBe(1);
    expect(mocks.classifyRetained.mock.calls.map(call => call[3])).toEqual(classificationJobs);
    expect(cursor.afterJobId).toBe(classificationJobs[1]);
    expect(diagnostic).toHaveBeenCalledWith(JSON.stringify({ component: "progressive-terminal-evidence-classification",
      jobId: classificationJobs[0], reason: "job-classification-failed" }));
    expect(JSON.stringify(diagnostic.mock.calls)).not.toContain(failure.message);
    const page = dialect.sqlToQuery(execute.mock.calls[0][0]);
    expect(page.sql).toContain("progressive_remote_evidence_receipts");
    expect(page.sql).toContain("result_classifications");
    expect(page.sql).not.toContain("progressive_remote_dispatches");
    expect(page.params.at(-1)).toBe(2);
  } finally { diagnostic.mockRestore(); }
});

it("preserves explicit jobIds errors and cursor position", async () => {
  const { db } = classificationDatabase();
  const cursor = { afterJobId: "00000000-0000-4000-8000-000000000001" };
  const before = { ...cursor }, failure = new Error("operator-scoped source failure");
  mocks.classifyRetained.mockRejectedValue(failure);
  await expect(classifyRetainedProgressiveEvidence(db, { jobIds: classificationJobs, cursor })).rejects.toBe(failure);
  expect(cursor).toEqual(before);
  expect(mocks.classifyRetained).toHaveBeenCalledOnce();
});

it.each(["page", "candidates", "refresh"])("does not advance the fallback cursor on a global database failure in %s", async phase => {
  const { db, execute } = classificationDatabase();
  const failure = Object.assign(new Error("database connection lost"), { code: "CONNECTION_CLOSED" });
  const cursor = { afterJobId: "00000000-0000-4000-8000-000000000001" }, before = { ...cursor };
  if (phase === "page") execute.mockRejectedValueOnce(failure);
  else if (phase === "candidates") execute.mockResolvedValueOnce(classificationJobs.map(id => ({ id }))).mockRejectedValueOnce(failure);
  else mocks.classifyRetained.mockRejectedValue(failure);
  await expect(classifyRetainedProgressiveEvidence(db, { cursor })).rejects.toBe(failure);
  expect(cursor).toEqual(before);
});

it("classifies a terminal job wake immediately in its own lane without waiting for maintenance or blocking later wakes", async () => {
  vi.useFakeTimers();
  let notify!: (jobId: string) => void, finish!: () => void;
  const unlisten = vi.fn(async () => {});
  const channel = { listen: vi.fn(async (name: string, callback: (payload: string) => void) => {
    expect(name).toBe(RETAINED_CLASSIFICATION_CHANNEL);
    notify = callback;
    return { unlisten };
  }) } as unknown as Pick<Sql, "listen">;
  const dialect = new PgDialect();
  const execute = vi.fn(async (query: SQL) => {
    const { sql, params } = dialect.sqlToQuery(query);
    const id = classificationJobs.find(id => params.includes(id));
    if (sql.includes("SELECT DISTINCT receipt.sim_job_id")) return id ? [{ id }] : [];
    return id ? [{ id, airfoil_id: "airfoil", simulation_preset_revision_id: "revision" }] : [];
  });
  mocks.classifyRetained.mockImplementationOnce(async () => { await new Promise<void>(resolve => { finish = resolve; }); return [{}]; })
    .mockResolvedValue([{}]);
  const owner = new AbortController();
  const running = runRetainedProgressiveClassificationService({ execute } as unknown as DB, channel, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(mocks.classifyRetained).not.toHaveBeenCalled();
    notify(classificationJobs[0]);
    await vi.advanceTimersByTimeAsync(0);
    expect(mocks.classifyRetained).toHaveBeenCalledTimes(1);
    notify(classificationJobs[0]);
    notify(classificationJobs[1]);
    finish();
    await vi.advanceTimersByTimeAsync(0);
    expect(mocks.classifyRetained.mock.calls.map(call => call[3])).toEqual([classificationJobs[0], ...classificationJobs]);
    // No 120-second maintenance advance was needed for either job.
    expect(execute.mock.calls.map(([query]) => dialect.sqlToQuery(query).sql).every(text => !text.includes("FOR UPDATE"))).toBe(true);
  } finally {
    finish?.();
    owner.abort();
    await running;
  }
  expect(unlisten).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(0);
});
