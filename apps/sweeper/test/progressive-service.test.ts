import { afterEach, expect, it, vi } from "vitest";
import type { DB, Sql } from "@aerodb/db";
import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";

const mocks = vi.hoisted(() => ({
  reconcileScope: vi.fn(),
  initialize: vi.fn(),
  reuse: vi.fn(),
  unbound: vi.fn(),
  inactive: vi.fn(),
  terminal: vi.fn(),
  spent: vi.fn(),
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
vi.mock("../src/progressive-baselines", () => ({
  runProgressiveBaselineBatch: mocks.baseline,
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
  const db = {
    execute: vi.fn().mockResolvedValue([{ enabled: true, remote: false }]),
  } as unknown as DB;
  const channel = notifications();
  const owner = new AbortController();
  const running = runProgressiveBaselineService(
    db,
    channel,
    {} as never,
    owner.signal,
  );

  await vi.advanceTimersByTimeAsync(0);
  expect(mocks.initialize).toHaveBeenCalledOnce();
  expect(mocks.stages).toHaveBeenCalledOnce();

  await vi.advanceTimersByTimeAsync(120_000);
  expect(mocks.initialize).toHaveBeenCalledTimes(2);
  expect(mocks.stages).toHaveBeenCalledTimes(2);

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
      if (text.includes("FROM sweeper_state")) return [{ enabled: true, remote: true }];
      if (text.includes("SELECT DISTINCT receipt.sim_job_id")) return [{ id: "11111111-1111-4111-8111-111111111111" }];
      return [{ id: "job-1", airfoil_id: "airfoil-1", simulation_preset_revision_id: "preset-1" }];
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
  expect(reports).toContainEqual({
    component: "progressive-terminal-evidence-classification",
    classified: 1,
  });

  owner.abort();
  await running;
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
