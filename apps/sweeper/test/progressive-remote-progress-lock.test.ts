import { EventEmitter } from "node:events";
import { PgDialect } from "drizzle-orm/pg-core";
import { sql, type SQL } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import type { DB } from "@aerodb/db";

const hooks = vi.hoisted(() => ({
  verify: vi.fn(),
  settle: vi.fn(),
  settleCfd: vi.fn(),
  phase: vi.fn(),
}));

vi.mock("../src/progressive-phase-diagnostics", async (original) => {
  const actual = await original<typeof import("../src/progressive-phase-diagnostics")>();
  return {
    ...actual,
    observeSweeperPhase: <T>(phase: Parameters<typeof actual.observeSweeperPhase>[0], work: () => Promise<T>) => {
      hooks.phase(phase);
      return actual.observeSweeperPhase(phase, work);
    },
  };
});

vi.mock("@aerodb/db", async (original) => ({
  ...(await original<typeof import("@aerodb/db")>()),
  verifyProgressiveRemoteExecution: hooks.verify,
  settleProgressiveCfdExecution: hooks.settleCfd,
}));

vi.mock("../src/progressive-remote-settlement", async (original) => ({
  ...(await original<typeof import("../src/progressive-remote-settlement")>()),
  settleProgressiveRemoteJob: hooks.settle,
}));

import {
  applyProgressiveRemoteProgress,
  reconcileProgressiveRemoteProgress,
} from "../src/progressive-remote-progress";
import { staleRemoteExecutionSql } from "../src/progressive-remote-reconciliation";
import { selectPendingProgressiveRemoteReport } from "../src/progressive-remote-settlement";
import { serveLiveReportAssist } from "../src/live-report-assist-worker";

afterEach(() => vi.resetAllMocks());
afterEach(() => vi.useRealTimers());

it("wakes the exact settled job after commit without running classification under ownership locks", async () => {
  const native = await vi.importActual<typeof import("../src/progressive-remote-settlement")>("../src/progressive-remote-settlement");
  const executionId = "11111111-1111-4111-8111-111111111111";
  const scope = { epochId: "22222222-2222-4222-8222-222222222222" };
  const envelope = { request: {}, scope };
  hooks.verify.mockReturnValue(envelope);
  const counts = { complete: 0, retry: 0, gaps: 1, cancelled: 0, waiting: 0 };
  hooks.settleCfd.mockResolvedValue(counts);
  const dialect = new PgDialect();
  let locked = false;
  const execute = vi.fn(async (query: SQL) => {
    expect(locked).toBe(false);
    // Publication has no outstanding candidate; the already-ingested branch
    // must still issue a wake for retained precise evidence.
    return [];
  });
  const inTransaction = vi.fn(async (query: SQL) => {
    const text = dialect.sqlToQuery(query).sql;
    expect(locked).toBe(true);
    expect(text).not.toContain("pg_notify");
    if (text.includes("FROM progressive_remote_dispatches"))
      return [{ envelope, solver_id: "solver", promise_id: "promise", content_signature: "signature" }];
    if (text.includes("SELECT campaign.id FROM sim_campaigns")) return [{ id: "campaign" }];
    if (text.includes("SELECT engine_job_id, request_payload")) return [{ engine_job_id: executionId,
      request_payload: { engineRequest: {}, progressive: scope }, status: "done", ingestedAt: new Date(), ingestion_owned: false }];
    if (text.includes("SELECT sim_job_id FROM progressive_cfd_execution_stops")) return [{ sim_job_id: executionId }];
    return [];
  });
  const db = { execute, transaction: async (run: (tx: DB) => Promise<unknown>) => {
    locked = true;
    try { return await run({ execute: inTransaction } as unknown as DB); }
    finally { locked = false; }
  } } as unknown as DB;
  expect(await native.settleProgressiveRemoteJob(db, executionId)).toEqual({ kind: "settled", counts });
  const wakes = execute.mock.calls.map(([query]) => dialect.sqlToQuery(query)).filter(query => query.sql.includes("pg_notify"));
  expect(wakes).toHaveLength(1);
  expect(wakes[0].params).toEqual(["progressive_retained_classification", executionId]);
  expect(inTransaction.mock.calls.map(([query]) => dialect.sqlToQuery(query).sql).some(text => text.includes("result_classifications"))).toBe(false);
});

it("checks HZ worker reports when detecting a lost remote execution", () => {
  const query = new PgDialect().sqlToQuery(
    staleRemoteExecutionSql(sql`job.id`),
  ).sql;
  expect(query).toContain("progressive_worker_reports");
  expect(query).toContain("created_at");
  expect(query).toContain("active_pids");
  expect(query).not.toContain("progressive_remote_reports");
  expect(query).not.toContain("received_at");
  expect(query).not.toContain("resolve_progressive_report");
  expect(query).not.toContain("result_payload");
});

it.each([false, true])("rotates failed closed-settlement polls without weakening their proof or blocking healthy siblings (historical=%s)", async (historical) => {
  const ids = [
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
  ];
  const scope = { epochId: "44444444-4444-4444-8444-444444444444" };
  hooks.verify.mockReturnValue({ request: {}, scope });
  hooks.settle.mockImplementation(async (_db, id) => {
    if (id !== ids[2])
      throw new Error(
        "Diagnostic receipt differs from the latest stopped material-failure ownership",
      );
    return {
      kind: "settled",
      counts: { complete: 0, retry: 0, gaps: 0, cancelled: 0, waiting: 0 },
    };
  });
  const selection = vi
    .fn()
    .mockResolvedValueOnce([{ jit: "on" }])
    .mockResolvedValueOnce([])
    .mockResolvedValueOnce(
      ids.map((sim_job_id) => ({ sim_job_id, campaign_id: "campaign", historical_only: historical })),
    )
    .mockResolvedValue([]);
  const dialect = new PgDialect();
  const apply = vi.fn(async (query) => {
    const rendered = dialect.sqlToQuery(query);
    if (rendered.sql.includes("FROM progressive_remote_dispatches"))
      return [
        {
          envelope: {},
          content_signature: "immutable",
          solver_id: "solver",
          promise_id: "promise",
        },
      ];
    if (rendered.sql.includes("FROM calculation_epochs"))
      return [{ id: scope.epochId }];
    if (rendered.sql.includes("FROM sim_campaigns"))
      return [{ id: "campaign" }];
    if (rendered.sql.includes("FROM sim_jobs"))
      return [
        {
          engine_job_id: rendered.params[0],
          status: "done",
          engine_state: "completed",
          completed_cases: 2,
          request_payload: { engineRequest: {}, progressive: scope },
        },
      ];
    return [];
  });
  const execute = vi
    .fn()
    .mockResolvedValueOnce([{ pending_reports: 0 }])
    .mockResolvedValueOnce([])
    .mockResolvedValue([]);
  const transaction = vi
    .fn((run: (connection: DB) => Promise<unknown>) =>
      run({ execute: apply } as unknown as DB),
    )
    .mockImplementationOnce((run) =>
      run({ execute: selection } as unknown as DB),
    );
  const result = await reconcileProgressiveRemoteProgress({
    execute,
    transaction,
  } as unknown as DB);
  expect(result.settled).toBe(1);
  expect(result.errors).toEqual(
    ids.slice(0, 2).map((executionId) => ({
      executionId,
      reason:
        "Diagnostic receipt differs from the latest stopped material-failure ownership",
    })),
  );
  const polls = execute.mock.calls
    .map(([query]) => dialect.sqlToQuery(query))
    .filter((query) => query.sql.includes('UPDATE sim_jobs SET "polledAt"'));
  expect(polls.map((query) => query.params[0])).toEqual(ids);
  expect(
    polls.every(
      (query) =>
        !query.sql.includes("status =") && !query.sql.includes("ingestedAt"),
    ),
  ).toBe(true);
  expect(hooks.settle).toHaveBeenCalledTimes(3);
  expect(hooks.phase.mock.calls).toEqual(ids.flatMap(() => [
    ["report_apply_batch"],
    [historical ? "report_historical_settlement" : "report_terminal_settlement"],
  ]));
});

it("drains the last isolated owner before starting a new one during an outstanding selection", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const first = "11111111-1111-4111-8111-111111111111";
  const second = "22222222-2222-4222-8222-222222222222";
  const jobIds = ["33333333-3333-4333-8333-333333333333"];
  const replies: object[] = [];
  const port = Object.assign(new EventEmitter(), {
    connected: true,
    send(value: object, callback: (error: Error | null) => void) {
      replies.push(value);
      callback(null);
      return true;
    },
  });
  let endSelection!: () => void;
  const pending = new Promise<never[]>(resolve => { endSelection = () => resolve([]); });
  const execute = vi.fn().mockReturnValueOnce(pending).mockResolvedValue([]);
  const root = new AbortController();
  const serving = serveLiveReportAssist({ execute } as unknown as DB, root.signal,
    port as unknown as Parameters<typeof serveLiveReportAssist>[2]);
  try {
    port.emit("message", { kind: "start", owner: first, executionId: first, jobIds });
    await vi.advanceTimersByTimeAsync(15_000);
    expect(execute).toHaveBeenCalledOnce();
    port.emit("message", { kind: "release", owner: first });
    port.emit("message", { kind: "start", owner: second, executionId: second, jobIds });
    await vi.advanceTimersByTimeAsync(0);
    expect(replies).toEqual([{ kind: "ready" }, { kind: "started", owner: first }]);
    endSelection();
    await vi.advanceTimersByTimeAsync(0);
    expect(replies.slice(2)).toEqual([{ kind: "released", owner: first }, { kind: "started", owner: second }]);
    const calls = execute.mock.calls.length;
    await vi.advanceTimersByTimeAsync(14_999);
    expect(execute).toHaveBeenCalledTimes(calls);
    await vi.advanceTimersByTimeAsync(1);
    expect(execute.mock.calls.length).toBeGreaterThan(calls);
  } finally {
    root.abort();
    endSelection();
    await serving;
  }
  expect(vi.getTimerCount()).toBe(0);
});

it("cancels the shared automatic live lane before selection on hub shutdown", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const executionId = "11111111-1111-4111-8111-111111111111";
  const epochId = "22222222-2222-4222-8222-222222222222";
  const scope = { epochId };
  const envelope = { request: {}, scope };
  hooks.verify.mockReturnValue(envelope);
  let release!: () => void;
  hooks.settle.mockImplementation(() => new Promise(resolve => {
    release = () => resolve({ kind: "waiting", reason: "test shutdown" });
  }));
  const selection = vi
    .fn()
    .mockResolvedValueOnce([{ jit: "on" }])
    .mockResolvedValueOnce([])
    .mockResolvedValueOnce([{ sim_job_id: executionId, campaign_id: "campaign" }])
    .mockResolvedValue([]);
  const dialect = new PgDialect();
  const apply = vi.fn(async (query: SQL) => {
    const rendered = dialect.sqlToQuery(query);
    const text = rendered.sql;
    if (text.includes("FROM progressive_remote_dispatches"))
      return [{ envelope, solver_id: "solver", promise_id: "promise", content_signature: "signature" }];
    if (text.includes("FROM calculation_epochs")) return [{ id: epochId }];
    if (text.includes("FROM sim_campaigns")) return [{ id: "campaign" }];
    if (text.includes("FROM sim_jobs"))
      return [{ engine_job_id: String(rendered.params[0] ?? executionId), status: "ingesting", engine_state: "completed", completed_cases: 0,
        request_payload: { engineRequest: {}, progressive: scope } }];
    return [];
  });
  const execute = vi
    .fn()
    .mockResolvedValueOnce([{ pending_reports: 0 }])
    .mockResolvedValueOnce([])
    .mockResolvedValue([]);
  const transaction = vi
    .fn((run: (connection: DB) => Promise<unknown>) => run({ execute: apply } as unknown as DB))
    .mockImplementationOnce((run) => run({ execute: selection } as unknown as DB));
  const owner = new AbortController();
  const running = reconcileProgressiveRemoteProgress(
    { execute, transaction } as unknown as DB,
    { automatic: true, signal: owner.signal },
  );
  for (let attempt = 0; attempt < 20 && !release; attempt += 1)
    await new Promise<void>(resolve => setImmediate(resolve));
  expect(hooks.settle).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(1);
  owner.abort();
  expect(vi.getTimerCount()).toBe(0);
  release();
  await expect(running).resolves.toMatchObject({ waiting: 1, errors: [] });
  expect(hooks.phase.mock.calls).not.toContainEqual(["report_live_lane"]);
});

it("aborts an in-flight live report round without starting its next job", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const executionId = "11111111-1111-4111-8111-111111111111";
  const liveExecutionId = "22222222-2222-4222-8222-222222222222";
  const epochId = "33333333-3333-4333-8333-333333333333";
  const scope = { epochId };
  const envelope = { request: {}, scope };
  hooks.verify.mockReturnValue(envelope);
  let releaseSettlement!: () => void;
  hooks.settle.mockImplementation(() => new Promise(resolve => {
    releaseSettlement = () => resolve({ kind: "waiting", reason: "test applying abort" });
  }));
  const selection = vi
    .fn()
    .mockResolvedValueOnce([{ jit: "on" }])
    .mockResolvedValueOnce([])
    .mockResolvedValueOnce([{ sim_job_id: executionId, campaign_id: "campaign" }])
    .mockResolvedValue([]);
  let reportQuery = 0;
  let releaseReport!: () => void;
  let reportStarted!: () => void;
  const reportBegan = new Promise<void>(resolve => { reportStarted = resolve; });
  const dialect = new PgDialect();
  const apply = vi.fn(async (query: SQL) => {
    const rendered = dialect.sqlToQuery(query);
    const text = rendered.sql;
    if (text.includes("FROM progressive_remote_dispatches"))
      return [{ envelope, solver_id: "solver", promise_id: "promise", content_signature: "signature" }];
    if (text.includes("FROM calculation_epochs")) return [{ id: epochId }];
    if (text.includes("FROM sim_campaigns")) return [{ id: "campaign" }];
    if (text.includes("FROM sim_jobs"))
      return [{ engine_job_id: String(rendered.params[0] ?? executionId), status: "ingesting", engine_state: "completed", completed_cases: 0,
        request_payload: { engineRequest: {}, progressive: scope } }];
    if (text.includes("FROM progressive_remote_reports report")) {
      reportQuery += 1;
      if (reportQuery === 2) {
        reportStarted();
        await new Promise<void>(resolve => { releaseReport = resolve; });
      }
    }
    return [];
  });
  let reportSelectionQueries = 0;
  const execute = vi.fn(async (query: SQL) => {
    const text = dialect.sqlToQuery(query).sql;
    if (text.includes("pending_reports")) return [{ pending_reports: 0 }];
    if (text.includes("WITH report_state AS MATERIALIZED")) {
      reportSelectionQueries += 1;
      return reportSelectionQueries === 2
        ? [{ sim_job_id: liveExecutionId, campaign_id: "live" }]
        : [];
    }
    return [];
  });
  const transaction = vi
    .fn((run: (connection: DB) => Promise<unknown>) => run({ execute: apply } as unknown as DB))
    .mockImplementationOnce((run) => run({ execute: selection } as unknown as DB));
  const owner = new AbortController();
  const running = reconcileProgressiveRemoteProgress(
    { execute, transaction } as unknown as DB,
    { automatic: true, signal: owner.signal },
  );
  for (let attempt = 0; attempt < 20 && !releaseSettlement; attempt += 1)
    await new Promise<void>(resolve => setImmediate(resolve));
  expect(hooks.settle).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(15_000);
  await reportBegan;
  expect(reportQuery).toBe(2);
  owner.abort();
  releaseReport();
  releaseSettlement();
  await expect(running).resolves.toMatchObject({ waiting: 1, errors: [] });
  expect(hooks.phase.mock.calls).toContainEqual(["report_live_lane"]);
  expect(vi.getTimerCount()).toBe(0);
});

it("locks the campaign before the job when projecting an immutable remote report", async () => {
  const executionId = "11111111-1111-4111-8111-111111111111";
  const epochId = "22222222-2222-4222-8222-222222222222";
  const campaignId = "33333333-3333-4333-8333-333333333333";
  const solverId = "44444444-4444-4444-8444-444444444444";
  const promiseId = "55555555-5555-4555-8555-555555555555";
  const scope = { epochId };
  const envelope = { request: {}, scope };
  hooks.verify.mockReturnValue(envelope);

  const execute = vi
    .fn()
    .mockResolvedValueOnce([
      {
        envelope,
        content_signature: "immutable-signature",
        solver_id: solverId,
        promise_id: promiseId,
      },
    ])
    .mockResolvedValueOnce([{ id: epochId }])
    .mockResolvedValueOnce([{ id: campaignId }])
    .mockResolvedValueOnce([
      {
        engine_job_id: null,
        status: "pending",
        engine_state: null,
        completed_cases: 0,
        request_payload: { engineRequest: {}, progressive: scope },
      },
    ])
    .mockResolvedValueOnce([])
    .mockResolvedValueOnce([]);
  const db = {
    execute,
    transaction: (run: (connection: DB) => Promise<unknown>) =>
      run({ execute } as unknown as DB),
  } as unknown as DB;

  await expect(
    applyProgressiveRemoteProgress(db, executionId),
  ).resolves.toEqual({
    kind: "idle",
  });
  expect(hooks.phase.mock.calls).toEqual([["report_apply_exact"]]);

  const dialect = new PgDialect();
  const queries = execute.mock.calls.map(
    ([query]) => dialect.sqlToQuery(query).sql,
  );
  const epochIndex = queries.findIndex((query) =>
    query.includes("FROM calculation_epochs"),
  );
  const campaignIndex = queries.findIndex((query) =>
    query.includes("FROM sim_campaigns"),
  );
  const jobIndex = queries.findIndex((query) =>
    query.includes("FROM sim_jobs"),
  );
  expect(epochIndex).toBeGreaterThanOrEqual(0);
  expect(campaignIndex).toBeGreaterThan(epochIndex);
  expect(jobIndex).toBeGreaterThan(campaignIndex);
  expect(queries[epochIndex]).toContain("FOR SHARE");
  const campaignQuery = queries[campaignIndex];
  expect(campaignQuery).toContain("FOR UPDATE OF campaign");
  expect(campaignQuery).not.toContain("SKIP LOCKED");

  expect(queries[jobIndex]).toContain("FOR UPDATE");
});

it("preserves the original exact-apply transaction failure without issuing a classification wake", async () => {
  const failure = new Error("private-transaction-error-and-parameters");
  const transaction = vi.fn().mockRejectedValue(failure);
  const execute = vi.fn();
  await expect(applyProgressiveRemoteProgress(
    { execute, transaction } as unknown as DB,
    "11111111-1111-4111-8111-111111111111",
  )).rejects.toBe(failure);
  expect(transaction).toHaveBeenCalledOnce();
  expect(execute).not.toHaveBeenCalled();
  expect(hooks.phase.mock.calls).toEqual([["report_apply_exact"]]);
});

it("uses a contiguous receipt prefix to bound retained report history", async () => {
  const executionId = "11111111-1111-4111-8111-111111111111";
  const execute = vi
    .fn()
    .mockResolvedValueOnce([
      { min_sequence: "1", max_sequence: "17535", receipt_count: "17535" },
    ])
    .mockResolvedValueOnce([{ sequence: "17536" }]);
  const db = { execute } as unknown as DB;

  await expect(
    selectPendingProgressiveRemoteReport(db, executionId),
  ).resolves.toEqual([{ sequence: "17536" }]);

  const dialect = new PgDialect();
  const query = dialect.sqlToQuery(execute.mock.calls[1][0]).sql;
  expect(query).toContain(" > $2::bigint");
  expect(query).toContain("ORDER BY");
  expect(query).toContain("stopProof,execution_stopped");
  expect(query).not.toContain("NOT EXISTS");
});

it("falls back to the exact anti-join for a non-prefix receipt history", async () => {
  const executionId = "11111111-1111-4111-8111-111111111111";
  const execute = vi
    .fn()
    .mockResolvedValueOnce([
      { min_sequence: "1", max_sequence: "3", receipt_count: "2" },
    ])
    .mockResolvedValueOnce([{ sequence: "2" }]);
  const db = { execute } as unknown as DB;

  await expect(
    selectPendingProgressiveRemoteReport(db, executionId),
  ).resolves.toEqual([{ sequence: "2" }]);

  const dialect = new PgDialect();
  const query = dialect.sqlToQuery(execute.mock.calls[1][0]).sql;
  expect(query).toContain("NOT EXISTS");
  expect(query).toContain("ORDER BY");
  expect(query).toContain("stopProof,execution_stopped");
  expect(query).not.toContain(" > $2::bigint");
});
