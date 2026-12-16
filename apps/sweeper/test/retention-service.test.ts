import { afterEach, expect, it, vi } from "vitest";
import type { DB } from "@aerodb/db";
import { COVERED_STRIP_UNSUPPORTED_CODE, type EngineClient } from "@aerodb/engine-client";
import type { SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import * as retention from "../src/retention";
import { runRetentionService } from "../src/retention-service";
import * as progressiveRetention from "../src/progressive-restart-retention";
import { RetentionFiles } from "../src/retention-files";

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
  vi.useRealTimers();
  retention.resetRetentionMemory();
});

it("serializes an emergency pass behind existing cleanup without dropping its options", async () => {
  vi.useFakeTimers();
  let release: (value: unknown[]) => void = () => {};
  const execute = vi
    .fn()
    .mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          release = resolve;
        }),
    )
    .mockResolvedValue([]);
  const dialect = new PgDialect();
  const db = {
    transaction: async (run: (connection: DB) => unknown) =>
      run({
        execute: (query: SQL<unknown>) =>
          dialect.sqlToQuery(query).sql.startsWith("SET LOCAL")
            ? Promise.resolve([])
            : execute(query),
      } as unknown as DB),
  } as unknown as DB;
  const engine = {} as EngineClient;
  const options = { now: new Date(0), fileMaintenance: { strip: vi.fn(), discard: vi.fn() } };
  const first = retention.retentionTick(db, engine, options);
  const emergency = retention.retentionTick(db, engine, {
    ...options,
    reclaimOptionalCaseState: true,
  });
  await vi.advanceTimersByTimeAsync(0);
  expect(execute).toHaveBeenCalledOnce();
  release([]);
  await Promise.all([first, emergency]);
  const selections = execute.mock.calls
    .map(([query]) => dialect.sqlToQuery(query))
    .filter((query) => query.sql.includes("candidate_jobs AS MATERIALIZED"));
  expect(selections).toHaveLength(2);
  const [original, requested] = selections;
  expect(original.sql).toBe(requested.sql);
  expect(requested.params).not.toEqual(original.params);
});

it("keeps cleanup active while scheduling is paused and preserves forecast reclamation", async () => {
  vi.useFakeTimers();
  const progressive = vi
    .spyOn(progressiveRetention, "reclaimProgressiveRestartState")
    .mockResolvedValue({ stripped: 1, bytesFreed: 0 });
  const cleanup = vi.spyOn(retention, "retentionTick").mockResolvedValue();
  const db = {
    execute: vi
      .fn()
      .mockResolvedValue([{ enabled: false, disk_admission_blocked: true }]),
  } as unknown as DB;
  const engine = {} as EngineClient;
  const owner = new AbortController();
  const running = runRetentionService(db, engine, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(cleanup).toHaveBeenCalledWith(db, engine, {
      signal: owner.signal,
      reclaimOptionalCaseState: true,
    });
    expect(progressive).toHaveBeenCalledWith(db, engine);
    await vi.advanceTimersByTimeAsync(5000);
    expect(cleanup).toHaveBeenCalledTimes(2);
  } finally {
    owner.abort();
    await running;
  }
  await vi.advanceTimersByTimeAsync(20000);
  expect(cleanup).toHaveBeenCalledTimes(2);
});

it("does not overlap slow cleanup and drains it when the service stops", async () => {
  vi.useFakeTimers();
  let release: () => void = () => {};
  const cleanup = vi.spyOn(retention, "retentionTick").mockImplementation(
    () =>
      new Promise<void>((resolve) => {
        release = resolve;
      }),
  );
  const db = {
    execute: vi.fn().mockResolvedValue([{ disk_admission_blocked: false }]),
  } as unknown as DB;
  const owner = new AbortController();
  let finished = false;
  const running = runRetentionService(
    db,
    {} as EngineClient,
    owner.signal,
  ).then(() => {
    finished = true;
  });
  await vi.advanceTimersByTimeAsync(15000);
  expect(cleanup).toHaveBeenCalledOnce();
  owner.abort();
  await vi.advanceTimersByTimeAsync(0);
  expect(finished).toBe(false);
  release();
  await running;
  expect(finished).toBe(true);
  await vi.advanceTimersByTimeAsync(20000);
  expect(cleanup).toHaveBeenCalledOnce();
});

it("keeps native terminal cleanup working with an old client and no engine requests", async () => {
  vi.useFakeTimers();
  vi.setSystemTime(0);
  vi.spyOn(console, "log").mockImplementation(() => {});
  const errors = vi.spyOn(console, "error").mockImplementation(() => {});
  const id = "afc5b88a-1e28-4c2b-b1b5-ad5846e874af";
  const nativeReceipt = { job_id: id, bytes_freed: 512, files_removed: 1, kept_case_state: false };
  vi.spyOn(RetentionFiles.prototype, "available").mockReturnValue(true);
  const nativeStrip = vi.spyOn(RetentionFiles.prototype, "strip").mockResolvedValue(nativeReceipt);
  const nativeDiscard = vi.spyOn(RetentionFiles.prototype, "discard");
  const legacyStrip = vi.fn();
  const getJob = vi.fn();
  const engine = { stripJob: legacyStrip, getJob } as unknown as EngineClient;
  const dialect = new PgDialect();
  const where = vi.fn().mockResolvedValue([]);
  const set = vi.fn(() => ({ where }));
  const db = {
    update: vi.fn(() => ({ set })),
    execute: vi.fn(async (query: SQL<unknown>) => {
      const statement = dialect.sqlToQuery(query).sql;
      if (statement.includes("candidate_jobs AS MATERIALIZED"))
        return [{ id, engine_job_id: id, keep_case_state: false, delete_job_dir: false }];
      if (statement.startsWith("SELECT j.id FROM sim_jobs j WHERE")) return [{ id }];
      if (statement.includes("AS protected")) return [{ protected: false }];
      if (statement.startsWith("SELECT disk_admission_blocked FROM sweeper_state"))
        return [{ disk_admission_blocked: true }];
      return [];
    }),
    transaction: async (run: (connection: DB) => Promise<unknown>) => run(db as unknown as DB),
  } as unknown as DB;
  const owner = new AbortController();
  const running = runRetentionService(db, engine, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(nativeStrip).toHaveBeenCalledOnce();
    expect(nativeStrip).toHaveBeenCalledWith(id, false);
    expect(nativeDiscard).not.toHaveBeenCalled();
    expect(legacyStrip).not.toHaveBeenCalled();
    expect(getJob).not.toHaveBeenCalled();
    expect(set).toHaveBeenCalledOnce();
    expect(set).toHaveBeenCalledWith({ strippedAt: new Date(0), stripReport: nativeReceipt });
    expect(errors).not.toHaveBeenCalled();
  } finally {
    owner.abort();
    await running;
  }
});

it("keeps cleanup and its cadence after an unsupported engine hold without logging private details", async () => {
  vi.useFakeTimers();
  const log = vi.spyOn(console, "log").mockImplementation(() => {});
  const cleanup = vi.spyOn(retention, "retentionTick").mockResolvedValue();
  const reclaim = vi.spyOn(progressiveRetention, "reclaimProgressiveRestartState").mockResolvedValue({
    stripped: 0,
    bytesFreed: 0,
    error: `private upstream URL: ${"x".repeat(10000)}`,
    hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
  });
  const db = { execute: vi.fn().mockResolvedValue([{ disk_admission_blocked: true }]) } as unknown as DB;
  const engine = {} as EngineClient;
  const owner = new AbortController();
  const running = runRetentionService(db, engine, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(5000);
    expect(cleanup).toHaveBeenCalledTimes(2);
    expect(reclaim).toHaveBeenCalledTimes(2);
    expect(cleanup).toHaveBeenLastCalledWith(db, engine, {
      signal: owner.signal, reclaimOptionalCaseState: true,
    });
    const entry = JSON.stringify({
      component: "progressive-restart-retention", stripped: 0, bytesFreed: 0,
      error: "Restart reclamation deferred",
      hold: { code: COVERED_STRIP_UNSUPPORTED_CODE, requiredVersion: 1 },
    });
    expect(entry.length).toBeLessThan(256);
    expect(log.mock.calls).toEqual([[entry], [entry]]);
  } finally {
    owner.abort();
    await running;
  }
});

it.each(["pressure read", "restart reclamation"])(
  "runs ordinary cleanup after a failed %s and retries on the existing cadence",
  async failure => {
    vi.useFakeTimers();
    const privateError = new Error(`private upstream URL and report: ${"x".repeat(10000)}`);
    const log = vi.spyOn(console, "error").mockImplementation(() => {});
    vi.spyOn(console, "log").mockImplementation(() => {});
    const cleanup = vi.spyOn(retention, "retentionTick").mockResolvedValue();
    vi.spyOn(retention, "retentionConfigFromEnv").mockReturnValue({
      ...retention.retentionConfigFromEnv(), stripMaxPerTick: 2,
    });
    const reclaim = vi.spyOn(progressiveRetention, "reclaimProgressiveRestartState")
      .mockResolvedValueOnce({ stripped: 1, bytesFreed: 4096 })
      .mockResolvedValue({ stripped: 0, bytesFreed: 0 });
    const execute = vi.fn().mockResolvedValue([{ disk_admission_blocked: true }]);
    if (failure === "pressure read") execute.mockRejectedValueOnce(privateError);
    else reclaim.mockReset().mockRejectedValueOnce(privateError)
      .mockResolvedValueOnce({ stripped: 1, bytesFreed: 4096 })
      .mockResolvedValue({ stripped: 0, bytesFreed: 0 });
    const db = { execute } as unknown as DB;
    const engine = {} as EngineClient;
    const owner = new AbortController();
    const running = runRetentionService(db, engine, owner.signal);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(cleanup.mock.calls).toEqual([[db, engine, {
        signal: owner.signal,
        reclaimOptionalCaseState: failure !== "pressure read",
      }]]);
      expect(log.mock.calls).toEqual([
        ["[sweeper] restart retention failed; continuing cleanup"],
      ]);
      await vi.advanceTimersByTimeAsync(4999);
      expect(cleanup).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(1);
      expect(cleanup).toHaveBeenCalledTimes(2);
      expect(reclaim).toHaveBeenCalledTimes(failure === "pressure read" ? 2 : 3);
      expect(cleanup).toHaveBeenLastCalledWith(db, engine, {
        signal: owner.signal, reclaimOptionalCaseState: true,
      });
      expect(log).toHaveBeenCalledOnce();
    } finally {
      owner.abort();
      await running;
    }
  },
);

it("keeps failed-candidate logs bounded and excludes the report error", async () => {
  vi.useFakeTimers();
  const log = vi.spyOn(console, "log").mockImplementation(() => {});
  const cleanup = vi.spyOn(retention, "retentionTick").mockResolvedValue();
  const reclaim = vi.spyOn(progressiveRetention, "reclaimProgressiveRestartState")
    .mockResolvedValue({ stripped: 0, bytesFreed: 0, error: `private report: ${"x".repeat(10000)}` });
  const db = {
    execute: vi.fn().mockResolvedValue([{ disk_admission_blocked: true }]),
  } as unknown as DB;
  const owner = new AbortController();
  const running = runRetentionService(db, {} as EngineClient, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(5000);
    expect(cleanup).toHaveBeenCalledTimes(2);
    expect(reclaim).toHaveBeenCalledTimes(2);
    const entry = JSON.stringify({
      component: "progressive-restart-retention", stripped: 0, bytesFreed: 0,
      error: "Restart reclamation deferred",
    });
    expect(entry.length).toBeLessThan(256);
    expect(log.mock.calls).toEqual([[entry], [entry]]);
  } finally {
    owner.abort();
    await running;
  }
});

it("keeps retrying ordinary cleanup without logging private exception text", async () => {
  vi.useFakeTimers();
  const log = vi.spyOn(console, "error").mockImplementation(() => {});
  const cleanup = vi.spyOn(retention, "retentionTick")
    .mockRejectedValue(new Error(`private cleanup error: ${"x".repeat(10000)}`));
  const db = {
    execute: vi.fn().mockResolvedValue([{ disk_admission_blocked: false }]),
  } as unknown as DB;
  const owner = new AbortController();
  const running = runRetentionService(db, {} as EngineClient, owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(5000);
    expect(cleanup).toHaveBeenCalledTimes(2);
    expect(log.mock.calls).toEqual([
      ["[sweeper] retention service failed"], ["[sweeper] retention service failed"],
    ]);
  } finally {
    owner.abort();
    await running;
  }
});

it.each([0, 8192])(
  "continues after completed work freeing %i bytes and stops when exhausted",
  async (bytesFreed) => {
    vi.useFakeTimers();
    vi.spyOn(retention, "retentionTick").mockResolvedValue();
    vi.spyOn(retention, "retentionConfigFromEnv").mockReturnValue({
      ...retention.retentionConfigFromEnv(),
      stripMaxPerTick: 2,
    });
    const reclaim = vi
      .spyOn(progressiveRetention, "reclaimProgressiveRestartState")
      .mockResolvedValueOnce({ stripped: 1, bytesFreed })
      .mockResolvedValue({ stripped: 0, bytesFreed: 0 });
    const db = {
      execute: vi.fn().mockResolvedValue([{ disk_admission_blocked: true }]),
    } as unknown as DB;
    const owner = new AbortController();
    const running = runRetentionService(db, {} as EngineClient, owner.signal);
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(reclaim).toHaveBeenCalledTimes(2);
      await vi.advanceTimersByTimeAsync(5000);
      expect(reclaim).toHaveBeenCalledTimes(3);
    } finally {
      owner.abort();
      await running;
    }
  },
);

it("bounds the terminal cleanup query before evaluating evidence guards", async () => {
  const dialect = new PgDialect();
  const statements: ReturnType<PgDialect["sqlToQuery"]>[] = [];
  const execute = vi.fn(async (query: Parameters<DB["execute"]>[0]) => {
    statements.push(dialect.sqlToQuery(query as SQL<unknown>));
    return [];
  });
  const db = {
    execute,
    transaction: async (run: (transaction: DB) => Promise<unknown>) =>
      run({ execute } as unknown as DB),
  } as unknown as DB;

  await retention.stripTerminalJobs(db, {} as EngineClient, {
    fileMaintenance: { strip: vi.fn(), discard: vi.fn() },
    stripMaxPerTick: 1,
    now: new Date(0),
  });

  expect(statements[0].sql).toContain("SET LOCAL statement_timeout");
  const selection = statements.find((statement) =>
    statement.sql.includes("candidate_jobs AS MATERIALIZED"),
  )!;
  const limit = selection.sql.match(/LIMIT \$(\d+)/)!;
  expect(selection.params[Number(limit[1]) - 1]).toBe(8);
  expect(selection.sql).toContain("JOIN candidate_jobs selected");
});
