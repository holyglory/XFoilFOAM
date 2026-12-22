import { readFileSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { afterAll, expect, it } from "vitest";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { readMigrationFiles } from "drizzle-orm/migrator";
import { fileURLToPath } from "node:url";
import { createClient } from "../src/client";
import { prepareProgressiveArchiveSelectionIndexes } from "../src/online-partial-indexes";
import { deliveryIndexMigration, installDeliveryIndexFixture } from "../test-support/progressive-worker-delivery-index";
import { previousProgressiveSettlementJobsSql } from "../test-support/progressive-progress-selection-baseline";
import { reconcileProgressiveRemoteProgress, selectProgressiveRemoteProgressJobs } from "../../../apps/sweeper/src/progressive-remote-progress";
import { progressiveDeliveryProbeSql, progressiveDeliverySelectionSql } from "../../../apps/sweeper/src/progressive-delivery-selection";
import {
  progressiveAdmissionReportPressureSql,
  progressiveReportJobsSql,
  progressiveReportPressureSql,
  progressiveSettlementJobsSql,
} from "../../../apps/sweeper/src/progressive-progress-selection";
import { progressiveReportBackpressureIsActive } from "../../../apps/sweeper/src/progressive-remote-progress";
import {
  nextProgressiveArchiveWakeAt,
  progressiveArchiveSelectionSql,
  progressiveArchiveWakeSql,
} from "../../../apps/sweeper/src/progressive-worker-archive-delivery";
import type { DB } from "../src/client";
import {
  reclaimProgressiveArchives,
  reconcileCompletedProgressiveArchiveReclaims,
} from "../../../apps/sweeper/src/progressive-archive-reclaim";
import { activeReconcileConcurrency } from "../../../apps/sweeper/src/reconcile";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());

const reportObligationsMigration = readFileSync(
  new URL("../migrations/0247_progressive_report_obligations.sql", import.meta.url),
  "utf8",
);

async function installReportObligationsFixture(connection: Pick<DB, "execute">, namespace = "pg_temp") {
  // Keep the existing eligibility fixtures, but install the actual versioned
  // projection on their isolated sources instead of hand-maintaining a copy.
  for (const table of [
    "progressive_remote_reports",
    "progressive_remote_progress_receipts",
    "progressive_remote_report_inventories",
  ]) {
    const [key] = await connection.execute(sql`SELECT EXISTS (SELECT FROM pg_index
      WHERE indrelid=${`${namespace}.${table}`}::regclass AND indisprimary) AS present`);
    if (!key.present)
      await connection.execute(sql`ALTER TABLE ${sql.identifier(namespace)}.${sql.identifier(table)}
        ADD PRIMARY KEY (sim_job_id,sequence)`);
  }
  const settings = () => connection.execute(sql`SELECT current_setting('jit') AS jit,
    current_setting('enable_seqscan') AS scans,current_setting('enable_nestloop') AS loops,
    current_setting('enable_hashjoin') AS hashes,current_setting('max_parallel_workers_per_gather') AS parallel`);
  const before = await settings();
  for (const statement of reportObligationsMigration.split("--> statement-breakpoint")) {
    let local = statement
      .replaceAll("public.", `${namespace}.`)
      .replaceAll("search_path=pg_catalog,public", `search_path=pg_catalog,${namespace}`)
      .replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION");
    if (namespace === "pg_temp" && local.includes("CREATE TABLE pg_temp."))
      local = local.replace(/\);\s*$/, ") ON COMMIT DROP;");
    await connection.execute(sql.raw(local));
  }
  expect(await settings()).toEqual(before);
}

// Only the scalar columns consumed by selection, with the production key types
// and cascading report/receipt relationships. No solver evidence is fabricated.
const reportSelectionTables = `
  CREATE TABLE sim_jobs(id uuid PRIMARY KEY,campaign_id uuid,status text NOT NULL,engine_job_id text,
    "updatedAt" timestamptz NOT NULL DEFAULT clock_timestamp(),"polledAt" timestamptz);
  CREATE TABLE progressive_remote_dispatches(sim_job_id uuid PRIMARY KEY REFERENCES sim_jobs ON DELETE CASCADE);
  CREATE TABLE progressive_remote_reports(sim_job_id uuid NOT NULL,
    sequence bigint NOT NULL,received_at timestamptz NOT NULL DEFAULT clock_timestamp(),archived_at timestamptz);
  CREATE TABLE progressive_remote_progress_receipts(sim_job_id uuid NOT NULL,sequence bigint NOT NULL);
  CREATE TABLE progressive_remote_report_inventories(sim_job_id uuid NOT NULL,sequence bigint NOT NULL);
  CREATE TABLE progressive_remote_report_sources(sim_job_id uuid NOT NULL,sequence bigint NOT NULL);
  CREATE TABLE progressive_cfd_execution_stops(sim_job_id uuid PRIMARY KEY,engine_job_id text);
`;
// Validate the full historical population in bulk before installing the
// migration. Avoid over five million per-row FK trigger calls during setup.
const reportSelectionKeys = `
  ALTER TABLE progressive_remote_reports ADD PRIMARY KEY(sim_job_id,sequence),
    ADD FOREIGN KEY(sim_job_id) REFERENCES progressive_remote_dispatches ON DELETE CASCADE;
  ALTER TABLE progressive_remote_progress_receipts ADD PRIMARY KEY(sim_job_id,sequence),
    ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_reports ON DELETE CASCADE;
  ALTER TABLE progressive_remote_report_inventories ADD PRIMARY KEY(sim_job_id,sequence),
    ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_reports ON DELETE CASCADE;
  ALTER TABLE progressive_remote_report_sources
    ADD FOREIGN KEY(sim_job_id,sequence) REFERENCES progressive_remote_report_inventories ON DELETE CASCADE;
`;
const reportSelectionSources = reportSelectionTables + reportSelectionKeys;

it("selects sparse historical progress and indexed unassigned jobs without scanning completed report history", async () => {
  const diagnostic = (name: string, assertion: string, plan: Record<string, unknown>, node: unknown = plan.Plan) =>
    JSON.stringify({ component: "sparse-progress-selection", name, assertion, node, plan });
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql.raw(reportSelectionTables
      .replaceAll("CREATE TABLE", "CREATE TEMP TABLE")
      .replaceAll(");", ") ON COMMIT DROP;")));
    const history = randomUUID(), unassigned = randomUUID(), empty = randomUUID();
    const historySize = 1_852_000;
    await transaction.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id)
      VALUES (${history}::uuid,'cancelled',${history}),(${unassigned}::uuid,'pending',NULL),(${empty}::uuid,'pending',NULL)`);
    await transaction.execute(sql`INSERT INTO sim_jobs(id,status,engine_job_id)
      SELECT md5('settled-report-job-'||n)::uuid,'done',n::text FROM generate_series(1,20000) n`);
    await transaction.execute(sql`INSERT INTO progressive_remote_dispatches
      VALUES (${history}::uuid),(${unassigned}::uuid),(${empty}::uuid)`);
    await transaction.execute(sql`INSERT INTO progressive_remote_reports
      SELECT ${history}::uuid,n,timestamptz '2020-01-01'+n*interval '1 second',
        CASE WHEN n<=${historySize / 2} THEN timestamptz '2021-01-01' END
      FROM generate_series(1,${historySize}) n
      UNION ALL SELECT ${unassigned}::uuid,1,clock_timestamp(),NULL`);
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT sim_job_id,sequence FROM progressive_remote_reports
      WHERE sim_job_id<>${history}::uuid OR sequence>150`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT sim_job_id,sequence FROM progressive_remote_reports
      WHERE sim_job_id<>${history}::uuid OR sequence NOT BETWEEN 76 AND 225`);
    await transaction.execute(sql.raw(reportSelectionKeys));
    await installReportObligationsFixture(transaction);
    await analyzeSelectionFixture(transaction);
    const expected = await transaction.execute(sql`SELECT ${history}::uuid AS sim_job_id,n::text AS sequence,side AS missing_side
      FROM (SELECT n,'applied' AS side FROM generate_series(1,150) n
        UNION ALL SELECT n,'inventory' FROM generate_series(76,225) n) missing ORDER BY n,side`);
    expect(await transaction.execute(sql`SELECT sim_job_id,sequence::text,missing_side
      FROM progressive_remote_report_obligations o ORDER BY o.sequence,missing_side`)).toEqual(expected);
    // Inspect the installed restore body under its actual function-local GUCs.
    // Polling plans alone cannot catch a per-report bootstrap probe regression.
    const [restore] = await transaction.execute(sql`SELECT prosrc,proconfig FROM pg_proc
      WHERE oid='pg_temp.restore_progressive_report_obligations(text)'::regprocedure`);
    await transaction.transaction(async (planning) => {
      const previous: Array<[string, string]> = [];
      for (const setting of restore.proconfig as string[]) {
        const separator = setting.indexOf("=");
        const name = setting.slice(0, separator), value = setting.slice(separator + 1);
        const [prior] = await planning.execute(sql`SELECT current_setting(${name}) AS value`);
        previous.push([name, String(prior.value)]);
        await planning.execute(sql`SELECT set_config(${name},${value},true)`);
      }
      const [row] = await planning.execute(sql`EXPLAIN (FORMAT JSON) ${sql.raw(
        String(restore.prosrc).replaceAll(/\bp_side\b/g, "NULL::text"),
      )}`);
      const plan = (row["QUERY PLAN"] as Array<Record<string, unknown>>)[0];
      const nodes: Array<Record<string, unknown>> = [];
      const visit = (node: Record<string, unknown>) => {
        nodes.push(node);
        for (const child of (node.Plans ?? []) as Array<Record<string, unknown>>) visit(child);
      };
      visit(plan.Plan as Record<string, unknown>);
      const merges = nodes.filter((node) => node["Node Type"] === "Merge Join");
      expect(merges, diagnostic("restore", "two merge joins", plan, merges)).toHaveLength(2);
      const unbounded = nodes.filter((node) => ["Nested Loop", "Hash Join", "Seq Scan"]
        .includes(String(node["Node Type"])));
      expect(unbounded, diagnostic("restore", "no unbounded joins or scans", plan, unbounded)).toEqual([]);
      for (const table of ["progressive_remote_reports", "progressive_remote_progress_receipts",
        "progressive_remote_report_inventories"]) {
        const scans = nodes.filter((node) => node["Relation Name"] === table);
        expect(scans, diagnostic("restore", `one scan of ${table}`, plan, scans)).toHaveLength(1);
        expect(scans[0]["Node Type"], diagnostic("restore", `${table} uses index-only scan`, plan, scans[0]))
          .toBe("Index Only Scan");
      }
      const missing = nodes.filter((node) => node["CTE Name"] === "missing");
      expect(missing, diagnostic("restore", "two materialized missing-key reads", plan, missing)).toHaveLength(2);
      // A failure rolls this savepoint back, including every local setting.
      for (const [name, value] of previous)
        await planning.execute(sql`SELECT set_config(${name},${value},true)`);
    });
    expect((await transaction.execute(progressiveAdmissionReportPressureSql(225)))[0].throttled).toBe(true);
    expect((await transaction.execute(progressiveAdmissionReportPressureSql(226)))[0].throttled).toBe(false);
    expect((await transaction.execute(progressiveReportPressureSql()))[0]).toMatchObject({
      pending_reports: 225, pending_terminal_jobs: 1,
    });
    expect((await transaction.execute(progressiveReportPressureSql([unassigned])))[0]).toMatchObject({
      pending_reports: 0, pending_terminal_jobs: 0, oldest_terminal_age_ms: 0,
    });
    // The existing active head precedes the reserved terminal head, even when
    // the active job only owes its initial projection and has no engine ID.
    expect((await transaction.execute(progressiveReportJobsSql())).map((row) => row.sim_job_id))
      .toEqual([unassigned, history]);
    expect(await transaction.execute(progressiveReportJobsSql([empty]))).toEqual([]);
    expect(await transaction.execute(progressiveReportJobsSql([]))).toEqual([]);

    for (const [name, statement] of [
      ["admission", progressiveAdmissionReportPressureSql(2000)],
      ["pressure", progressiveReportPressureSql()],
      ["jobs", progressiveReportJobsSql()],
    ] as const) {
      const [row] = await transaction.execute(sql`EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ${statement}`);
      const plan = (row["QUERY PLAN"] as Array<Record<string, unknown>>)[0];
      const nodes: Array<Record<string, unknown>> = [];
      const visit = (node: Record<string, unknown>) => {
        nodes.push(node);
        for (const child of (node.Plans ?? []) as Array<Record<string, unknown>>) visit(child);
      };
      visit(plan.Plan as Record<string, unknown>);
      const reportScans = nodes.filter((node) => node["Relation Name"] === "progressive_remote_reports");
      const receiptScans = nodes.filter((node) => ["progressive_remote_progress_receipts", "progressive_remote_report_inventories"]
        .includes(String(node["Relation Name"])));
      expect(receiptScans, diagnostic(name, "no completed-receipt scans", plan, receiptScans)).toEqual([]);
      if (name === "admission")
        expect(reportScans, diagnostic(name, "no report scans for admission", plan, reportScans)).toEqual([]);
      else {
        expect(reportScans.length, diagnostic(name, "report probes are present", plan, reportScans)).toBeGreaterThan(0);
        for (const scan of reportScans) {
          expect(scan["Node Type"], diagnostic(name, "report probe avoids sequential scan", plan, scan)).not.toBe("Seq Scan");
          expect(Number(scan["Actual Rows"]) * Number(scan["Actual Loops"]),
            diagnostic(name, "report probe visits at most 227 rows", plan, scan)).toBeLessThanOrEqual(227);
          expect(Number(scan["Rows Removed by Filter"] ?? 0),
            diagnostic(name, "report probe filters no history rows", plan, scan)).toBe(0);
        }
      }
      if (name === "jobs") expect(nodes.some((node) =>
        node["Index Name"] === "sim_jobs_progressive_unassigned_pending_idx"),
      diagnostic(name, "unassigned jobs use their partial index", plan,
        nodes.filter((node) => node["Relation Name"] === "sim_jobs"))).toBe(true);
      console.info(JSON.stringify({ component: "sparse-progress-selection", name, historySize,
        pendingReports: 225, executionMs: plan["Execution Time"] }));
    }
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT ${history}::uuid,n FROM generate_series(1,150) n`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT ${history}::uuid,n FROM generate_series(76,225) n`);
    expect(await transaction.execute(sql`SELECT * FROM progressive_remote_report_obligations`)).toEqual([]);
    expect((await transaction.execute(progressiveAdmissionReportPressureSql(1)))[0].throttled).toBe(false);
    expect((await transaction.execute(progressiveReportJobsSql())).map((row) => row.sim_job_id)).toEqual([unassigned]);
    const [retained] = await transaction.execute(sql`SELECT count(*)::int AS reports,
      count(*) FILTER(WHERE archived_at IS NOT NULL)::int AS archived FROM progressive_remote_reports`);
    expect(retained).toEqual({ reports: historySize + 1, archived: historySize / 2 });
  });
}, 120_000);

it("keeps report obligations transactional across writer fences, independent sides, retries and truncation", async () => {
  const schema = "report_obligation_race_" + randomUUID().replaceAll("-", "");
  await client.sql.unsafe(`CREATE SCHEMA ${schema}`);
  const peers = createClient({ max: 5, connection: { search_path: schema + ",public", statement_timeout: "10s" } });
  const job = randomUUID();
  const writers: Promise<unknown>[] = [];
  const sides = async () => Array.from(await peers.sql`SELECT sequence::int AS n,missing_side AS side
    FROM progressive_remote_report_obligations ORDER BY sequence,missing_side`);
  const consistent = async () => {
    expect(await sides()).toEqual(Array.from(await peers.sql`SELECT r.sequence::int AS n,missing.side
      FROM progressive_remote_reports r CROSS JOIN LATERAL (
        SELECT 'applied' AS side WHERE NOT EXISTS (SELECT FROM progressive_remote_progress_receipts p
          WHERE (p.sim_job_id,p.sequence)=(r.sim_job_id,r.sequence))
        UNION ALL SELECT 'inventory' WHERE NOT EXISTS (SELECT FROM progressive_remote_report_inventories i
          WHERE (i.sim_job_id,i.sequence)=(r.sim_job_id,r.sequence))
      ) missing ORDER BY r.sequence,missing.side`));
  };
  try {
    await peers.sql.unsafe(reportSelectionSources);
    await peers.sql`INSERT INTO sim_jobs(id,status,engine_job_id) VALUES(${job},'running',${job})`;
    await peers.sql`INSERT INTO progressive_remote_dispatches VALUES(${job})`;
    await peers.sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence) VALUES(${job},1)`;
    const statements = reportObligationsMigration.split("--> statement-breakpoint").map((statement) =>
      statement.replaceAll("public.", schema + ".")
        .replaceAll("search_path=pg_catalog,public", "search_path=pg_catalog," + schema));
    try {
      await peers.sql.begin(async (bootstrap) => {
        await bootstrap.unsafe(statements[0]);
        const [owner] = await bootstrap`SELECT pg_backend_pid() AS pid`;
        const commands = [
          `WITH report AS (
            INSERT INTO progressive_remote_reports(sim_job_id,sequence) VALUES($1,2) RETURNING *
          ), applied AS (
            INSERT INTO progressive_remote_progress_receipts SELECT sim_job_id,sequence FROM report
          ) INSERT INTO progressive_remote_report_inventories SELECT sim_job_id,sequence FROM report`,
          "INSERT INTO progressive_remote_progress_receipts VALUES($1,1)",
          "INSERT INTO progressive_remote_report_inventories VALUES($1,1)",
        ];
        const waitingPids = commands.map((command) => {
          let started!: (pid: number) => void;
          const pending = new Promise<number>((resolve) => { started = resolve; });
          writers.push(peers.sql.begin(async (waiting) => {
            const [session] = await waiting`SELECT pg_backend_pid() AS pid`;
            started(session.pid);
            await waiting.unsafe(command, [job]);
          }));
          return pending;
        });
        for (const pid of await Promise.all(waitingPids)) {
          let blocked = false;
          for (let n = 0; n < 100 && !blocked; n++) {
            const [state] = await client.sql`SELECT ${owner.pid}::int=ANY(pg_blocking_pids(${pid})) AS waiting`;
            blocked = state.waiting;
            if (!blocked) await new Promise((resolve) => setTimeout(resolve, 10));
          }
          expect(blocked).toBe(true);
        }
        // The same fence must allow readers of existing reports to finish.
        expect((await peers.sql`SELECT sequence::int AS n FROM progressive_remote_reports`)[0].n).toBe(1);
        for (const statement of statements.slice(1)) await bootstrap.unsafe(statement);
        expect(await bootstrap`SELECT missing_side FROM progressive_remote_report_obligations`).toHaveLength(2);
      });
    } finally { await Promise.all(writers); }
    await consistent();
    expect(await sides()).toEqual([]);
    await peers.sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${job} AND sequence=1`;
    await peers.sql`DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job} AND sequence=1`;
    expect(await sides()).toEqual([{ n: 1, side: "applied" }, { n: 1, side: "inventory" }]);
    await expect(peers.sql`INSERT INTO progressive_remote_report_obligations VALUES(${job},1,'unknown')`)
      .rejects.toMatchObject({ code: "23514" });
    await expect(peers.sql`INSERT INTO progressive_remote_report_obligations VALUES(${job},99,'applied')`)
      .rejects.toMatchObject({ code: "23503" });

    // Parent and both marker inserts are siblings in one statement, in either
    // dependency order. A trigger must observe their final statement state.
    await peers.sql`WITH applied AS (
      INSERT INTO progressive_remote_progress_receipts VALUES(${job},3)
    ), inventory AS (
      INSERT INTO progressive_remote_report_inventories VALUES(${job},3)
    ) INSERT INTO progressive_remote_reports(sim_job_id,sequence) VALUES(${job},3)`;
    await peers.sql`WITH applied AS (
      DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${job} AND sequence=3
    ) DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job} AND sequence=3`;
    await consistent();
    expect((await sides()).filter((row) => row.n === 3)).toHaveLength(2);

    const markers = ["progressive_remote_progress_receipts", "progressive_remote_report_inventories"] as const;
    for (const isolation of ["read committed", "repeatable read"])
      for (const insert of [[true, true], [false, false], [true, false], [false, true]]) {
        for (const [n, table] of markers.entries()) {
          await peers.sql.unsafe(`DELETE FROM ${table} WHERE sim_job_id=$1 AND sequence=2`, [job]);
          if (!insert[n]) await peers.sql.unsafe(`INSERT INTO ${table} VALUES($1,2)`, [job]);
        }
        await peers.sql.begin("isolation level " + isolation, async (first) => {
          const command = (n: number) => insert[n]
            ? `INSERT INTO ${markers[n]} VALUES($1,2)`
            : `DELETE FROM ${markers[n]} WHERE sim_job_id=$1 AND sequence=2`;
          await first.unsafe(command(0), [job]);
          // Both source transactions overlap. The second side must commit
          // while the first side still holds its uncommitted obligation row.
          await peers.sql.begin("isolation level " + isolation, (second) => second.unsafe(command(1), [job]));
        });
        await consistent();
        expect((await sides()).filter((row) => row.n === 2).map((row) => row.side))
          .toEqual([...(insert[0] ? [] : ["applied"]), ...(insert[1] ? [] : ["inventory"])]);
      }

    // A same-side reinsert can wait behind a delete after taking its snapshot.
    // Read committed must reconcile it; repeatable read must serialize/retry.
    for (const table of markers) for (const isolation of ["read committed", "repeatable read"]) {
      await peers.sql.unsafe(`INSERT INTO ${table} VALUES($1,2) ON CONFLICT DO NOTHING`, [job]);
      let replay: Promise<string | undefined> | undefined;
      try {
        await peers.sql.begin(async (removing) => {
          const [owner] = await removing`SELECT pg_backend_pid() AS pid`;
          await removing.unsafe(`DELETE FROM ${table} WHERE sim_job_id=$1 AND sequence=2`, [job]);
          let started!: (pid: number) => void;
          const pending = new Promise<number>((resolve) => { started = resolve; });
          replay = peers.sql.begin("isolation level " + isolation, async (inserting) => {
            const [session] = await inserting`SELECT pg_backend_pid() AS pid`;
            started(session.pid);
            await inserting.unsafe(`INSERT INTO ${table} VALUES($1,2)`, [job]);
            return undefined;
          }).catch((error: { code?: string }) => {
            if (error.code !== "40001") throw error;
            return error.code;
          });
          const pid = await pending;
          let blocked = false;
          for (let n = 0; n < 100 && !blocked; n++) {
            const [state] = await client.sql`SELECT ${owner.pid}::int=ANY(pg_blocking_pids(${pid})) AS waiting`;
            blocked = state.waiting;
            if (!blocked) await new Promise((resolve) => setTimeout(resolve, 10));
          }
          expect(blocked).toBe(true);
        });
      } finally {
        expect(await replay).toBe(isolation === "repeatable read" ? "40001" : undefined);
      }
      if (isolation === "repeatable read") await peers.sql.unsafe(`INSERT INTO ${table} VALUES($1,2)`, [job]);
      await consistent();
    }

    const beforeRollback = await sides();
    const rollback = new Error("rollback source and projection together");
    await expect(peers.sql.begin(async (transaction) => {
      await transaction`DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job} AND sequence=2`;
      throw rollback;
    })).rejects.toBe(rollback);
    expect(await sides()).toEqual(beforeRollback);
    await peers.sql`INSERT INTO progressive_remote_report_sources VALUES(${job},2)`;
    await peers.sql`DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job} AND sequence=2`;
    expect(await peers.sql`SELECT * FROM progressive_remote_report_sources`).toHaveLength(0);
    await consistent();
    await peers.sql`INSERT INTO progressive_remote_report_inventories VALUES(${job},2)`;
    await peers.sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${job} AND sequence=2`;
    expect(await peers.sql`SELECT * FROM progressive_remote_report_sources`).toHaveLength(0);
    await consistent();

    // Bulk restore through ordinary source inserts in the reverse marker order.
    await peers.sql`INSERT INTO progressive_remote_report_inventories
      SELECT sim_job_id,sequence FROM progressive_remote_reports ON CONFLICT DO NOTHING`;
    await peers.sql`INSERT INTO progressive_remote_progress_receipts
      SELECT sim_job_id,sequence FROM progressive_remote_reports ON CONFLICT DO NOTHING`;
    expect(await sides()).toEqual([]);
    await expect(peers.sql.begin("isolation level repeatable read", async (transaction) => {
      await transaction`SELECT count(*) FROM progressive_remote_reports`;
      await transaction`TRUNCATE progressive_remote_progress_receipts`;
    })).rejects.toMatchObject({ code: "0A000" });
    await consistent();
    expect(await sides()).toEqual([]);
    await peers.sql`TRUNCATE progressive_remote_report_obligations`;
    expect(await sides()).toEqual([]);
    await peers.sql`TRUNCATE progressive_remote_progress_receipts`;
    await consistent();
    expect((await sides()).map((row) => row.side)).toEqual(["applied", "applied"]);
    await peers.sql`TRUNCATE progressive_remote_report_inventories CASCADE`;
    await consistent();
    expect(await sides()).toHaveLength(4);
    await peers.sql`TRUNCATE progressive_remote_report_obligations`;
    await consistent();
    expect(await sides()).toHaveLength(4);
    await peers.sql`TRUNCATE progressive_remote_progress_receipts,progressive_remote_report_inventories CASCADE`;
    await consistent();
    await peers.sql`TRUNCATE progressive_remote_reports CASCADE`;
    expect(await sides()).toEqual([]);
    await peers.sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence) VALUES(${job},4)`;
    expect(await sides()).toHaveLength(2);
    await peers.sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job}`;
    expect(await sides()).toEqual([]);
    await peers.sql`INSERT INTO progressive_remote_dispatches VALUES(${job})`;
    await peers.sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence) VALUES(${job},5)`;
    await peers.sql`TRUNCATE sim_jobs CASCADE`;
    expect(await sides()).toEqual([]);
    expect(await peers.sql`SELECT * FROM progressive_remote_reports`).toHaveLength(0);
  } finally {
    await peers.sql.end({ timeout: 5 });
    await client.sql.unsafe(`DROP SCHEMA ${schema} CASCADE`);
  }
}, 60_000);

async function selectSettlementJobs(
  connection: Pick<DB, "execute" | "transaction">,
  jobIds?: string[],
  expectedPreviousJobs?: Array<{ sim_job_id: string; campaign_id: string }>,
) {
  const before = await connection.execute(sql`SHOW jit`);
  const { jobs, terminalJobs } = await selectProgressiveRemoteProgressJobs(
    connection as DB,
    jobIds,
  );
  expect(await connection.execute(sql`SHOW jit`)).toEqual(before);
  expect(jobs).toEqual(await connection.execute(progressiveReportJobsSql(jobIds)));
  const previousJobs = await connection.execute(previousProgressiveSettlementJobsSql(jobIds));
  // Changed eligibility has its own explicit historical expectation; all other
  // cases still require exact equivalence with the frozen previous query.
  if (expectedPreviousJobs === undefined) expect(terminalJobs).toEqual(previousJobs);
  else expect(previousJobs).toEqual(expectedPreviousJobs);
  return terminalJobs;
}

async function createReportStopFixture(connection: Pick<DB, "execute">) {
  await connection.execute(sql`CREATE TEMP TABLE progressive_cfd_execution_stops (
    sim_job_id uuid PRIMARY KEY, engine_job_id text
  ) ON COMMIT DROP`);
}

async function installDeliveryStopFixture(connection: Pick<DB, "execute">) {
  const projection = readFileSync(
    new URL("../migrations/0141_progressive_worker_stop_projection.sql", import.meta.url),
    "utf8",
  );
  for (const statement of projection.split("--> statement-breakpoint"))
    await connection.execute(sql.raw(statement));
  await connection.execute(sql`ALTER TABLE progressive_worker_delivery_failures
    ADD COLUMN sequence bigint, ADD COLUMN result_attempt_id uuid`);
}

async function analyzeSelectionFixture(connection: Pick<DB, "execute">) {
  const tables = await connection.execute(sql`SELECT relname FROM pg_class
    WHERE relnamespace=pg_my_temp_schema() AND relkind='r'`);
  for (const table of tables)
    await connection.execute(sql`ANALYZE ${sql.identifier("pg_temp")}.${sql.identifier(String(table.relname))}`);
}

async function installArchiveSelectionFixtureIndexes(connection: Pick<DB, "execute">) {
  const migration = readFileSync(
    new URL("../migrations/0244_progressive_archive_selection_indexes.sql", import.meta.url),
    "utf8",
  );
  await connection.execute(sql.raw(migration
    .replaceAll("public.result_attempts", "pg_temp.result_attempts")
    .replaceAll("public.progressive_worker_hub_receipts", "pg_temp.progressive_worker_hub_receipts")));
}

it("keeps an idle progressive archive reclaim pass read-only under a writer fence", async () => {
  const schema = "archive_reclaim_idle_" + randomUUID().replaceAll("-", "");
  await client.sql.unsafe(`CREATE SCHEMA ${schema}`);
  const scoped = createClient({
    max: 2,
    connection: { search_path: `${schema},public`, statement_timeout: "1s" },
  });
  const tables = [
    "progressive_worker_archive_reclaims",
    "progressive_worker_archive_receipts",
    "progressive_worker_hub_receipts",
    "sync_remote_hub_binding_receipts",
    "result_attempts",
    "sim_jobs",
    "sync_api_settings",
    "progressive_worker_reports",
  ];
  let release: (() => void) | undefined;
  let blocker: Promise<unknown> | undefined;
  try {
    for (const table of tables)
      await scoped.sql.unsafe(`CREATE TABLE ${schema}.${table} AS SELECT * FROM public.${table} WITH NO DATA`);
    let ready!: () => void;
    const locked = new Promise<void>((resolve) => { ready = resolve; });
    blocker = scoped.sql.begin(async (transaction) => {
      await transaction.unsafe("LOCK TABLE progressive_worker_archive_reclaims IN SHARE MODE");
      ready();
      await new Promise<void>((resolve) => { release = resolve; });
    });
    await locked;
    expect(await reclaimProgressiveArchives(scoped.db, {
      upstreamBaseUrl: null,
      remoteSolverAuthToken: "",
      remoteSolverRegisteredId: null,
    }, 8)).toBe(0);
    release!();
    await blocker!;
  } finally {
    release?.();
    await blocker?.catch(() => undefined);
    await scoped.sql.end();
    await client.sql.unsafe(`DROP SCHEMA ${schema} CASCADE`);
  }
});

it("recognizes exact completed canonical cleanup without deleting again or double-counting bytes", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE reclaim_cases ON COMMIT DROP AS
      SELECT md5(variant)::uuid id,variant FROM unnest(ARRAY['exact','live-claim','pending','wrong-job','wrong-attempt-job',
        'wrong-result','wrong-upload','wrong-promise','wrong-source','wrong-generation','missing-remote','already-complete']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_reclaims ON COMMIT DROP AS
      SELECT id AS sim_job_id,'signature'::text AS point_content_signature,
        CASE WHEN variant='already-complete' THEN timestamptz '2026-01-01' END AS completed_at,
        CASE WHEN variant='already-complete' THEN 123 ELSE 0 END::bigint AS reclaimed_bytes,
        CASE WHEN variant='live-claim' THEN md5('claim')::uuid END AS claim_token,
        CASE WHEN variant='live-claim' THEN clock_timestamp()+interval '1 day' END AS claim_expires_at,
        'stale failure'::text AS last_error FROM reclaim_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts ON COMMIT DROP AS
      SELECT id AS sim_job_id,'signature'::text AS point_content_signature,id AS result_attempt_id FROM reclaim_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
      SELECT id,id AS result_id,CASE WHEN variant='wrong-attempt-job' THEN md5('foreign')::uuid ELSE id END AS sim_job_id,
        id::text AS engine_job_id FROM reclaim_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_receipts ON COMMIT DROP AS
      SELECT id AS sim_job_id,'signature'::text AS point_content_signature,id AS brokered_upload_id,
        jsonb_build_object('receipt',jsonb_build_object('source',jsonb_build_object('promiseId',id::text),
          'remote',jsonb_build_object('generation','1','storedSha256','sha','storedByteSize',42))) AS receipt FROM reclaim_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_remote_hub_binding_receipts ON COMMIT DROP AS
      SELECT id AS result_attempt_id,CASE WHEN variant='wrong-result' THEN md5('foreign')::uuid ELSE id END AS result_id,
        CASE WHEN variant='wrong-job' THEN md5('foreign')::uuid ELSE id END AS sim_job_id,
        CASE WHEN variant='wrong-upload' THEN md5('foreign')::uuid ELSE id END AS brokered_upload_id,
        CASE WHEN variant='wrong-promise' THEN md5('foreign')::uuid ELSE id END AS promise_id,
        CASE WHEN variant='pending' THEN 'pending' ELSE 'reclaimed' END AS reclaim_state,
        timestamptz '2026-01-01' AS reclaimed_at,42::bigint AS reclaimed_bytes,
        jsonb_build_object('engineJobId',CASE WHEN variant='wrong-source' THEN 'foreign' ELSE id::text END,
          'remote',CASE WHEN variant='missing-remote' THEN NULL::jsonb ELSE
          jsonb_build_object('generation',CASE WHEN variant='wrong-generation' THEN '2' ELSE '1' END,'storedSha256','sha','storedByteSize',42) END) AS receipt
      FROM reclaim_cases`);
    const before = await transaction.execute(
      sql`SELECT to_jsonb(receipt) AS value FROM sync_remote_hub_binding_receipts receipt ORDER BY result_attempt_id`,
    );
    expect(
      await reconcileCompletedProgressiveArchiveReclaims(
        transaction as unknown as DB,
      ),
    ).toBe(1);
    expect(
      await reconcileCompletedProgressiveArchiveReclaims(
        transaction as unknown as DB,
      ),
    ).toBe(0);
    const [settled] =
      await transaction.execute(sql`SELECT completed_at,reclaimed_bytes,claim_token,last_error
      FROM progressive_worker_archive_reclaims WHERE sim_job_id=md5('exact')::uuid`);
    expect(settled).toMatchObject({
      reclaimed_bytes: "0",
      claim_token: null,
      last_error: null,
    });
    expect(new Date(String(settled.completed_at)).toISOString()).toBe(
      "2026-01-01T00:00:00.000Z",
    );
    expect(
      await transaction.execute(
        sql`SELECT to_jsonb(receipt) AS value FROM sync_remote_hub_binding_receipts receipt ORDER BY result_attempt_id`,
      ),
    ).toEqual(before);
    const [retained] = await transaction.execute(
      sql`SELECT count(*)::int AS count FROM progressive_worker_archive_reclaims WHERE completed_at IS NULL`,
    );
    expect(retained.count).toBe(10);
    const [original] = await transaction.execute(
      sql`SELECT reclaimed_bytes FROM progressive_worker_archive_reclaims WHERE sim_job_id=md5('already-complete')::uuid`,
    );
    expect(String(original.reclaimed_bytes)).toBe("123");
  });
});

it("keeps the oldest multi-report backlog selected after a bounded pass", async () => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5('old-backlog')::uuid AS id,md5('campaign')::uuid AS campaign_id,
        NULL::text AS engine_job_id,'running'::text AS status,
        timestamptz '2026-10-01T02:00:00Z' AS "updatedAt",
        timestamptz '2026-10-01T01:00:00Z' AS "polledAt"
      UNION ALL
      SELECT md5('new-arrival-'||ordinal)::uuid,md5('campaign')::uuid,
        NULL::text,'running'::text,
        timestamptz '2026-10-01T02:00:00Z',timestamptz '2026-10-01T01:00:00Z'
      FROM generate_series(1,32) ordinal`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT md5('old-backlog')::uuid AS sim_job_id,sequence,
        timestamptz '2026-10-01T00:00:00Z' + sequence * interval '1 second' AS received_at
      FROM generate_series(1,6) sequence
      UNION ALL
      SELECT md5('new-arrival-'||ordinal)::uuid,1,
        timestamptz '2026-10-02T00:00:00Z' + ordinal * interval '1 second'
      FROM generate_series(1,32) ordinal`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);
    const [oldJob] = await transaction.execute(
      sql`SELECT id FROM sim_jobs WHERE id=md5('old-backlog')::uuid`,
    );
    const first = await transaction.execute(progressiveReportJobsSql());
    expect(first).toHaveLength(33);
    expect(first[0].sim_job_id).toBe(oldJob.id);

    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT md5('old-backlog')::uuid,sequence FROM generate_series(1,4) sequence`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT md5('old-backlog')::uuid,sequence FROM generate_series(1,4) sequence`);
    await transaction.execute(sql`UPDATE sim_jobs SET "polledAt"=clock_timestamp()
      WHERE id=md5('old-backlog')::uuid`);

    const second = await transaction.execute(progressiveReportJobsSql());
    expect(second).toHaveLength(33);
    expect(second[0].sim_job_id).toBe(oldJob.id);
    expect(
      await transaction.execute(sql`SELECT min(received_at) AS received_at
        FROM progressive_remote_reports report
        WHERE report.sim_job_id=md5('old-backlog')::uuid
          AND NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
            WHERE receipt.sim_job_id=report.sim_job_id AND receipt.sequence=report.sequence)
          AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
            WHERE inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence)`),
    ).toEqual([{ received_at: "2026-10-01 00:00:05+00" }]);
  });
});

it("prioritizes current unsubmitted remote reports before older running backlog", async () => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5('old-running')::uuid AS id,md5('campaign')::uuid AS campaign_id,
        NULL::text AS engine_job_id,'running'::text AS status,
        timestamptz '2026-10-01T02:00:00Z' AS "updatedAt",
        timestamptz '2026-10-01T01:00:00Z' AS "polledAt"
      UNION ALL
      SELECT md5('new-pending')::uuid,md5('campaign')::uuid,
        NULL::text,'pending'::text,
        timestamptz '2026-10-02T02:00:00Z',timestamptz '2026-10-02T01:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT md5('old-running')::uuid AS sim_job_id,1::bigint AS sequence,
        timestamptz '2026-10-01T00:00:00Z' AS received_at
      UNION ALL
      SELECT md5('new-pending')::uuid,1,
        timestamptz '2026-10-02T00:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      VALUES (md5('retained')::uuid,1)`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      VALUES (md5('retained')::uuid,1)`);

    const selected = await transaction.execute(progressiveReportJobsSql());

    expect(selected[0]?.sim_job_id).toBe(
      (
        await transaction.execute(
          sql`SELECT id FROM sim_jobs WHERE id=md5('new-pending')::uuid`,
        )
      )[0]?.id,
    );
  });
});

it("prioritizes pending remote jobs with an assigned engine before running jobs", async () => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5('stopped-pending')::uuid AS id,md5('campaign')::uuid AS campaign_id,
        md5('stopped-pending')::text AS engine_job_id,'pending'::text AS status,
        timestamptz '2026-10-01T02:00:00Z' AS "updatedAt",
        timestamptz '2026-10-01T01:00:00Z' AS "polledAt"
      UNION ALL
      SELECT md5('active-running')::uuid,md5('campaign')::uuid,
        md5('active-running-engine')::text,'running'::text,
        timestamptz '2026-10-02T02:00:00Z',timestamptz '2026-10-02T01:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT md5('stopped-pending')::uuid AS sim_job_id,1::bigint AS sequence,
        timestamptz '2026-10-01T00:00:00Z' AS received_at
      UNION ALL
      SELECT md5('active-running')::uuid,1,
        timestamptz '2026-10-02T00:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);

    const selected = await transaction.execute(progressiveReportJobsSql());

    expect(selected[0]?.sim_job_id).toBe(
      (
        await transaction.execute(
          sql`SELECT id FROM sim_jobs WHERE id=md5('stopped-pending')::uuid`,
        )
      )[0]?.id,
    );
  });
});

it("prioritizes active remote reports before terminal ingestion backlog", async () => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5('old-terminal')::uuid AS id,md5('campaign')::uuid AS campaign_id,
        NULL::text AS engine_job_id,'ingesting'::text AS status,
        timestamptz '2026-10-01T02:00:00Z' AS "updatedAt",
        timestamptz '2026-10-01T01:00:00Z' AS "polledAt"
      UNION ALL
      SELECT md5('active-current')::uuid,md5('campaign')::uuid,
        md5('active-current-engine')::text,'running'::text,
        timestamptz '2026-10-02T02:00:00Z',timestamptz '2026-10-02T01:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT md5('old-terminal')::uuid AS sim_job_id,1::bigint AS sequence,
        timestamptz '2026-10-01T00:00:00Z' AS received_at
      UNION ALL
      SELECT md5('active-current')::uuid,1,
        timestamptz '2026-10-02T00:00:00Z'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);

    const selected = await transaction.execute(progressiveReportJobsSql());

    expect(selected[0]?.sim_job_id).toBe(
      (
        await transaction.execute(
          sql`SELECT id FROM sim_jobs WHERE id=md5('active-current')::uuid`,
        )
      )[0]?.id,
    );
  });
});

it.each([
  { reportCount: 1, activeCount: 12 },
  { reportCount: 120, activeCount: 12 },
  { reportCount: 1, activeCount: 80 },
  { reportCount: 120, activeCount: 80 },
])("reserves a bounded terminal lane with $activeCount active jobs and $reportCount reports each", async ({ reportCount, activeCount }) => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5('active-' || ordinal)::uuid AS id, md5('campaign')::uuid AS campaign_id,
        md5('active-engine-' || ordinal)::text AS engine_job_id, 'running'::text AS status,
        clock_timestamp() AS "updatedAt", clock_timestamp() AS "polledAt",
        'running'::text AS engine_state
      FROM generate_series(1, ${activeCount}) ordinal
      UNION ALL
      SELECT md5('terminal-' || ordinal)::uuid, md5('campaign')::uuid,
        md5('terminal-' || ordinal)::text, 'cancelled'::text,
        clock_timestamp() - interval '1 hour', clock_timestamp() - interval '1 hour',
        'cancelled'::text
      FROM generate_series(1, 5) ordinal`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT job.id AS sim_job_id, sequence, clock_timestamp() -
        CASE WHEN job.status = 'cancelled' THEN interval '1 hour' ELSE interval '1 minute' END AS received_at
      FROM sim_jobs job CROSS JOIN generate_series(1, ${reportCount}) sequence`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid, sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid, sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);

    const selected = await transaction.execute(progressiveReportJobsSql());
    const activeIds = new Set(
      (await transaction.execute(sql`SELECT id FROM sim_jobs WHERE status = 'running'`)).map(
        (row) => row.id,
      ),
    );
    const terminalIds = new Set(
      (await transaction.execute(sql`SELECT id FROM sim_jobs WHERE status = 'cancelled'`)).map(
        (row) => row.id,
      ),
    );

    expect(selected).toHaveLength(Math.min(activeCount + 5, 64));
    expect(selected.slice(0, 6).every((row) => activeIds.has(row.sim_job_id))).toBe(true);
    expect(selected.slice(6, 8).every((row) => terminalIds.has(row.sim_job_id))).toBe(true);
    expect(selected.slice(0, 8).some((row) => terminalIds.has(row.sim_job_id))).toBe(true);
    if (activeCount + 5 <= 64) expect(selected).toEqual(
      expect.arrayContaining(
        [...terminalIds].map((sim_job_id) => ({
          sim_job_id,
          campaign_id: selected[0].campaign_id,
        })),
      ),
    );
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT report.sim_job_id,report.sequence FROM progressive_remote_reports report
      JOIN sim_jobs job ON job.id=report.sim_job_id WHERE job.status='cancelled'`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT report.sim_job_id,report.sequence FROM progressive_remote_reports report
      JOIN sim_jobs job ON job.id=report.sim_job_id WHERE job.status='cancelled'`);
    const activeOnly = await transaction.execute(progressiveReportJobsSql());
    expect(activeOnly).toHaveLength(Math.min(activeCount, 64));
    expect(activeOnly.slice(0, 8).every((row) => activeIds.has(row.sim_job_id))).toBe(true);
    expect(activeOnly.some((row) => terminalIds.has(row.sim_job_id))).toBe(false);
  });
});

it.each([
  { terminalCount: 1, ageSeconds: 120, pressured: true },
  { terminalCount: 80, ageSeconds: 10, pressured: true },
  { terminalCount: 1, ageSeconds: 0, pressured: false },
])("drains $terminalCount stopped jobs aged $ageSeconds seconds below report-count pressure while preserving live headroom", async ({ terminalCount, ageSeconds, pressured }) => {
  await client.db.transaction(async (transaction) => {
    await createReportStopFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE terminal_pressure_cases ON COMMIT DROP AS
      SELECT md5('pressure-live-'||ordinal)::uuid id,'live'::text kind FROM generate_series(1,300) ordinal
      UNION ALL SELECT md5('pressure-terminal-'||ordinal)::uuid,'terminal' FROM generate_series(1,${terminalCount}) ordinal
      UNION ALL SELECT md5(kind)::uuid,kind FROM unnest(ARRAY['wrong-engine','foreign-identity','not-dispatched','already-applied']) kind`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,md5('pressure-campaign')::uuid campaign_id,'running'::text status,
        CASE WHEN kind='foreign-identity' THEN 'foreign-engine' ELSE id::text END engine_job_id,
        clock_timestamp() AS "updatedAt",NULL::timestamptz AS "polledAt"
      FROM terminal_pressure_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id sim_job_id FROM terminal_pressure_cases WHERE kind<>'not-dispatched'`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
      SELECT id,CASE WHEN kind IN('wrong-engine','foreign-identity') THEN 'foreign-engine' ELSE id::text END
      FROM terminal_pressure_cases WHERE kind<>'live'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT id sim_job_id,1::bigint sequence,clock_timestamp()-
        CASE WHEN kind='terminal' THEN ${ageSeconds}*interval '1 second'
          WHEN kind IN('wrong-engine','foreign-identity','not-dispatched') THEN interval '1 day'
          ELSE interval '0 seconds' END received_at
      FROM terminal_pressure_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts ON COMMIT DROP AS
      SELECT id sim_job_id,1::bigint sequence FROM terminal_pressure_cases WHERE kind='already-applied'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories ON COMMIT DROP AS
      SELECT * FROM progressive_remote_progress_receipts`);
    await installReportObligationsFixture(transaction);
    const terminalIds = new Set((await transaction.execute(sql`SELECT id FROM terminal_pressure_cases WHERE kind='terminal'`)).map((row) => String(row.id)));
    const before = await transaction.execute(sql`SELECT * FROM sim_jobs ORDER BY id`);
    const [pressure] = await transaction.execute(progressiveReportPressureSql());
    expect(pressure.pending_reports).toBeLessThan(2000);
    expect(pressure.pending_terminal_jobs).toBe(terminalCount);
    expect(progressiveReportBackpressureIsActive(Number(pressure.pending_reports),Number(pressure.pending_terminal_jobs),Number(pressure.oldest_terminal_age_ms))).toBe(pressured);
    const reportBudget = pressured ? 48 : 8;
    let remaining = terminalCount;
    for (let pass = 0; pass < 3 && remaining; pass += 1) {
      const selected = (await transaction.execute(progressiveReportJobsSql(undefined, reportBudget))).slice(0,reportBudget);
      expect(selected).toHaveLength(reportBudget);
      expect(selected.slice(0,6).every((row) => !terminalIds.has(String(row.sim_job_id)))).toBe(true);
      const finished = selected.filter((row) => terminalIds.has(String(row.sim_job_id)));
      expect(finished).toHaveLength(Math.min(remaining,reportBudget-6));
      for (const row of finished) {
        await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts VALUES(${row.sim_job_id}::uuid,1)`);
        await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories VALUES(${row.sim_job_id}::uuid,1)`);
      }
      remaining -= finished.length;
      // Live reports stay pending throughout: a continuing live queue cannot
      // starve the reserved stopped jobs even with only one final report each.
    }
    expect(remaining).toBe(0);
    expect((await transaction.execute(progressiveReportPressureSql()))[0].pending_terminal_jobs).toBe(0);
    const wrong = (await transaction.execute(sql`SELECT id FROM terminal_pressure_cases WHERE kind IN('wrong-engine','foreign-identity','not-dispatched')`)).map((row) => String(row.id));
    const [scoped] = await transaction.execute(progressiveReportPressureSql(wrong));
    expect(scoped.pending_terminal_jobs).toBe(0);
    expect(scoped.pending_reports).toBe(2);
    expect(await transaction.execute(sql`SELECT * FROM sim_jobs ORDER BY id`)).toEqual(before);
    expect((await transaction.execute(progressiveReportPressureSql([])))[0]).toMatchObject({ pending_reports: 0, pending_terminal_jobs: 0, oldest_terminal_age_ms: 0 });
  });
});

it.each(["live", "terminal"] as const)(
  "ages both report queues across repeated arrivals when %s reports are oldest",
  async (oldestKind) => {
    await client.db.transaction(async (transaction) => {
      await createReportStopFixture(transaction);
      // Match the measured 265-job queue size, with mixed lifecycle priorities.
      await transaction.execute(sql`CREATE TEMP TABLE age_cases ON COMMIT DROP AS
        SELECT md5(kind||ordinal)::uuid id,kind,ordinal,0 AS arrival
        FROM (VALUES ('live',65),('terminal',200)) lanes(kind,total)
        CROSS JOIN LATERAL generate_series(1,total) ordinal`);
      await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
        SELECT id,md5('age-campaign')::uuid campaign_id,
          CASE WHEN kind='live' AND ordinal%2=1 THEN 'pending' ELSE 'running' END::text status,
          CASE WHEN kind='live' AND ordinal%2=1 THEN NULL ELSE id::text END engine_job_id,
          timestamptz '2026-01-01' AS "updatedAt",NULL::timestamptz AS "polledAt"
        FROM age_cases`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
        SELECT id sim_job_id FROM age_cases`);
      await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
        SELECT id,id::text FROM age_cases WHERE kind='terminal'`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
        SELECT id sim_job_id,1::bigint sequence,timestamptz '2026-01-01' +
          ordinal*CASE WHEN kind='live' THEN interval '3 minutes' ELSE interval '1 minute' END +
          CASE WHEN kind=${oldestKind} THEN interval '0 seconds' ELSE interval '90 seconds' END AS received_at
        FROM age_cases`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
        sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
        sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
      await installReportObligationsFixture(transaction);
      const originals = await transaction.execute(sql`SELECT * FROM progressive_remote_reports ORDER BY sim_job_id`);
      const originalIds = new Set(originals.map((row) => String(row.sim_job_id)));
      const visited = new Set<string>();
      for (let pass = 0; pass < 8; pass += 1) {
        const pressure = (await transaction.execute(progressiveReportPressureSql()))[0];
        expect(progressiveReportBackpressureIsActive(Number(pressure.pending_reports),
          Number(pressure.pending_terminal_jobs),Number(pressure.oldest_terminal_age_ms))).toBe(true);
        const candidates = await transaction.execute(sql`SELECT fixture.id,fixture.kind,report.received_at,
          CASE WHEN job.status='pending' THEN 1 ELSE 2 END lifecycle
          FROM age_cases fixture JOIN sim_jobs job ON job.id=fixture.id
          JOIN progressive_remote_reports report ON report.sim_job_id=fixture.id
          WHERE NOT EXISTS(SELECT 1 FROM progressive_remote_progress_receipts receipt
            WHERE receipt.sim_job_id=fixture.id AND receipt.sequence=report.sequence)`);
        const selected = (await transaction.execute(progressiveReportJobsSql(undefined,48))).slice(0,48);
        expect(selected).toHaveLength(48);
        const byId = new Map(candidates.map((row) => [String(row.id),row]));
        expect(selected.slice(0,6).every((row) => byId.get(String(row.sim_job_id))?.kind==='live')).toBe(true);
        expect(selected.slice(6,8).every((row) => byId.get(String(row.sim_job_id))?.kind==='terminal')).toBe(true);
        const heads = new Set(selected.slice(0,8).map((row) => String(row.sim_job_id)));
        const oldestRemainder = candidates.filter((row) => !heads.has(String(row.id))).sort((left,right) =>
          new Date(String(left.received_at)).getTime()-new Date(String(right.received_at)).getTime() ||
          Number(left.lifecycle)-Number(right.lifecycle) || String(left.id).localeCompare(String(right.id)));
        expect(selected.slice(8).map((row) => String(row.sim_job_id)))
          .toEqual(oldestRemainder.slice(0,40).map((row) => String(row.id)));
        if (pass===0) {
          expect(selected.slice(8).some((row) => byId.get(String(row.sim_job_id))?.kind==='live')).toBe(true);
          expect(selected.slice(8).some((row) => byId.get(String(row.sim_job_id))?.kind==='terminal')).toBe(true);
        }
        const ids = selected.map((row) => String(row.sim_job_id));
        expect(new Set(ids).size).toBe(ids.length);
        for (const id of ids) { expect(visited.has(id)).toBe(false);visited.add(id); }
        const scope = sql.join(ids.map((id) => sql`${id}::uuid`),sql`, `);
        await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
          SELECT sim_job_id,sequence FROM progressive_remote_reports WHERE sim_job_id IN (${scope})`);
        await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
          SELECT sim_job_id,sequence FROM progressive_remote_reports WHERE sim_job_id IN (${scope})`);
        // Model normal first-report projection, so fully applied pending jobs
        // no longer need the existing indexed-report projection fallback.
        await transaction.execute(sql`UPDATE sim_jobs SET engine_job_id=id::text,status='running'
          WHERE id IN (${scope}) AND engine_job_id IS NULL`);
        if (pass<7) {
          await transaction.execute(sql`INSERT INTO age_cases
            SELECT md5(kind||${pass}::text||'-arrival-'||ordinal)::uuid,kind,ordinal,${pass+1}
            FROM (VALUES ('live'),('terminal')) lanes(kind) CROSS JOIN generate_series(1,16) ordinal`);
          await transaction.execute(sql`INSERT INTO sim_jobs
            SELECT id,md5('age-campaign')::uuid,CASE WHEN kind='live' THEN 'pending' ELSE 'running' END,
              CASE WHEN kind='live' THEN NULL ELSE id::text END,timestamptz '2026-01-02',NULL::timestamptz
            FROM age_cases WHERE arrival=${pass+1}`);
          await transaction.execute(sql`INSERT INTO progressive_remote_dispatches
            SELECT id FROM age_cases WHERE arrival=${pass+1}`);
          await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
            SELECT id,id::text FROM age_cases WHERE arrival=${pass+1} AND kind='terminal'`);
          await transaction.execute(sql`INSERT INTO progressive_remote_reports
            SELECT id,1,timestamptz '2026-01-02'+arrival*interval '1 hour'+ordinal*interval '1 minute'
            FROM age_cases WHERE arrival=${pass+1}`);
        }
      }
      expect([...originalIds].every((id) => visited.has(id))).toBe(true);
      expect(await transaction.execute(sql`SELECT report.* FROM progressive_remote_reports report
        JOIN age_cases fixture ON fixture.id=report.sim_job_id WHERE fixture.arrival=0 ORDER BY report.sim_job_id`)).toEqual(originals);
    });
  },
  30_000,
);

it.each([8, 48])(
  "reserves stopped reports before a %i-job report slice despite stale active status",
  async (reportBudget) => {
    await client.db.transaction(async (transaction) => {
      await createReportStopFixture(transaction);
      await transaction.execute(sql`CREATE TEMP TABLE report_lane_cases ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant,status,
        variant LIKE 'stopped-%' AS stopped
      FROM (VALUES
        ('stopped-running-completed','running'),('stopped-running-failed','running'),
        ('stopped-submitted','submitted'),('stopped-pending','pending'),
        ('stopped-running-cancelled','running'),('wrong-job','running'),
        ('wrong-engine','running'),('foreign-identity','running'),
        ('missing-stop','running'),('missing-engine','running'),('active-running','running')
      ) AS cases(variant,status)
      UNION ALL SELECT md5('fresh-'||ordinal)::uuid,'fresh-'||ordinal,'pending',false
      FROM generate_series(1,80) ordinal`);
      await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,md5('campaign')::uuid AS campaign_id,status,
        CASE WHEN variant='missing-engine' THEN NULL
          WHEN variant='foreign-identity' THEN 'foreign-engine' ELSE id::text END AS engine_job_id,
        timestamptz '2026-11-11T03:53:00Z' AS "updatedAt",
        timestamptz '2026-11-10T23:52:00Z' AS "polledAt"
      FROM report_lane_cases`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs`);
      await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
      SELECT CASE WHEN variant='wrong-job' THEN md5('another-job')::uuid ELSE id END,
        CASE WHEN variant IN ('wrong-engine','foreign-identity') THEN 'foreign-engine' ELSE id::text END
      FROM report_lane_cases WHERE stopped OR variant IN ('wrong-job','wrong-engine','foreign-identity','missing-engine')`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence::bigint,
        CASE WHEN variant LIKE 'fresh-%' THEN timestamptz '2026-11-11T03:53:00Z'
          WHEN stopped THEN timestamptz '2026-11-10T23:53:00Z'
          ELSE timestamptz '2026-11-10T22:00:00Z' END AS received_at,
        jsonb_build_object('status',jsonb_build_object('state',
          CASE WHEN sequence=1 OR variant LIKE 'fresh-%' OR variant='active-running' THEN 'running'
            WHEN variant LIKE '%failed' THEN 'failed' WHEN variant LIKE '%cancelled' THEN 'cancelled'
            ELSE 'completed' END)) AS report
      FROM report_lane_cases CROSS JOIN generate_series(1,2) sequence`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)
    ) ON COMMIT DROP`);
      await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)
    ) ON COMMIT DROP`);
      await installReportObligationsFixture(transaction);
      await transaction.execute(
        sql`INSERT INTO progressive_remote_progress_receipts SELECT id,1 FROM report_lane_cases`,
      );
      await transaction.execute(
        sql`INSERT INTO progressive_remote_report_inventories SELECT id,1 FROM report_lane_cases`,
      );
      await analyzeSelectionFixture(transaction);

      const cases = await transaction.execute(
      sql`SELECT id,variant,status,stopped FROM report_lane_cases ORDER BY id`,
      );
      const fresh = new Set(
        cases
          .filter((row) => String(row.variant).startsWith("fresh-"))
          .map((row) => String(row.id)),
      );
      const stopped = cases
        .filter((row) => row.stopped)
        .map((row) => String(row.id));
      const allIds = cases.map((row) => String(row.id));
      const originalJobs = await transaction.execute(
        sql`SELECT * FROM sim_jobs ORDER BY id`,
      );
      const finalReports =
        await transaction.execute(sql`SELECT report.* FROM progressive_remote_reports report
      JOIN report_lane_cases fixture ON fixture.id=report.sim_job_id
      WHERE fixture.stopped AND report.sequence=2 ORDER BY report.sim_job_id`);
      expect(finalReports).toHaveLength(5);
      const terminalReserve = 2;
      const reservedOrder = (pending: string[]) => pending.slice(0, terminalReserve).sort((left, right) => {
        const priority = (id: string) =>
          cases.find((row) => row.id === id)?.status === "pending" ? 0 : 2;
        return priority(left) - priority(right) || left.localeCompare(right);
      });

      // Even older final-report JSON must not promote a job without its exact
      // acknowledged stop. Fresh pending work keeps all six admission slots.
      const first = await transaction.execute(progressiveReportJobsSql(undefined, reportBudget));
      expect(first).toHaveLength(64);
      expect(first.slice(0, 6).map((row) => String(row.sim_job_id))).toEqual(
        [...fresh].slice(0, 6),
      );
      expect(first.slice(6, 6 + Math.min(terminalReserve, stopped.length)).map((row) => String(row.sim_job_id))).toEqual(
        reservedOrder(stopped),
      );
      expect(first.slice(0, reportBudget).map((row) => String(row.sim_job_id)))
        .toEqual(expect.arrayContaining(reservedOrder(stopped)));
      expect(
        first.slice(0, 8).every(
          (row) =>
            fresh.has(String(row.sim_job_id)) ||
            stopped.includes(String(row.sim_job_id)),
        ),
      ).toBe(true);
      expect(new Set(first.map((row) => row.sim_job_id)).size).toBe(
        first.length,
      );
      expect(await transaction.execute(progressiveReportJobsSql([]))).toEqual(
        [],
      );

      // Consume only the actual report slice, persisting both receipt kinds.
      // Leave projected job statuses intact: stop priority must not depend on
      // manually changing them, and every original case must remain reachable.
      const visited = new Set<string>();
      let selected = first;
      let passes = 0;
      while (selected.length && passes < allIds.length) {
        const pendingStopped = stopped.filter((id) => !visited.has(id));
        // The oldest-report/ID order chooses the reserved head; the final
        // existing lane order still puts pending jobs before submitted/running.
        const reserved = reservedOrder(pendingStopped);
        expect(
          selected
            .slice(6, 6 + reserved.length)
            .map((row) => String(row.sim_job_id)),
        ).toEqual(reserved);
        const passIds = selected
          .slice(0, reportBudget)
          .map((row) => String(row.sim_job_id));
        for (const id of passIds) {
          expect(visited.has(id)).toBe(false);
          visited.add(id);
        }
        const scope = sql.join(
          passIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        );
        await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
        SELECT sim_job_id,sequence FROM progressive_remote_reports WHERE sim_job_id IN (${scope})
        ON CONFLICT DO NOTHING`);
        await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
        SELECT sim_job_id,sequence FROM progressive_remote_reports WHERE sim_job_id IN (${scope})
        ON CONFLICT DO NOTHING`);
        selected = await transaction.execute(progressiveReportJobsSql(undefined, reportBudget));
        passes++;
      }
      expect(selected).toEqual([]);
      expect([...visited].sort()).toEqual(allIds);
      expect(
        await transaction.execute(sql`SELECT * FROM sim_jobs ORDER BY id`),
      ).toEqual(originalJobs);
      expect(
        await transaction.execute(sql`SELECT report.* FROM progressive_remote_reports report
      JOIN report_lane_cases fixture ON fixture.id=report.sim_job_id
      WHERE fixture.stopped AND report.sequence=2 ORDER BY report.sim_job_id`),
      ).toEqual(finalReports);
    });
  },
  30_000,
);

// Exercise the real automatic SQL after a no-progress review. The projected
// schema supplies headers only. The signed, transactional delivery journey
// separately verifies when a process is allowed to remember a wait.
async function cancelledHistorySnapshots(db: DB, [mixed, orphan]: string[]) {
  const restore = new Error("Restore cancelled wait snapshots");
  await db.transaction(async tx => {
    await tx.execute(sql.raw(`
      ALTER TABLE results ADD sim_job_id uuid, ADD status text DEFAULT 'pending', ADD source text DEFAULT 'queued';
      ALTER TABLE result_attempts ADD regime text DEFAULT 'rans', ADD unsteady boolean DEFAULT false;
    `));
    await tx.execute(sql`UPDATE sim_jobs SET campaign_id=CASE WHEN id=${orphan}::uuid THEN NULL ELSE campaign_id END,
      request_payload=jsonb_set(request_payload,'{progressive,stage}', '3'::jsonb)
      WHERE id IN (${mixed}::uuid,${orphan}::uuid)`);
    await tx.execute(sql`UPDATE progressive_remote_dispatches dispatch SET
      envelope=jsonb_set(envelope,'{scope}',job.request_payload->'progressive')
      FROM sim_jobs job WHERE dispatch.sim_job_id=job.id AND job.id IN (${mixed}::uuid,${orphan}::uuid)`);
    await tx.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${mixed}::uuid`);
    await tx.execute(sql`DELETE FROM progressive_cfd_attempts WHERE sim_job_id=${orphan}::uuid`);
    await tx.execute(sql`UPDATE result_attempts SET status='done' WHERE id=${orphan}::uuid`);
    await tx.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,status,valid_for_polar,"createdAt",regime)
      SELECT md5('old-'||i)::uuid,md5('old-'||i)::uuid,${mixed}::uuid,'done',i<=2,timestamptz '2000-01-01','urans'
      FROM generate_series(1,6) i`);
    await tx.execute(sql`INSERT INTO results(id,"updatedAt")
      SELECT id,timestamptz '2000-01-01' FROM result_attempts WHERE sim_job_id IN (${orphan}::uuid,${mixed}::uuid)`);
    await tx.execute(sql`INSERT INTO result_classifications
      SELECT id,CASE WHEN valid_for_polar THEN 'accepted' ELSE 'rejected' END,timestamptz '2000-01-01'
      FROM result_attempts WHERE sim_job_id=${mixed}::uuid AND status='done'`);
    await tx.execute(sql`INSERT INTO progressive_remote_report_sources
      SELECT sim_job_id,1,repeat(md5(id::text),2),row_number() OVER (), 'closed-case'
      FROM result_attempts WHERE sim_job_id=${mixed}::uuid AND status='done'`);
    await tx.execute(sql`INSERT INTO progressive_remote_evidence_receipts
      SELECT sim_job_id,false,repeat(md5(id::text),2),id,timestamptz '2000-01-01'
      FROM result_attempts WHERE sim_job_id=${mixed}::uuid AND status='done'`);
    await tx.execute(sql`INSERT INTO solver_evidence_archives
      SELECT id,'current',timestamptz '2000-01-01',NULL
      FROM result_attempts WHERE sim_job_id=${mixed}::uuid AND status='done'`);
    await tx.execute(sql`UPDATE results SET airfoil_id=id,simulation_preset_revision_id=id,aoa_deg=-2
      WHERE id=md5('old-1')::uuid`);
    await tx.execute(sql`INSERT INTO sync_sweep_promises(id,status,"expiresAt")
      VALUES(md5('foreign')::uuid,'active',statement_timestamp()+interval '1 hour')`);
    const first = await tx.execute(progressiveSettlementJobsSql(undefined, { automatic: true }));
    const pins = ([mixed,orphan] as const).map(id => {
      const row = first.find(job => job.sim_job_id===id)!;
      expect(row).toMatchObject({ historical_only: false, review_key: expect.stringMatching(/^[a-f0-9]{64}$/) });
      return { id, startedAt: String(row.review_started_at), key: String(row.review_key),
        reason: id===mixed ? "accepted_point_publication" as const : "campaign_lock" as const };
    });
    const read = async (reviews=pins, ids?:string[], connection=tx) => (await connection.execute(progressiveSettlementJobsSql(ids,
      { automatic: true, cancelledReviews: reviews }))).filter(row => [mixed,orphan].includes(String(row.sim_job_id)));
    await tx.execute(sql`UPDATE sim_jobs SET "polledAt"=${pins[0].startedAt}::timestamptz
      WHERE id IN (${mixed}::uuid,${orphan}::uuid)`);
    expect(await read()).toEqual([]);
    expect(await read([])).toHaveLength(2);
    expect(await read(pins, [mixed,orphan])).toHaveLength(2);
    for (const [id, event] of [
      [orphan,sql`UPDATE sim_jobs SET campaign_id=md5('r38-active')::uuid WHERE id=${orphan}::uuid`],
      [orphan,sql`INSERT INTO result_classifications VALUES(${orphan}::uuid,'accepted',clock_timestamp())`],
      [mixed,sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=md5('old-1')::uuid`],
      [mixed,sql`UPDATE results SET current_result_attempt_id=id WHERE id=md5('old-1')::uuid`],
      [mixed,sql`INSERT INTO progressive_cfd_evidence VALUES(md5('old-1')::uuid)`],
      [mixed,sql`INSERT INTO sync_sweep_promise_points
        SELECT md5('foreign')::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg,'active' FROM results WHERE id=md5('old-1')::uuid`],
      [mixed,sql`UPDATE sim_campaigns SET current_plan_revision_id=md5('new-plan')::uuid WHERE id=md5('r38-inactive')::uuid`],
      [mixed,sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${mixed}::uuid`],
      [mixed,sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE sim_job_id=${mixed}::uuid`],
      [mixed,sql`UPDATE progressive_remote_evidence_receipts SET received_at=clock_timestamp()
        WHERE sim_job_id=${mixed}::uuid`],
      [mixed,sql`INSERT INTO solver_evidence_artifacts VALUES(md5('old-1')::uuid,clock_timestamp())`],
    ] as const) {
      await tx.transaction(async nested => {
        await nested.execute(event);
        expect(await read(pins, undefined, nested)).toMatchObject([{ sim_job_id:id, historical_only:false }]);
        throw restore;
      }).catch(error => { if (error!==restore) throw error; });
    }
    // An active promise leaves the closed reserve. With 150 higher-priority
    // jobs ahead it must follow ordinary ordering, then appear immediately
    // when the ordinary lane has room, even with its former wait still pinned.
    await tx.transaction(async nested => {
      await nested.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${mixed}::uuid`);
      const active = async (reviews = pins) =>
        (await read(reviews, undefined, nested)).filter(job => job.sim_job_id === mixed).map(job => job.historical_only);
      expect(await active()).toEqual(await active([]));
      await nested.execute(sql`UPDATE sim_jobs SET status='running' WHERE id IN
        (SELECT id FROM automatic_jobs WHERE kind='urgent' AND ordinal>100)`);
      expect(await active([])).toEqual([false]);
      expect(await active()).toEqual([false]);
      throw restore;
    }).catch(error => { if (error!==restore) throw error; });
    const [old] = await tx.execute(sql`UPDATE sim_jobs SET "polledAt"=statement_timestamp()-interval '5 minutes'
      WHERE id IN (${mixed}::uuid,${orphan}::uuid) RETURNING "polledAt"::text AS started`);
    expect(await read(pins.map(pin=>({...pin,startedAt:String(old.started)})))).toHaveLength(2);
    throw restore;
  }).catch(error => { if (error!==restore) throw error; });
}

it.each([false, true])("paces only unchanged historical settlement at six hours, rotates all 48 jobs and preserves live overlap (pressure=%s)", async (pressured) => {
  // Parse/plan against the migrated production types before shadowing any
  // tables. The narrow projections below must not hide a SQL contract error.
  await client.db.execute(sql`EXPLAIN (COSTS OFF) ${progressiveSettlementJobsSql(undefined, { automatic: true })}`);
  // Campaign workers need independent transactions. Concurrent savepoints on
  // one fixture transaction can roll each other back after a rejected proof.
  const namespace = `progressive_pacing_${randomUUID().replaceAll("-", "")}`;
  await client.db.execute(sql`CREATE SCHEMA ${sql.identifier(namespace)}`);
  const pooled = createClient({ max: 4, connection: { search_path: `${namespace},public` } });
  try {
    const transaction = pooled.db;
    const [scope] = await transaction.execute(sql`SELECT current_setting('search_path') AS search_path,
      current_schema() AS fixture_schema,pg_my_temp_schema() AS temp_schema`);
    expect(scope).toMatchObject({ search_path: `${namespace},public`,fixture_schema: namespace,temp_schema: 0 });
    // Project the real scalar keys/timestamps; the signed-envelope verifier is
    // deliberately left real and rejects these selection-only fixture rows.
    await transaction.execute(sql.raw(`
      CREATE TABLE sim_campaigns(id uuid PRIMARY KEY,status text,current_plan_revision_id uuid);
      CREATE TABLE sim_jobs(id uuid PRIMARY KEY,campaign_id uuid,engine_job_id text,status text,engine_state text,
        "ingestedAt" timestamptz,"finishedAt" timestamptz,"updatedAt" timestamptz,"polledAt" timestamptz,
        ingest_lease_token text,ingest_lease_expires_at timestamptz,request_payload jsonb);
      CREATE TABLE progressive_remote_dispatches(sim_job_id uuid PRIMARY KEY,promise_id uuid,solver_id uuid,
        content_signature text,envelope jsonb,created_at timestamptz);
      CREATE TABLE sync_sweep_promises(id uuid PRIMARY KEY,status text,"updatedAt" timestamptz,
        "fulfilledAt" timestamptz,"cancelledAt" timestamptz,"expiredAt" timestamptz);
      CREATE TABLE progressive_remote_reports(sim_job_id uuid,sequence bigint,received_at timestamptz,
        PRIMARY KEY(sim_job_id,sequence));
      CREATE TABLE progressive_remote_progress_receipts(sim_job_id uuid,sequence bigint,applied_at timestamptz,
        PRIMARY KEY(sim_job_id,sequence));
      CREATE TABLE progressive_remote_report_inventories(sim_job_id uuid,sequence bigint,created_at timestamptz,
        PRIMARY KEY(sim_job_id,sequence));
      CREATE TABLE progressive_remote_report_sources(sim_job_id uuid,sequence bigint,point_content_signature text,
        PRIMARY KEY(sim_job_id,sequence,point_content_signature));
      CREATE TABLE progressive_remote_evidence_receipts(sim_job_id uuid,storage_only boolean,
        point_content_signature text,result_attempt_id uuid,received_at timestamptz,
        PRIMARY KEY(sim_job_id,point_content_signature));
      CREATE TABLE progressive_remote_diagnostic_receipts(sim_job_id uuid,point_content_signature text,received_at timestamptz,
        PRIMARY KEY(sim_job_id,point_content_signature));
      CREATE TABLE progressive_cfd_execution_stops(sim_job_id uuid PRIMARY KEY,engine_job_id text,proof jsonb,
        acknowledged_at timestamptz);
      CREATE TABLE progressive_cfd_units(id uuid PRIMARY KEY,work_id uuid,state text,lease_token uuid,lease_owner text,lease_until timestamptz);
      CREATE TABLE progressive_cfd_attempts(token uuid PRIMARY KEY,sim_job_id uuid,outcome text,unit_id uuid,started_at timestamptz);
      CREATE INDEX ON progressive_cfd_attempts(sim_job_id);
      CREATE TABLE progressive_work(id uuid PRIMARY KEY,generation_id uuid,target_id uuid);
      CREATE TABLE progressive_generation_cohort_targets(generation_id uuid,target_id uuid,cohort text,
        PRIMARY KEY(generation_id,target_id));
      CREATE TABLE result_attempts(id uuid PRIMARY KEY,result_id uuid,sim_job_id uuid,status text,valid_for_polar boolean,"createdAt" timestamptz);
      CREATE INDEX ON result_attempts(sim_job_id);
      CREATE TABLE results(id uuid PRIMARY KEY,current_result_attempt_id uuid,"updatedAt" timestamptz,
        airfoil_id uuid,simulation_preset_revision_id uuid,aoa_deg double precision);
      CREATE TABLE progressive_cfd_evidence(result_attempt_id uuid PRIMARY KEY);
      CREATE TABLE sync_sweep_promise_points(promise_id uuid,airfoil_id uuid,simulation_preset_revision_id uuid,
        aoa_deg double precision,status text);
      CREATE TABLE result_classifications(result_attempt_id uuid PRIMARY KEY,state text,"updatedAt" timestamptz);
      CREATE TABLE result_review_verdicts(id uuid,result_id uuid,verdict text,"revokedAt" timestamptz,"createdAt" timestamptz);
      CREATE TABLE solver_evidence_archives(result_attempt_id uuid,state text,"createdAt" timestamptz,"supersededAt" timestamptz);
      CREATE TABLE solver_evidence_artifacts(result_attempt_id uuid,"createdAt" timestamptz);
      CREATE TABLE result_media(id uuid,result_id uuid,result_attempt_id uuid,"createdAt" timestamptz);
      CREATE TABLE result_media_storage_bindings(result_media_id uuid,"updatedAt" timestamptz);
      CREATE TABLE result_media_repairs(result_attempt_id uuid,"updatedAt" timestamptz);
      CREATE TABLE progressive_historical_raw_archives
        (LIKE public.progressive_historical_raw_archives INCLUDING ALL);
      CREATE TABLE registered_remote_solvers(id uuid PRIMARY KEY,instance_id text,revoked_at timestamptz);
      ALTER TABLE sync_sweep_promises ADD source_instance_id text,ADD request_payload jsonb,ADD "expiresAt" timestamptz;
      ALTER TABLE progressive_remote_reports ADD content_signature text DEFAULT repeat('d',64),ADD report jsonb;
      ALTER TABLE progressive_remote_report_inventories ADD report_content_signature text DEFAULT repeat('d',64);
      ALTER TABLE progressive_remote_progress_receipts ADD content_signature text DEFAULT repeat('d',64);
      ALTER TABLE progressive_remote_report_sources ADD aoa_deg double precision DEFAULT 0,ADD case_slug text DEFAULT 'fixture-case';
      ALTER TABLE progressive_cfd_execution_stops ADD proof_signature text DEFAULT repeat('c',64);
      ALTER TABLE progressive_cfd_attempts ADD finished_at timestamptz DEFAULT timestamptz '2000-01-01';
    `));
    await transaction.execute(sql`CREATE TABLE automatic_jobs AS
      SELECT md5('r38-'||kind||'-'||ordinal)::uuid AS id,kind,ordinal
      FROM (VALUES ('history',48),('urgent',150),('closed',2),('report',64)) population(kind,total)
      CROSS JOIN LATERAL generate_series(1,total) ordinal`);
    await transaction.execute(sql`INSERT INTO sim_campaigns VALUES
      (md5('r38-active')::uuid,'active'),(md5('r38-inactive')::uuid,'completed')`);
    await transaction.execute(sql`INSERT INTO sim_jobs
      SELECT id,md5(CASE WHEN kind='closed' OR (kind='history' AND ordinal>46) THEN 'r38-inactive' ELSE 'r38-active' END)::uuid,id::text,
        CASE WHEN kind='urgent' THEN 'ingesting' WHEN kind='closed' OR (kind='history' AND ordinal>34) THEN 'cancelled'
          WHEN kind='report' AND NOT (${pressured} AND ordinal<=8) THEN 'running' ELSE 'done' END,
        'completed',CASE WHEN kind='history' AND ordinal<=34 THEN timestamptz '2000-01-01' END,
        timestamptz '2000-01-01',timestamptz '2000-01-01',
        timestamptz '2001-01-01'+ordinal*interval '1 second',NULL,NULL,
        jsonb_build_object('progressive',jsonb_build_object('executionId',id,'stage',1),'engineRequest','{}'::jsonb)
      FROM automatic_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_remote_dispatches
      SELECT id,id,id,repeat('a',64),jsonb_build_object('solverId',id,'promiseId',id,
        'scope',request_payload->'progressive','request',request_payload->'engineRequest'),timestamptz '2000-01-01' FROM sim_jobs`);
    await transaction.execute(sql`INSERT INTO sync_sweep_promises
      SELECT id,CASE WHEN kind IN ('urgent','report') THEN 'active'
        WHEN ordinal%3=0 THEN 'fulfilled' WHEN ordinal%3=1 THEN 'expired' ELSE 'cancelled' END,
        timestamptz '2000-01-01',NULL,NULL,NULL FROM automatic_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_remote_reports
      SELECT id,1,CASE WHEN kind='report' THEN clock_timestamp() ELSE timestamptz '2000-01-01' END
      FROM automatic_jobs WHERE kind<>'urgent'`);
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT id,1,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT id,1,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.transaction((connection) => installReportObligationsFixture(connection, namespace));
    await transaction.execute(sql`INSERT INTO progressive_remote_report_sources
      SELECT id,1,repeat('a',64) FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
      SELECT id,id::text,jsonb_build_object('job_id',id,'execution_stopped',true,'producer_stopped',true,
        'namespace_verified',true,'remaining','[]'::jsonb),timestamptz '2000-01-01'
      FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_units
      SELECT id,id,'complete',NULL,NULL,NULL FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_attempts
      SELECT id,id,'failed',id,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_work
      SELECT id,md5('r38-generation')::uuid,id FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO progressive_generation_cohort_targets
      SELECT md5('r38-generation')::uuid,id,CASE WHEN kind='closed' OR (kind='history' AND ordinal>46) THEN 'high' ELSE 'low' END
      FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO result_attempts
      SELECT id,id,id,CASE WHEN kind='closed' THEN 'failed' ELSE 'done' END,kind<>'closed',timestamptz '2000-01-01'
      FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO results SELECT id,NULL,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind='history'`);
    await transaction.execute(sql`INSERT INTO result_classifications
      SELECT id,'accepted',timestamptz '2000-01-01' FROM automatic_jobs
      WHERE kind='history' AND (ordinal BETWEEN 28 AND 34 OR ordinal>=40)`);
    await transaction.execute(sql`INSERT INTO progressive_remote_evidence_receipts
      SELECT id,kind='closed',repeat('a',64),id,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind IN ('history','closed')`);
    await transaction.execute(sql`INSERT INTO solver_evidence_archives
      SELECT id,'current',timestamptz '2000-01-01',NULL FROM automatic_jobs WHERE kind='closed'`);
    // Two cancelled executions retain ordinary evidence for one point and
    // historical raw custody for another. Both sources repeat in a later report;
    // the overlapping ordinary/raw receipt for point a must not cover point b.
    await transaction.execute(sql`UPDATE sim_jobs SET status='cancelled',"ingestedAt"=NULL
      WHERE id IN (SELECT id FROM automatic_jobs WHERE kind='history' AND ordinal<=2)`);
    await transaction.execute(sql`INSERT INTO registered_remote_solvers
      SELECT id,'r39-'||id,NULL FROM automatic_jobs WHERE kind='history' AND ordinal<=2`);
    await transaction.execute(sql`UPDATE sync_sweep_promises promise
      SET source_instance_id=owner.instance_id,request_payload=jsonb_build_object('solverId',owner.id)
      FROM registered_remote_solvers owner WHERE promise.id=owner.id`);
    await transaction.execute(sql`UPDATE progressive_remote_dispatches SET envelope=envelope||jsonb_build_object('contentSignature',content_signature)`);
    await transaction.execute(sql`UPDATE progressive_remote_reports report SET report=jsonb_build_object(
      'executionId',report.sim_job_id,'sequence',report.sequence,'solverId',dispatch.solver_id,
      'promiseId',dispatch.promise_id,'assignmentSignature',dispatch.content_signature,
      'status',jsonb_build_object('job_id',report.sim_job_id))
      FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id=report.sim_job_id`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_sources
      SELECT id,1,repeat('b',64),1,'historical-case' FROM automatic_jobs WHERE kind='history' AND ordinal<=2`);
    await transaction.execute(sql`INSERT INTO progressive_remote_reports
      SELECT report.sim_job_id,2,report.received_at,repeat('e',64),report.report||'{"sequence":2}'::jsonb
      FROM progressive_remote_reports report JOIN registered_remote_solvers owner ON owner.id=report.sim_job_id WHERE report.sequence=1`);
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT id,2,timestamptz '2000-01-01',repeat('e',64) FROM registered_remote_solvers`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT id,2,timestamptz '2000-01-01',repeat('e',64) FROM registered_remote_solvers`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_sources
      SELECT source.sim_job_id,2,source.point_content_signature,source.aoa_deg,source.case_slug
      FROM progressive_remote_report_sources source JOIN registered_remote_solvers owner ON owner.id=source.sim_job_id
      WHERE source.sequence=1`);
    await transaction.execute(sql`INSERT INTO progressive_historical_raw_archives
      (sim_job_id,sequence,point_content_signature,report_signature,solver_id,source_instance_id,promise_id,
        assignment_signature,stop_signature,stored_sha256,stored_bytes,tar_sha256,tar_bytes,manifest_sha256,manifest_bytes,
        manifest_set_sha256,bundled_file_count,zstd_level,bucket,object_key,generation,crc32c,verified_at)
      SELECT source.sim_job_id,1,source.point_content_signature,repeat('d',64),owner.id,owner.instance_id,owner.id,
        repeat('a',64),repeat('c',64),repeat('f',64),100,repeat('f',64),200,repeat('f',64),20,
        repeat('f',64),1,10,'r39-fixture','solver-evidence/v1/sha256/ff/'||repeat('f',64)||'.tar.zst','1','AAAAAA==',timestamptz '2000-01-01'
      FROM progressive_remote_report_sources source JOIN registered_remote_solvers owner ON owner.id=source.sim_job_id
      WHERE source.sequence=1`);
    const historicalRawBefore = await transaction.execute(sql`SELECT * FROM progressive_historical_raw_archives
      ORDER BY sim_job_id,point_content_signature`);
    expect(historicalRawBefore).toHaveLength(4);
    const rawBefore = await transaction.execute(sql`SELECT * FROM result_attempts ORDER BY id`);
    const reportsBefore = await transaction.execute(sql`SELECT * FROM progressive_remote_report_obligations ORDER BY sim_job_id,sequence,missing_side`);
    const baseline = await selectSettlementJobs(transaction);
    expect(baseline).toHaveLength(128);
    const history = await transaction.execute(sql`SELECT id FROM automatic_jobs WHERE kind='history' ORDER BY ordinal`);
    const historyIds = history.map((row) => String(row.id));
    const closedIds = (await transaction.execute(sql`SELECT id FROM automatic_jobs WHERE kind='closed' ORDER BY id`)).map((row) => String(row.id));
    const reportLimit = pressured ? 48 : 8;
    const terminalLimit = pressured ? 32 : 8;
    const selection = () => selectProgressiveRemoteProgressJobs(transaction as unknown as DB, undefined, reportLimit, { automatic: true });
    const first = await selection();
    expect(first.jobs).toHaveLength(64);
    expect([...first.jobs,...first.terminalJobs].every((row) => typeof row.review_started_at==="string")).toBe(true);
    // Keep the exact PG timestamp string across drivers, without rounding to
    // JavaScript milliseconds or passing a native Date back into raw SQL.
    for (const query of [progressiveReportJobsSql(undefined, reportLimit, { automatic: true }),
      progressiveSettlementJobsSql(undefined, { automatic: true })]) {
      const [snapshot] = await transaction.execute(sql`SELECT pg_typeof(review_started_at)::text AS type
        FROM (${query}) selected LIMIT 1`);
      expect(snapshot.type).toBe("text");
    }
    expect(first.terminalJobs).toHaveLength(128);
    expect(first.terminalJobs.filter((row) => row.historical_only).map((row) => row.sim_job_id)).toEqual(historyIds.slice(0,2));
    expect(first.terminalJobs.slice(4,6).map((row) => String(row.sim_job_id)).sort()).toEqual(closedIds);
    expect(first.terminalJobs.slice(6,8).map((row) => row.sim_job_id)).toEqual(historyIds.slice(0,2));
    expect(new Set(first.terminalJobs.map((row) => row.sim_job_id)).size).toBe(128);
    await cancelledHistorySnapshots(transaction as unknown as DB, closedIds);
    const closedOverlap = new Error("Restore retained-ready publication overlap");
    await expect(transaction.transaction(async (nested) => {
      await nested.execute(sql`UPDATE result_attempts SET status='done',valid_for_polar=true
        WHERE id IN (SELECT id FROM automatic_jobs WHERE kind='closed')`);
      await nested.execute(sql`INSERT INTO results SELECT id,NULL,timestamptz '2000-01-01' FROM automatic_jobs WHERE kind='closed'`);
      await nested.execute(sql`INSERT INTO result_classifications SELECT id,'accepted',timestamptz '2000-01-01' FROM automatic_jobs WHERE kind='closed'`);
      const { terminalJobs } = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(terminalJobs.slice(4,6).map((row) => String(row.sim_job_id)).sort()).toEqual(closedIds);
      expect(terminalJobs.filter((row) => closedIds.includes(String(row.sim_job_id))).every((row) => row.historical_only===false)).toBe(true);
      expect(terminalJobs.filter((row) => row.historical_only)).toHaveLength(2);
      expect(new Set(terminalJobs.map((row) => row.sim_job_id)).size).toBe(128);
      throw closedOverlap;
    })).rejects.toBe(closedOverlap);
    const [pressure] = await transaction.execute(progressiveReportPressureSql());
    expect(progressiveReportBackpressureIsActive(Number(pressure.pending_reports),Number(pressure.pending_terminal_jobs),Number(pressure.oldest_terminal_age_ms))).toBe(pressured);
    const manualIds = historyIds.slice(0,32);
    const manual = await selectProgressiveRemoteProgressJobs(transaction as unknown as DB, manualIds, reportLimit, { automatic: true });
    expect(manual.terminalJobs).toEqual(await transaction.execute(previousProgressiveSettlementJobsSql(manualIds)));
    expect(manual.terminalJobs).toHaveLength(32);
    expect(await selectSettlementJobs(transaction)).toEqual(baseline);
    const expectedProcessed = [...first.jobs.slice(0,reportLimit),...first.terminalJobs.slice(0,terminalLimit)];
    expect(new Set(expectedProcessed.map((row) => row.sim_job_id)).size).toBe(expectedProcessed.length);
    expect(new Set(expectedProcessed.map((row) => row.campaign_id)).size).toBe(2);
    expect(activeReconcileConcurrency()).toBeGreaterThan(1);
    let releaseOverlap!: () => void;
    const overlap = new Promise<void>((resolve) => { releaseOverlap = resolve; });
    let overlapFailure: Error | undefined;
    const overlapTimeout = setTimeout(() => {
      overlapFailure = new Error("Campaign preflight reads did not overlap within five seconds");
      releaseOverlap();
    }, 5_000);
    const dialect = new PgDialect();
    const campaignByExecution = new Map(expectedProcessed.map((row) => [String(row.sim_job_id),String(row.campaign_id)]));
    const reviewCampaigns = new Set<string>();
    const reviewBackends: number[] = [];
    let writeTransactions = 0;
    const reviewDb = {
      execute: async (statement: SQL) => {
        const query = dialect.sqlToQuery(statement);
        const campaignId = query.params.length === 1 ? campaignByExecution.get(String(query.params[0])) : undefined;
        // Invalid envelopes are rejected during preparation, before any write
        // transaction. Observe each campaign's first real job-scoped SELECT;
        // projection/whitespace changes must not turn this into a SQL-text mock.
        if (campaignId && /^\s*SELECT\b/i.test(query.sql) && !reviewCampaigns.has(campaignId)) {
          reviewCampaigns.add(campaignId);
          return transaction.transaction(async (connection) => {
            const [backend] = await connection.execute(sql`SELECT pg_backend_pid() AS pid,
              current_setting('search_path') AS search_path,current_schema() AS fixture_schema,
              pg_my_temp_schema() AS temp_schema,current_setting('transaction_read_only') AS read_only`);
            expect(backend).toMatchObject({ search_path: `${namespace},public`,fixture_schema: namespace,temp_schema: 0,read_only: "on" });
            reviewBackends.push(Number(backend.pid));
            // Hold both real reads open before either rejected proof.
            // One shared fixture connection cannot satisfy this rendezvous.
            if (reviewBackends.length === 2) {
              const [live] = await connection.execute(sql`SELECT count(*)::int AS count FROM pg_stat_activity
                WHERE pid IN (${reviewBackends[0]},${reviewBackends[1]})
                  AND datname=current_database() AND xact_start IS NOT NULL`);
              expect(live.count).toBe(2);
              clearTimeout(overlapTimeout);
              releaseOverlap();
            }
            await overlap;
            if (overlapFailure) throw overlapFailure;
            return connection.execute(statement);
          }, { accessMode: "read only" });
        }
        return transaction.execute(statement);
      },
      transaction: (run: Parameters<DB["transaction"]>[0], config?: Parameters<DB["transaction"]>[1]) => {
        if (config?.accessMode !== "read only") writeTransactions += 1;
        return transaction.transaction(run, config);
      },
    } as unknown as DB;
    let result: Awaited<ReturnType<typeof reconcileProgressiveRemoteProgress>>;
    try {
      result = await reconcileProgressiveRemoteProgress(reviewDb, { automatic: true });
      if (overlapFailure) throw overlapFailure;
    } finally {
      clearTimeout(overlapTimeout);
      releaseOverlap();
    }
    expect(new Set(reviewBackends).size).toBe(2);
    expect(reviewCampaigns).toEqual(new Set(expectedProcessed.map((row) => String(row.campaign_id))));
    expect(writeTransactions).toBe(0);
    expect(result).toMatchObject({ applied: 0,indexed: 0,stopped: 0,settled: 0,historicalSettled: 0,waiting: 0 });
    expect([...result.errors].sort((left, right) => left.executionId.localeCompare(right.executionId)))
      .toEqual(expectedProcessed.map((row) => ({ executionId: String(row.sim_job_id),
        reason: "Remote execution envelope version or shape differs" }))
        .sort((left, right) => left.executionId.localeCompare(right.executionId)));
    // Campaigns may finish concurrently; preserve report-first order within
    // each campaign and exact membership/counts across both campaign groups.
    for (const campaignId of new Set(expectedProcessed.map((row) => String(row.campaign_id)))) {
      const campaignIds = expectedProcessed.filter((row) => row.campaign_id===campaignId).map((row) => String(row.sim_job_id));
      expect(result.errors.filter((error) => campaignIds.includes(error.executionId)).map((error) => error.executionId)).toEqual(campaignIds);
    }
    const [reviewed] = await transaction.execute(sql`SELECT count(*)::int AS count FROM sim_jobs job JOIN automatic_jobs fixture USING(id)
      WHERE fixture.kind='history' AND job."polledAt">timestamptz '2002-01-01'`);
    expect(reviewed.count).toBe(2);
    // Failed proofs still rotate. Low/high cohorts and inactive campaigns share
    // one oldest-review order; all 48 remain reachable under either pressure.
    const seen = new Set(historyIds.slice(0,2));
    for (let pass=1;pass<24;pass+=1) {
      const { terminalJobs } = await selection();
      const historical = terminalJobs.filter((row) => row.historical_only);
      expect(historical.map((row) => row.sim_job_id)).toEqual(historyIds.slice(pass*2,pass*2+2));
      expect(terminalJobs.slice(0,terminalLimit).filter((row) => row.historical_only)).toHaveLength(2);
      expect(terminalJobs.slice(0,terminalLimit).filter((row) => closedIds.includes(String(row.sim_job_id)))).toHaveLength(2);
      for (const row of historical) {
        expect(seen.has(String(row.sim_job_id))).toBe(false);
        seen.add(String(row.sim_job_id));
        await transaction.execute(sql`UPDATE sim_jobs SET "polledAt"=${row.review_started_at}::timestamptz WHERE id=${row.sim_job_id}::uuid`);
      }
    }
    expect([...seen]).toEqual(historyIds);
    const afterRotation = await selection();
    expect(afterRotation.terminalJobs.filter((row) => historyIds.includes(String(row.sim_job_id)))).toEqual([]);
    expect(afterRotation.terminalJobs).toHaveLength(128);
    expect(afterRotation.terminalJobs.slice(4,6).map((row) => String(row.sim_job_id)).sort()).toEqual(closedIds);
    // Explicit scopes and supervised selection still see the exact legacy set
    // and order, including jobs that automatic history is now cooling down.
    const cooledManual = await selectProgressiveRemoteProgressJobs(transaction as unknown as DB, manualIds, reportLimit, { automatic: true });
    expect(cooledManual.terminalJobs).toEqual(await transaction.execute(previousProgressiveSettlementJobsSql(manualIds)));
    expect(cooledManual.terminalJobs).toHaveLength(32);
    expect(await selectSettlementJobs(transaction)).toHaveLength(128);
    const cooldown = new Error("Restore deterministic historical poll ages");
    await expect(transaction.transaction(async (nested) => {
      // PostgreSQL owns all ages: no sleeps or JavaScript clock rounding.
      await nested.execute(sql`UPDATE sim_jobs job
        SET "polledAt"=statement_timestamp()-interval '5 hours 59 minutes'+fixture.ordinal*interval '1 second'
        FROM automatic_jobs fixture WHERE fixture.id=job.id AND fixture.kind='history'`);
      const recent = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(recent.terminalJobs.filter((row) => historyIds.includes(String(row.sim_job_id)))).toEqual([]);
      expect(recent.terminalJobs).toHaveLength(128);
      expect(recent.terminalJobs.slice(4,6).map((row) => String(row.sim_job_id)).sort()).toEqual(closedIds);
      // The oldest due jobs belong to the high cohort/inactive campaign. A
      // younger low-cohort job at the cutoff must wait for that bounded head.
      await nested.execute(sql`UPDATE sim_jobs job SET "polledAt"=statement_timestamp()-
        CASE fixture.ordinal WHEN 47 THEN interval '8 hours' WHEN 48 THEN interval '7 hours' ELSE interval '6 hours' END
        FROM automatic_jobs fixture WHERE fixture.id=job.id AND fixture.kind='history' AND fixture.ordinal IN (3,47,48)`);
      for (const expected of [historyIds.slice(46,48),[historyIds[2]]]) {
        const due = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
        const historical = due.terminalJobs.filter((row) => row.historical_only);
        expect(historical.map((row) => row.sim_job_id)).toEqual(expected);
        expect(due.terminalJobs.slice(6,6+expected.length).map((row) => row.sim_job_id)).toEqual(expected);
        expect(due.terminalJobs.slice(0,terminalLimit).filter((row) => closedIds.includes(String(row.sim_job_id)))).toHaveLength(2);
        expect(due.terminalJobs).toHaveLength(128);
        expect(new Set(due.terminalJobs.map((row) => row.sim_job_id)).size).toBe(128);
        for (const row of historical)
          await nested.execute(sql`UPDATE sim_jobs SET "polledAt"=${row.review_started_at}::timestamptz WHERE id=${row.sim_job_id}::uuid`);
      }
      const drained = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(drained.terminalJobs.filter((row) => historyIds.includes(String(row.sim_job_id)))).toEqual([]);
      throw cooldown;
    })).rejects.toBe(cooldown);
    const retirementTouch = new Error("Restore idempotent promise retirement timestamp");
    await expect(transaction.transaction(async (nested) => {
      await nested.execute(sql`UPDATE sync_sweep_promises SET "updatedAt"=clock_timestamp() WHERE id=${historyIds[0]}::uuid`);
      const { terminalJobs } = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(terminalJobs.filter((row) => historyIds.includes(String(row.sim_job_id)))).toEqual([]);
      throw retirementTouch;
    })).rejects.toBe(retirementTouch);
    // Inspect independent urgent reasons without hiding a late/high-cohort job
    // behind the separate 128-row selection cap.
    await transaction.execute(sql`UPDATE sim_jobs SET status='running' WHERE id IN (SELECT id FROM automatic_jobs WHERE kind='urgent')`);
    const probeId = historyIds[46];
    const cases = [
      sql`UPDATE sim_jobs SET "polledAt"=NULL WHERE id=${probeId}::uuid`,
      sql`UPDATE sim_jobs SET status='ingesting' WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE sim_job_id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_units SET state='leased',lease_token=id,lease_until=timestamptz '2000-01-01' WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_units SET state='blocked' WHERE id=${probeId}::uuid`,
      sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${probeId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token='live',ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${probeId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token='indefinite' WHERE id=${probeId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token='newly-expired',ingest_lease_expires_at=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_units SET state='leased',lease_token=md5('other-owner')::uuid,lease_until=clock_timestamp()+interval '1 hour' WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_units SET lease_owner='unverified-owner' WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_execution_stops SET proof=jsonb_set(proof,'{remaining}','["solver"]'::jsonb) WHERE sim_job_id=${probeId}::uuid`,
      sql`UPDATE progressive_cfd_execution_stops SET acknowledged_at=clock_timestamp() WHERE sim_job_id=${probeId}::uuid`,
      sql`INSERT INTO progressive_remote_report_sources VALUES(${probeId}::uuid,1,'unknown-physical')`,
      sql`UPDATE sim_jobs SET "updatedAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE sim_jobs SET "finishedAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE sync_sweep_promises SET "cancelledAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE sync_sweep_promises SET "expiredAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE sync_sweep_promises SET "fulfilledAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`UPDATE progressive_remote_evidence_receipts SET received_at=clock_timestamp() WHERE sim_job_id=${probeId}::uuid`,
      sql`INSERT INTO progressive_remote_diagnostic_receipts VALUES(${probeId}::uuid,'physical',clock_timestamp())`,
      sql`UPDATE progressive_remote_progress_receipts SET applied_at=clock_timestamp() WHERE sim_job_id=${probeId}::uuid`,
      sql`UPDATE progressive_remote_report_inventories SET created_at=clock_timestamp() WHERE sim_job_id=${probeId}::uuid`,
      sql`UPDATE result_attempts SET "createdAt"=clock_timestamp() WHERE sim_job_id=${probeId}::uuid`,
      sql`UPDATE result_classifications SET "updatedAt"=clock_timestamp() WHERE result_attempt_id=${probeId}::uuid`,
      sql`UPDATE results SET "updatedAt"=clock_timestamp() WHERE id=${probeId}::uuid`,
      sql`INSERT INTO solver_evidence_archives VALUES(${probeId}::uuid,'current',clock_timestamp(),NULL)`,
      sql`INSERT INTO solver_evidence_artifacts VALUES(${probeId}::uuid,clock_timestamp())`,
      sql`INSERT INTO result_media VALUES(${probeId}::uuid,${probeId}::uuid,${probeId}::uuid,clock_timestamp())`,
      sql`INSERT INTO result_media_repairs VALUES(${probeId}::uuid,clock_timestamp())`,
      sql`INSERT INTO result_review_verdicts VALUES(${probeId}::uuid,${probeId}::uuid,'defer',clock_timestamp(),timestamptz '2000-01-01')`,
    ].map((mutation) => [mutation]);
    cases.push([
      sql`INSERT INTO progressive_remote_reports VALUES(${probeId}::uuid,2,clock_timestamp())`,
      sql`INSERT INTO progressive_remote_progress_receipts VALUES(${probeId}::uuid,2,timestamptz '2000-01-01')`,
      sql`INSERT INTO progressive_remote_report_inventories VALUES(${probeId}::uuid,2,timestamptz '2000-01-01')`,
    ],[
      sql`INSERT INTO result_media VALUES(${probeId}::uuid,${probeId}::uuid,${probeId}::uuid,timestamptz '2000-01-01')`,
      sql`INSERT INTO result_media_storage_bindings VALUES(${probeId}::uuid,clock_timestamp())`,
    ],[
      sql`INSERT INTO result_attempts VALUES(md5('r38-fresh-raw')::uuid,${probeId}::uuid,${probeId}::uuid,'done',true,clock_timestamp())`,
      sql`INSERT INTO progressive_remote_report_sources VALUES(${probeId}::uuid,1,'new-physical')`,
      sql`INSERT INTO progressive_remote_evidence_receipts VALUES(${probeId}::uuid,false,'new-physical',md5('r38-fresh-raw')::uuid,clock_timestamp())`,
    ]);
    for (const mutations of cases) {
      const restore = new Error("Restore independent automatic urgency");
      await expect(transaction.transaction(async (nested) => {
        for (const mutation of mutations) await nested.execute(mutation);
        const selected = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
        const matched = selected.terminalJobs.filter((row) => row.sim_job_id===probeId);
        expect(matched).toMatchObject([{ sim_job_id: probeId,historical_only: false }]);
        expect(matched).toHaveLength(1);
        expect(selected.terminalJobs.filter((row) => row.historical_only)).toEqual([]);
        throw restore;
      })).rejects.toBe(restore);
    }
    const rawProbeId = historyIds[0];
    const rawCases: Array<[string, ReturnType<typeof sql>[]]> = [
      ["overlap cannot cover a missing distinct point", [sql`DELETE FROM progressive_historical_raw_archives
        WHERE sim_job_id=${rawProbeId}::uuid AND point_content_signature=repeat('b',64)`]],
      ["receipt needs its own exact source sequence", [sql`UPDATE progressive_historical_raw_archives
        SET sequence=3,report_signature=repeat('e',64) WHERE sim_job_id=${rawProbeId}::uuid AND point_content_signature=repeat('b',64)`]],
      ["receipt report pin", [sql`UPDATE progressive_historical_raw_archives SET report_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["receipt assignment pin", [sql`UPDATE progressive_historical_raw_archives SET assignment_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["receipt solver pin", [sql`UPDATE progressive_historical_raw_archives SET solver_id=${historyIds[1]}::uuid WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["receipt promise pin", [sql`UPDATE progressive_historical_raw_archives SET promise_id=${historyIds[1]}::uuid WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["receipt instance pin", [sql`UPDATE progressive_historical_raw_archives SET source_instance_id='foreign' WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["receipt stop pin", [sql`UPDATE progressive_historical_raw_archives SET stop_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["acknowledged stop pin", [sql`UPDATE progressive_cfd_execution_stops SET proof_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["dispatch envelope pin", [sql`UPDATE progressive_remote_dispatches SET envelope=jsonb_set(envelope,'{contentSignature}',to_jsonb(repeat('f',64))) WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["promise instance pin", [sql`UPDATE sync_sweep_promises SET source_instance_id='foreign' WHERE id=${rawProbeId}::uuid`]],
      ["promise solver pin", [sql`UPDATE sync_sweep_promises SET request_payload=jsonb_build_object('solverId',${historyIds[1]}::text) WHERE id=${rawProbeId}::uuid`]],
      ["registered instance pin", [sql`UPDATE registered_remote_solvers SET instance_id='foreign' WHERE id=${rawProbeId}::uuid`]],
      ["revoked owner", [sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${rawProbeId}::uuid`]],
      ["unretired promise", [sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${rawProbeId}::uuid`]],
      ["different closed scope", [sql`UPDATE sync_sweep_promises SET status='fulfilled' WHERE id=${rawProbeId}::uuid`]],
      ["running attempt", [sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["live unit lease", [sql`UPDATE progressive_cfd_units SET lease_owner='racing-owner' WHERE id=${rawProbeId}::uuid`]],
      ["live ingestion lease", [sql`UPDATE sim_jobs SET ingest_lease_token='racing-owner',ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${rawProbeId}::uuid`]],
      ["new attempt activity", [sql`UPDATE progressive_cfd_attempts SET started_at=clock_timestamp() WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["new attempt finish", [sql`UPDATE progressive_cfd_attempts SET finished_at=clock_timestamp() WHERE sim_job_id=${rawProbeId}::uuid`]],
      ["new raw custody", [sql`UPDATE progressive_historical_raw_archives SET verified_at=clock_timestamp()
        WHERE sim_job_id=${rawProbeId}::uuid AND point_content_signature=repeat('b',64)`]],
      ["new overlapping raw custody", [sql`UPDATE progressive_historical_raw_archives SET verified_at=clock_timestamp()
        WHERE sim_job_id=${rawProbeId}::uuid AND point_content_signature=repeat('a',64)`]],
      ["repeated source angle drift", [sql`UPDATE progressive_remote_report_sources SET aoa_deg=99
        WHERE sim_job_id=${rawProbeId}::uuid AND sequence=2 AND point_content_signature=repeat('b',64)`]],
      ["repeated source case drift", [sql`UPDATE progressive_remote_report_sources SET case_slug='foreign'
        WHERE sim_job_id=${rawProbeId}::uuid AND sequence=2 AND point_content_signature=repeat('b',64)`]],
    ];
    for (const sequence of [1,2]) {
      rawCases.push(
        [`inventory signature at sequence ${sequence}`, [sql`UPDATE progressive_remote_report_inventories
          SET report_content_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid AND sequence=${sequence}`]],
        [`progress signature at sequence ${sequence}`, [sql`UPDATE progressive_remote_progress_receipts
          SET content_signature=repeat('f',64) WHERE sim_job_id=${rawProbeId}::uuid AND sequence=${sequence}`]],
      );
      for (const field of ["executionId","solverId","promiseId","assignmentSignature","sequence","status"]) {
        rawCases.push([`report owner ${field} at sequence ${sequence}`, [sql`UPDATE progressive_remote_reports
          SET report=report||jsonb_build_object(${field}::text,'foreign'::text)
          WHERE sim_job_id=${rawProbeId}::uuid AND sequence=${sequence}`]]);
      }
    }
    for (const [name, mutations] of rawCases) {
      const restore = new Error(`Restore historical raw urgency: ${name}`);
      await expect(transaction.transaction(async (nested) => {
        for (const mutation of mutations) await nested.execute(mutation);
        const selected = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
        expect(selected.terminalJobs.filter((row) => row.sim_job_id===rawProbeId), name)
          .toMatchObject([{ sim_job_id: rawProbeId,historical_only: false }]);
        expect(selected.terminalJobs.filter((row) => row.historical_only)).toEqual([]);
        throw restore;
      })).rejects.toBe(restore);
    }
    for (const table of ["progressive_remote_report_inventories","progressive_remote_progress_receipts"]) {
      const restore = new Error(`Restore missing historical raw acknowledgement: ${table}`);
      await expect(transaction.transaction(async (nested) => {
        await nested.execute(sql`DELETE FROM ${sql.identifier(table)} WHERE sim_job_id=${rawProbeId}::uuid AND sequence=1`);
        const selected = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
        expect(selected.jobs.slice(0,reportLimit).filter((row) => row.sim_job_id===rawProbeId)).toHaveLength(1);
        expect(selected.terminalJobs.filter((row) => row.sim_job_id===rawProbeId)).toEqual([]);
        throw restore;
      })).rejects.toBe(restore);
    }
    const rawRace = new Error("Restore raw custody arriving during a review");
    await expect(transaction.transaction(async (nested) => {
      await nested.execute(sql`UPDATE sim_jobs SET "polledAt"=statement_timestamp()-interval '6 hours' WHERE id=${rawProbeId}::uuid`);
      const { terminalJobs: before } = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      const reviewed = before.find((row) => row.sim_job_id===rawProbeId)!;
      expect(reviewed.historical_only).toBe(true);
      await nested.execute(sql`UPDATE progressive_historical_raw_archives SET verified_at=clock_timestamp()
        WHERE sim_job_id=${rawProbeId}::uuid AND point_content_signature=repeat('b',64)`);
      // Reconciliation records the selection's start, not its later finish.
      // A receipt racing that review must be urgent on the following pass.
      await nested.execute(sql`UPDATE sim_jobs SET "polledAt"=${reviewed.review_started_at}::timestamptz WHERE id=${rawProbeId}::uuid`);
      const { terminalJobs: after } = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(after.filter((row) => row.sim_job_id===rawProbeId)).toMatchObject([{ sim_job_id: rawProbeId,historical_only: false }]);
      throw rawRace;
    })).rejects.toBe(rawRace);
    const newReport = new Error("Restore a new unapplied historical report");
    await expect(transaction.transaction(async (nested) => {
      await nested.execute(sql`INSERT INTO progressive_remote_progress_receipts
        SELECT id,1,clock_timestamp() FROM automatic_jobs WHERE kind='report' AND ordinal<=8`);
      await nested.execute(sql`INSERT INTO progressive_remote_report_inventories
        SELECT id,1,clock_timestamp() FROM automatic_jobs WHERE kind='report' AND ordinal<=8`);
      await nested.execute(sql`INSERT INTO progressive_remote_reports VALUES(${probeId}::uuid,2,clock_timestamp())`);
      const selected = await selectProgressiveRemoteProgressJobs(nested as unknown as DB, undefined, reportLimit, { automatic: true });
      expect(selected.jobs.slice(0,reportLimit).filter((row) => row.sim_job_id===probeId)).toHaveLength(1);
      expect(selected.terminalJobs.filter((row) => row.sim_job_id===probeId)).toEqual([]);
      throw newReport;
    })).rejects.toBe(newReport);
    expect(await transaction.execute(sql`SELECT * FROM result_attempts ORDER BY id`)).toEqual(rawBefore);
    expect(await transaction.execute(sql`SELECT * FROM progressive_remote_report_obligations ORDER BY sim_job_id,sequence,missing_side`)).toEqual(reportsBefore);
    expect(await transaction.execute(sql`SELECT * FROM progressive_historical_raw_archives
      ORDER BY sim_job_id,point_content_signature`)).toEqual(historicalRawBefore);
    expect(await transaction.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id IN (${historyIds[0]}::uuid,${historyIds[1]}::uuid)`))
      .toEqual([{ ingestedAt: null },{ ingestedAt: null }]);
  } finally {
    try {
      await pooled.sql.end({ timeout: 5 });
    } finally {
      await client.db.execute(sql`DROP SCHEMA ${sql.identifier(namespace)} CASCADE`);
    }
  }
},30_000);

it("selects closed terminal jobs with retained evidence for classification settlement", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE fixture_storage_jobs ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant FROM unnest(ARRAY['retained','unretained','stored-closed',
        'stored-closed-2','stored-high','stored-inactive','stored-live-ingest','stored-indefinite-ingest',
        'stored-ingested','stored-pending','stored-running','stored-no-stop','stored-wrong-stop','stored-live-proof',
        'stored-unretained','stored-no-archive','stored-unapplied','stored-wrong-dispatch','stored-foreign-request']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_campaigns ON COMMIT DROP AS
      SELECT md5('campaign')::uuid AS id,'active'::text AS status`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,md5('campaign')::uuid AS campaign_id,id::text AS engine_job_id,
        CASE WHEN variant='stored-pending' THEN 'pending' WHEN variant='stored-running' THEN 'running'
          WHEN variant LIKE 'stored-%' THEN 'cancelled' ELSE 'done' END AS status,'completed'::text AS engine_state,
        CASE WHEN variant='stored-ingested' THEN clock_timestamp() END AS "ingestedAt",
        CASE WHEN variant IN ('stored-live-ingest','stored-indefinite-ingest') THEN 'current-ingestion-owner' END AS ingest_lease_token,
        CASE WHEN variant='stored-live-ingest' THEN clock_timestamp()+interval '1 hour' END AS ingest_lease_expires_at,
        jsonb_build_object('progressive',jsonb_build_object('executionId',id),'engineRequest','{}'::jsonb) AS request_payload,
        clock_timestamp()-interval '1 hour' AS "updatedAt",
        clock_timestamp()-interval '1 hour' AS "polledAt"
      FROM fixture_storage_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id,id AS promise_id,id AS solver_id,
        jsonb_build_object('solverId',id,'promiseId',id,'scope',request_payload->'progressive','request','{}'::jsonb) AS envelope
      FROM sim_jobs`);
    await transaction.execute(sql`UPDATE progressive_remote_dispatches SET envelope=jsonb_set(envelope,'{solverId}','"foreign"'::jsonb)
      WHERE sim_job_id=md5('stored-wrong-dispatch')::uuid`);
    await transaction.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest}','{"foreign":true}'::jsonb)
      WHERE id=md5('stored-foreign-request')::uuid`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,'expired'::text AS status FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,1::bigint AS sequence,clock_timestamp() AS received_at FROM sim_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories (
      sim_job_id uuid,sequence bigint
    ) ON COMMIT DROP`);
    await installReportObligationsFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_evidence_receipts (
      sim_job_id uuid,storage_only boolean,point_content_signature text,result_attempt_id uuid
    ) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts
      SELECT id,1 FROM fixture_storage_jobs WHERE variant NOT IN ('unretained','stored-unapplied')`);
    await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories
      SELECT id,1 FROM fixture_storage_jobs WHERE variant<>'unretained'`);
    await transaction.execute(sql`INSERT INTO progressive_remote_evidence_receipts
      SELECT id,variant LIKE 'stored-%','physical',md5(variant||'-attempt')::uuid
      FROM fixture_storage_jobs WHERE variant<>'unretained'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_sources ON COMMIT DROP AS
      SELECT id AS sim_job_id,'physical'::text AS point_content_signature FROM fixture_storage_jobs
      UNION ALL SELECT id,'diagnostic' FROM fixture_storage_jobs WHERE variant LIKE 'stored-%'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_diagnostic_receipts ON COMMIT DROP AS
      SELECT id AS sim_job_id,'diagnostic'::text AS point_content_signature FROM fixture_storage_jobs
      WHERE variant LIKE 'stored-%' AND variant<>'stored-unretained'`);
    await transaction.execute(sql`CREATE TEMP TABLE solver_evidence_archives ON COMMIT DROP AS
      SELECT md5(variant||'-attempt')::uuid AS result_attempt_id,'current'::text AS state
      FROM fixture_storage_jobs WHERE variant<>'stored-no-archive'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_execution_stops (
      sim_job_id uuid,engine_job_id text,proof jsonb
    ) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
      SELECT id,id::text,jsonb_build_object('job_id',CASE WHEN variant='stored-wrong-stop' THEN 'foreign' ELSE id::text END,
        'execution_stopped',true,'producer_stopped',variant<>'stored-live-proof','namespace_verified',true,'remaining','[]'::jsonb)
      FROM fixture_storage_jobs WHERE variant<>'stored-no-stop'`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts (
      id uuid,result_id uuid,sim_job_id uuid,status text,valid_for_polar boolean
    ) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO result_attempts
      VALUES (md5('retained-attempt')::uuid,md5('retained-result')::uuid,md5('retained')::uuid,'done',true),
        (md5('unretained-attempt')::uuid,md5('unretained-result')::uuid,md5('unretained')::uuid,'done',true)`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts (
      token uuid,sim_job_id uuid,outcome text,unit_id uuid,started_at timestamptz
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_units (
      id uuid,work_id uuid,state text,lease_token uuid,lease_until timestamptz
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_work (
      id uuid,generation_id uuid,target_id uuid
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_generation_cohort_targets (
      generation_id uuid,target_id uuid,cohort text
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE results (
      id uuid,current_result_attempt_id uuid,sim_job_id uuid
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE result_classifications (
      result_attempt_id uuid,state text
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE result_review_verdicts (
      id uuid,result_id uuid,verdict text,"revokedAt" timestamptz,"createdAt" timestamptz
    ) ON COMMIT DROP`);
    const beforePlan = await transaction.execute(sql`EXPLAIN (FORMAT JSON) ${progressiveSettlementJobsSql()}`);
    await analyzeSelectionFixture(transaction);
    const afterPlan = await transaction.execute(sql`EXPLAIN (FORMAT JSON) ${progressiveSettlementJobsSql()}`);
    console.info("settlement-fixture-plans", JSON.stringify([beforePlan,afterPlan].map((rows) => {
      const [plan] = rows[0]["QUERY PLAN"] as Array<{ Plan: { "Total Cost": number }; JIT?: unknown }>;
      return { cost: plan.Plan["Total Cost"], jit: plan.JIT ?? null };
    })));
    // Success restores both possible caller settings, including a nested
    // savepoint; a release of that savepoint alone would leak SET LOCAL.
    for (const jit of ["on", "off"]) {
      await transaction.execute(sql`SELECT set_config('jit', ${jit}, true)`);
      await selectSettlementJobs(transaction);
    }
    await transaction.execute(sql`SET LOCAL jit = on`);
    await transaction.execute(sql`ALTER TABLE pg_temp.sim_jobs RENAME COLUMN engine_state TO unavailable_column`);
    await expect(selectProgressiveRemoteProgressJobs(transaction as unknown as DB)).rejects.toThrow();
    expect(await transaction.execute(sql`SHOW jit`)).toMatchObject([{ jit: "on" }]);
    await transaction.execute(sql`ALTER TABLE pg_temp.sim_jobs RENAME COLUMN unavailable_column TO engine_state`);
    const selected = await selectSettlementJobs(transaction);
    const [{ id: retainedId }, { id: unretainedId }] =
      await transaction.execute(
        sql`SELECT md5('retained')::uuid AS id UNION ALL SELECT md5('unretained')::uuid AS id`,
      );
    expect(selected.map((row) => row.sim_job_id)).toContain(
      retainedId,
    );
    expect(selected.map((row) => row.sim_job_id)).not.toContain(
      unretainedId,
    );
    const variants = await transaction.execute(sql`SELECT variant FROM fixture_storage_jobs
      WHERE id IN (${sql.join(selected.map((row) => sql`${row.sim_job_id}::uuid`), sql`, `)}) ORDER BY variant`);
    expect(variants.map((row) => row.variant)).toEqual(["retained", "stored-closed", "stored-closed-2", "stored-high", "stored-inactive"]);
    await transaction.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp() WHERE id=md5('stored-closed')::uuid`);
    const [closed] = await transaction.execute(sql`SELECT id FROM fixture_storage_jobs WHERE variant='stored-closed'`);
    expect(await selectSettlementJobs(transaction, [String(closed.id)])).toEqual([]);
    await transaction.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=md5('stored-closed')::uuid`);
    await transaction.execute(sql`INSERT INTO sim_jobs(id,campaign_id,engine_job_id,status,engine_state,"updatedAt","polledAt",request_payload)
      SELECT md5('unfinished-'||ordinal)::uuid,md5('campaign')::uuid,md5('unfinished-'||ordinal),
        'ingesting','failed',timestamptz '2020-01-01',timestamptz '2020-01-01','{}'::jsonb
      FROM generate_series(1,160) ordinal`);
    await transaction.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,envelope)
      SELECT id,id,id,'{}'::jsonb FROM sim_jobs WHERE status='ingesting'`);
    await transaction.execute(sql`INSERT INTO sync_sweep_promises SELECT id,'active' FROM sim_jobs WHERE status='ingesting'`);
    await transaction.execute(sql`INSERT INTO sim_campaigns VALUES (md5('inactive-campaign')::uuid,'complete')`);
    await transaction.execute(sql`UPDATE sim_jobs SET campaign_id=md5('inactive-campaign')::uuid WHERE id=md5('stored-inactive')::uuid`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_units(id,work_id) SELECT id,id FROM sim_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_work SELECT id,md5('generation')::uuid,id FROM sim_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_generation_cohort_targets
      SELECT md5('generation')::uuid,id,CASE WHEN id=md5('stored-high')::uuid THEN 'high' ELSE 'low' END FROM sim_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
      SELECT id,id,'failed',id,timestamptz '2020-01-01' FROM sim_jobs`);
    await analyzeSelectionFixture(transaction);
    const readyRows = await transaction.execute(sql`SELECT id FROM fixture_storage_jobs WHERE variant IN ('stored-closed','stored-closed-2')`);
    const readyIds = readyRows.map((row) => String(row.id));
    const unfinishedRows = await transaction.execute(sql`SELECT id FROM sim_jobs WHERE status='ingesting' ORDER BY id`);
    const unfinishedIds = new Set(unfinishedRows.map((row) => String(row.id)));
    // One stopped job can satisfy several reasons at once. It must keep its
    // closed-lane position exactly once, even with multiple expired units.
    const overlapProbe = new Error("Restore overlapping settlement reasons");
    await transaction.transaction(async (nested) => {
      const overlapId = readyIds[0];
      const clockId = readyIds[1];
      const rawId = randomUUID();
      const resultId = randomUUID();
      const secondUnit = randomUUID();
      await nested.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running'
        WHERE sim_job_id=${overlapId}::uuid`);
      await nested.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=id,
        lease_until=clock_timestamp()-interval '1 second' WHERE id=${overlapId}::uuid`);
      await nested.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,state,lease_token,lease_until)
        VALUES (${secondUnit}::uuid,${overlapId}::uuid,'leased',${secondUnit}::uuid,clock_timestamp()-interval '1 second')`);
      await nested.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
        VALUES (${secondUnit}::uuid,${overlapId}::uuid,'running',${secondUnit}::uuid,timestamptz '2020-01-01')`);
      await nested.execute(sql`INSERT INTO results(id,current_result_attempt_id,sim_job_id)
        VALUES (${resultId}::uuid,NULL,${overlapId}::uuid)`);
      await nested.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,status,valid_for_polar)
        VALUES (${rawId}::uuid,${resultId}::uuid,${overlapId}::uuid,'done',true)`);
      await nested.execute(sql`INSERT INTO result_classifications VALUES (${rawId}::uuid,'accepted')`);
      await nested.execute(sql`INSERT INTO progressive_remote_evidence_receipts
        VALUES (${overlapId}::uuid,false,'physical',${rawId}::uuid)`);
      const rawBefore = await nested.execute(sql`SELECT * FROM result_attempts WHERE id=${rawId}::uuid`);
      const scope = [unfinishedRows[0].id, overlapId].map(String);
      const overlapping = await selectSettlementJobs(nested, scope);
      expect(overlapping.map((row) => row.sim_job_id)).toEqual(scope);
      expect(overlapping.filter((row) => row.sim_job_id === overlapId)).toHaveLength(1);
      expect(await nested.execute(sql`SELECT * FROM result_attempts WHERE id=${rawId}::uuid`)).toEqual(rawBefore);

      // A long transaction must use the live wall clock for both kinds of
      // lease. Setting the deadline after transaction start catches now().
      await nested.execute(sql`UPDATE sim_jobs SET ingest_lease_token='clock-owner',
        ingest_lease_expires_at=clock_timestamp()+interval '1 day' WHERE id=${clockId}::uuid`);
      expect(await selectSettlementJobs(nested, [clockId])).toEqual([]);
      await nested.execute(sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()
        WHERE id=${clockId}::uuid`);
      const [ingestClock] = await nested.execute(sql`SELECT ingest_lease_expires_at>now() AS after_start,
        ingest_lease_expires_at<=clock_timestamp() AS due FROM sim_jobs WHERE id=${clockId}::uuid`);
      expect(ingestClock).toMatchObject({ after_start: true, due: true });
      expect(await selectSettlementJobs(nested, [clockId])).toHaveLength(1);
      await nested.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp() WHERE id=${clockId}::uuid`);
      await nested.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=id,
        lease_until=clock_timestamp()+interval '1 day' WHERE id=${clockId}::uuid`);
      expect(await selectSettlementJobs(nested, [clockId])).toEqual([]);
      await nested.execute(sql`UPDATE progressive_cfd_units SET lease_until=clock_timestamp()
        WHERE id=${clockId}::uuid`);
      const [unitClock] = await nested.execute(sql`SELECT lease_until>now() AS after_start,
        lease_until<=clock_timestamp() AS due FROM progressive_cfd_units WHERE id=${clockId}::uuid`);
      expect(unitClock).toMatchObject({ after_start: true, due: true });
      expect(await selectSettlementJobs(nested, [clockId])).toHaveLength(1);
      throw overlapProbe;
    }).catch((error) => { if (error !== overlapProbe) throw error; });
    for (let pass = 0; pass < 2; pass += 1) {
      const selected = await selectSettlementJobs(transaction);
      const selectedIds = selected.map((row) => String(row.sim_job_id));
      expect(selected).toHaveLength(128);
      expect(new Set(selectedIds).size).toBe(128);
      expect(selectedIds.slice(0,6).every((id) => unfinishedIds.has(id))).toBe(true);
      expect(selectedIds.slice(6,8).sort()).toEqual([...readyIds].sort());
      expect(selectedIds.every((id) => unfinishedIds.has(id) || readyIds.includes(id))).toBe(true);
      expect(selectedIds.slice(0,32).filter((id) => readyIds.includes(id))).toHaveLength(2);
      await transaction.execute(sql`UPDATE sim_jobs SET "polledAt"=clock_timestamp()
        WHERE id IN (${sql.join(selectedIds.slice(0,8).map((id) => sql`${id}::uuid`),sql`,`)})`);
    }
    const [high] = await transaction.execute(sql`SELECT id FROM fixture_storage_jobs WHERE variant='stored-high'`);
    const lowerCohortIds = [...unfinishedIds].slice(0,9);
    const mixedCohorts = await selectSettlementJobs(transaction, [...lowerCohortIds,String(high.id)]);
    expect(mixedCohorts.slice(0,9).every((row) => lowerCohortIds.includes(String(row.sim_job_id)))).toBe(true);
    expect(mixedCohorts[9].sim_job_id).toBe(high.id);
    const [inactive] = await transaction.execute(sql`SELECT id FROM fixture_storage_jobs WHERE variant='stored-inactive'`);
    const mixedCampaigns = await selectSettlementJobs(transaction, [...lowerCohortIds,String(inactive.id)]);
    expect(mixedCampaigns.slice(0,9).every((row) => lowerCohortIds.includes(String(row.sim_job_id)))).toBe(true);
    expect(mixedCampaigns[9].sim_job_id).toBe(inactive.id);
    const oneReady = await selectSettlementJobs(transaction, [...unfinishedIds,readyIds[0]]);
    expect(oneReady.slice(0,8).filter((row) => row.sim_job_id===readyIds[0])).toHaveLength(1);
    expect(oneReady.slice(0,8).filter((row) => unfinishedIds.has(String(row.sim_job_id)))).toHaveLength(7);
    await transaction.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp()
      WHERE id IN (${sql.join(readyIds.map((id) => sql`${id}::uuid`),sql`,`)})`);
    const noneReady = await selectSettlementJobs(transaction, [...unfinishedIds,...readyIds]);
    expect(noneReady).toHaveLength(128);
    expect(noneReady.every((row) => unfinishedIds.has(String(row.sim_job_id)))).toBe(true);
    await transaction.execute(sql`SET LOCAL jit = off`);
    // Closed history is not a bounded candidate prefix: new evidence can arrive
    // behind any number of older, already-ingested jobs.
    await transaction.execute(sql`INSERT INTO sim_jobs(id,campaign_id,engine_job_id,status,engine_state,
      "ingestedAt","updatedAt","polledAt",request_payload)
      SELECT md5('history-'||ordinal)::uuid,md5('campaign')::uuid,md5('history-'||ordinal),
        'done','completed',timestamptz '2020-01-01',timestamptz '2020-01-01',
        timestamptz '2020-01-01'+ordinal*interval '1 second','{}'::jsonb
      FROM generate_series(1,1024) ordinal`);
    await transaction.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,envelope)
      SELECT md5('history-'||ordinal)::uuid,md5('history-'||ordinal)::uuid,
        md5('history-'||ordinal)::uuid,'{}'::jsonb FROM generate_series(1,1024) ordinal`);
    await transaction.execute(sql`INSERT INTO sync_sweep_promises
      SELECT md5('history-'||ordinal)::uuid,'expired' FROM generate_series(1,1024) ordinal`);
    await analyzeSelectionFixture(transaction);
    const history =
      await transaction.execute(sql`SELECT md5('history-'||ordinal)::uuid AS id
      FROM generate_series(1,1024) ordinal`);
    const historyIds = history.map((row) => String(row.id));
    expect(await selectSettlementJobs(transaction, historyIds)).toEqual([]);
    const lateId = historyIds[1023];
    await transaction.execute(
      sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id) VALUES (${lateId}::uuid)`,
    );
    await transaction.execute(sql`INSERT INTO result_attempts(id,result_id,sim_job_id,status,valid_for_polar)
      VALUES (md5('late-attempt')::uuid,md5('late-result')::uuid,${lateId}::uuid,'done',false)`);
    await transaction.execute(sql`INSERT INTO progressive_remote_evidence_receipts(sim_job_id,storage_only)
      VALUES (${lateId}::uuid,false)`);
    const retainedByPreviousQuery = [{ sim_job_id: lateId, campaign_id: String(selected[0].campaign_id) }];
    const invalidBefore = await transaction.execute(sql`SELECT * FROM result_attempts WHERE sim_job_id=${lateId}::uuid`);
    // Already-ingested invalid-only history has no publication action. This
    // is the intentional eligibility delta from the frozen previous selector.
    expect(await selectSettlementJobs(transaction, historyIds, retainedByPreviousQuery)).toEqual([]);
    expect(await transaction.execute(sql`SELECT * FROM result_attempts WHERE sim_job_id=${lateId}::uuid`)).toEqual(invalidBefore);
    const obligationProbe = new Error("Restore invalid-only independent obligations");
    await transaction.transaction(async (nested) => {
      // Ingestion still owns invalid raw that has not been ingested yet.
      await nested.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${lateId}::uuid`);
      expect(await selectSettlementJobs(nested, [lateId])).toEqual(retainedByPreviousQuery);
      await nested.execute(sql`UPDATE sim_jobs SET "ingestedAt"=timestamptz '2020-01-01' WHERE id=${lateId}::uuid`);
      // Invalid raw must not suppress a stale lease or a cleared blocked unit.
      await nested.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,state,lease_token,lease_until)
        VALUES (${lateId}::uuid,${lateId}::uuid,'leased',${lateId}::uuid,clock_timestamp()-interval '1 second')`);
      await nested.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
        VALUES (${lateId}::uuid,${lateId}::uuid,'failed',${lateId}::uuid,timestamptz '2020-01-01')`);
      expect(await selectSettlementJobs(nested, [lateId])).toEqual(retainedByPreviousQuery);
      await nested.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_until=NULL
        WHERE id=${lateId}::uuid`);
      expect(await selectSettlementJobs(nested, [lateId])).toEqual(retainedByPreviousQuery);
      // A newer attempt still suppresses that old unit recovery reason.
      await nested.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
        VALUES (md5('late-new-owner')::uuid,md5('late-foreign-job')::uuid,'complete',${lateId}::uuid,timestamptz '2020-01-02')`);
      expect(await selectSettlementJobs(nested, [lateId], retainedByPreviousQuery)).toEqual([]);
      // A stale running flag and an active promise are independent reasons.
      await nested.execute(sql`UPDATE progressive_cfd_attempts SET outcome='running' WHERE token=${lateId}::uuid`);
      expect(await selectSettlementJobs(nested, [lateId])).toEqual(retainedByPreviousQuery);
      await nested.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed' WHERE token=${lateId}::uuid`);
      await nested.execute(sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${lateId}::uuid`);
      expect(await selectSettlementJobs(nested, [lateId])).toEqual(retainedByPreviousQuery);
      throw obligationProbe;
    }).catch((error) => { if (error !== obligationProbe) throw error; });
    // A potentially valid unclassified raw row retains the ingested job.
    await transaction.execute(sql`UPDATE result_attempts SET valid_for_polar=true WHERE sim_job_id=${lateId}::uuid`);
    expect(await selectSettlementJobs(transaction, historyIds)).toEqual(retainedByPreviousQuery);
    await transaction.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,received_at)
      VALUES (${lateId}::uuid,2,clock_timestamp()-interval '2 hours')`);
    expect(await selectSettlementJobs(transaction, historyIds)).toEqual([]);
    await transaction.execute(
      sql`INSERT INTO progressive_remote_progress_receipts VALUES (${lateId}::uuid,2)`,
    );
    expect(await selectSettlementJobs(transaction, historyIds)).toEqual([]);
    await transaction.execute(
      sql`INSERT INTO progressive_remote_report_inventories VALUES (${lateId}::uuid,2)`,
    );
    expect(
      (await selectSettlementJobs(transaction, historyIds)).map(
        (row) => row.sim_job_id,
      ),
    ).toEqual([lateId]);
    // Ingestion can finish before late evidence arrives. Classification releases
    // that history, while accepted evidence with a missing canonical point still
    // needs the independent publication repair path.
    await transaction.execute(sql`INSERT INTO result_classifications(result_attempt_id,state)
      VALUES (md5('late-attempt')::uuid,'rejected')`);
    expect(await selectSettlementJobs(transaction, historyIds, retainedByPreviousQuery)).toEqual([]);
    await transaction.execute(sql`UPDATE result_classifications SET state='accepted'
      WHERE result_attempt_id=md5('late-attempt')::uuid`);
    await transaction.execute(sql`UPDATE result_attempts SET valid_for_polar=true
      WHERE id=md5('late-attempt')::uuid`);
    await transaction.execute(sql`INSERT INTO results(id,current_result_attempt_id,sim_job_id)
      VALUES(md5('late-result')::uuid,md5('late-attempt')::uuid,${lateId}::uuid)`);
    expect(await selectSettlementJobs(transaction, historyIds, retainedByPreviousQuery)).toEqual([]);
    await transaction.execute(sql`UPDATE results SET current_result_attempt_id=NULL
      WHERE id=md5('late-result')::uuid`);
    expect((await selectSettlementJobs(transaction, historyIds)).map((row) => row.sim_job_id)).toEqual([lateId]);
  });
}, 30_000);

it("settles fulfilled and active jobs fairly while expired work keeps arriving", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE fixture_settlement_jobs ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant FROM unnest(ARRAY['fulfilled','active','unapplied','unindexed','executing','not-dispatched',
        'stopped-running','stopped-terminal','done-active','done-closed','done-closed-pointer-gap','done-closed-evidence']) variant
      UNION ALL SELECT md5('expired-'||ordinal)::uuid,'expired-'||ordinal FROM generate_series(1,160) ordinal
      UNION ALL SELECT md5('report-unapplied-'||ordinal)::uuid,'report-unapplied-'||ordinal FROM generate_series(1,24) ordinal
      UNION ALL SELECT md5('report-unindexed-'||ordinal)::uuid,'report-unindexed-'||ordinal FROM generate_series(1,24) ordinal`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_campaigns ON COMMIT DROP AS
      SELECT md5('campaign')::uuid AS id,'active'::text AS status`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,md5('campaign')::uuid AS campaign_id,
        NULL::text AS engine_job_id,NULL::timestamptz AS "ingestedAt",'{}'::jsonb AS request_payload,
        NULL::text AS ingest_lease_token,NULL::timestamptz AS ingest_lease_expires_at,
        CASE WHEN variant IN ('executing','stopped-running') THEN 'running'
          WHEN variant IN ('stopped-terminal','done-active','done-closed','done-closed-pointer-gap','done-closed-evidence') THEN 'done' ELSE 'ingesting' END AS status,
        CASE WHEN variant IN ('executing','stopped-running') THEN 'running' ELSE 'completed' END AS engine_state,
        clock_timestamp()-interval '2 days' AS "updatedAt",
        CASE WHEN variant<>'report-unapplied-1' THEN clock_timestamp()-CASE WHEN variant='fulfilled' THEN interval '1 day' ELSE interval '1 hour' END END AS "polledAt"
      FROM fixture_settlement_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE results ON COMMIT DROP AS
      SELECT md5('result-'||variant)::uuid AS id,NULL::uuid AS current_result_attempt_id
      FROM fixture_settlement_jobs WHERE variant IN ('done-closed-pointer-gap','done-closed-evidence')`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
      SELECT md5('attempt-'||variant)::uuid AS id,md5('result-'||variant)::uuid AS result_id,
        id AS sim_job_id,'done'::text AS status,true AS valid_for_polar
      FROM fixture_settlement_jobs WHERE variant IN ('done-closed-pointer-gap','done-closed-evidence')`);
    await transaction.execute(sql`CREATE TEMP TABLE result_classifications ON COMMIT DROP AS
      SELECT md5('attempt-'||variant)::uuid AS result_attempt_id,'accepted'::text AS state
      FROM fixture_settlement_jobs WHERE variant IN ('done-closed-pointer-gap','done-closed-evidence')`);
    await transaction.execute(sql`CREATE TEMP TABLE result_review_verdicts (
      id uuid, result_id uuid, verdict text, "revokedAt" timestamptz, "createdAt" timestamptz
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id,id AS promise_id,id AS solver_id,'{}'::jsonb AS envelope
      FROM fixture_settlement_jobs WHERE variant<>'not-dispatched'`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,CASE WHEN variant LIKE 'expired-%' THEN 'expired'
        WHEN variant IN ('fulfilled','stopped-terminal','done-closed') THEN 'fulfilled'
        WHEN variant IN ('done-closed-pointer-gap','done-closed-evidence') THEN 'expired' ELSE 'active' END AS status
      FROM fixture_settlement_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,1 AS sequence,
        CASE WHEN variant='report-unapplied-1' THEN timestamptz '2026-01-01T00:00:00Z'
          WHEN variant LIKE 'report-unapplied-%' THEN timestamptz '2026-01-02T00:00:00Z'
          ELSE timestamptz '2026-01-03T00:00:00Z' END AS received_at
      FROM fixture_settlement_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_progress_receipts ON COMMIT DROP AS
      SELECT id AS sim_job_id,1 AS sequence FROM fixture_settlement_jobs
      WHERE variant NOT IN ('unapplied','not-dispatched') AND variant NOT LIKE 'report-unapplied-%'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_report_inventories ON COMMIT DROP AS
      SELECT id AS sim_job_id,1 AS sequence FROM fixture_settlement_jobs
      WHERE variant<>'unindexed' AND variant NOT LIKE 'report-unindexed-%'`);
    await installReportObligationsFixture(transaction);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_evidence_receipts (
      sim_job_id uuid,sequence bigint,point_content_signature text,result_attempt_id uuid,
      remote_result_id uuid,remote_result_attempt_id uuid,received_at timestamptz,storage_only boolean
    ) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_remote_evidence_receipts
      SELECT md5('done-closed-evidence')::uuid,1,'signature',md5('attempt-done-closed-evidence')::uuid,
        md5('result-done-closed-evidence')::uuid,md5('attempt-done-closed-evidence')::uuid,clock_timestamp(),false`);
    await transaction.execute(
      sql`CREATE TEMP TABLE progressive_cfd_execution_stops (sim_job_id uuid,engine_job_id text,proof jsonb) ON COMMIT DROP`,
    );
    await transaction.execute(
      sql`CREATE TEMP TABLE progressive_cfd_units (id uuid,work_id uuid,state text,lease_token uuid,lease_until timestamptz) ON COMMIT DROP`,
    );
    await transaction.execute(
      sql`CREATE TEMP TABLE progressive_work (id uuid,generation_id uuid,target_id uuid) ON COMMIT DROP`,
    );
    await transaction.execute(
      sql`CREATE TEMP TABLE progressive_generation_cohort_targets (generation_id uuid,target_id uuid,cohort text) ON COMMIT DROP`,
    );
    await transaction.execute(
      sql`CREATE TEMP TABLE progressive_cfd_attempts (token uuid,sim_job_id uuid,outcome text,unit_id uuid,started_at timestamptz) ON COMMIT DROP`,
    );
    await transaction.execute(sql`INSERT INTO progressive_cfd_units
      SELECT id,id,
        CASE WHEN variant IN ('done-closed-pointer-gap','done-closed-evidence') THEN 'leased' END,
        CASE WHEN variant IN ('done-closed-pointer-gap','done-closed-evidence') THEN md5('attempt-'||variant)::uuid END,
        CASE WHEN variant IN ('done-closed-pointer-gap','done-closed-evidence') THEN clock_timestamp()-interval '1 hour' END
      FROM fixture_settlement_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_work
      SELECT id,md5('generation')::uuid,id FROM fixture_settlement_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_generation_cohort_targets
      SELECT md5('generation')::uuid,id,
        'high'
      FROM fixture_settlement_jobs`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_execution_stops
      SELECT id,NULL::text,NULL::jsonb FROM fixture_settlement_jobs WHERE variant IN ('stopped-running','stopped-terminal','done-closed-pointer-gap','done-closed-evidence')`);
    await transaction.execute(sql`INSERT INTO progressive_cfd_attempts
      SELECT md5('attempt-'||variant)::uuid,id,
        CASE WHEN variant='stopped-terminal' THEN 'complete'
          WHEN variant IN ('done-closed-pointer-gap','done-closed-evidence') THEN 'cancelled' ELSE 'running' END,
        id,clock_timestamp()-interval '2 hours'
      FROM fixture_settlement_jobs
      WHERE variant IN ('executing','stopped-running','stopped-terminal','done-closed-pointer-gap','done-closed-evidence')`);
    const expectedReports = () =>
      transaction.execute(sql`SELECT job.id AS sim_job_id,job.campaign_id
        FROM sim_jobs job JOIN fixture_settlement_jobs fixture ON fixture.id=job.id
        LEFT JOIN LATERAL (
          SELECT min(report.received_at) AS received_at
          FROM progressive_remote_reports report
          WHERE report.sim_job_id = job.id
            AND (NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
              WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
              OR NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
                WHERE inventory.sim_job_id = report.sim_job_id AND inventory.sequence = report.sequence))
        ) oldest ON true
        WHERE (fixture.variant IN ('unapplied','unindexed') OR fixture.variant LIKE 'report-%')
          AND (oldest.received_at IS NOT NULL OR (
            job.engine_job_id IS NULL AND job.status = 'pending'
            AND EXISTS (SELECT 1 FROM progressive_remote_reports indexed_report
              WHERE indexed_report.sim_job_id=job.id
                AND EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
                  WHERE receipt.sim_job_id=indexed_report.sim_job_id AND receipt.sequence=indexed_report.sequence)
                AND EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
                  WHERE inventory.sim_job_id=indexed_report.sim_job_id AND inventory.sequence=indexed_report.sequence))))
        ORDER BY oldest.received_at NULLS LAST, coalesce(job."polledAt",job."updatedAt"),job.id`);
    const expectedSettlements = () =>
      transaction.execute(sql`SELECT job.id AS sim_job_id,job.campaign_id
        FROM sim_jobs job JOIN fixture_settlement_jobs fixture ON fixture.id=job.id
        LEFT JOIN LATERAL (
          SELECT CASE WHEN bool_or(member.cohort = 'low') THEN 0 ELSE 1 END AS priority
          FROM progressive_cfd_attempts attempt
          JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
          JOIN progressive_work work ON work.id = unit.work_id
          JOIN progressive_generation_cohort_targets member
            ON member.generation_id = work.generation_id AND member.target_id = work.target_id
          WHERE attempt.sim_job_id = job.id
        ) cohort_priority ON true
        WHERE fixture.variant IN ('fulfilled','active','stopped-running','done-active','done-closed-pointer-gap','done-closed-evidence') OR fixture.variant LIKE 'expired-%'
        ORDER BY coalesce(cohort_priority.priority, 1),
          CASE WHEN fixture.variant IN ('stopped-running','done-active','done-closed-pointer-gap','done-closed-evidence') THEN 1 ELSE 0 END,
          coalesce(job."polledAt",job."updatedAt"),job.id`);
    const jobStates = await transaction.execute(
      sql`SELECT id,status,engine_state FROM sim_jobs ORDER BY id`,
    );
    const [fulfilled] = await transaction.execute(
      sql`SELECT id FROM fixture_settlement_jobs WHERE variant='fulfilled'`,
    );
    await analyzeSelectionFixture(transaction);
    const allReports = await expectedReports();
    const allSettlements = await expectedSettlements();
    expect(allReports).toHaveLength(50);
    expect(allSettlements).toHaveLength(166);
    const reports = await transaction.execute(progressiveReportJobsSql());
    expect(reports).toHaveLength(50);
    expect(reports).toEqual(allReports);
    const [oldestReport] = await transaction.execute(
      sql`SELECT id FROM fixture_settlement_jobs WHERE variant='report-unapplied-1'`,
    );
    expect(reports[0].sim_job_id).toBe(oldestReport.id);
    const first = await selectSettlementJobs(transaction);
    expect(first).toHaveLength(128);
    expect(first).toEqual(allSettlements.slice(0, 128));
    expect(first[0].sim_job_id).toBe(fulfilled.id);
    expect(
      first.some((row) =>
        reports.some((report) => report.sim_job_id === row.sim_job_id),
      ),
    ).toBe(false);
    const explicitRows =
      await transaction.execute(sql`SELECT id FROM fixture_settlement_jobs
      WHERE variant IN ('fulfilled','unapplied','unindexed','executing','not-dispatched',
        'stopped-running','stopped-terminal','done-active','done-closed','done-closed-pointer-gap','done-closed-evidence') ORDER BY id`);
    const explicitIds = explicitRows.map((row) => String(row.id));
    for (const [selector, eligible] of [
      [progressiveReportJobsSql, allReports],
      [progressiveSettlementJobsSql, allSettlements],
    ] as const) {
      expect(await transaction.execute(selector(explicitIds))).toEqual(
        eligible.filter((row) => explicitIds.includes(String(row.sim_job_id))),
      );
      if (selector === progressiveSettlementJobsSql) {
        await selectSettlementJobs(transaction, explicitIds);
        await selectSettlementJobs(transaction, []);
        await selectSettlementJobs(transaction, [
          "00000000-0000-4000-8000-000000000001",
        ]);
      }
      expect(await transaction.execute(selector([]))).toEqual([]);
      expect(
        await transaction.execute(
          selector(["00000000-0000-4000-8000-000000000001"]),
        ),
      ).toEqual([]);
    }
    for (const selected of [first, reports])
      await transaction.execute(sql`UPDATE sim_jobs SET "polledAt"=clock_timestamp()
        WHERE id IN (${sql.join(
          selected.map((row) => sql`${row.sim_job_id}::uuid`),
          sql`,`,
        )})`);
    for (const reportJob of reports) {
      await transaction.execute(sql`INSERT INTO progressive_remote_progress_receipts(sim_job_id,sequence)
        SELECT report.sim_job_id,report.sequence
        FROM progressive_remote_reports report
        WHERE report.sim_job_id=${reportJob.sim_job_id}::uuid
          AND report.sequence <= 4
          AND NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
            WHERE receipt.sim_job_id=report.sim_job_id AND receipt.sequence=report.sequence)`);
      await transaction.execute(sql`INSERT INTO progressive_remote_report_inventories(sim_job_id,sequence)
        SELECT report.sim_job_id,report.sequence
        FROM progressive_remote_reports report
        WHERE report.sim_job_id=${reportJob.sim_job_id}::uuid
          AND report.sequence <= 4
          AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
            WHERE inventory.sim_job_id=report.sim_job_id AND inventory.sequence=report.sequence)`);
    }
    const second = await selectSettlementJobs(transaction);
    expect(second).toHaveLength(128);
    expect(second).toEqual((await expectedSettlements()).slice(0, 128));
    const visited = new Set([...first, ...second].map((row) => row.sim_job_id));
    const terminalRows =
      await transaction.execute(sql`SELECT id FROM fixture_settlement_jobs
      WHERE variant IN ('fulfilled','active') OR variant LIKE 'expired-%'`);
    expect([...visited].sort()).toEqual(
      terminalRows.map((row) => row.id).sort(),
    );
    expect(visited.size).toBe(162);
    const drained = new Error("Restore completed high-priority ingestion fixture");
    await transaction.transaction(async (nested) => {
      await nested.execute(sql`UPDATE sim_jobs job SET status='done'
        FROM fixture_settlement_jobs fixture WHERE fixture.id=job.id
          AND (fixture.variant IN ('fulfilled','active') OR fixture.variant LIKE 'expired-%')`);
      await nested.execute(sql`UPDATE sync_sweep_promises SET status='fulfilled' WHERE id=md5('active')::uuid`);
      const remaining = await selectSettlementJobs(nested);
      const expectedRemaining = await nested.execute(sql`SELECT id AS sim_job_id FROM fixture_settlement_jobs
        WHERE variant IN ('stopped-running','done-active','done-closed-pointer-gap','done-closed-evidence','unapplied','unindexed')
          OR variant LIKE 'report-%' ORDER BY id`);
      expect(remaining.map((row) => row.sim_job_id).sort()).toEqual(expectedRemaining.map((row) => row.sim_job_id));
      throw drained;
    }).catch((error) => { if (error !== drained) throw error; });
    const nextReports = await transaction.execute(progressiveReportJobsSql());
    expect(nextReports).toHaveLength(allReports.length - reports.length);
    expect(nextReports).toEqual(await expectedReports());
    const visitedReports = new Set(
      [...reports, ...nextReports].map((row) => row.sim_job_id),
    );
    expect([...visitedReports].sort()).toEqual(
      allReports.map((row) => row.sim_job_id).sort(),
    );
    const excluded =
      await transaction.execute(sql`SELECT id FROM fixture_settlement_jobs
      WHERE variant IN ('unapplied','unindexed','executing','not-dispatched','stopped-terminal','done-closed')
        OR variant LIKE 'report-%'`);
    for (const row of excluded) expect(visited.has(row.id)).toBe(false);
    expect(
      await transaction.execute(
        progressiveSettlementJobsSql([String(fulfilled.id)]),
      ),
    ).toEqual([
      { sim_job_id: fulfilled.id, campaign_id: first[0].campaign_id },
    ]);
    expect(
      await transaction.execute(
        progressiveReportJobsSql([String(fulfilled.id)]),
      ),
    ).toEqual([]);
    expect(
      await transaction.execute(
        sql`SELECT id,status,engine_state FROM sim_jobs ORDER BY id`,
      ),
    ).toEqual(jobStates);

    const [stopped] = await transaction.execute(
      sql`SELECT id FROM fixture_settlement_jobs WHERE variant='stopped-running'`,
    );
    for (const status of [
      "pending",
      "submitted",
      "running",
      "ingesting",
      "done",
      "failed",
      "cancelled",
    ]) {
      await transaction.execute(
        sql`UPDATE sim_jobs SET status=${status} WHERE id=${stopped.id}::uuid`,
      );
      expect(
        (await selectSettlementJobs(transaction, [String(stopped.id)])).map(
          (row) => row.sim_job_id,
        ),
      ).toEqual([stopped.id]);
    }

    // A newer attempt suppresses recovery of the old lease even across jobs.
    const [closed] = await transaction.execute(
      sql`SELECT id FROM fixture_settlement_jobs WHERE variant='done-closed'`,
    );
    await transaction.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_until=NULL
      WHERE id=${closed.id}::uuid`);
    await transaction.execute(
      sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id) VALUES (${closed.id}::uuid)`,
    );
    await transaction.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
      VALUES (md5('original-closed')::uuid,${closed.id}::uuid,'cancelled',${closed.id}::uuid,timestamptz '2020-01-01')`);
    expect(
      await selectSettlementJobs(transaction, [String(closed.id)]),
    ).toHaveLength(1);
    await transaction.execute(sql`INSERT INTO progressive_cfd_attempts(token,sim_job_id,outcome,unit_id,started_at)
      VALUES (md5('new-owner')::uuid,${fulfilled.id}::uuid,'complete',${closed.id}::uuid,timestamptz '2020-01-02')`);
    expect(
      await selectSettlementJobs(transaction, [String(closed.id)]),
    ).toEqual([]);

    // Stage/epoch promotion must not hide old exact result identities awaiting publication.
    const [pointer] = await transaction.execute(
      sql`SELECT id FROM fixture_settlement_jobs WHERE variant='done-closed-pointer-gap'`,
    );
    await transaction.execute(sql`UPDATE progressive_cfd_units SET state='complete',lease_token=NULL,lease_until=NULL
      WHERE id=${pointer.id}::uuid`);
    await transaction.execute(sql`UPDATE sim_jobs SET "ingestedAt"=timestamptz '2020-01-01',
      request_payload='{"progressive":{"stage":1,"epoch":1}}'::jsonb WHERE id=${pointer.id}::uuid`);
    await transaction.execute(sql`UPDATE sim_campaigns SET status='complete'`);
    expect(
      await selectSettlementJobs(transaction, [String(pointer.id)]),
    ).toHaveLength(1);
    await transaction.execute(sql`INSERT INTO result_review_verdicts(id,result_id,verdict,"createdAt")
      VALUES (md5('defer-late')::uuid,md5('result-done-closed-pointer-gap')::uuid,'defer',timestamptz '2020-01-01')`);
    expect(
      await selectSettlementJobs(transaction, [String(pointer.id)]),
    ).toEqual([]);
    await transaction.execute(
      sql`UPDATE result_review_verdicts SET "revokedAt"=clock_timestamp()`,
    );
    expect(
      await selectSettlementJobs(transaction, [String(pointer.id)]),
    ).toHaveLength(1);
    await transaction.execute(sql`UPDATE results SET current_result_attempt_id=md5('attempt-done-closed-pointer-gap')::uuid
      WHERE id=md5('result-done-closed-pointer-gap')::uuid`);
    expect(
      await selectSettlementJobs(transaction, [String(pointer.id)]),
    ).toEqual([]);
  });
}, 30_000);

it("resumes due archive retries and expired claims before untouched work while preserving ownership and deadlines", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE fixture_archives ON COMMIT DROP AS
      SELECT md5(variant)::uuid id,variant,ordinal FROM unnest(ARRAY['ordinary','due-retry','expired-claim',
        'unselected-accepted','selected-accepted','storage-only-accepted-current','reconcilable-accepted-current','storage-only-wrong-kind','already-retained','future-retry','live-claim',
        'wrong-solver','wrong-upstream','wrong-job-upstream','not-remote','not-progressive',
        'wrong-attempt-job','wrong-engine','missing-result','missing-manifest','malformed-manifest',
        'failed-manifest','failed-no-manifest','incomplete-manifest','extra-manifest-fields','legacy-receipt',
        'null-manifest','scalar-manifest','nested-manifest','array-kind-manifest','missing-artifacts',
        'null-evidence','held-with-retry','future-retry-no-manifest'])
        WITH ORDINALITY AS variants(variant,ordinal)`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 id,false remote_solver_transfer_paused,'fixture-token'::text remote_solver_auth_token,
        'https://fixture.invalid'::text upstream_base_url,md5('solver')::uuid remote_solver_registered_id`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',variant<>'not-remote',
        'upstreamBaseUrl',CASE WHEN variant='wrong-job-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END)
        || CASE WHEN variant='not-progressive' THEN '{}'::jsonb ELSE '{"remoteProgressiveExecution":{}}'::jsonb END request_payload
      FROM fixture_archives`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,CASE WHEN variant='wrong-solver' THEN md5('foreign')::uuid ELSE md5('solver')::uuid END registered_solver_id,
        CASE WHEN variant='reconcilable-accepted-current' THEN 'expired' ELSE 'active' END status,
        CASE WHEN variant='wrong-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END source_base_url
      FROM fixture_archives`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
      SELECT md5('attempt'||variant)::uuid id,
        CASE WHEN variant='wrong-attempt-job' THEN md5('foreign')::uuid ELSE id END sim_job_id,
        CASE WHEN variant='wrong-engine' THEN 'foreign' ELSE id::text END engine_job_id,
        CASE WHEN variant='missing-result' THEN NULL ELSE md5('result'||variant)::uuid END result_id,
        CASE WHEN variant IN ('failed-manifest','failed-no-manifest') THEN 'failed' ELSE 'done' END status,
        'rans'::text regime,
        CASE WHEN variant IN ('missing-manifest','failed-no-manifest','future-retry-no-manifest') THEN '{"evidence_artifacts":[{"kind":"log"}]}'::jsonb
          WHEN variant='malformed-manifest' THEN '{"evidence_artifacts":{"kind":"manifest"}}'::jsonb
          WHEN variant='incomplete-manifest' THEN '{"evidence_artifacts":[null,{"kind":"manifest","byte_size":"broken","storage_key":null}]}'::jsonb
          WHEN variant='extra-manifest-fields' THEN '{"evidence_artifacts":[{"kind":"log"},{"kind":"manifest","extra":true}]}'::jsonb
          WHEN variant='null-manifest' THEN '{"evidence_artifacts":null}'::jsonb
          WHEN variant='scalar-manifest' THEN '{"evidence_artifacts":"manifest"}'::jsonb
          WHEN variant='nested-manifest' THEN '{"evidence_artifacts":[[{"kind":"manifest"}]]}'::jsonb
          WHEN variant='array-kind-manifest' THEN '{"evidence_artifacts":[{"kind":["manifest"]}]}'::jsonb
          WHEN variant='missing-artifacts' THEN '{}'::jsonb
          WHEN variant='null-evidence' THEN 'null'::jsonb
          ELSE '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb END evidence_payload
      FROM fixture_archives`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts ON COMMIT DROP AS
      SELECT id sim_job_id,md5(variant)::text point_content_signature,md5('attempt'||variant)::uuid result_attempt_id,
        CASE WHEN variant='storage-only-wrong-kind' THEN '{"kind":"other","storageOnly":true}'::jsonb
          WHEN variant='legacy-receipt' THEN '{}'::jsonb
          ELSE jsonb_build_object('kind','retained-progressive-attempt','storageOnly',variant='storage-only-accepted-current') END receipt,
        timestamptz '2026-01-01' + ordinal * interval '1 second' delivered_at FROM fixture_archives`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_receipts ON COMMIT DROP AS
      SELECT id sim_job_id,md5(variant)::text point_content_signature FROM fixture_archives WHERE variant='already-retained'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_deliveries ON COMMIT DROP AS
      SELECT id sim_job_id,md5(variant)::text point_content_signature,
        CASE WHEN variant IN ('live-claim','expired-claim','held-with-retry') THEN md5(variant||'claim')::uuid END claim_token,
        CASE WHEN variant IN ('future-retry','due-retry','held-with-retry','future-retry-no-manifest') THEN 1 ELSE 0 END attempt_count,
        CASE WHEN variant='live-claim' THEN clock_timestamp()+interval '2 days'
          WHEN variant='held-with-retry' THEN clock_timestamp()+interval '30 minutes'
          WHEN variant='expired-claim' THEN clock_timestamp()-interval '1 day' END claim_expires_at,
        CASE WHEN variant='future-retry' THEN clock_timestamp()+interval '1 day'
          WHEN variant='held-with-retry' THEN clock_timestamp()+interval '3 days'
          WHEN variant='future-retry-no-manifest' THEN clock_timestamp()+interval '1 minute'
          WHEN variant='due-retry' THEN clock_timestamp()-interval '1 minute' END retry_after
      FROM fixture_archives WHERE variant IN ('future-retry','due-retry','live-claim','expired-claim','held-with-retry','future-retry-no-manifest')`);
    await transaction.execute(sql`CREATE TEMP TABLE result_classifications ON COMMIT DROP AS
      SELECT md5('attempt'||variant)::uuid result_attempt_id,
        CASE WHEN variant='failed-manifest' THEN 'rejected' ELSE 'accepted' END::text state
      FROM fixture_archives WHERE variant IN ('selected-accepted','unselected-accepted','storage-only-accepted-current','reconcilable-accepted-current','storage-only-wrong-kind','failed-manifest')`);
    await transaction.execute(sql`CREATE TEMP TABLE results ON COMMIT DROP AS
      SELECT md5('attempt'||variant)::uuid current_result_attempt_id FROM fixture_archives
      WHERE variant IN ('selected-accepted','storage-only-accepted-current','reconcilable-accepted-current','storage-only-wrong-kind','failed-manifest')`);
    // The containment predicate is only a prefilter: even incomplete manifests
    // admitted by the old kind-only gate must survive it. The exact gate still
    // rejects malformed arrays and kinds before locking a retained receipt.
    expect(await transaction.execute(sql`SELECT fixture.variant FROM fixture_archives fixture
      JOIN result_attempts attempt ON attempt.id=md5('attempt'||fixture.variant)::uuid
      WHERE EXISTS (SELECT FROM jsonb_array_elements(CASE
        WHEN jsonb_typeof(attempt.evidence_payload->'evidence_artifacts')='array'
          THEN attempt.evidence_payload->'evidence_artifacts' ELSE '[]'::jsonb END) artifact
        WHERE artifact->>'kind'='manifest')
        AND (attempt.evidence_payload @> '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb) IS DISTINCT FROM true`)).toEqual([]);
    for (const indexed of [false,true]) {
      if (indexed) await installArchiveSelectionFixtureIndexes(transaction);
      const rollback = new Error("Restore archive eligibility fixture custody");
      await expect(transaction.transaction(async (nested) => {
        for (const variant of [
          "expired-claim",
          "due-retry",
          "ordinary",
          "unselected-accepted",
          "selected-accepted",
          "storage-only-accepted-current",
          "reconcilable-accepted-current",
          "failed-manifest",
          "incomplete-manifest",
          "extra-manifest-fields",
          "legacy-receipt",
        ]) {
          const selected = await nested.execute(progressiveArchiveSelectionSql());
          const expected = await nested.execute(sql`SELECT id sim_job_id,md5(variant)::text point_content_signature,
            md5('attempt'||variant)::uuid result_attempt_id FROM fixture_archives WHERE variant=${variant}`);
          expect(selected).toEqual(expected);
          await nested.execute(sql`INSERT INTO progressive_worker_archive_receipts VALUES
            (${selected[0].sim_job_id}::uuid,${selected[0].point_content_signature})`);
        }
        expect(await nested.execute(progressiveArchiveSelectionSql())).toEqual([]);
        const [deadline] = await nested.execute(sql`SELECT retry_after FROM progressive_worker_archive_deliveries
          WHERE sim_job_id=(SELECT id FROM fixture_archives WHERE variant='future-retry')`);
        expect((await nextProgressiveArchiveWakeAt(nested as unknown as DB))?.toISOString())
          .toBe(new Date(String(deadline.retry_after)).toISOString());
        throw rollback;
      })).rejects.toBe(rollback);
    }
    for (const statement of [
      sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
      sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
      sql`UPDATE sync_api_settings SET upstream_base_url=NULL`,
      sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('unregistered')::uuid`,
    ]) {
      const rollback = new Error("Rollback isolated archive settings");
      await expect(
        transaction.transaction(async (nested) => {
          await nested.execute(statement);
          expect(
            await nested.execute(progressiveArchiveSelectionSql()),
          ).toEqual([]);
          expect(
            await nextProgressiveArchiveWakeAt(nested as unknown as DB),
          ).toBeNull();
          throw rollback;
        }),
      ).rejects.toBe(rollback);
    }
  });
});

it("prefilters archived and manifest-free attempts before archive receipt bodies and classifications at HZ scale", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`SET LOCAL statement_timeout='30s'`);
    // Match the reported idle population: 62,676 archived, 23,827 failed RANS
    // attempts without manifests, and one transferable attempt.
    await transaction.execute(sql`CREATE TEMP TABLE fixture_archive_population ON COMMIT DROP AS
      SELECT ordinal,md5('archive-job-'||ordinal)::uuid sim_job_id,
        md5('archive-attempt-'||ordinal)::uuid result_attempt_id,
        md5('archive-point-'||ordinal)::text point_content_signature
      FROM generate_series(1,86504) ordinal`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 id,false remote_solver_transfer_paused,'fixture-token'::text remote_solver_auth_token,
        'https://fixture.invalid'::text upstream_base_url,md5('solver')::uuid remote_solver_registered_id`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT sim_job_id id,jsonb_build_object('syncPromiseId',sim_job_id::text,'remoteSolver',true,
        'remoteProgressiveExecution','{}'::jsonb,'upstreamBaseUrl','https://fixture.invalid') request_payload
      FROM fixture_archive_population`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT sim_job_id id,md5('solver')::uuid registered_solver_id,
        'https://fixture.invalid'::text source_base_url FROM fixture_archive_population`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
      SELECT result_attempt_id id,sim_job_id,sim_job_id::text engine_job_id,result_attempt_id result_id,
        CASE WHEN ordinal BETWEEN 62677 AND 86503 THEN 'failed' ELSE 'done' END::text status,'rans'::text regime,
        CASE WHEN ordinal BETWEEN 62677 AND 86503
          THEN '{"evidence_artifacts":[{"kind":"log"}],"failure_disposition":"hard_solver"}'::jsonb
          WHEN ordinal<=62676 THEN '{"archived":true}'::jsonb
          ELSE '{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb END evidence_payload
      FROM fixture_archive_population`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts ON COMMIT DROP AS
      SELECT sim_job_id,point_content_signature,result_attempt_id,
        '{"kind":"retained-progressive-attempt","storageOnly":false}'::jsonb receipt,
        timestamptz '2026-01-01' + ordinal * interval '1 second' delivered_at FROM fixture_archive_population`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_receipts ON COMMIT DROP AS
      SELECT sim_job_id,point_content_signature FROM fixture_archive_population WHERE ordinal<=62676`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_archive_deliveries (
      sim_job_id uuid,point_content_signature text,claim_token uuid,claim_expires_at timestamptz,
      attempt_count integer,retry_after timestamptz,last_error text
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE result_classifications ON COMMIT DROP AS
      SELECT result_attempt_id,CASE WHEN ordinal BETWEEN 62677 AND 86503 THEN 'rejected' ELSE 'accepted' END::text state
      FROM fixture_archive_population`);
    await transaction.execute(sql`CREATE TEMP TABLE results ON COMMIT DROP AS
      SELECT result_attempt_id current_result_attempt_id FROM fixture_archive_population`);
    await transaction.execute(sql`ALTER TABLE sim_jobs ADD PRIMARY KEY(id)`);
    await transaction.execute(sql`ALTER TABLE result_attempts ADD PRIMARY KEY(id)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD PRIMARY KEY(sim_job_id,point_content_signature)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_archive_receipts ADD PRIMARY KEY(sim_job_id,point_content_signature)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_archive_deliveries ADD PRIMARY KEY(sim_job_id,point_content_signature)`);
    await transaction.execute(sql`CREATE INDEX fixture_archive_promise_idx ON sync_sweep_promises((id::text))`);
    await transaction.execute(sql`CREATE INDEX fixture_archive_classification_idx ON result_classifications(result_attempt_id,state)`);
    await transaction.execute(sql`CREATE INDEX fixture_archive_current_attempt_idx ON results(current_result_attempt_id)`);
    // Apply the real migration to shadow tables; the eligibility fixture above
    // also exercises the query without its indexes.
    await installArchiveSelectionFixtureIndexes(transaction);
    await analyzeSelectionFixture(transaction);

    const explain = async (waiting: boolean, candidates: number, useManifestIndex: boolean) => {
      const [explained] = await transaction.execute(sql`EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON)
        ${waiting ? progressiveArchiveWakeSql() : progressiveArchiveSelectionSql()}`);
      const plan = (explained["QUERY PLAN"] as Array<Record<string, unknown>>)[0];
      const nodes: Array<Record<string, unknown>> = [];
      const visit = (node: Record<string, unknown>) => {
        nodes.push(node);
        for (const child of (node.Plans ?? []) as Array<Record<string, unknown>>) visit(child);
      };
      visit(plan.Plan as Record<string, unknown>);
      const examined = (relation: string) => nodes
        .filter((node) => node["Relation Name"]===relation)
        .reduce((count,node) => count + Number(node["Actual Loops"]) *
          (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)),0);
      const classified = examined("result_classifications");
      const currentResults = examined("results");
      expect(classified).toBeLessThanOrEqual(candidates);
      expect(currentResults).toBeLessThanOrEqual(candidates);
      expect(examined("sim_jobs")).toBeLessThanOrEqual(candidates);
      const locks = nodes.filter((node) => node["Node Type"]==="LockRows")
        .reduce((count,node) => count + Number(node["Actual Loops"]) * Number(node["Actual Rows"]),0);
      expect(locks).toBe(waiting ? 0 : candidates);
      if (useManifestIndex) expect(nodes.some((node) =>
        node["Index Name"]==="result_attempts_archive_manifest_idx" && Number(node["Actual Loops"])>0)).toBe(true);
      console.info(JSON.stringify({ component:"archive-selection",waiting,candidates,classified,currentResults,
        manifestIndexUsed:nodes.some((node) => node["Index Name"]==="result_attempts_archive_manifest_idx" && Number(node["Actual Loops"])>0),
        executionMs:plan["Execution Time"] }));
    };
    const [source] = await transaction.execute(sql`SELECT sim_job_id,point_content_signature,result_attempt_id
      FROM fixture_archive_population WHERE ordinal=86504`);
    expect(await transaction.execute(progressiveArchiveSelectionSql())).toEqual([source]);
    await explain(false,1,true);
    expect(await nextProgressiveArchiveWakeAt(transaction as unknown as DB)).toBeNull();
    await explain(true,0,false);

    await transaction.execute(sql`INSERT INTO progressive_worker_archive_receipts
      SELECT sim_job_id,point_content_signature FROM fixture_archive_population WHERE ordinal=86504`);
    await analyzeSelectionFixture(transaction);
    expect(await transaction.execute(progressiveArchiveSelectionSql())).toEqual([]);
    await explain(false,0,true);
    expect(await nextProgressiveArchiveWakeAt(transaction as unknown as DB)).toBeNull();
    await explain(true,0,false);

    await transaction.execute(sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${source.sim_job_id}::uuid`);
    await transaction.execute(sql`INSERT INTO progressive_worker_archive_deliveries
      SELECT sim_job_id,point_content_signature,CASE WHEN ordinal=86504 THEN md5('claim')::uuid END,
        CASE WHEN ordinal=86504 THEN clock_timestamp()+interval '1 day' END,1,
        clock_timestamp()+CASE WHEN ordinal=86504 THEN interval '2 days' ELSE interval '1 minute' END,
        'retained failure diagnostic'::text FROM fixture_archive_population WHERE ordinal>62676`);
    await analyzeSelectionFixture(transaction);
    const before = await transaction.execute(sql`SELECT to_jsonb(delivery) value
      FROM progressive_worker_archive_deliveries delivery WHERE sim_job_id=${source.sim_job_id}::uuid`);
    expect(await transaction.execute(progressiveArchiveSelectionSql())).toEqual([]);
    await explain(false,0,false);
    const [deadline] = await transaction.execute(sql`SELECT greatest(claim_expires_at,retry_after) wake_at
      FROM progressive_worker_archive_deliveries WHERE sim_job_id=${source.sim_job_id}::uuid`);
    expect((await nextProgressiveArchiveWakeAt(transaction as unknown as DB))?.toISOString())
      .toBe(new Date(String(deadline.wake_at)).toISOString());
    await explain(true,1,true);
    expect(await transaction.execute(sql`SELECT to_jsonb(delivery) value
      FROM progressive_worker_archive_deliveries delivery WHERE sim_job_id=${source.sim_job_id}::uuid`)).toEqual(before);
    expect(await transaction.execute(sql`SELECT count(*)::int count FROM progressive_worker_archive_deliveries
      WHERE last_error='retained failure diagnostic'`)).toEqual([{count:23828}]);

    // Archived attempts can also retain their manifest metadata. The anti-join
    // must still keep their receipt bodies and classifications out of both
    // queries, regardless of the planner's choice for this denser index.
    await transaction.execute(sql`UPDATE result_attempts attempt
      SET evidence_payload='{"evidence_artifacts":[{"kind":"manifest"}]}'::jsonb
      FROM fixture_archive_population fixture WHERE fixture.result_attempt_id=attempt.id AND fixture.ordinal<=62676`);
    await analyzeSelectionFixture(transaction);
    expect(await transaction.execute(progressiveArchiveSelectionSql())).toEqual([]);
    await explain(false,0,false);
    expect((await nextProgressiveArchiveWakeAt(transaction as unknown as DB))?.toISOString())
      .toBe(new Date(String(deadline.wake_at)).toISOString());
    await explain(true,1,false);
  });
}, 60_000);

it("installs the full ordered journal and the real pending-delivery projection on the fresh database", async () => {
  const expected = readMigrationFiles({
    migrationsFolder: fileURLToPath(new URL("../migrations/", import.meta.url)),
  }).map((m) => ({ hash: m.hash, boundary: String(m.folderMillis) }));
  const rows =
    await client.sql`SELECT hash,created_at::text AS boundary FROM drizzle.__drizzle_migrations ORDER BY id`;
  expect(Array.from(rows)).toEqual(expected);
  expect(Array.from(await client.sql`SELECT c.relname AS name,
    i.indisvalid AND i.indisready AND i.indislive AS usable,pg_get_indexdef(c.oid) AS definition
    FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    WHERE c.oid IN (to_regclass('public.result_attempts_archive_manifest_idx'),
      to_regclass('public.progressive_worker_hub_archive_candidates_idx')) ORDER BY c.relname`)).toEqual([
    {
      name:"progressive_worker_hub_archive_candidates_idx",usable:true,
      definition:"CREATE INDEX progressive_worker_hub_archive_candidates_idx ON public.progressive_worker_hub_receipts USING btree (sim_job_id, point_content_signature) INCLUDE (result_attempt_id, delivered_at)",
    },
    {
      name:"result_attempts_archive_manifest_idx",usable:true,
      definition:`CREATE INDEX result_attempts_archive_manifest_idx ON public.result_attempts USING btree (sim_job_id, id) WHERE (evidence_payload @> '{"evidence_artifacts": [{"kind": "manifest"}]}'::jsonb)`,
    },
  ]);
  expect(await prepareProgressiveArchiveSelectionIndexes(client.sql)).toEqual({
    tablePresent:true,indexes:[
      {name:"result_attempts_archive_manifest_idx",action:"existing"},
      {name:"progressive_worker_hub_archive_candidates_idx",action:"existing"},
    ],
  });
  expect(rows.slice(229, 231).map((r) => r.boundary)).toEqual([
    "1795363913060",
    "1795363913061",
  ]);
  expect(
    await client.sql`SELECT count(*)::int AS n FROM pg_trigger WHERE tgenabled='O'
    AND (tgrelid,tgname::text) IN (('public.result_attempts'::regclass,'worker_delivery_disposition_written'),
      ('public.progressive_worker_evidence_attempts'::regclass,'worker_delivery_source_staged'),
      ('public.progressive_worker_evidence_attempts'::regclass,'worker_delivery_source_removed'),
      ('public.progressive_worker_evidence_attempts'::regclass,'worker_delivery_sources_truncated'),
      ('public.progressive_worker_hub_receipts'::regclass,'worker_delivery_receipt_added'),
      ('public.progressive_worker_hub_receipts'::regclass,'worker_delivery_receipt_removed'),
      ('public.progressive_worker_hub_receipts'::regclass,'worker_delivery_receipts_truncated'))`,
  ).toEqual([{ n: 7 }]);
  expect(Array.from(await client.sql`SELECT attname AS name,format_type(atttypid,atttypmod) AS type
    FROM pg_attribute WHERE attrelid='public.progressive_remote_report_obligations'::regclass
      AND attnum>0 AND NOT attisdropped ORDER BY attnum`)).toEqual([
    { name: "sim_job_id", type: "uuid" },
    { name: "sequence", type: "bigint" },
    { name: "missing_side", type: "text" },
  ]);
  expect(Array.from(await client.sql`SELECT count(*)::int AS n FROM pg_trigger WHERE tgenabled='O'
    AND (tgrelid,tgname::text) IN (
      ('public.progressive_remote_reports'::regclass,'progressive_report_obligations_created'),
      ('public.progressive_remote_progress_receipts'::regclass,'progressive_report_applied_obligation'),
      ('public.progressive_remote_report_inventories'::regclass,'progressive_report_inventory_obligation'),
      ('public.progressive_remote_progress_receipts'::regclass,'progressive_report_applied_truncated'),
      ('public.progressive_remote_report_inventories'::regclass,'progressive_report_inventory_truncated'),
      ('public.progressive_remote_report_obligations'::regclass,'progressive_report_obligations_truncated'))`))
    .toEqual([{ n: 6 }]);
  expect(Array.from(await client.sql`SELECT count(*)::int AS n FROM pg_constraint
    WHERE conrelid='public.progressive_remote_report_obligations'::regclass AND contype='f'
      AND confrelid='public.progressive_remote_reports'::regclass AND confdeltype='c'`))
    .toEqual([{ n: 1 }]);
  expect(Array.from(await client.sql`SELECT proconfig @> ARRAY['jit=off','enable_seqscan=off',
      'enable_nestloop=off','enable_hashjoin=off','max_parallel_workers_per_gather=0']::text[] AS enforced
    FROM pg_proc WHERE oid='public.restore_progressive_report_obligations(text)'::regprocedure`))
    .toEqual([{ enforced: true }]);
  console.info(
    JSON.stringify({
      component: "fresh-delivery-migration",
      orderedJournalCount: rows.length,
      sourceTriggers: 7,
    }),
  );
});

it("preserves exact eligible deliveries, active priority, fallback and cumulative-report ordering", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`SET LOCAL statement_timeout='30s'`);
    await transaction.execute(sql`CREATE TEMP TABLE fixture_jobs ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant FROM unnest(ARRAY['eligible-active','eligible-cancelled','eligible-expired',
        'future-retry','due-retry','conflict','wrong-solver','wrong-upstream','wrong-job-upstream','not-remote',
        'unacknowledged','already-delivered','wrong-attempt-job','wrong-engine','missing-result']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 AS id,false AS remote_solver_transfer_paused,'fixture-token'::text AS remote_solver_auth_token,
        'https://fixture.invalid'::text AS upstream_base_url,md5('solver')::uuid AS remote_solver_registered_id,
        md5('instance')::uuid AS instance_id,'fixture'::text AS instance_name`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',variant<>'not-remote',
        'upstreamBaseUrl',CASE WHEN variant='wrong-job-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END) AS request_payload
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,CASE WHEN variant='eligible-cancelled' THEN 'cancelled' ELSE 'active' END AS status,
        CASE WHEN variant='eligible-expired' THEN clock_timestamp()-interval '1 day' ELSE clock_timestamp()+interval '1 day' END AS "expiresAt",
        CASE WHEN variant='wrong-solver' THEN md5('foreign')::uuid ELSE md5('solver')::uuid END AS registered_solver_id,
        CASE WHEN variant='wrong-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END AS source_base_url
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence,CASE WHEN variant='unacknowledged' THEN NULL ELSE clock_timestamp() END AS acknowledged_at,
        '{"result":{}}'::jsonb AS report,md5(variant||sequence)::text AS content_signature,
        timestamptz '2026-01-01T00:00:00Z' + CASE WHEN variant='eligible-cancelled' THEN interval '0 seconds' ELSE interval '1 second' END AS created_at
      FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence
      WHERE variant='conflict'`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts ON COMMIT DROP AS
      SELECT md5(variant||angle||replay)::uuid AS id,
        CASE WHEN variant='wrong-attempt-job' THEN md5('foreign')::uuid ELSE id END AS sim_job_id,
        CASE WHEN variant='wrong-engine' THEN md5('foreign')::text ELSE id::text END AS engine_job_id,
        CASE WHEN variant='missing-result' THEN NULL ELSE md5('result'||variant)::uuid END AS result_id,
        angle AS aoa_deg,'fixture-'||angle AS engine_case_slug,'{"realFixture":true}'::jsonb AS evidence_payload
      FROM fixture_jobs CROSS JOIN unnest(ARRAY[-2,3]) angle CROSS JOIN generate_series(1,2) replay`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_attempts ON COMMIT DROP AS
      SELECT fixture.id AS sim_job_id,sequence,md5(variant||angle||replay)::uuid AS result_attempt_id,
        md5('point'||variant||angle||replay)::text AS point_content_signature
      FROM fixture_jobs fixture CROSS JOIN generate_series(1,2) sequence CROSS JOIN unnest(ARRAY[-2,3]) angle CROSS JOIN generate_series(1,2) replay`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_delivery_claims (
      sim_job_id uuid NOT NULL,
      sequence bigint NOT NULL,
      result_attempt_id uuid NOT NULL,
      point_content_signature text NOT NULL,
      claim_token uuid NOT NULL,
      claim_expires_at timestamptz NOT NULL,
      PRIMARY KEY (sim_job_id, point_content_signature)
    ) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts ON COMMIT DROP AS
      SELECT source.sim_job_id,source.point_content_signature FROM progressive_worker_evidence_attempts source
      JOIN fixture_jobs fixture ON fixture.id=source.sim_job_id WHERE fixture.variant='already-delivered' GROUP BY 1,2`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_delivery_failures ON COMMIT DROP AS
      SELECT source.sim_job_id,source.point_content_signature,CASE WHEN variant='conflict' THEN 'conflict' ELSE 'retry' END AS state,
        CASE WHEN variant='conflict' THEN 'requires conflict review' ELSE 'transient timeout' END AS last_error,
        CASE WHEN variant='conflict' THEN 409 ELSE 503 END AS last_http_status,'[]'::jsonb AS remote_conflict_ids,
        CASE WHEN variant='future-retry' THEN clock_timestamp()+interval '1 day'
          WHEN variant='due-retry' THEN clock_timestamp()-interval '1 day' END AS retry_after
      FROM progressive_worker_evidence_attempts source JOIN fixture_jobs fixture ON fixture.id=source.sim_job_id
      WHERE variant IN ('future-retry','due-retry','conflict') GROUP BY 1,2,variant`);
    await transaction.execute(sql`ALTER TABLE sim_jobs ADD PRIMARY KEY(id)`);
    await transaction.execute(sql`ALTER TABLE sync_sweep_promises ADD PRIMARY KEY(id)`);
    await transaction.execute(sql`CREATE INDEX fixture_dense_promise_idx ON sync_sweep_promises((id::text))`);
    await transaction.execute(sql`ALTER TABLE result_attempts ADD PRIMARY KEY(id)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_reports ADD PRIMARY KEY(sim_job_id,sequence)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_evidence_attempts ADD PRIMARY KEY(sim_job_id,sequence,result_attempt_id)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_hub_receipts ADD PRIMARY KEY(sim_job_id,point_content_signature)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_delivery_failures ADD PRIMARY KEY(sim_job_id,point_content_signature)`);
    await transaction.execute(sql`ALTER TABLE progressive_worker_report_conflicts ADD PRIMARY KEY(sim_job_id,sequence)`);
    await transaction.execute(sql`CREATE INDEX fixture_worker_attempt_idx ON progressive_worker_evidence_attempts(result_attempt_id)`);
    await installDeliveryStopFixture(transaction);
    await installDeliveryIndexFixture(transaction);
    const selected = async (active: boolean) => {
      const possible = await transaction.execute(progressiveDeliveryProbeSql());
      const rows = await transaction.execute(progressiveDeliverySelectionSql(active));
      if (rows.length) expect(possible).toHaveLength(1);
      return rows;
    };
    const expected = (active: boolean) =>
      transaction.execute(sql`
      SELECT source.sim_job_id,source.sequence,source.result_attempt_id,source.point_content_signature,
        report.content_signature AS report_signature,report.report,attempt.result_id,attempt.aoa_deg,attempt.engine_case_slug,attempt.evidence_payload,
        NULL::uuid AS evidence_archive_id,NULL::uuid AS evidence_storage_event_id,
        job.request_payload,settings.upstream_base_url,settings.remote_solver_auth_token,settings.remote_solver_registered_id,
        settings.instance_id,settings.instance_name,promise.id AS promise_id
      FROM progressive_worker_evidence_attempts source
      JOIN fixture_jobs fixture ON fixture.id=source.sim_job_id
      JOIN progressive_worker_reports report ON report.sim_job_id=source.sim_job_id AND report.sequence=source.sequence
      JOIN result_attempts attempt ON attempt.id=source.result_attempt_id
      JOIN sim_jobs job ON job.id=source.sim_job_id JOIN sync_sweep_promises promise ON promise.id=job.id
      CROSS JOIN sync_api_settings settings
      WHERE fixture.variant IN ('eligible-active','eligible-cancelled','eligible-expired','due-retry','conflict')
        AND NOT EXISTS(SELECT 1 FROM progressive_worker_hub_receipts delivered
          WHERE delivered.sim_job_id=source.sim_job_id AND delivered.point_content_signature=source.point_content_signature)
        AND NOT EXISTS(SELECT 1 FROM progressive_worker_report_conflicts conflict
          WHERE conflict.sim_job_id=source.sim_job_id AND conflict.sequence=source.sequence)
      ORDER BY CASE WHEN ${active} AND promise.status='active' AND promise."expiresAt">clock_timestamp() THEN 0 ELSE 1 END,
        CASE WHEN fixture.variant='due-retry' THEN 0 ELSE 1 END,
        report.created_at,source.sim_job_id,source.sequence,attempt.aoa_deg,source.result_attempt_id LIMIT 1`);
    for (const active of [true, false]) {
      const rollback = new Error(
        "Rollback isolated complete delivery ordering",
      );
      await transaction.transaction(async (nested) => {
          let count = 0;
          while (true) {
            const actual = await nested.execute(
              progressiveDeliverySelectionSql(active),
            );
            expect(actual).toEqual(await expected(active));
            if (!actual.length) break;
            const point = actual[0];
            expect(point.sequence).toBe(1);
            await nested.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES
            (${point.sim_job_id}::uuid,${point.point_content_signature})`);
            count += 1;
            expect(count).toBeLessThanOrEqual(16);
          }
          expect(count).toBe(16);
          throw rollback;
        }).catch(error => { if (error !== rollback) throw error; });
    }
    const aliasRollback = new Error("Restore exact signed alias history");
    await transaction
      .transaction(async (nested) => {
        const [binding] =
          await nested.execute(sql`SELECT a.* FROM progressive_worker_evidence_attempts a
        JOIN fixture_jobs f ON f.id=a.sim_job_id WHERE f.variant='eligible-active' ORDER BY a.sequence,a.result_attempt_id LIMIT 1`);
        const job = String(binding.sim_job_id),
          attempt = String(binding.result_attempt_id),
          point = String(binding.point_content_signature);
        await nested.execute(sql`INSERT INTO progressive_worker_hub_receipts SELECT DISTINCT sim_job_id,point_content_signature
        FROM progressive_worker_evidence_attempts ON CONFLICT DO NOTHING`);
        expect(
          await nested.execute(progressiveDeliverySelectionSql(true)),
        ).toEqual([]);
        // A late repeated report for an already received point consumes no pending alias slot.
        // Another point signed for that same attempt is still an independent delivery.
        await nested.execute(sql`INSERT INTO progressive_worker_reports
        SELECT ${job}::uuid,n,clock_timestamp(),'{"result":{}}'::jsonb,md5(n::text),
          CASE WHEN n=41 THEN timestamptz '2018-01-01' ELSE timestamptz '2017-01-01' END
        FROM unnest(ARRAY[41,42]) n`);
        const secondSignature = "e".repeat(64);
        await nested.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES
        (${job}::uuid,41,${attempt}::uuid,${point}),(${job}::uuid,42,${attempt}::uuid,${secondSignature})`);
        expect(
          await nested.execute(
            sql`SELECT sequence::integer AS n FROM progressive_worker_delivery_order`,
          ),
        ).toEqual([{ n: 42 }]);
        expect(
          await nested.execute(progressiveDeliverySelectionSql(false)),
        ).toMatchObject([
          {
            sequence: 42,
            point_content_signature: secondSignature,
            result_attempt_id: attempt,
          },
        ]);
        await nested.execute(
          sql`INSERT INTO progressive_worker_hub_receipts VALUES(${job}::uuid,${secondSignature})`,
        );
        await nested.execute(
          sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${job}::uuid AND point_content_signature=${point}`,
        );
        expect(
          await nested.execute(progressiveDeliverySelectionSql(true)),
        ).toMatchObject([{ sequence: 41, point_content_signature: point }]);
        await nested.execute(
          sql`INSERT INTO progressive_worker_report_conflicts VALUES(${job}::uuid,41)`,
        );
        expect(
          await nested.execute(progressiveDeliverySelectionSql(true)),
        ).toMatchObject([{ sequence: 1, point_content_signature: point }]);
        await nested.execute(sql`DELETE FROM progressive_worker_evidence_attempts
        WHERE sim_job_id=${job}::uuid AND sequence=1 AND result_attempt_id=${attempt}::uuid`);
        expect(
          await nested.execute(progressiveDeliverySelectionSql(true)),
        ).toMatchObject([{ sequence: 2, point_content_signature: point }]);
        await nested.execute(
          sql`DELETE FROM progressive_worker_report_conflicts WHERE sim_job_id=${job}::uuid AND sequence=41`,
        );
        expect(
          await nested.execute(progressiveDeliverySelectionSql(false)),
        ).toMatchObject([{ sequence: 41, point_content_signature: point }]);
        await nested.execute(sql`TRUNCATE progressive_worker_hub_receipts`);
        expect(
          await nested.execute(
            sql`SELECT count(*)::int n FROM progressive_worker_delivery_points WHERE received`,
          ),
        ).toEqual([{ n: 0 }]);
        expect(
          await nested.execute(sql`SELECT count(*)::int missing FROM progressive_worker_evidence_attempts s
        LEFT JOIN progressive_worker_delivery_order o ON (s.sim_job_id,s.sequence,s.result_attempt_id,s.point_content_signature)=
        (o.sim_job_id,o.sequence,o.result_attempt_id,o.point_content_signature) WHERE o.sequence IS NULL`),
        ).toEqual([{ missing: 0 }]);
        throw aliasRollback;
      })
      .catch((error) => {
        if (error !== aliasRollback) throw error;
      });

    const scopeRollback = new Error("Restore closed-scope delivery bindings");
    await expect(transaction.transaction(async nested => {
      const [p] = await nested.execute(sql`SELECT s.* FROM progressive_worker_evidence_attempts s
        JOIN fixture_jobs j ON j.id=s.sim_job_id WHERE j.variant='eligible-active' ORDER BY s.sequence,s.result_attempt_id LIMIT 1`);
      await nested.execute(sql`UPDATE sync_sweep_promises SET registered_solver_id=md5('other-solver')::uuid WHERE id<>${p.sim_job_id}::uuid`);
      await nested.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${p.sim_job_id}::uuid
        AND point_content_signature<>${p.point_content_signature}`);
      await nested.execute(sql`UPDATE progressive_worker_reports SET report=report||'{"assignmentSignature":"assigned"}'::jsonb
        WHERE sim_job_id=${p.sim_job_id}::uuid`);
      await nested.execute(sql`INSERT INTO progressive_worker_delivery_failures
        (sim_job_id,point_content_signature,state,last_error,last_http_status,remote_conflict_ids,retry_after)
        VALUES(${p.sim_job_id}::uuid,${p.point_content_signature},'conflict','Progressive evidence delivery failed (409): progressive_scope_closed',409,'[]'::jsonb,NULL)`);
      await nested.execute(sql`UPDATE result_attempts SET evidence_payload='{"failure_disposition":"hard_solver","converged":false}'::jsonb
        WHERE id=${p.result_attempt_id}::uuid`);
      const pick = () => nested.execute(progressiveDeliverySelectionSql(true));
      expect(await pick()).toEqual([]);
      // The same point has a different, independently eligible diagnostic
      // attempt in sequence 2. Sequence 1 must not borrow its eligibility.
      await nested.execute(sql`INSERT INTO result_attempts
        SELECT md5('alternate-scope-diagnostic')::uuid,sim_job_id,engine_job_id,result_id,aoa_deg,engine_case_slug,
          '{"failure_disposition":"material_domain","converged":false}'::jsonb FROM result_attempts WHERE id=${p.result_attempt_id}::uuid`);
      // Production staging associations are immutable. Replace this fixture association
      // through the supported delete/insert events so the index observes both sides.
      await nested.execute(sql`DELETE FROM progressive_worker_evidence_attempts
        WHERE sim_job_id=${p.sim_job_id}::uuid AND point_content_signature=${p.point_content_signature} AND sequence=2`);
      await nested.execute(sql`INSERT INTO progressive_worker_evidence_attempts
        VALUES(${p.sim_job_id}::uuid,2,md5('alternate-scope-diagnostic')::uuid,${p.point_content_signature})`);
      const [eligible] = await pick();
      expect(eligible).toMatchObject({sim_job_id:p.sim_job_id,sequence:2,point_content_signature:p.point_content_signature});
      expect(await nested.execute(progressiveDeliveryProbeSql())).toHaveLength(1);
      expect(eligible.result_attempt_id).not.toBe(p.result_attempt_id);
      await nested.execute(sql`DELETE FROM progressive_worker_delivery_diagnostics WHERE result_attempt_id=md5('alternate-scope-diagnostic')::uuid`);
      expect(await nested.execute(progressiveDeliveryProbeSql())).toHaveLength(1);
      expect((await pick())[0]).toEqual(eligible);
      const claimed = await nested.execute(progressiveDeliverySelectionSql(true,"44444444-4444-4444-8444-444444444444"));
      expect(claimed).toEqual([eligible]);
      expect(await pick()).toEqual([]);
      await nested.execute(sql`UPDATE progressive_worker_evidence_delivery_claims SET claim_expires_at=clock_timestamp()-interval '1 second'`);
      await nested.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${p.sim_job_id}::uuid,2)`);
      expect(await pick()).toEqual([]);
      await nested.execute(sql`UPDATE progressive_worker_delivery_failures SET last_error='transfer timed out'
        WHERE sim_job_id=${p.sim_job_id}::uuid AND point_content_signature=${p.point_content_signature}`);
      expect((await pick())[0]).toMatchObject({sequence:1,result_attempt_id:p.result_attempt_id});
      // Only a confirmed failure of this binding may wait. A different
      // attempt for the same point remains independently claimable.
      await nested.execute(sql`UPDATE progressive_worker_delivery_failures
        SET state='retry',last_http_status=503,retry_after=clock_timestamp(),result_attempt_id=${p.result_attempt_id}::uuid,
          last_error='Progressive evidence delivery failed (503): progressive_diagnostic_scope_pending Diagnostic receipt awaits the exact terminal stop acknowledgement'
        WHERE sim_job_id=${p.sim_job_id}::uuid AND point_content_signature=${p.point_content_signature}`);
      expect((await pick())[0]?.result_attempt_id).toBe(p.result_attempt_id);
      await nested.execute(sql`UPDATE progressive_worker_delivery_failures SET sequence=1
        WHERE sim_job_id=${p.sim_job_id}::uuid AND point_content_signature=${p.point_content_signature}`);
      expect(await pick()).toEqual([]);
      await nested.execute(sql`DELETE FROM progressive_worker_report_conflicts WHERE sim_job_id=${p.sim_job_id}::uuid AND sequence=2`);
      expect((await pick())[0]).toEqual(eligible);
      await nested.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES(${p.sim_job_id}::uuid,${p.point_content_signature})`);
      expect(await pick()).toEqual([]);
      throw scopeRollback;
    })).rejects.toBe(scopeRollback);

    const claimRollback = new Error("Rollback isolated delivery claim");
    await expect(
      transaction.transaction(async (nested) => {
        const first = await nested.execute(
          progressiveDeliverySelectionSql(
            true,
            "11111111-1111-4111-8111-111111111111",
          ),
        );
        expect(first).toHaveLength(1);
        const [storedClaim] = await nested.execute(
          sql`SELECT claim_token FROM progressive_worker_evidence_delivery_claims
            WHERE sim_job_id=${first[0].sim_job_id}::uuid
              AND point_content_signature=${first[0].point_content_signature}`,
        );
        expect(storedClaim.claim_token).toBe(
          "11111111-1111-4111-8111-111111111111",
        );
        const second = await nested.execute(
          progressiveDeliverySelectionSql(
            true,
            "22222222-2222-4222-8222-222222222222",
          ),
        );
        expect(second).toHaveLength(1);
        expect(second[0].point_content_signature).not.toBe(
          first[0].point_content_signature,
        );
        throw claimRollback;
      }),
    ).rejects.toBe(claimRollback);
    const [due] = await transaction.execute(
      sql`SELECT id FROM fixture_jobs WHERE variant='due-retry'`,
    );
    await transaction.execute(sql`UPDATE progressive_worker_reports SET created_at=timestamptz '2020-01-01T00:00:00Z'
      WHERE sim_job_id IN (SELECT id FROM fixture_jobs WHERE variant IN ('eligible-active','eligible-cancelled','eligible-expired'))`);
    for (const active of [true, false])
      expect((await selected(active))[0].sim_job_id).toBe(due.id);
    await transaction.execute(sql`UPDATE progressive_worker_delivery_failures SET retry_after=clock_timestamp()+interval '1 day'
      WHERE sim_job_id=${due.id}::uuid`);
    for (const active of [true, false])
      expect((await selected(active))[0].sim_job_id).not.toBe(due.id);
    await transaction.execute(sql`UPDATE progressive_worker_delivery_failures SET retry_after=clock_timestamp()-interval '1 second'
      WHERE sim_job_id=${due.id}::uuid`);
    await transaction.execute(
      sql`UPDATE sync_sweep_promises SET status='cancelled'`,
    );
    expect(await selected(true)).toEqual(await expected(false));
    for (const statement of [
      sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
      sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
      sql`UPDATE sync_api_settings SET upstream_base_url=NULL`,
      sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('unregistered')::uuid`,
    ]) {
      const rollback = new Error("Rollback isolated delivery settings");
      await expect(
        transaction.transaction(async (nested) => {
          await nested.execute(statement);
          expect(
            await nested.execute(progressiveDeliverySelectionSql(true)),
          ).toEqual([]);
          expect(
            await nested.execute(progressiveDeliverySelectionSql(false)),
          ).toEqual([]);
          throw rollback;
        }),
      ).rejects.toBe(rollback);
    }
    // Reproduce the remote-dense shape missed by the HUB-only index fixture:
    // many owned jobs and cumulative reports, with few undelivered points.
    await transaction.execute(sql`CREATE TEMP TABLE dense_worker_jobs ON COMMIT DROP AS
      SELECT md5('dense-worker-'||ordinal)::uuid id,md5('dense-attempt-'||ordinal)::uuid attempt_id,
        md5('dense-result-'||ordinal)::uuid result_id,md5('dense-point-'||ordinal) point_signature
      FROM generate_series(1,12000) ordinal`);
    const writeCosts: Record<string, number> = {};
    let marked = performance.now();
    const measured = (name: string) => {
      const now = performance.now();
      writeCosts[name] = Math.round(now - marked);
      marked = now;
    };
    const bulk = async (name: string, statement: ReturnType<typeof sql>) => {
      try {
        await transaction.execute(statement);
      } catch (error) {
        const e = error as { code?: string; where?: string };
        throw Error(name + " " + e.code + " " + (e.where ?? "").slice(-750));
      }
    };
    await bulk("sim_jobs",sql`INSERT INTO sim_jobs
      SELECT id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',true,'upstreamBaseUrl','https://fixture.invalid')
      FROM dense_worker_jobs`);
    await bulk("sync_sweep_promises",sql`INSERT INTO sync_sweep_promises
      SELECT id,'active',clock_timestamp()+interval '1 day',md5('solver')::uuid,'https://fixture.invalid' FROM dense_worker_jobs`);
    await bulk("result_attempts",sql`INSERT INTO result_attempts
      SELECT attempt_id,id,id::text,result_id,0,'dense-case','{"retainedFixture":true}'::jsonb FROM dense_worker_jobs`);
    measured("jobsPromisesAndAttemptsMs");
    await bulk("progressive_worker_reports",sql`INSERT INTO progressive_worker_reports
      SELECT id,sequence,clock_timestamp(),'{"result":{}}'::jsonb,md5(id::text||sequence::text),
        timestamptz '2025-01-01'+sequence*interval '1 second'
      FROM dense_worker_jobs CROSS JOIN generate_series(1,16) sequence`);
    measured("reportsMs");
    await bulk("progressive_worker_evidence_attempts",sql`INSERT INTO progressive_worker_evidence_attempts
      SELECT id,sequence,attempt_id,point_signature FROM dense_worker_jobs CROSS JOIN generate_series(1,16) sequence`);
    measured("stagingMs");
    await bulk("progressive_worker_hub_receipts",sql`INSERT INTO progressive_worker_hub_receipts SELECT id,point_signature FROM dense_worker_jobs`);
    measured("receiptsMs");
    await transaction.execute(sql`INSERT INTO progressive_worker_reports
      SELECT id,n,clock_timestamp(),'{"result":{}}'::jsonb,md5(n::text),timestamptz '2030-01-01' + n*interval '1 second'
      FROM fixture_jobs CROSS JOIN generate_series(101,4196)n WHERE variant='eligible-active'`);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_attempts
      SELECT b.sim_job_id,n,b.result_attempt_id,b.point_content_signature FROM (
        SELECT s.* FROM fixture_jobs j JOIN progressive_worker_evidence_attempts s ON s.sim_job_id=j.id
        WHERE j.variant='eligible-active' AND s.sequence=1 ORDER BY s.result_attempt_id LIMIT 1
      ) b CROSS JOIN generate_series(101,4196)n`);
    measured("repeatedPendingAliasesMs");
    console.info(JSON.stringify({component:"dense-worker-inserts",...writeCosts}));
    await transaction.execute(sql.raw(readFileSync(new URL('../migrations/0195_remote_worker_identity_index.sql', import.meta.url), 'utf8')));
    const repair = readFileSync(new URL('../migrations/0196_restore_remote_worker_identity_index.sql', import.meta.url), 'utf8');
    // Both present-index and already-removed containment states must repair.
    await transaction.execute(sql.raw(repair));
    await transaction.execute(sql`DROP INDEX sim_jobs_remote_worker_identity_idx`);
    await transaction.execute(sql.raw(repair));
    expect(await transaction.execute(sql`SELECT indisvalid,indisready FROM pg_index
      WHERE indexrelid='pg_temp.sim_jobs_remote_worker_identity_idx'::regclass`)).toEqual([{ indisvalid: true, indisready: true }]);
    await transaction.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 day'
      WHERE id=md5('eligible-active')::uuid`);
    await analyzeSelectionFixture(transaction);
    for (const active of [false, true]) {
      const wanted = await expected(active);
      const rollback = new Error('restore dense full claim');
      try {
        await transaction.transaction(async (nested) => {
          await nested.execute(sql`SET LOCAL statement_timeout='10s'`);
          const [explained] = await nested.execute(sql`EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON)
            ${progressiveDeliverySelectionSql(active, '44444444-4444-4444-8444-444444444444')}`);
          const plan = (explained['QUERY PLAN'] as Array<Record<string, unknown>>)[0];
          const nodes: Array<Record<string, unknown>> = [];
          const visit = (node: Record<string, unknown>) => {
            nodes.push(node);
            for (const child of (node.Plans ?? []) as Array<Record<string, unknown>>) visit(child);
          };
          visit(plan.Plan as Record<string, unknown>);
          const scans = (relation: string) =>
            nodes.filter(
              (n) =>
                n["Relation Name"] === relation &&
                Number(n["Actual Loops"]) > 0,
            );
          const examined = (relation: string) =>
            scans(relation).reduce(
              (total, n) =>
                total +
                Number(n["Actual Loops"]) *
                  (Number(n["Actual Rows"]) +
                    Number(n["Rows Removed by Filter"] ?? 0) +
                    Number(n["Rows Removed by Index Recheck"] ?? 0)),
              0,
            );
          const probes = (relation: string) =>
            scans(relation).reduce(
              (sum, n) => sum + Number(n["Actual Loops"]),
              0,
            );
          const pages = (relation: string) =>
            scans(relation).reduce(
              (sum, n) =>
                sum +
                [
                  "Local Hit Blocks",
                  "Local Read Blocks",
                  "Shared Hit Blocks",
                  "Shared Read Blocks",
                ].reduce((count, key) => count + Number(n[key] ?? 0), 0),
              0,
            );
          const costs = Object.fromEntries(
            [
              "progressive_worker_evidence_attempts",
              "progressive_worker_delivery_points",
              "progressive_worker_delivery_order",
              "progressive_worker_reports",
              "sim_jobs",
            ].map((r) => [r, examined(r)]),
          );
          console.info(
            JSON.stringify({
              component: "dense-worker-full-claim",
              active,
              workerJobs: 12000,
              historicalReports: 192000,
              additionalPendingAliases: 4096,
              executionMs: plan["Execution Time"],
              rowsExamined: costs,
              sourceProbes: probes("progressive_worker_evidence_attempts"),
              sourcePages: pages("progressive_worker_evidence_attempts"),
            }),
          );
          if (process.env.DEVCOORDINATOR_DIAGNOSTICS_DIR)
            writeFileSync(
              join(
                process.env.DEVCOORDINATOR_DIAGNOSTICS_DIR,
                `dense-full-claim-${active}.plan.json`,
              ),
              JSON.stringify({
                executionMs: plan["Execution Time"],
                rowsExamined: costs,
                scans: nodes
                  .filter((n) => n["Relation Name"])
                  .map((n) => ({
                    relation: n["Relation Name"],
                    index: n["Index Name"],
                    type: n["Node Type"],
                    rows: n["Actual Rows"],
                    loops: n["Actual Loops"],
                    filtered: n["Rows Removed by Filter"],
                  })),
              }),
            );
          const sourceScans = scans("progressive_worker_evidence_attempts");
          expect(sourceScans.length).toBeGreaterThan(0);
          expect(
            sourceScans.every((n) =>
              ["Index Scan", "Index Only Scan"].includes(
                String(n["Node Type"]),
              ),
            ),
          ).toBe(true);
          expect(
            examined("progressive_worker_evidence_attempts"),
          ).toBeLessThanOrEqual(1);
          expect(probes("progressive_worker_evidence_attempts")).toBe(1);
          expect(pages("progressive_worker_evidence_attempts")).toBeLessThan(
            20,
          );
          expect(probes("progressive_worker_delivery_order")).toBeLessThan(130);
          expect(probes("progressive_worker_reports")).toBeLessThan(180);
          expect(probes("sim_jobs")).toBeLessThan(100);
          for (const cte of ["CTE pending_bindings", "CTE eligible_bindings"]) {
            expect(
              nodes
                .filter((n) => n["Subplan Name"] === cte)
                .map((n) => n["Actual Loops"]),
            ).toEqual([1]);
          }
          expect(examined("progressive_worker_delivery_points")).toBeLessThan(
            120,
          );
          expect(examined("progressive_worker_delivery_order")).toBeLessThan(
            180,
          );
          expect(examined("progressive_worker_reports")).toBeLessThan(180);
          const jobLookups = scans("sim_jobs");
          expect(jobLookups.length).toBeGreaterThan(0);
          expect(
            jobLookups.every(
              (n) =>
                ["Index Scan", "Index Only Scan"].includes(
                  String(n["Node Type"]),
                ) &&
                /\bid\s*=\s*\w+\.sim_job_id\b/.test(String(n["Index Cond"])),
            ),
          ).toBe(true);
          expect(examined("sim_jobs")).toBeLessThan(100);
          expect(await nested.execute(sql`SELECT sim_job_id,sequence::integer AS sequence,result_attempt_id,point_content_signature
            FROM progressive_worker_evidence_delivery_claims`)).toEqual(wanted.map((row) => ({
              sim_job_id: row.sim_job_id, sequence: row.sequence, result_attempt_id: row.result_attempt_id,
              point_content_signature: row.point_content_signature,
            })));
          throw rollback;
        });
        throw new Error('Dense claim fixture did not roll back');
      } catch (error) {
        if (error !== rollback) throw error;
      }
      expect(await transaction.execute(sql`SELECT * FROM progressive_worker_evidence_delivery_claims`)).toEqual([]);
      expect(await selected(active)).toEqual(wanted);
    }

  });
}, 120_000);

it("claims disjoint signed points and reopens every racing late alias across worker connections", async () => {
  const schema = "delivery_race_" + randomUUID().replaceAll("-", "");
  await client.sql.unsafe(`CREATE SCHEMA ${schema}`);
  const peers = createClient({
    max: 2,
    connection: { search_path: schema + ",public", statement_timeout: "10s" },
  });
  const job = randomUUID(),
    firstAttempt = randomUUID(),
    secondAttempt = randomUUID();
  const first = "a".repeat(64),
    second = "b".repeat(64),
    solver = randomUUID();
  try {
    await peers.sql.unsafe(`
      CREATE TABLE sim_jobs(id uuid PRIMARY KEY,request_payload jsonb);
      CREATE TABLE result_attempts(id uuid PRIMARY KEY,sim_job_id uuid,engine_job_id text,result_id uuid,
        aoa_deg double precision,engine_case_slug text,evidence_payload jsonb);
      CREATE TABLE progressive_worker_reports(sim_job_id uuid,sequence bigint,created_at timestamptz,
        acknowledged_at timestamptz,content_signature text,report jsonb,PRIMARY KEY(sim_job_id,sequence));
      CREATE TABLE progressive_worker_evidence_attempts(sim_job_id uuid,sequence bigint,result_attempt_id uuid,
        point_content_signature text,PRIMARY KEY(sim_job_id,sequence,result_attempt_id));
      CREATE INDEX race_source_attempt_idx ON progressive_worker_evidence_attempts(result_attempt_id);
      CREATE TABLE progressive_worker_hub_receipts(sim_job_id uuid,sequence bigint,result_attempt_id uuid,
        point_content_signature text, PRIMARY KEY(sim_job_id,point_content_signature),
        FOREIGN KEY(sim_job_id,sequence,result_attempt_id) REFERENCES progressive_worker_evidence_attempts ON DELETE CASCADE);
      CREATE TABLE progressive_worker_report_conflicts(sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence));
      CREATE TABLE progressive_worker_evidence_delivery_claims(sim_job_id uuid,sequence bigint,result_attempt_id uuid,
        point_content_signature text,claim_token uuid,claim_expires_at timestamptz,PRIMARY KEY(sim_job_id,point_content_signature));
      CREATE TABLE progressive_worker_delivery_failures(sim_job_id uuid,point_content_signature text,state text,last_error text,
        last_http_status int,remote_conflict_ids jsonb,retry_after timestamptz,PRIMARY KEY(sim_job_id,point_content_signature));
      CREATE TABLE sync_sweep_promises(id uuid PRIMARY KEY,status text,"expiresAt" timestamptz,registered_solver_id uuid,source_base_url text);
      CREATE TABLE sync_api_settings(id int,remote_solver_transfer_paused boolean,remote_solver_auth_token text,
        remote_solver_registered_id uuid,instance_id uuid,instance_name text,upstream_base_url text)
    `);
    await peers.sql`INSERT INTO sim_jobs VALUES(${job},jsonb_build_object('remoteSolver',true,'syncPromiseId',${job}::text,'upstreamBaseUrl','fixture'))`;
    await peers.sql`INSERT INTO sync_api_settings VALUES(1,false,'test-owner',${solver},${randomUUID()},'isolated','fixture')`;
    await peers.sql`INSERT INTO sync_sweep_promises VALUES(${job},'active',now()+interval '1 day',${solver},'fixture')`;
    await peers.sql`INSERT INTO result_attempts VALUES(${firstAttempt},${job},${job},${randomUUID()},1,'real-case','{}'),
      (${secondAttempt},${job},${job},${randomUUID()},2,'real-case','{}')`;
    await peers.sql`INSERT INTO progressive_worker_reports SELECT ${job},n,timestamptz '2025-01-01'+n*interval '1 second',
      now(),md5(n::text),'{"result":{}}'::jsonb FROM generate_series(1,4) n`;
    await peers.sql`INSERT INTO progressive_worker_evidence_attempts VALUES(${job},1,${firstAttempt},${first}),(${job},2,${secondAttempt},${second})`;
    await installDeliveryStopFixture(peers.db);
    await peers.sql.begin(async (tx) => {
      for (const statement of deliveryIndexMigration.split(
        "--> statement-breakpoint",
      )) {
        await tx.unsafe(
          statement
            .replaceAll("public.", schema + ".")
            .replaceAll(
              "search_path=pg_catalog,public",
              "search_path=pg_catalog," + schema,
            ),
        );
      }
    });
    await peers.db.transaction(async (owner) => {
      const a = await owner.execute(
        progressiveDeliverySelectionSql(true, randomUUID()),
      );
      expect(a.map((r) => r.point_content_signature)).toEqual([first]);
      const b = await peers.db.transaction((other) =>
        other.execute(progressiveDeliverySelectionSql(false, randomUUID())),
      );
      expect(b.map((r) => r.point_content_signature)).toEqual([second]);
    });
    expect(
      await peers.db.execute(progressiveDeliverySelectionSql(false)),
    ).toHaveLength(0);
    await peers.sql`DELETE FROM progressive_worker_evidence_delivery_claims`;

    for (const [index, isolation] of [
      "read committed",
      "repeatable read",
    ].entries()) {
      await peers.sql`INSERT INTO progressive_worker_hub_receipts VALUES(${job},1,${firstAttempt},${first})`;
      const latestSequence = index + 3;
      let remove: Promise<string | undefined> | undefined;
      let started!: (pid: number) => void;
      const receiverPid = new Promise<number>((resolve) => {
        started = resolve;
      });
      try {
        await peers.sql.begin(async (writer) => {
          const [session] = await writer`SELECT pg_backend_pid() AS pid`;
          // These bytes are a genuine later staged alias of the already received point.
          await writer`INSERT INTO progressive_worker_evidence_attempts VALUES(${job},${latestSequence},${firstAttempt},${first})`;
          remove = peers.sql
            .begin("isolation level " + isolation, async (receiver) => {
              const [peer] = await receiver`SELECT pg_backend_pid() AS pid`;
              started(peer.pid);
              await receiver`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${job} AND point_content_signature=${first}`;
              return undefined;
            })
            .catch((e: { code?: string }) => {
              if (e.code !== "40001") throw e;
              return e.code;
            });
          const pid = await receiverPid;
          let blocked = false;
          for (let n = 0; n < 100 && !blocked; n++) {
            const [r] =
              await client.sql`SELECT ${session.pid}::int=ANY(pg_blocking_pids(${pid})) AS waiting`;
            blocked = r.waiting;
            if (!blocked)
              await new Promise((resolve) => setTimeout(resolve, 10));
          }
          expect(blocked).toBe(true);
          expect(
            await writer`SELECT sequence FROM progressive_worker_delivery_order WHERE point_content_signature=${first}`,
          ).toHaveLength(0);
        });
      } finally {
        const result = await remove;
        if (isolation === "repeatable read") {
          expect(result).toBe("40001");
          await peers.sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${job} AND point_content_signature=${first}`;
        } else expect(result).toBeUndefined();
      }
      const sources =
        await peers.sql`SELECT sequence::int AS n FROM progressive_worker_delivery_order
        WHERE sim_job_id=${job} AND point_content_signature=${first} ORDER BY sequence`;
      expect(sources.map((r) => r.n)).toEqual(index === 0 ? [1, 3] : [1, 3, 4]);
    }
  } finally {
    await peers.sql.end({ timeout: 5 });
    await client.sql.unsafe(`DROP SCHEMA ${schema} CASCADE`);
  }
}, 45_000);
