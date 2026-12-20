import { unexpectedWorkerJobScans } from "../test-support/worker-ownership-plan";
import { fixtureStagingCandidateView, useFixtureStagingKeys } from "../test-support/staging-candidate-view";
import { afterAll, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { createClient, type DB } from "../src/client";
import { verifyRemoteWorkerIdentityIndex } from "../test-support/remote-worker-index-fixture";
import {
  progressiveStagingSelectionSql,
  priorPromiseStagingOwnerSql,
  requestPriorPromiseStaging,
} from "../../../apps/sweeper/src/progressive-staging-selection";
import { ProgressivePriorStagingPriority } from "../../../apps/sweeper/src/progressive-prior-staging";
import { nextProgressiveEvidenceWakeAt } from "../../../apps/sweeper/src/progressive-evidence-service";
import {
  progressiveEvidenceWakeSql,
  type ProgressiveEvidenceWakeScope,
} from "../../../apps/sweeper/src/progressive-evidence-wake";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());

it("avoids bulky HUB job scans while retaining disabled-worker staging custody", async () => {
  await verifyRemoteWorkerIdentityIndex(client.db, true, [
    { name: "staging-active", query: () => progressiveStagingSelectionSql(true) },
    { name: "staging-backlog", query: () => progressiveStagingSelectionSql(false) },
  ]);
}, 120_000);

async function withWakeFixture(
  scope: ProgressiveEvidenceWakeScope,
  run: (connection: DB) => Promise<void>,
) {
  await client.db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await transaction.execute(sql`CREATE TEMP TABLE wake_cases ON COMMIT DROP AS
      SELECT md5('wake-'||variant)::uuid id,variant FROM unnest(ARRAY[
        'ready','future-retry','live-claim','retry-and-claim','retry-after-claim','expired-retry','expired-claim',
        'null-claim-expiry','wrong-owner','wrong-upstream','wrong-job-upstream','not-remote',
        'unacknowledged','null-result','already-finished','blocked','wrong-attempt-job','wrong-engine','missing-result-id']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 id,false remote_solver_transfer_paused,'fixture-token'::text remote_solver_auth_token,
        'https://wake.invalid'::text upstream_base_url,md5('unselected')::uuid remote_solver_registered_id`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs (
      id uuid PRIMARY KEY,request_payload jsonb,ingest_lease_token uuid,ingest_lease_expires_at timestamptz,
      status sim_job_status DEFAULT 'running') ON COMMIT DROP`);
    await transaction.execute(sql`CREATE INDEX wake_fixture_ingest_lease_idx ON sim_jobs(status,ingest_lease_expires_at)`);
    await transaction.execute(sql`INSERT INTO sim_jobs
      SELECT id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',variant<>'not-remote',
        'upstreamBaseUrl',CASE WHEN variant='wrong-job-upstream' THEN 'https://foreign.invalid' ELSE 'https://wake.invalid' END),
        CASE WHEN variant IN ('live-claim','expired-claim','retry-and-claim','retry-after-claim','null-claim-expiry') THEN id END,
        CASE WHEN variant IN ('live-claim','retry-and-claim') THEN clock_timestamp()+interval '2 hours'
          WHEN variant='retry-after-claim' THEN clock_timestamp()+interval '1 hour'
          WHEN variant='expired-claim' THEN clock_timestamp()-interval '1 hour' END
      FROM wake_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,CASE WHEN variant='wrong-owner' THEN md5('foreign')::uuid ELSE id END registered_solver_id,
        CASE WHEN variant='wrong-upstream' THEN 'https://foreign.invalid' ELSE 'https://wake.invalid' END source_base_url
      FROM wake_cases`);
    await transaction.execute(
      sql`CREATE UNIQUE INDEX wake_promise_identity_idx ON sync_sweep_promises((id::text))`,
    );
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports (
      sim_job_id uuid,sequence bigint,acknowledged_at timestamptz,report jsonb,created_at timestamptz,
      assignment_signature text GENERATED ALWAYS AS (report->>'assignmentSignature') STORED,
      stopped_engine_job_id text GENERATED ALWAYS AS (CASE WHEN report#>>'{stopProof,execution_stopped}'='true'
        THEN report#>>'{stopProof,job_id}' END) STORED,
      PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE INDEX wake_report_stop_idx ON progressive_worker_reports
      (sim_job_id,assignment_signature,stopped_engine_job_id) WHERE stopped_engine_job_id IS NOT NULL`);
    await transaction.execute(fixtureStagingCandidateView);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts (
      sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_worker_reports
      SELECT id,1,CASE WHEN variant<>'unacknowledged' THEN clock_timestamp() END,
        CASE WHEN variant='null-result' THEN '{"result":null}'::jsonb ELSE '{"result":{}}'::jsonb END,
        timestamptz '2026-01-01' FROM wake_cases`);
    await transaction.execute(sql`CREATE INDEX wake_report_source_idx ON progressive_worker_reports(created_at,sim_job_id,sequence)
      WHERE acknowledged_at IS NOT NULL AND jsonb_typeof(report->'result')='object'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_receipts (
      sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      SELECT id,1 FROM wake_cases WHERE ${scope === "delivery"} OR variant='already-finished'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_staging_failures (
      sim_job_id uuid,sequence bigint,retry_after timestamptz,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_worker_staging_failures
      SELECT id,1,clock_timestamp()+CASE WHEN variant='expired-retry' THEN interval '-1 hour'
        WHEN variant='retry-after-claim' THEN interval '3 hours' ELSE interval '1 hour' END
      FROM wake_cases WHERE variant IN ('future-retry','retry-and-claim','retry-after-claim','expired-retry')`);
    await transaction.execute(sql`CREATE TEMP TABLE result_attempts (
      id uuid PRIMARY KEY,sim_job_id uuid,engine_job_id text,result_id uuid,evidence_payload jsonb) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,result_id)
      SELECT id,CASE WHEN variant='wrong-attempt-job' THEN md5('foreign')::uuid ELSE id END,
        CASE WHEN variant='wrong-engine' THEN 'foreign' ELSE id::text END,
        CASE WHEN variant<>'missing-result-id' THEN id END FROM wake_cases`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_attempts (
      sim_job_id uuid,sequence bigint,result_attempt_id uuid,point_content_signature text,
      PRIMARY KEY(sim_job_id,sequence,result_attempt_id)) ON COMMIT DROP`);
    await transaction.execute(
      sql`INSERT INTO progressive_worker_evidence_attempts SELECT id,1,id,id::text FROM wake_cases`,
    );
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_hub_receipts (
      sim_job_id uuid,point_content_signature text,PRIMARY KEY(sim_job_id,point_content_signature)) ON COMMIT DROP`);
    await transaction.execute(
      sql`INSERT INTO progressive_worker_hub_receipts SELECT id,id::text FROM wake_cases WHERE variant='already-finished'`,
    );
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_delivery_failures (
      sim_job_id uuid,point_content_signature text,state text,retry_after timestamptz,
      last_http_status integer,last_error text,remote_conflict_ids jsonb DEFAULT '[]'::jsonb,
      sequence bigint,result_attempt_id uuid,
      PRIMARY KEY(sim_job_id,point_content_signature)) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_worker_delivery_failures(sim_job_id,point_content_signature,state,retry_after)
      SELECT id,id::text,CASE WHEN variant='blocked' THEN 'blocked' ELSE 'retry' END,
        clock_timestamp()+CASE WHEN variant IN ('expired-retry','blocked') THEN interval '-1 hour'
          WHEN variant='retry-after-claim' THEN interval '3 hours' ELSE interval '1 hour' END
      FROM wake_cases WHERE variant IN ('future-retry','retry-and-claim','retry-after-claim','expired-retry','blocked')`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_delivery_claims (
      sim_job_id uuid,point_content_signature text,claim_token uuid,claim_expires_at timestamptz,
      PRIMARY KEY(sim_job_id,point_content_signature)) ON COMMIT DROP`);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
      SELECT id,id::text,ingest_lease_token,ingest_lease_expires_at FROM sim_jobs WHERE ingest_lease_token IS NOT NULL`);
    await run(connection);
  });
}

const wakeSources = (["staging", "delivery"] as const).flatMap(scope =>
  (["source", "keys"] as const).map(reads => ({scope, reads})));

it.each(wakeSources)(
  "wakes $scope via $reads only for owned pending work after every claim and retry deadline",
  async ({scope, reads}) => {
    await withWakeFixture(scope, async (connection) => {
      if (reads === "keys") await useFixtureStagingKeys(connection);
      const selectVariant = async (variant: string) => {
        await connection.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=
        (SELECT id FROM wake_cases WHERE variant=${variant})`);
      };
      for (const variant of ["ready", "expired-retry", "expired-claim"]) {
        await selectVariant(variant);
        const before = Date.now();
        const wake = await nextProgressiveEvidenceWakeAt(connection, scope);
        expect(wake?.getTime()).toBeGreaterThanOrEqual(before - 1000);
        expect(wake?.getTime()).toBeLessThanOrEqual(Date.now() + 1000);
      }
      for (const variant of [
        "future-retry",
        "live-claim",
        "retry-and-claim",
        "retry-after-claim",
      ]) {
        await selectVariant(variant);
        const [expected] = await connection.execute(
          scope === "staging"
            ? sql`SELECT greatest(failure.retry_after,job.ingest_lease_expires_at) deadline
          FROM wake_cases fixture JOIN sim_jobs job ON job.id=fixture.id
          LEFT JOIN progressive_worker_staging_failures failure ON failure.sim_job_id=fixture.id
          WHERE fixture.variant=${variant}`
            : sql`SELECT greatest(failure.retry_after,claim.claim_expires_at) deadline
          FROM wake_cases fixture
          LEFT JOIN progressive_worker_delivery_failures failure ON failure.sim_job_id=fixture.id
          LEFT JOIN progressive_worker_evidence_delivery_claims claim ON claim.sim_job_id=fixture.id
          WHERE fixture.variant=${variant}`,
        );
        const deadline =
          expected.deadline instanceof Date
            ? expected.deadline
            : new Date(String(expected.deadline));
        expect(
          (await nextProgressiveEvidenceWakeAt(connection, scope))?.getTime(),
        ).toBe(deadline.getTime());
      }
      for (const variant of [
        "wrong-owner",
        "wrong-upstream",
        "wrong-job-upstream",
        "not-remote",
        "unacknowledged",
        "null-result",
        "already-finished",
        "null-claim-expiry",
        ...(scope === "delivery"
          ? [
              "blocked",
              "wrong-attempt-job",
              "wrong-engine",
              "missing-result-id",
            ]
          : []),
      ]) {
        await selectVariant(variant);
        expect(
          await nextProgressiveEvidenceWakeAt(connection, scope),
          variant,
        ).toBeNull();
      }
      await selectVariant("ready");
      for (const statement of [
        sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
        sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
        sql`UPDATE sync_api_settings SET upstream_base_url=NULL`,
      ]) {
        const rollback = new Error("restore wake settings");
        await expect(
          connection.transaction(async (transaction) => {
            await transaction.execute(statement);
            expect(
              await nextProgressiveEvidenceWakeAt(
                transaction as unknown as DB,
                scope,
              ),
            ).toBeNull();
            throw rollback;
          }),
        ).rejects.toBe(rollback);
      }
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('absent')::uuid`,
      );
      expect(await nextProgressiveEvidenceWakeAt(connection, scope)).toBeNull();
    });
  },
);

it.each(["source", "keys"] as const)("keeps only eligible sequences and exact attempts when repeated bindings share a deadline (%s)", async (reads) => {
  await withWakeFixture("delivery", async db => {
    const [job] = await db.execute(sql`SELECT id FROM wake_cases WHERE variant='future-retry'`);
    await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${job.id}::uuid`);
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,acknowledged_at,report,created_at)
      SELECT sim_job_id,n,acknowledged_at,report,created_at FROM progressive_worker_reports
      CROSS JOIN generate_series(2,4)n WHERE sim_job_id=${job.id}::uuid AND sequence=1`);
    await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts SELECT ${job.id}::uuid,n FROM generate_series(2,4)n`);
    await db.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,result_id)
      VALUES(md5('competing-attempt')::uuid,${job.id}::uuid,'wrong-engine',${job.id}::uuid)`);
    await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts
      SELECT ${job.id}::uuid,n,CASE WHEN n=4 THEN md5('competing-attempt')::uuid ELSE ${job.id}::uuid END,${job.id}::text
      FROM generate_series(2,4)n`);
    if (reads === "keys") await useFixtureStagingKeys(db);
    const wake = async () => (await db.execute(progressiveEvidenceWakeSql("delivery", false)))[0].wake_at;
    const [expected] = await db.execute(sql`SELECT retry_after FROM progressive_worker_delivery_failures WHERE sim_job_id=${job.id}::uuid`);
    await db.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${job.id}::uuid,1),(${job.id}::uuid,2)`);
    expect(await wake()).toEqual(expected.retry_after);
    await db.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${job.id}::uuid,3)`);
    expect(await wake()).toBeNull();
    await db.execute(sql`UPDATE result_attempts SET engine_job_id=${job.id}::text WHERE id=md5('competing-attempt')::uuid`);
    expect(await wake()).toEqual(expected.retry_after);
    await db.execute(sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id=${job.id}::uuid AND sequence=4`);
    expect(await wake()).toBeNull();
  });
});

it.each(["source", "keys"] as const)(
  "defers only the pending diagnostic binding in ready and deadline wakes until an acknowledged stop (%s)",
  async (reads) => {
    await withWakeFixture("delivery", async db => {
      const [job] = await db.execute(sql`SELECT id FROM wake_cases WHERE variant='future-retry'`);
      const id = String(job.id);
      await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${id}::uuid`);
      // The same point appears before and after the failing report. Only
      // sequence 2 identifies the failure, independent of the delivery alias.
      await db.execute(sql`UPDATE progressive_worker_reports SET report=report||'{"assignmentSignature":"assigned"}'::jsonb
        WHERE sim_job_id=${id}::uuid`);
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,acknowledged_at,report,created_at)
        SELECT sim_job_id,n,acknowledged_at,report,created_at FROM progressive_worker_reports
        CROSS JOIN generate_series(2,3)n WHERE sim_job_id=${id}::uuid`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts SELECT ${id}::uuid,n FROM generate_series(2,3)n`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts
        SELECT ${id}::uuid,n,${id}::uuid,${id}::text FROM generate_series(2,3)n`);
      if (reads === "keys") await useFixtureStagingKeys(db);
      const ready = async () => (await db.execute(progressiveEvidenceWakeSql("delivery", true)))[0]?.wake_at ?? null;
      const deadline = async () => (await db.execute(progressiveEvidenceWakeSql("delivery", false)))[0].wake_at;
      const sleeping = async () => {
        expect(await ready()).toBeNull();
        expect(await deadline()).toBeNull();
      };
      const [failure] = await db.execute(sql`UPDATE progressive_worker_delivery_failures
        SET sequence=2,last_http_status=503,
          last_error='Progressive evidence delivery failed (503): progressive_diagnostic_scope_pending Diagnostic receipt awaits the exact terminal stop acknowledgement'
        WHERE sim_job_id=${id}::uuid RETURNING retry_after`);
      // Incomplete identity cannot suppress an ordinary deadline.
      expect(await deadline()).toEqual(failure.retry_after);
      await db.execute(sql`UPDATE progressive_worker_delivery_failures SET result_attempt_id=${id}::uuid WHERE sim_job_id=${id}::uuid`);
      await sleeping();
      await db.execute(sql`UPDATE progressive_worker_delivery_failures SET retry_after=clock_timestamp()-interval '1 minute'
        WHERE sim_job_id=${id}::uuid`);
      await sleeping();
      expect(await nextProgressiveEvidenceWakeAt(db, "delivery")).toBeNull();
      // Other acknowledged aliases cannot stand in for the recorded source.
      await db.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${id}::uuid,2)`);
      expect(await ready()).not.toBeNull();
      await db.execute(sql`DELETE FROM progressive_worker_report_conflicts WHERE sim_job_id=${id}::uuid AND sequence=2`);
      await sleeping();

      // Another exact attempt on this same point can still wake the worker.
      await db.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,result_id)
        VALUES(md5('another-attempt')::uuid,${id}::uuid,${id},${id}::uuid)`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts
        VALUES(${id}::uuid,3,md5('another-attempt')::uuid,${id})`);
      expect(await ready()).not.toBeNull();
      const [claim] = await db.execute(sql`INSERT INTO progressive_worker_evidence_delivery_claims
        VALUES(${id}::uuid,${id},${id}::uuid,clock_timestamp()+interval '1 hour') RETURNING claim_expires_at`);
      expect(await ready()).toBeNull();
      expect(await deadline()).toEqual(claim.claim_expires_at);
      await db.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE result_attempt_id=md5('another-attempt')::uuid`);
      await sleeping();
      await db.execute(sql`DELETE FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${id}::uuid`);

      // An acknowledged but quarantined stop, a different assignment, and
      // an unpublished stop cannot release the old attempt.
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,acknowledged_at,report,created_at)
        SELECT ${id}::uuid,n,CASE WHEN n<>6 THEN clock_timestamp() END,
          jsonb_build_object('assignmentSignature',CASE WHEN n=4 THEN 'other' ELSE 'assigned' END,
            'stopProof',jsonb_build_object('job_id',${id}::text,'execution_stopped',true)),clock_timestamp()
        FROM generate_series(4,6)n`);
      await db.execute(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${id}::uuid,5)`);
      await sleeping();
      await db.execute(sql`UPDATE progressive_worker_reports SET acknowledged_at=clock_timestamp()
        WHERE sim_job_id=${id}::uuid AND sequence=6`);
      expect(await ready()).not.toBeNull();
      expect(await deadline()).not.toBeNull();
      expect(await nextProgressiveEvidenceWakeAt(db, "delivery")).not.toBeNull();
    });
  },
);

it.each(wakeSources)(
  "keeps $scope via $reads ownership probes bounded with forty thousand retained reports",
  async ({scope, reads}) => {
    await withWakeFixture(scope, async (connection) => {
      await connection.execute(sql`CREATE TEMP TABLE retained_wake_jobs ON COMMIT DROP AS
      SELECT md5('retained-wake-'||ordinal)::uuid id FROM generate_series(1,40000) ordinal`);
      await connection.execute(sql`INSERT INTO sim_jobs SELECT id,jsonb_build_object(
      'syncPromiseId',id::text,'remoteSolver',true,'upstreamBaseUrl','https://wake.invalid',
      'retainedMetadata',repeat(md5(id::text),32)),NULL,NULL FROM retained_wake_jobs`);
      await connection.execute(
        sql`INSERT INTO sync_sweep_promises SELECT id,md5('wake-ready')::uuid,'https://wake.invalid' FROM retained_wake_jobs`,
      );
      await connection.execute(sql`INSERT INTO progressive_worker_reports SELECT id,1,clock_timestamp(),
      jsonb_build_object('result',jsonb_build_object('retainedMetadata',repeat(md5(id::text),32))),timestamptz '2025-01-01' FROM retained_wake_jobs`);
      await connection.execute(
        sql`INSERT INTO progressive_worker_evidence_receipts SELECT id,1 FROM retained_wake_jobs`,
      );
      await connection.execute(
        sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,result_id) SELECT id,id,id::text,id FROM retained_wake_jobs`,
      );
      await connection.execute(
        sql`INSERT INTO progressive_worker_evidence_attempts SELECT id,1,id,id::text FROM retained_wake_jobs`,
      );
      await connection.execute(
        sql`INSERT INTO progressive_worker_hub_receipts SELECT id,id::text FROM retained_wake_jobs`,
      );
      if (reads === "keys") await useFixtureStagingKeys(connection);
      await connection.execute(sql`ANALYZE sim_jobs,sync_sweep_promises,progressive_worker_reports,progressive_worker_evidence_receipts,
      progressive_worker_evidence_attempts,progressive_worker_hub_receipts,progressive_worker_delivery_failures,
      progressive_worker_evidence_delivery_claims,progressive_worker_staging_failures,result_attempts,sync_api_settings`);
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('wake-ready')::uuid`,
      );
      expect(
        await nextProgressiveEvidenceWakeAt(connection, scope),
      ).not.toBeNull();
      for (const ready of [true, false]) {
        const [measured] = await connection.execute(
          sql`EXPLAIN (ANALYZE,VERBOSE,BUFFERS,FORMAT JSON) ${progressiveEvidenceWakeSql(scope, ready)}`,
        );
        const result = (
          measured["QUERY PLAN"] as Array<Record<string, unknown>>
        )[0];
        const nodes: Array<Record<string, unknown>> = [];
        const visit = (node: Record<string, unknown>) => {
          nodes.push(node);
          for (const child of (node.Plans ?? []) as Array<
            Record<string, unknown>
          >)
            visit(child);
        };
        visit(result.Plan as Record<string, unknown>);
        if (reads === "keys") {
          // The independent 0217 closed-copy proof still joins its source PK.
          // Neither staging lane may evaluate report JSON to discover candidates.
          expect(nodes.some(n => n["Relation Name"] === "fixture_staging_keys")).toBe(true);
          expect(JSON.stringify(nodes)).not.toContain("jsonb_typeof");
          if (scope === "delivery") {
            // None of these ordinary retries is waiting on a diagnostic stop.
            // Neither wake query should probe the origin or stop report.
            expect(nodes.filter(n => n["Relation Name"] === "progressive_worker_reports" &&
              Number(n["Actual Loops"]) > 0)).toEqual([]);
          }
        }
        if (scope === "staging") {
          const copyProbes = nodes.filter(n => n.Schema === "public" &&
            n["Relation Name"] === "progressive_worker_staging_copies" && Number(n["Actual Loops"]) > 0);
          for (const probe of copyProbes) {
            const condition = String(probe["Index Cond"] ?? probe["Recheck Cond"] ?? probe.Filter ?? "");
            expect(condition).toContain(".sim_job_id =");
            expect(condition).toContain(".sequence =");
          }
          expect(copyProbes.reduce((sum, n) => sum + Number(n["Actual Loops"]), 0)).toBeLessThanOrEqual(32);
        }
        const ownership = nodes.filter(
          (node) => node["Relation Name"] === "sim_jobs",
        );
        expect(unexpectedWorkerJobScans(result.Plan as Record<string, unknown>, scope === "staging")).toEqual([]);
        const probes = ownership.reduce(
          (total, node) => total + Number(node["Actual Loops"]),
          0,
        );
        expect(probes).toBeLessThanOrEqual(32);
        expect(
          nodes.some((node) => node["Subplan Name"] === "CTE owned_reports"),
        ).toBe(false);
        console.info(
          JSON.stringify({
            scope,
            ready,
            retainedReports: 40000,
            ownershipProbes: probes,
            executionMs: result["Execution Time"],
          }),
        );
      }
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('wake-live-claim')::uuid`,
      );
      expect(
        (await nextProgressiveEvidenceWakeAt(connection, scope))!.getTime(),
      ).toBeGreaterThan(Date.now() + 3600_000);
      await connection.execute(
        sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('wake-already-finished')::uuid`,
      );
      expect(await nextProgressiveEvidenceWakeAt(connection, scope)).toBeNull();
    });
  },
  // Includes creating, indexing and analysing forty thousand fixture records;
  // the query-plan ownership bounds above remain the performance assertion.
  30_000,
);

it("serves fresh active reports and FIFO backlog without changing eligibility", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE fixture_jobs ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant FROM unnest(ARRAY['eligible-active','eligible-cancelled','eligible-expired','future-retry',
        'wrong-solver','wrong-upstream','wrong-job-upstream','not-remote','live-ingest','expired-ingest','unacknowledged','null-result','missing-result','already-staged']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 AS id,false AS remote_solver_transfer_paused,'fixture-token'::text AS remote_solver_auth_token,
        'https://fixture.invalid'::text AS upstream_base_url,md5('solver')::uuid AS remote_solver_registered_id`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,id AS campaign_id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',variant<>'not-remote',
        'upstreamBaseUrl',CASE WHEN variant='wrong-job-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END) AS request_payload,
        CASE WHEN variant IN ('live-ingest','expired-ingest') THEN md5(variant)::uuid END AS ingest_lease_token,
        CASE WHEN variant='live-ingest' THEN clock_timestamp()+interval '1 day' WHEN variant='expired-ingest' THEN clock_timestamp()-interval '1 day' END AS ingest_lease_expires_at
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,CASE WHEN variant='eligible-cancelled' THEN 'cancelled' WHEN variant='eligible-expired' THEN 'expired' ELSE 'active' END AS status,
        CASE WHEN variant='eligible-expired' THEN '{"authoritativeLeaseLoss":true}'::jsonb ELSE NULL::jsonb END AS response_payload,
        CASE WHEN variant='eligible-expired' THEN '{"progressiveCampaignStatus":"active"}'::jsonb ELSE '{}'::jsonb END AS request_payload,
        CASE WHEN variant='eligible-expired' THEN clock_timestamp()-interval '1 day' ELSE clock_timestamp()+interval '1 day' END AS "expiresAt",
        CASE WHEN variant='wrong-solver' THEN md5('foreign')::uuid ELSE md5('solver')::uuid END AS registered_solver_id,
        CASE WHEN variant='wrong-upstream' THEN 'https://foreign.invalid' ELSE 'https://fixture.invalid' END AS source_base_url
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence,CASE WHEN variant='unacknowledged' THEN NULL ELSE clock_timestamp() END AS acknowledged_at,
        CASE WHEN variant='null-result' THEN '{"result":null}'::jsonb WHEN variant='missing-result' THEN '{}'::jsonb WHEN variant='eligible-expired' THEN '{"result":{},"stopProof":{"execution_stopped":"true"}}'::jsonb ELSE '{"result":{}}'::jsonb END AS report,
        CASE WHEN variant='eligible-expired' THEN id::text END AS stopped_engine_job_id,
        timestamptz '2026-01-01T00:00:00Z' + CASE WHEN variant='eligible-cancelled' THEN interval '0 seconds' ELSE interval '1 second' END AS created_at
      FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence`);
    await transaction.execute(fixtureStagingCandidateView);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence WHERE false`);
    await transaction.execute(sql`CREATE UNIQUE INDEX fixture_report_conflicts_idx
      ON progressive_worker_report_conflicts(sim_job_id,sequence)`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_staging_failures ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence,clock_timestamp()+interval '1 day' AS retry_after
      FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence WHERE variant='future-retry'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_receipts ON COMMIT DROP AS
      SELECT id AS sim_job_id,sequence FROM fixture_jobs CROSS JOIN generate_series(1,2) sequence WHERE variant='already-staged'`);
    await transaction.execute(sql`CREATE UNIQUE INDEX fixture_staged_report_idx
      ON progressive_worker_evidence_receipts(sim_job_id,sequence)`);
    await transaction.execute(
      sql`CREATE UNIQUE INDEX fixture_job_idx ON sim_jobs(id)`,
    );
    await transaction.execute(
      sql`CREATE UNIQUE INDEX fixture_promise_idx ON sync_sweep_promises(id)`,
    );
    await transaction.execute(
      sql`CREATE UNIQUE INDEX fixture_retry_idx ON progressive_worker_staging_failures(sim_job_id,sequence)`,
    );
    await transaction.execute(sql`CREATE INDEX fixture_report_order_idx ON progressive_worker_reports(created_at,sim_job_id,sequence)
      WHERE acknowledged_at IS NOT NULL AND jsonb_typeof(report->'result')='object'`);
    await transaction.execute(sql`CREATE INDEX fixture_report_job_order_idx ON progressive_worker_reports(sim_job_id,created_at,sequence)
      WHERE acknowledged_at IS NOT NULL AND jsonb_typeof(report->'result')='object'`);
    const [index] = await transaction.execute(
      sql`SELECT indisvalid FROM pg_index WHERE indexrelid=CASE WHEN
      (SELECT reads_enabled FROM public.progressive_worker_staging_key_backfill WHERE singleton)
      THEN to_regclass('public.progressive_worker_staging_keys_order_idx')
      ELSE to_regclass('public.progressive_worker_reports_staging_order_idx') END`,
    );
    expect(index.indisvalid).toBe(true);
    const select = (active: boolean) =>
      transaction.execute(progressiveStagingSelectionSql(active));
    const expected = async (active: boolean) =>
      transaction.execute(sql`SELECT report.sim_job_id,report.sequence,report.created_at FROM progressive_worker_reports report
      JOIN fixture_jobs fixture ON fixture.id=report.sim_job_id JOIN sync_sweep_promises promise ON promise.id=fixture.id
      WHERE fixture.variant IN ('eligible-active','eligible-cancelled','eligible-expired','expired-ingest')
      ORDER BY CASE WHEN NOT ${active} AND fixture.variant='eligible-expired' THEN 0 ELSE 1 END,
        CASE WHEN ${active} AND promise.status='active' AND promise."expiresAt">clock_timestamp() THEN 0 ELSE 1 END,
        CASE WHEN ${active} AND promise.status='active' AND promise."expiresAt">clock_timestamp() THEN report.created_at END DESC,
        CASE WHEN ${active} AND promise.status='active' AND promise."expiresAt">clock_timestamp() THEN report.sim_job_id END DESC,
        CASE WHEN ${active} AND promise.status='active' AND promise."expiresAt">clock_timestamp() THEN report.sequence END DESC,
        report.created_at,report.sim_job_id,report.sequence LIMIT 1`);
    for (const active of [false, true])
      expect(await select(active)).toEqual(await expected(active));
    const fresh = await select(true);
    const oldest = await select(false);
    expect(fresh[0].sequence).toBe(2);
    expect(oldest[0].sequence).toBe(1);
    expect(fresh).not.toEqual(oldest);
    await transaction.execute(sql`INSERT INTO progressive_worker_report_conflicts
      (sim_job_id,sequence) VALUES (${fresh[0].sim_job_id}::uuid,${fresh[0].sequence})`);
    expect(await select(true)).not.toEqual(fresh);
    await transaction.execute(sql`DELETE FROM progressive_worker_report_conflicts
      WHERE sim_job_id=${fresh[0].sim_job_id}::uuid AND sequence=${fresh[0].sequence}`);
    const terminalPriorityRollback = new Error(
      "Restore active terminal staging priority fixture",
    );
    await expect(
      transaction.transaction(async (nested) => {
        await nested.execute(sql`UPDATE progressive_worker_reports
          SET stopped_engine_job_id=sim_job_id::text,
            created_at=timestamptz '2024-01-01T00:00:00Z'
          WHERE sim_job_id=${fresh[0].sim_job_id} AND sequence=1`);
        const [selected] = await nested.execute(
          progressiveStagingSelectionSql(true),
        );
        expect(selected).toMatchObject({
          sim_job_id: fresh[0].sim_job_id,
          sequence: 1,
        });
        throw terminalPriorityRollback;
      }),
    ).rejects.toBe(terminalPriorityRollback);
    await transaction.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,acknowledged_at,report,created_at)
      SELECT id,sequence,clock_timestamp(),'{"result":{}}'::jsonb,
        timestamptz '2025-01-01T00:00:00Z' + sequence * interval '1 second'
      FROM fixture_jobs CROSS JOIN generate_series(3,15002) sequence WHERE variant='eligible-active'`);
    await transaction.execute(sql`ANALYZE progressive_worker_reports,progressive_worker_report_conflicts,progressive_worker_evidence_receipts,
      sim_jobs,sync_sweep_promises,progressive_worker_staging_failures,sync_api_settings`);
    expect(await select(true)).toEqual(fresh);
    const backlogHead = await select(false);
    expect(backlogHead[0].sequence).toBe(1);
    for (const active of [true, false]) {
      const [measured] = await transaction.execute(
        sql`EXPLAIN (ANALYZE,VERBOSE,BUFFERS,FORMAT JSON) ${progressiveStagingSelectionSql(active)}`,
      );
      const result = (
        measured["QUERY PLAN"] as Array<Record<string, unknown>>
      )[0];
      const nodes: Array<Record<string, unknown>> = [];
      function visit(node: Record<string, unknown>) {
        nodes.push(node);
        for (const child of (node.Plans ?? []) as Array<
          Record<string, unknown>
        >)
          visit(child);
      }
      visit(result.Plan as Record<string, unknown>);
      expect(
        nodes.some((node) =>
          ["fixture_report_order_idx", "fixture_report_job_order_idx"].includes(
            String(node["Index Name"] ?? ""),
          ),
        ),
      ).toBe(true);
      expect(
        nodes.filter((node) =>
          node["Relation Name"] === "progressive_worker_reports" &&
          node["Node Type"] === "Seq Scan" &&
          // The independent 0217 covered-copy relation may inspect its own
          // retained signature. This assertion owns the staging candidate scan.
          !(node.Schema === "public" && /^target(?:_\d+)?$/.test(String(node.Alias)) && node["Actual Loops"] === 0 && node["Actual Rows"] === 0)
        ).map(node => ({alias:node["Alias"],loops:node["Actual Loops"],rows:node["Actual Rows"],filter:node.Filter})),
      ).toEqual([]);
      console.info(
        JSON.stringify({
          freshPriority: active,
          backlogReports: 15000,
          executionMs: result["Execution Time"],
        }),
      );
    }
    await transaction.execute(sql`SAVEPOINT source_staging_layout`);
    const beforeKeys = [await select(false),await select(true)];
    await useFixtureStagingKeys(transaction);
    for (const [i,active] of [false,true].entries()) {
      expect(await select(active)).toEqual(beforeKeys[i]);
      const [measured] = await transaction.execute(sql`EXPLAIN (ANALYZE,VERBOSE,BUFFERS,FORMAT JSON) ${progressiveStagingSelectionSql(active)}`);
      const plan=JSON.stringify(measured["QUERY PLAN"]);
      expect(plan).toMatch(/fixture_keys_(order|job|terminal)_idx/);
      expect(plan).toContain('"Relation Name":"fixture_staging_keys"');
      expect(plan).not.toContain("jsonb_typeof");
    }
    await transaction.execute(sql`ROLLBACK TO SAVEPOINT source_staging_layout`);
    await transaction.execute(sql`RELEASE SAVEPOINT source_staging_layout`);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence)
      VALUES(${fresh[0].sim_job_id},${fresh[0].sequence})`);
    expect(await select(true)).not.toEqual(fresh);
    expect(await select(false)).toEqual(backlogHead);
    await transaction.execute(sql`DELETE FROM progressive_worker_evidence_receipts
      WHERE sim_job_id=${fresh[0].sim_job_id} AND sequence=${fresh[0].sequence}`);
    await transaction.execute(
      sql`UPDATE sync_sweep_promises SET status='cancelled'`,
    );
    expect(await select(true)).toEqual(await select(false));
    const retryRollback = new Error("Restore terminal retry fixture");
    await expect(
      transaction.transaction(async (nested) => {
        await nested.execute(sql`UPDATE progressive_worker_reports
        SET stopped_engine_job_id=sim_job_id::text,created_at=timestamptz '2024-01-01T00:00:00Z'
        WHERE sim_job_id=md5('future-retry')::uuid`);
        for (const active of [true, false]) {
          const [selected] = await nested.execute(
            progressiveStagingSelectionSql(active),
          );
          expect(selected.sim_job_id).not.toBe(
            (
              await nested.execute(sql`SELECT md5('future-retry')::uuid AS id`)
            )[0].id,
          );
        }
        await nested.execute(sql`UPDATE progressive_worker_staging_failures
        SET retry_after=clock_timestamp()-interval '1 second'
        WHERE sim_job_id=md5('future-retry')::uuid AND sequence=2`);
        for (const active of [true, false]) {
          const [selected] = await nested.execute(
            progressiveStagingSelectionSql(active),
          );
          expect(selected.sequence).toBe(2);
          expect(selected.sim_job_id).toBe(
            (
              await nested.execute(sql`SELECT md5('future-retry')::uuid AS id`)
            )[0].id,
          );
        }
        throw retryRollback;
      }),
    ).rejects.toBe(retryRollback);
    for (const statement of [
      sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
      sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
      sql`UPDATE sync_api_settings SET upstream_base_url=NULL`,
      sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('other')::uuid`,
    ]) {
      const rollback = new Error("Rollback isolated selector setting");
      await expect(
        transaction.transaction(async (nested) => {
          await nested.execute(statement);
          expect(
            await nested.execute(progressiveStagingSelectionSql(true)),
          ).toEqual([]);
          expect(
            await nested.execute(progressiveStagingSelectionSql(false)),
          ).toEqual([]);
          throw rollback;
        }),
      ).rejects.toBe(rollback);
    }
    const remaining =
      await transaction.execute(sql`SELECT sim_job_id,sequence FROM progressive_worker_reports
      WHERE (sim_job_id,sequence) NOT IN (SELECT sim_job_id,sequence FROM progressive_worker_evidence_receipts)`);
    expect(remaining.length).toBeGreaterThan(0);
    await transaction.execute(
      sql`INSERT INTO progressive_worker_evidence_receipts SELECT sim_job_id,sequence FROM progressive_worker_reports ON CONFLICT DO NOTHING`,
    );
    expect(await select(true)).toEqual([]);
    expect(await select(false)).toEqual([]);

  });
}, 30_000);

it.each(["source","keys"] as const)("prioritizes active terminal reports and keeps invalid reports in the fallback queue via %s", async (reads) => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE fixture_jobs ON COMMIT DROP AS
      SELECT md5(variant)::uuid AS id,variant FROM unnest(ARRAY[
        'active-terminal','active-non-terminal','active-invalid-terminal','ordinary']) variant`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 AS id,false AS remote_solver_transfer_paused,'fixture-token'::text AS remote_solver_auth_token,
        'https://fixture.invalid'::text AS upstream_base_url,md5('solver')::uuid AS remote_solver_registered_id`);
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT id,jsonb_build_object('syncPromiseId',id::text,'remoteSolver',true,
        'upstreamBaseUrl','https://fixture.invalid') AS request_payload,
        NULL::uuid AS ingest_lease_token,NULL::timestamptz AS ingest_lease_expires_at
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT id,'active'::text AS status,clock_timestamp()+interval '1 day' AS "expiresAt",
        md5('solver')::uuid AS registered_solver_id,'https://fixture.invalid'::text AS source_base_url
      FROM fixture_jobs`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,1::bigint AS sequence,clock_timestamp() AS acknowledged_at,
        CASE
          WHEN variant='active-terminal' THEN jsonb_build_object('result',jsonb_build_object(),
            'stopProof',jsonb_build_object('execution_stopped',true,'job_id',id::text))
          WHEN variant='active-invalid-terminal' THEN jsonb_build_object('result',jsonb_build_object(),
            'stopProof',jsonb_build_object('execution_stopped',true,'job_id',md5('foreign-stop')::text))
          ELSE '{"result":{}}'::jsonb
        END AS report,
        CASE WHEN variant='active-terminal' THEN id::text
          WHEN variant='active-invalid-terminal' THEN md5('foreign-stop')::text END AS stopped_engine_job_id,
        timestamptz '2026-01-01T00:00:00Z' + CASE
          WHEN variant='active-non-terminal' THEN interval '1 second'
          WHEN variant='active-invalid-terminal' THEN interval '2 seconds'
          WHEN variant='active-terminal' THEN interval '3 seconds'
          ELSE interval '4 seconds' END AS created_at
      FROM fixture_jobs`);
    await transaction.execute(fixtureStagingCandidateView);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts(
      sim_job_id uuid,sequence bigint,PRIMARY KEY(sim_job_id,sequence)) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_staging_failures(
      sim_job_id uuid,sequence bigint,retry_after timestamptz) ON COMMIT DROP`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_receipts(
      sim_job_id uuid,sequence bigint) ON COMMIT DROP`);
    await transaction.execute(
      sql`CREATE UNIQUE INDEX fixture_job_idx ON sim_jobs(id)`,
    );
    await transaction.execute(
      sql`CREATE UNIQUE INDEX fixture_promise_idx ON sync_sweep_promises(id)`,
    );
    await transaction.execute(sql`CREATE UNIQUE INDEX fixture_report_idx
      ON progressive_worker_reports(sim_job_id,sequence)`);
    await transaction.execute(sql`CREATE INDEX fixture_report_job_order_idx
      ON progressive_worker_reports(sim_job_id,created_at,sequence)`);
    await transaction.execute(sql`CREATE INDEX fixture_report_terminal_job_order_idx
      ON progressive_worker_reports(sim_job_id,created_at,sequence)
      WHERE stopped_engine_job_id IS NOT NULL`);
    await transaction.execute(sql`CREATE UNIQUE INDEX fixture_receipt_idx
      ON progressive_worker_evidence_receipts(sim_job_id,sequence)`);

    // Two owners have the same timestamp. Even the lower sequences of the
    // higher UUID fall outside the newest 256 keys when later receipts arrive.
    await transaction.execute(sql`INSERT INTO progressive_worker_reports
      SELECT id,n,clock_timestamp(),'{"result":{}}'::jsonb,NULL,timestamptz '2026-02-01'
      FROM fixture_jobs CROSS JOIN generate_series(2,260) n
      WHERE variant IN ('ordinary','active-non-terminal')`);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      SELECT sim_job_id,sequence FROM progressive_worker_reports WHERE sequence>1`);
    if (reads === "keys") await useFixtureStagingKeys(transaction);
    const [activeTerminal] = await transaction.execute(
      sql`SELECT id FROM fixture_jobs WHERE variant='active-terminal'`,
    );
    const [activeNonTerminal] = await transaction.execute(
      sql`SELECT id FROM fixture_jobs WHERE variant='active-non-terminal'`,
    );
    const [ordinary] = await transaction.execute(
      sql`SELECT id FROM fixture_jobs WHERE variant='ordinary'`,
    );
    const [invalidTerminal] = await transaction.execute(
      sql`SELECT id FROM fixture_jobs WHERE variant='active-invalid-terminal'`,
    );

    for (const preferActive of [false, true]) {
      const [selectedTerminal] = await transaction.execute(
        progressiveStagingSelectionSql(preferActive),
      );
      expect(selectedTerminal).toMatchObject({
        sim_job_id: activeTerminal.id,
        sequence: "1",
      });
    }

    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      VALUES (${activeTerminal.id}::uuid,1)`);
    const expectedFallback = new Map([
      [false, activeNonTerminal.id],
      [true, ordinary.id],
    ]);
    for (const preferActive of [false, true]) {
      const [selectedFallback] = await transaction.execute(
        progressiveStagingSelectionSql(preferActive),
      );
      expect(selectedFallback).toMatchObject({
        sim_job_id: expectedFallback.get(preferActive),
        sequence: "1",
      });
      expect(selectedFallback.sim_job_id).not.toBe(invalidTerminal.id);
    }

    const choose = (active: boolean) => transaction.execute(progressiveStagingSelectionSql(active));
    const fullSearchLoops = async () => {
      const [result] = await transaction.execute(sql`EXPLAIN (ANALYZE, FORMAT JSON) ${progressiveStagingSelectionSql(true)}`);
      type Plan = { "Subplan Name"?: string; "Actual Loops": number; Plans?: Plan[] };
      const nodes: Plan[] = [(result["QUERY PLAN"] as { Plan: Plan }[])[0].Plan];
      for (const node of nodes) {
        if (node["Subplan Name"] === "CTE active_by_owner") return node["Actual Loops"];
        nodes.push(...node.Plans ?? []);
      }
      throw new Error("Missing complete active-owner search in the staging plan");
    };
    const [newest] = await transaction.execute(sql`SELECT sim_job_id,sequence,created_at
      FROM progressive_worker_staging_candidates ORDER BY created_at DESC,sim_job_id DESC,sequence DESC LIMIT 1`);
    await transaction.execute(sql`DELETE FROM progressive_worker_evidence_receipts
      WHERE sim_job_id=${newest.sim_job_id}::uuid AND sequence=${newest.sequence}`);
    expect(await choose(true)).toEqual([newest]);
    expect(await fullSearchLoops()).toBe(0);
    const fifo = await choose(false);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      VALUES (${newest.sim_job_id}::uuid,${newest.sequence})`);
    await transaction.execute(sql`DELETE FROM progressive_worker_evidence_receipts WHERE sequence IN (2,3)`);
    const ties = await transaction.execute(sql`SELECT sim_job_id,sequence,created_at
      FROM progressive_worker_staging_candidates WHERE sequence IN (2,3)
      ORDER BY created_at DESC,sim_job_id DESC,sequence DESC`);
    expect(ties).toHaveLength(4);
    // Two distinct executions can belong to one live promise.
    await transaction.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
      '{syncPromiseId}',to_jsonb(${ties[2].sim_job_id}::text)) WHERE id=${ties[0].sim_job_id}::uuid`);
    expect(await fullSearchLoops()).toBe(1);
    expect(await choose(true)).toEqual([ties[0]]);
    await transaction.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      VALUES (${ties[0].sim_job_id}::uuid,${ties[0].sequence})`);
    expect(await choose(true)).toEqual([ties[1]]);
    await transaction.execute(sql`UPDATE sim_jobs SET ingest_lease_token=id,
      ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${ties[0].sim_job_id}::uuid`);
    expect(await choose(true)).toEqual([ties[2]]);
    await transaction.execute(sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()-interval '1 hour'
      WHERE id=${ties[0].sim_job_id}::uuid`);
    expect(await choose(true)).toEqual([ties[1]]);
    expect(await choose(false)).toEqual(fifo);
    await transaction.execute(sql`UPDATE sync_sweep_promises SET "expiresAt"=clock_timestamp()-interval '1 hour'`);
    expect(await choose(true)).toEqual(fifo);
  });
});


it.each(["source", "keys"] as const)("gives named skipped snapshots a bounded turn ahead of backlog while preserving fresh reports and live stops (%s)", async (reads) => {
  await client.db.transaction(async transaction => {
    const db = transaction as unknown as DB;
    await db.execute(sql`CREATE TEMP TABLE priority_jobs ON COMMIT DROP AS
      SELECT md5('prior-staging-'||variant)::uuid id,variant
      FROM unnest(ARRAY['old','prior','fresh','live-stop']) variant`);
    await db.execute(sql`CREATE TEMP TABLE sync_api_settings ON COMMIT DROP AS
      SELECT 1 id,true remote_solver_enabled,false remote_solver_transfer_paused,'fixture-token'::text remote_solver_auth_token,
        md5('prior-staging-instance')::uuid instance_id,md5('prior-staging-solver')::uuid remote_solver_registered_id,
        'https://priority.invalid'::text upstream_base_url`);
    await db.execute(sql`CREATE TEMP TABLE registered_remote_solvers ON COMMIT DROP AS
      SELECT remote_solver_registered_id id,instance_id::text instance_id,NULL::timestamptz revoked_at FROM sync_api_settings`);
    await db.execute(sql`CREATE TEMP TABLE sync_sweep_promises ON COMMIT DROP AS
      SELECT j.id,s.remote_solver_registered_id registered_solver_id,s.upstream_base_url source_base_url,
        CASE WHEN j.variant='old' THEN 'expired' ELSE 'active' END status,clock_timestamp()+interval '1 hour' "expiresAt",
        jsonb_build_object('progressiveExecutionId',j.id::text,'executionContract','progressive-cfd-v1','remoteSolver',true,
          'solverId',s.remote_solver_registered_id::text,'upstreamBaseUrl',s.upstream_base_url) request_payload
      FROM priority_jobs j CROSS JOIN sync_api_settings s`);
    await db.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT j.id,j.id::text engine_job_id,CASE WHEN j.variant='fresh' THEN 'running' ELSE 'done' END status,
        CASE WHEN j.variant='fresh' THEN 'running' ELSE 'completed' END engine_state,
        NULL::uuid ingest_lease_token,NULL::timestamptz ingest_lease_expires_at,
        jsonb_build_object('syncPromiseId',j.id::text,'remoteSolver',true,'upstreamBaseUrl',s.upstream_base_url,
          'engineRequest','{}'::jsonb,'remoteProgressiveExecution',jsonb_build_object(
            'promiseId',j.id::text,'solverId',s.remote_solver_registered_id::text,'contentSignature',repeat('a',64),
            'scope',jsonb_build_object('executionId',j.id::text),'request','{}'::jsonb)) request_payload
      FROM priority_jobs j CROSS JOIN sync_api_settings s`);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents ON COMMIT DROP AS
      SELECT id sim_job_id,repeat('a',64) assignment_signature FROM priority_jobs`);
    await db.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches(sim_job_id uuid) ON COMMIT DROP`);
    await db.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts(sim_job_id uuid) ON COMMIT DROP`);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT j.id sim_job_id,sequence::bigint,clock_timestamp() acknowledged_at,repeat('a',64) assignment_signature,
        '{"result":{}}'::jsonb report,
        CASE WHEN j.variant<>'fresh' AND sequence=63 THEN j.id::text END stopped_engine_job_id,
        timestamptz '2026-01-01T00:00:00Z' + CASE j.variant WHEN 'old' THEN interval '0 days'
          WHEN 'prior' THEN interval '1 day' ELSE interval '2 days' END + sequence*interval '1 second' created_at
      FROM priority_jobs j CROSS JOIN unnest(ARRAY[15,63]) sequence`);
    await db.execute(fixtureStagingCandidateView);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_evidence_receipts ON COMMIT DROP AS
      SELECT j.id sim_job_id,63::bigint sequence FROM priority_jobs j WHERE variant IN ('prior','live-stop')`);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_report_conflicts(sim_job_id uuid,sequence bigint) ON COMMIT DROP`);
    await db.execute(sql`CREATE TEMP TABLE progressive_worker_staging_failures(sim_job_id uuid,sequence bigint,retry_after timestamptz) ON COMMIT DROP`);
    await db.execute(sql`CREATE UNIQUE INDEX prior_fixture_job_idx ON sim_jobs(id)`);
    await db.execute(sql`CREATE UNIQUE INDEX prior_fixture_report_idx ON progressive_worker_reports(sim_job_id,sequence)`);
    await db.execute(sql`CREATE INDEX prior_fixture_order_idx ON progressive_worker_reports(created_at,sim_job_id,sequence)`);
    await db.execute(sql`CREATE INDEX prior_fixture_job_order_idx ON progressive_worker_reports(sim_job_id,created_at,sequence)`);
    if (reads === "keys") await useFixtureStagingKeys(db);
    const [named] = await db.execute(sql`SELECT id FROM priority_jobs WHERE variant='prior'`);
    const identity = { promiseId: String(named.id), executionId: String(named.id), sequence: 63 };
    const priority = new ProgressivePriorStagingPriority();
    await requestPriorPromiseStaging(db, priority, identity, () => { throw new Error("selection is not staging progress"); });
    for (let turn=0;turn<3;turn++) expect(priority.next(false)).toBeUndefined();
    const hint = priority.next(false)!;
    expect(hint).toMatchObject(identity);
    // Raw int8 sequences may be strings; compare exact decimal identities
    // without converting through a potentially lossy JavaScript number.
    const pick = async (active: boolean, selected = hint) =>
      Array.from(await db.execute(progressiveStagingSelectionSql(active, selected)), row => ({
        ...row, sim_job_id: row.sim_job_id, sequence: String(row.sequence),
      }));
    const [old] = await db.execute(progressiveStagingSelectionSql(false));
    expect(old.sim_job_id).not.toBe(identity.executionId);
    expect((await pick(false))[0]).toMatchObject({ sim_job_id: identity.executionId, sequence: "15" });
    for (let sequence=64;sequence<68;sequence++) {
      await db.execute(sql`INSERT INTO progressive_worker_reports
        SELECT id,${sequence},clock_timestamp(),repeat('a',64),'{"result":{}}'::jsonb,NULL,
          timestamptz '2026-02-01T00:00:00Z'+${sequence}*interval '1 second' FROM priority_jobs WHERE variant='fresh'`);
      if (reads === "keys") await db.execute(sql`INSERT INTO fixture_staging_keys
        SELECT sim_job_id,sequence,created_at,stopped_engine_job_id FROM progressive_worker_reports WHERE sequence=${sequence}`);
      expect((await pick(true))[0].sequence).toBe(String(sequence));
      expect((await pick(false))[0]).toMatchObject({ sim_job_id: identity.executionId, sequence: "15" });
    }
    const [measured] = await db.execute(sql`EXPLAIN (ANALYZE,FORMAT JSON) ${progressiveStagingSelectionSql(false,hint)}`);
    const nodes = [(measured["QUERY PLAN"] as { Plan: Record<string,unknown> }[])[0].Plan];
    let guardedBacklogScans = 0;
    for (const node of nodes) {
      nodes.push(...((node.Plans ?? []) as Record<string,unknown>[]));
      if (/^CTE (terminal|fallback)$/.test(String(node["Subplan Name"]))) {
        guardedBacklogScans++;
        const descendants = [...((node.Plans ?? []) as Record<string,unknown>[])];
        for (const child of descendants) {
          descendants.push(...((child.Plans ?? []) as Record<string,unknown>[]));
          if (child["Relation Name"]) expect(child["Actual Loops"]).toBe(0);
        }
      }
    }
    expect(guardedBacklogScans).toBe(2);
    const rollback = new Error("restore prior staging refusal");
    const reject = async (change: Parameters<DB["execute"]>[0], ownerMissing = true) => {
      await expect(db.transaction(async transaction => {
        const nested = transaction as unknown as DB;
        await nested.execute(change);
        if (ownerMissing) expect(await nested.execute(priorPromiseStagingOwnerSql(hint,hint))).toEqual([]);
        expect(await nested.execute(progressiveStagingSelectionSql(false,hint)))
          .toEqual(await nested.execute(progressiveStagingSelectionSql(false)));
        throw rollback;
      })).rejects.toBe(rollback);
    };
    for (const change of [
      sql`UPDATE sync_api_settings SET remote_solver_transfer_paused=true`,
      sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`,
      sql`UPDATE sync_api_settings SET remote_solver_registered_id=md5('changed')::uuid`,
      sql`UPDATE sync_api_settings SET upstream_base_url='https://changed.invalid'`,
      sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp()`,
      sql`UPDATE sim_jobs SET status='running' WHERE id=${identity.executionId}::uuid`,
      sql`UPDATE sim_jobs SET ingest_lease_token=gen_random_uuid(),ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${identity.executionId}::uuid`,
      sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,promiseId}',to_jsonb(md5('wrong-promise')::uuid::text)) WHERE id=${identity.executionId}::uuid`,
      sql`UPDATE sync_sweep_promises SET request_payload=jsonb_set(request_payload,'{progressiveExecutionId}',to_jsonb(md5('wrong-execution')::uuid::text)) WHERE id=${identity.promiseId}::uuid`,
      sql`INSERT INTO progressive_remote_dispatches VALUES(${identity.executionId}::uuid)`,
      sql`INSERT INTO progressive_cfd_attempts VALUES(${identity.executionId}::uuid)`,
    ]) await reject(change);
    await reject(sql`INSERT INTO progressive_worker_report_conflicts VALUES(${identity.executionId}::uuid,15)`, false);
    await reject(sql`INSERT INTO progressive_worker_staging_failures VALUES(${identity.executionId}::uuid,15,clock_timestamp()+interval '1 hour')`, false);
    await reject(sql`INSERT INTO progressive_worker_evidence_receipts VALUES(${identity.executionId}::uuid,15)`, false);
    expect(await db.execute(progressiveStagingSelectionSql(false,{ ...hint,expiresAt:Date.now()-1 })))
      .toEqual(await db.execute(progressiveStagingSelectionSql(false)));
    await db.execute(sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id IN (SELECT id FROM priority_jobs WHERE variant='live-stop')`);
    const [stop] = await pick(false);
    expect(stop).toMatchObject({ sequence: "63" });
    expect(stop.sim_job_id).not.toBe(identity.executionId);

    // Put an active terminal report below the newest-256 window. Both the
    // active branch and the named-prior branch must find it through the
    // per-owner terminal lookup before considering recent keys or the prior.
    const [liveStop] = await db.execute(sql`SELECT id FROM priority_jobs WHERE variant='live-stop'`);
    await db.execute(sql`DELETE FROM progressive_worker_evidence_receipts WHERE sim_job_id=${liveStop.id}::uuid`);
    await db.execute(sql`DELETE FROM progressive_worker_reports WHERE sim_job_id=${liveStop.id}::uuid`);
    await db.execute(sql`INSERT INTO progressive_worker_reports
      (sim_job_id,sequence,acknowledged_at,assignment_signature,report,stopped_engine_job_id,created_at)
      SELECT ${liveStop.id}::uuid,n,clock_timestamp(),repeat('a',64),'{"result":{}}'::jsonb,
        CASE WHEN n=1 THEN ${liveStop.id}::text END,
        timestamptz '2025-01-01T00:00:00Z'+n*interval '1 second'
      FROM generate_series(1,300)n`);
    await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts
      SELECT ${liveStop.id}::uuid,n FROM generate_series(2,300)n`);
    if (reads === "keys") {
      // The key projection is an explicit materialized test surface. Refresh
      // it after replacing the source report set so both variants inspect the
      // same current candidate identities.
      await db.execute(sql`DELETE FROM fixture_staging_keys WHERE sim_job_id=${liveStop.id}::uuid`);
      await db.execute(sql`INSERT INTO fixture_staging_keys
        SELECT sim_job_id,sequence,created_at,stopped_engine_job_id
        FROM progressive_worker_reports WHERE sim_job_id=${liveStop.id}::uuid`);
      await db.execute(sql`ANALYZE fixture_staging_keys`);
    }
    for (const [preferActive, selected] of [[true, liveStop.id], [false, liveStop.id]] as const) {
      const [terminal] = await db.execute(
        progressiveStagingSelectionSql(preferActive, preferActive ? undefined : hint),
      );
      expect(terminal).toMatchObject({sim_job_id:selected,sequence:"1"});
    }
    const latestTerminalRollback = new Error("restore latest terminal priority fixture");
    await expect(db.transaction(async transaction => {
      const nested = transaction as unknown as DB;
      await nested.execute(sql`UPDATE progressive_worker_reports SET stopped_engine_job_id=${liveStop.id}::text
        WHERE sim_job_id=${liveStop.id}::uuid AND sequence=2`);
      await nested.execute(sql`DELETE FROM progressive_worker_evidence_receipts
        WHERE sim_job_id=${liveStop.id}::uuid AND sequence=2`);
      if (reads === "keys") await nested.execute(sql`UPDATE fixture_staging_keys SET stopped_engine_job_id=${liveStop.id}::text
        WHERE sim_job_id=${liveStop.id}::uuid AND sequence=2`);
      for (const [preferActive, selected] of [[true, liveStop.id], [false, liveStop.id]] as const) {
        const [terminal] = await nested.execute(
          progressiveStagingSelectionSql(preferActive, preferActive ? undefined : hint),
        );
        expect(terminal).toMatchObject({sim_job_id:selected,sequence:"2"});
      }
      throw latestTerminalRollback;
    })).rejects.toBe(latestTerminalRollback);
  });
});

it("keeps the ownership scan guard for executed or unrelated sequential scans", () => {
  const owner = {
    "Node Type": "Seq Scan", "Relation Name": "sim_jobs", Schema: "public", Alias: "j_1",
    Output: ["j_1.id"], "Actual Loops": 0, "Actual Rows": 0, "Rows Removed by Filter": 0,
  };
  function plan(outerAlias: string, ref: string, change: Record<string, unknown> = {}, markerRef = ref) {
    const index = (table: string, alias: string, key: string) => ({
      "Node Type": "Index Scan", "Relation Name": table, Alias: alias, Schema: "public",
      "Index Cond": `((${key}.sequence = ${alias}.sequence) AND (${alias}.sim_job_id = ${key}.sim_job_id))`,
    });
    const job = { ...owner, Filter: `((j_1.status = ANY ('{done,failed,cancelled}'::sim_job_status[])) AND (j_1.engine_job_id = (j_1.id)::text) AND (${ref}.sim_job_id = j_1.id) AND (j_1."ingestedAt" IS NOT NULL))`, ...change };
    return { "Node Type": "Subquery Scan", Alias: outerAlias, Plans: [
      { "Node Type": "Append", "Subplan Name": "SubPlan 3", Plans: [
        index("progressive_worker_evidence_receipts", "receipt_1", ref),
        { "Node Type": "Nested Loop", Plans: [job, index("progressive_worker_staging_copies", "c_1", markerRef),
          ...["sync_sweep_promises","progressive_worker_reports","progressive_worker_evidence_receipts","sync_api_settings"]
            .map(name => ({ "Node Type": "Index Scan", Schema: "public", "Relation Name": name }))] },
      ] },
    ] };
  }
  for (const [alias, ref] of [["fixture_staging_keys","fixture_staging_keys"], ["*SELECT* 1_2", '"*SELECT* 1_2"']]) {
    expect(unexpectedWorkerJobScans(plan(alias, ref), true)).toEqual([]);
    expect(unexpectedWorkerJobScans(plan(alias, ref), false)).toHaveLength(1);
    expect(unexpectedWorkerJobScans(plan(alias, ref, {}, "foreign_owner"), true)).toHaveLength(1);
    expect(unexpectedWorkerJobScans(plan("foreign_owner", ref), true)).toHaveLength(1);
    for (const changed of [
      { "Actual Loops": 1 }, { "Actual Rows": 1 }, { "Rows Removed by Filter": 1 }, { "Actual Loops": undefined },
      { Schema: "pg_temp" }, { Alias: "job" }, { Output: ["j_1.request_payload"] }, { Filter: "j_1.id IS NOT NULL" },
    ]) {
      const rejected = unexpectedWorkerJobScans(plan(alias, ref, changed), true);
      expect(rejected).toHaveLength(1);
      expect(rejected[0]).toHaveProperty("filter");
      expect(rejected[0]).toHaveProperty("output");
      expect(rejected[0].ancestors).toContainEqual(expect.objectContaining({ subplan: "SubPlan 3", branch: 1 }));
    }
  }
  expect(unexpectedWorkerJobScans(owner, true)).toHaveLength(1);
});
