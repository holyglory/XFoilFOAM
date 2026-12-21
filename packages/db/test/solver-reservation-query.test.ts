import { afterAll, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { createClient, type DB } from "../src/client";
import { solverQueuePressure } from "../../../apps/sweeper/src/submit-lifecycle";
import {
  diskAdmissionConfigFromEnv,
  diskAdmissionExposureForJobs,
  loadCandidateDiskAdmissionScope,
  loadDiskAdmissionExposure,
  type CandidateDiskJob,
} from "../../../apps/sweeper/src/disk-admission";
import {
  solverCpuReservationSql,
  solverCpuReservedJobIdsSql,
  solverLocalExecutionSql,
} from "../src/solver-reservations";

const client = createClient({ max: 1 });
afterAll(() => client.sql.end());

it("conserves every legacy, CFD and worker reservation across lifecycle and stop-proof combinations", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5(concat_ws(':',state,engine_state,owner,proof,engine_kind))::uuid AS id,
        state AS status,engine_state,owner,proof,engine_kind,
        CASE engine_kind WHEN 'none' THEN NULL WHEN 'foreign' THEN 'foreign-engine'
          ELSE md5(concat_ws(':',state,engine_state,owner,proof,engine_kind))::uuid::text END AS engine_job_id
      FROM unnest(ARRAY['pending','submitted','running','ingesting','done','failed','cancelled']) state
      CROSS JOIN unnest(ARRAY[NULL::text,'submitting','submission_cancel_pending','submission_identity_conflict','cancelling','cancel_pending','cancelled']) engine_state
      CROSS JOIN unnest(ARRAY['legacy','cfd','worker','both']) owner
      CROSS JOIN unnest(ARRAY['none','both','cfd','worker','wrong','wrong_engine','wrong_job',
        'null_engine','null_assignment','null_job','conflicting','conflicting_wrong']) proof
      CROSS JOIN unnest(ARRAY['none','exact','foreign']) engine_kind`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs WHERE owner IN ('cfd','both')
      UNION ALL SELECT id FROM sim_jobs WHERE owner='cfd'`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents ON COMMIT DROP AS
      SELECT id AS sim_job_id,'owned-signature'::text AS assignment_signature FROM sim_jobs WHERE owner IN ('worker','both')`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_execution_stops ON COMMIT DROP AS
      SELECT id AS sim_job_id,CASE WHEN proof='wrong' THEN 'unrelated-engine' ELSE engine_job_id END AS engine_job_id
      FROM sim_jobs WHERE proof IN ('both','cfd','wrong')`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT CASE proof WHEN 'wrong_job' THEN md5(id::text||':unrelated')::uuid
          WHEN 'null_job' THEN NULL ELSE id END AS sim_job_id,
        CASE proof WHEN 'null_assignment' THEN NULL WHEN 'wrong' THEN 'unrelated-signature'
          WHEN 'conflicting_wrong' THEN 'unrelated-signature' ELSE 'owned-signature' END AS assignment_signature,
        CASE proof WHEN 'null_engine' THEN NULL WHEN 'wrong_engine' THEN 'unrelated-engine'
          ELSE id::text END AS stopped_engine_job_id
      FROM sim_jobs WHERE proof IN ('both','worker','wrong','wrong_engine','wrong_job',
        'null_engine','null_assignment','null_job','conflicting','conflicting_wrong')
      UNION ALL SELECT id,'owned-signature','unrelated-engine' FROM sim_jobs WHERE proof IN ('conflicting','conflicting_wrong')
      UNION ALL SELECT id,'unrelated-signature',id::text FROM sim_jobs WHERE proof IN ('conflicting','conflicting_wrong')
      UNION ALL SELECT id,'owned-signature',NULL FROM sim_jobs WHERE proof IN ('conflicting','conflicting_wrong')
      UNION ALL SELECT id,NULL,id::text FROM sim_jobs WHERE proof IN ('conflicting','conflicting_wrong')
      UNION ALL SELECT id,'owned-signature',id::text FROM sim_jobs WHERE proof='conflicting'`);
    // CTAS omits production indexes; give the scalar oracle the same lookup paths.
    // Attempts deliberately repeat job IDs, so their lookup must stay non-unique.
    for (const statement of [
      sql`CREATE UNIQUE INDEX ON sim_jobs(id)`,
      sql`CREATE INDEX ON progressive_cfd_attempts(sim_job_id) WHERE sim_job_id IS NOT NULL`,
      sql`CREATE UNIQUE INDEX ON progressive_cfd_execution_stops(sim_job_id)`,
      sql`CREATE UNIQUE INDEX ON progressive_worker_submission_intents(sim_job_id)`,
      sql`CREATE INDEX ON progressive_worker_reports(sim_job_id,assignment_signature,stopped_engine_job_id)
        WHERE stopped_engine_job_id IS NOT NULL`,
      sql`ANALYZE pg_temp.sim_jobs, pg_temp.progressive_cfd_attempts,
        pg_temp.progressive_cfd_execution_stops, pg_temp.progressive_worker_submission_intents,
        pg_temp.progressive_worker_reports`,
    ]) {
      await transaction.execute(statement);
    }
    const rows = await transaction.execute(sql`SELECT job.*,
      ${solverCpuReservationSql("job")} AS original,
      job.id IN (${solverCpuReservedJobIdsSql()}) AS candidate FROM sim_jobs job`);
    expect(rows).toHaveLength(7056);
    for (const row of rows) {
      let expected: boolean;
      if (row.owner === "cfd" || row.owner === "both") {
        expected = !(
          row.engine_kind !== "none" &&
          ["both", "cfd"].includes(String(row.proof))
        );
      } else if (row.owner === "worker") {
        expected =
          row.engine_kind === "foreign" ||
          !["both", "worker", "conflicting"].includes(String(row.proof));
      } else {
        expected =
          ["submitted", "running", "ingesting"].includes(String(row.status)) ||
          (row.status === "pending" &&
            [
              "submitting",
              "submission_cancel_pending",
              "submission_identity_conflict",
            ].includes(String(row.engine_state))) ||
          (row.status === "cancelled" &&
            ["cancelling", "cancel_pending"].includes(
              String(row.engine_state),
            ));
      }
      const expectedScalar =
        row.owner === "legacy" &&
        ["pending", "cancelled"].includes(String(row.status)) &&
        row.engine_state === null
          ? null
          : expected;
      const debug =
        row.original !== expectedScalar || row.candidate !== expected
          ? JSON.stringify(row)
          : undefined;
      expect(row.original, debug).toBe(expectedScalar);
      expect(row.candidate, debug).toBe(expected);
    }
    const differences = await transaction.execute(sql`
      WITH legacy AS (
        SELECT job.id FROM sim_jobs job WHERE ${solverCpuReservationSql("job")}
      ), candidate AS (${solverCpuReservedJobIdsSql()})
      (SELECT id FROM legacy EXCEPT ALL SELECT id FROM candidate)
      UNION ALL
      (SELECT id FROM candidate EXCEPT ALL SELECT id FROM legacy)
    `);
    expect(differences).toEqual([]);
    const [counts] =
      await transaction.execute(sql`WITH selected AS (${solverCpuReservedJobIdsSql()})
      SELECT count(*)::int AS total,count(DISTINCT id)::int AS unique FROM selected`);
    expect(counts.total).toBe(counts.unique);
    expect(Number(counts.total)).toBeGreaterThan(0);
    expect(Number(counts.total)).toBeLessThan(rows.length);

    // Removing only a remote stop would silently reserve the CPU again.
    // An obsolete assignment must retire both records in the same commit.
    const [closed] = await transaction.execute(sql`
      SELECT id FROM sim_jobs WHERE owner='worker' AND status='cancelled'
      AND engine_state='cancelled' AND proof='worker' AND engine_kind='exact'`);
    const reserved = async () => {
      const [row] = await transaction.execute(sql`
        SELECT ${closed.id}::uuid IN (${solverCpuReservedJobIdsSql()}) AS active`);
      return row.active;
    };
    expect(await reserved()).toBe(false);
    await transaction.execute(sql`DELETE FROM pg_temp.progressive_worker_reports
      WHERE sim_job_id=${closed.id}::uuid`);
    expect(await reserved()).toBe(true);
    await transaction.execute(sql`DELETE FROM pg_temp.progressive_worker_submission_intents
      WHERE sim_job_id=${closed.id}::uuid AND assignment_signature='owned-signature'`);
    expect(await reserved()).toBe(false);
    const [after] = await transaction.execute(sql`
      SELECT count(*)::int AS total FROM (${solverCpuReservedJobIdsSql()}) remaining`);
    expect(after.total).toBe(counts.total);
  });
}, 30_000);

it("avoids spooling historical worker intents for a sparse legacy queue without losing terminal holds", async () => {
  await client.db.transaction(async (tx) => {
    // Replay the observed HZ cardinalities, without copying any worker data.
    await tx.execute(sql`
      CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
        SELECT i, md5(i::text)::uuid AS id, md5(i::text)::uuid::text AS engine_job_id,
          CASE WHEN i<=2 THEN 'submitted' ELSE 'cancelled' END AS status,
          'cancelled'::text AS engine_state
        FROM generate_series(1,46433) i;
      CREATE UNIQUE INDEX ON sim_jobs(id);
      CREATE TEMP TABLE progressive_cfd_attempts (sim_job_id uuid) ON COMMIT DROP;
      CREATE TEMP TABLE progressive_cfd_execution_stops (sim_job_id uuid, engine_job_id text) ON COMMIT DROP;
      CREATE TEMP TABLE progressive_worker_submission_intents ON COMMIT DROP AS
        SELECT id AS sim_job_id, repeat(md5(i::text),2) AS assignment_signature
        FROM sim_jobs WHERE i<=40403;
      CREATE UNIQUE INDEX ON progressive_worker_submission_intents(sim_job_id);
      CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
        SELECT sim_job_id, assignment_signature, sim_job_id::text AS stopped_engine_job_id
        FROM progressive_worker_submission_intents
        UNION ALL SELECT id, repeat('0',64), id::text FROM sim_jobs WHERE i<=7474;
      CREATE INDEX ON progressive_worker_reports(sim_job_id,assignment_signature,stopped_engine_job_id)
        WHERE stopped_engine_job_id IS NOT NULL;
      ANALYZE pg_temp.sim_jobs, pg_temp.progressive_cfd_attempts, pg_temp.progressive_cfd_execution_stops,
        pg_temp.progressive_worker_submission_intents, pg_temp.progressive_worker_reports
    `);
    const candidate = solverCpuReservedJobIdsSql();
    // Isolate materialization alone in the comparison. The scalar oracle above
    // independently checks every predicate, including NULLs and duplicate stops.
    const query = new PgDialect().sqlToQuery(candidate);
    expect(query.params).toEqual([]);
    const previous = sql.raw(query.sql.replace("AS NOT MATERIALIZED", "AS MATERIALIZED"));
    const plan = async (selection: typeof candidate) => {
      const [row] = await tx.execute(sql`
        EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) SELECT * FROM (${selection}) selected
      `);
      const [explain] = row["QUERY PLAN"] as Array<{
        "Execution Time": number;
        Plan: { "Actual Rows": number; "Temp Written Blocks": number };
      }>;
      expect(explain.Plan["Actual Rows"]).toBe(0);
      return {
        ms: explain["Execution Time"],
        tempWritten: explain.Plan["Temp Written Blocks"],
        spooledOwners: JSON.stringify(explain.Plan).includes('"CTE Name":"reservation_worker_intents"'),
      };
    };
    const before = await plan(previous);
    const after = await plan(candidate);
    console.log(JSON.stringify({ component: "reservation-plan", jobs: 46433, before, after }));
    expect(before.spooledOwners).toBe(true);
    expect(after.spooledOwners).toBe(false);
    expect(after.tempWritten).toBeLessThanOrEqual(before.tempWritten);

    // A conflicting engine, a missing exact stop despite another signature,
    // and a live legacy job must all reappear on the next fresh read.
    await tx.execute(sql`
      UPDATE pg_temp.sim_jobs SET engine_job_id='other' WHERE i=3;
      DELETE FROM pg_temp.progressive_worker_reports WHERE sim_job_id=md5('4')::uuid
        AND assignment_signature=repeat(md5('4'),2);
      UPDATE pg_temp.sim_jobs SET status='running' WHERE i=46433
    `);
    for (const selection of [previous, candidate]) {
      const held = await tx.execute(sql`
        SELECT i FROM sim_jobs JOIN (${selection}) selected USING (id) ORDER BY i
      `);
      expect(held.map(row => row.i)).toEqual([3, 4, 46433]);
    }
  });
}, 30_000);

it("keeps broad and scoped queue pressure exact across local ownership and worker stop proofs", async () => {
  await client.db.transaction(async (transaction) => {
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5(label)::uuid AS id,label,status,engine_state,admission_cpu_slots,dispatched,worker,stopped,
        CASE WHEN label='worker-foreign-engine' THEN 'foreign-engine' ELSE md5(label)::uuid::text END AS engine_job_id,
        CASE WHEN label='remote-payload-local' THEN '{"remoteProgressiveExecution":{}}'::jsonb ELSE NULL::jsonb END AS request_payload
      FROM (VALUES
        ('legacy-running','running',NULL::text,2,false,false,false),
        ('legacy-pending','pending',NULL,3,false,false,false),
        ('legacy-submitting','pending','submitting',3,false,false,false),
        ('legacy-cancelling','cancelled','cancel_pending',4,false,false,false),
        ('legacy-stopped','cancelled','cancelled',7,false,false,false),
        ('worker-running','failed',NULL,5,false,true,false),
        ('worker-stopped','ingesting',NULL,11,false,true,true),
        ('worker-foreign-engine','failed',NULL,13,false,true,true),
        ('dispatched','running',NULL,17,true,false,false),
        ('dispatched-stopped','ingesting',NULL,19,true,true,true),
        ('remote-payload-local','submitted',NULL,23,false,false,false)
      ) fixture(label,status,engine_state,admission_cpu_slots,dispatched,worker,stopped)`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs WHERE dispatched`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs WHERE false`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_execution_stops ON COMMIT DROP AS
      SELECT id AS sim_job_id,engine_job_id FROM sim_jobs WHERE false`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents ON COMMIT DROP AS
      SELECT id AS sim_job_id,'owned-signature'::text AS assignment_signature FROM sim_jobs WHERE worker`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,'owned-signature'::text AS assignment_signature,id::text AS stopped_engine_job_id
      FROM sim_jobs WHERE stopped`);

    const db = transaction as unknown as DB;
    const [legacy] = await transaction.execute(sql`
      SELECT coalesce(sum(job.admission_cpu_slots),0)::int AS slots FROM sim_jobs job
      WHERE ${solverCpuReservationSql("job")} AND ${solverLocalExecutionSql("job")}
    `);
    expect(legacy.slots).toBe(50);
    expect(await solverQueuePressure(db)).toBe(legacy.slots);
    expect(await solverQueuePressure(db, { jobIds: [] })).toBe(legacy.slots);
    const jobs = await transaction.execute(sql`SELECT id FROM sim_jobs`);
    expect(
      await solverQueuePressure(db, { jobIds: jobs.map((job) => String(job.id)) }),
    ).toBe(legacy.slots);
    const scoped = await transaction.execute(sql`SELECT id FROM sim_jobs
      WHERE label IN ('worker-running','dispatched','legacy-pending')`);
    expect(
      await solverQueuePressure(db, { jobIds: scoped.map((job) => String(job.id)) }),
    ).toBe(5);
    const stopped = await transaction.execute(sql`SELECT id FROM sim_jobs
      WHERE label IN ('worker-stopped','dispatched-stopped','legacy-stopped')`);
    expect(
      await solverQueuePressure(db, { jobIds: stopped.map((job) => String(job.id)) }),
    ).toBe(0);
    const [running] = await transaction.execute(sql`SELECT id FROM sim_jobs WHERE label='legacy-running'`);
    expect(
      await solverQueuePressure(db, { jobIds: [String(running.id), String(running.id)] }),
    ).toBe(2);
    expect(
      await solverQueuePressure(db, { jobIds: ["00000000-0000-4000-8000-000000000001"] }),
    ).toBe(0);
  });
});

it("shares exact disk reservations without losing terminal packaging or changing the fleet forecast", async () => {
  await client.db.transaction(async transaction => {
    await transaction.execute(sql`CREATE TEMP TABLE sim_jobs ON COMMIT DROP AS
      SELECT md5(label)::uuid AS id,label,status,engine_state,worker,cfd,stopped,dispatched,
        CASE WHEN label='worker-foreign-engine' THEN 'foreign-engine'
          WHEN status='pending' THEN NULL ELSE md5(label)::uuid::text END AS engine_job_id,
        2::int AS total_cases,completed_cases,3::int AS admission_cpu_slots,
        CASE WHEN label='legacy-null' THEN NULL::jsonb
          WHEN label='legacy-json-null' THEN 'null'::jsonb
          WHEN label='legacy-hint' THEN '{"uransFidelity":"full"}'::jsonb
          WHEN label='malformed-engine' THEN '{"uransFidelity":"full","engineRequest":null}'::jsonb
          ELSE '{"engineRequest":{"solver":{"force_transient":true,"transient_fallback":true,"urans_fidelity":"full"},
            "aoa":{"angles":[0,1]},"chord_lengths":[1],"speeds":[30]},"unusedBody":"discard"}'::jsonb END AS request_payload,
        CASE WHEN storage='ingested' THEN now() END AS "ingestedAt",
        CASE WHEN storage='stripped' THEN now() END AS stripped_at,
        CASE WHEN label='pending-packaging' THEN now() END AS "submittedAt"
      FROM (VALUES
        ('queued','pending',NULL::text,false,false,false,false,'open',0),
        ('ambiguous','pending','unknown',false,false,false,false,'open',0),
        ('pending-reserved','pending',NULL,true,false,false,false,'open',0),
        ('pending-packaging','pending',NULL,false,false,false,false,'open',0),
        ('running','running',NULL,false,false,false,false,'open',1),
        ('legacy-null','running',NULL,false,false,false,false,'open',1),
        ('legacy-json-null','running',NULL,false,false,false,false,'open',1),
        ('legacy-hint','running',NULL,false,false,false,false,'open',1),
        ('malformed-engine','running',NULL,false,false,false,false,'open',1),
        ('worker-terminal','failed',NULL,true,false,false,false,'stripped',2),
        ('cfd-terminal','cancelled',NULL,true,true,false,false,'ingested',2),
        ('worker-packaging','done',NULL,true,false,true,false,'open',2),
        ('cfd-packaging','failed',NULL,false,true,true,false,'open',2),
        ('worker-stripped','done',NULL,true,false,true,false,'stripped',2),
        ('cfd-ingested','done',NULL,false,true,true,false,'ingested',2),
        ('worker-foreign-engine','failed',NULL,true,false,true,false,'stripped',2),
        ('wrong-stop','failed',NULL,true,false,true,false,'stripped',2),
        ('dispatched','running',NULL,true,false,false,true,'open',1)
      ) fixture(label,status,engine_state,worker,cfd,stopped,dispatched,storage,completed_cases)`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_remote_dispatches ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs WHERE dispatched`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_attempts ON COMMIT DROP AS
      SELECT id AS sim_job_id FROM sim_jobs WHERE cfd
      UNION ALL SELECT id FROM sim_jobs WHERE cfd`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_cfd_execution_stops ON COMMIT DROP AS
      SELECT id AS sim_job_id,engine_job_id FROM sim_jobs WHERE cfd AND stopped`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_submission_intents ON COMMIT DROP AS
      SELECT id AS sim_job_id,'owned-signature'::text AS assignment_signature FROM sim_jobs WHERE worker`);
    await transaction.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT id AS sim_job_id,
        CASE WHEN label='wrong-stop' THEN 'unrelated-signature' ELSE 'owned-signature' END AS assignment_signature,
        id::text AS stopped_engine_job_id FROM sim_jobs WHERE stopped`);
    await transaction.execute(sql`CREATE TEMP TABLE sweeper_state ON COMMIT DROP AS
      SELECT 1::int AS id,96::int AS cpu_slots,0::int AS max_concurrent_jobs`);

    // Independent scalar oracle preserves the pre-optimization ownership union
    // and full payloads; the candidate query must produce the same identities.
    const original = await transaction.execute(sql`SELECT job.id,job.label,job.status,
      job.engine_state AS "engineState",job.engine_job_id AS "engineJobId",
      job.total_cases AS "totalCases",job.completed_cases AS "completedCases",
      job.admission_cpu_slots AS "admissionCpuSlots",job.request_payload AS "requestPayload",
      coalesce(${solverCpuReservationSql("job")},false) AS reserved,
      coalesce((${solverCpuReservationSql("job")}
        OR job.status IN ('submitted','running','ingesting')
        OR (job."ingestedAt" IS NULL AND job.stripped_at IS NULL
          AND (job.engine_job_id IS NOT NULL OR job."submittedAt" IS NOT NULL))
        OR job.engine_state IN ('submitting','submission_cancel_pending','submission_identity_conflict',
          'cancelling','cancel_pending','pending','running')),false) AS active
      FROM sim_jobs job WHERE ${solverLocalExecutionSql("job")}`) as unknown as
        Array<CandidateDiskJob & { label: string; active: boolean }>;
    const db = transaction as unknown as DB;
    const scope = await loadCandidateDiskAdmissionScope(db);
    expect(scope.complete).toBe(true);
    const ids = (jobs: readonly CandidateDiskJob[]) => jobs.map(job => job.id).sort();
    expect(ids(scope.activeJobs)).toEqual(ids(original.filter(job => job.active)));
    expect(ids(scope.queuedJobs)).toEqual(ids(original.filter(job => !job.active && job.status === "pending")));
    for (const job of [...scope.activeJobs, ...scope.queuedJobs]) {
      expect(job.reserved).toBe(original.find(row => row.id === job.id)!.reserved);
      expect(job.requestPayload ?? {}).not.toHaveProperty("unusedBody");
    }
    for (const label of ["worker-terminal", "cfd-terminal", "worker-foreign-engine", "wrong-stop"]) {
      const owner = original.find(job => job.label === label)!;
      expect(scope.activeJobs.find(job => job.id === owner.id)?.reserved).toBe(true);
    }
    for (const label of ["worker-packaging", "cfd-packaging"]) {
      const owner = original.find(job => job.label === label)!;
      expect(scope.activeJobs.find(job => job.id === owner.id)?.reserved).toBe(false);
    }
    const config = diskAdmissionConfigFromEnv();
    const expected = diskAdmissionExposureForJobs(
      original.filter(job => job.active), config, 96,
      original.filter(job => job.status === "pending" && job.engineState === null &&
        job.engineJobId === null && !job.reserved),
    );
    expect(await loadDiskAdmissionExposure(db, config, scope)).toEqual(expected);
    expect(await loadDiskAdmissionExposure(db, config)).toEqual(expected);
    expect(await loadDiskAdmissionExposure(db, config, { ...scope, complete: false })).toEqual(expected);
  });
});
