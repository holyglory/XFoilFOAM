import { progressiveAdmissionReportPressureSql } from "../../../apps/sweeper/src/progressive-progress-selection";
import { expect, vi } from "vitest";
import { createHash, randomUUID } from "node:crypto";
import { gzipSync } from "node:zlib";
import { Readable } from "node:stream";
import { crc32c } from "@aerodb/core/result-history-storage";
import { getTableColumns, sql } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import type { DB, Sql } from "../src/client";
import { analysisContentHash } from "../src/analysis-target";
import type { ProgressiveRemoteExecutionEnvelope } from "../src/progressive-remote-execution";
import { progressiveReportedPointSourceSets, progressiveReportedPointSources, type ProgressiveRemoteReport } from "../src/progressive-remote-report";
import { resolveEngineRuntimeBuild } from "../../../apps/sweeper/src/engine-provenance";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import {
  applyProgressiveRemoteProgress,
  reconcileProgressiveRemoteProgress,
} from "../../../apps/sweeper/src/progressive-remote-progress";
import { pinsMatch, prepareProgressPage } from "../../../apps/sweeper/src/progressive-repeated-progress";
import { canDeferRunningProgressiveRemoteSettlement, settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { installProgressiveReportArchiveReader, withProgressiveReportReadSignal } from "../src/progressive-report-reader";
import { readProgressiveReportArchiveText, reportTextIdentity, verifyProgressiveReportArchive } from "../src/progressive-report-archive";
import { prepareProgressiveRemoteEvidence, resolveProgressiveRemoteEvidence, withSharedProgressiveRemoteEvidencePreparation } from "../src/progressive-remote-evidence";
import { withPreparedProgressiveRemoteRetention } from "../src/progressive-remote-retention";
import { progressiveRemotePointProjection } from "../src/progressive-remote-point-projection";
import { recordProgressiveRemoteEvidenceReceipt } from "../src/progressive-remote-evidence-receipts";
import { resultAttempts } from "../src/schema";

// Reuse the full registered dispatch journey and real report/archive custody
// guards. Only the object-store transport is local; no synthetic owner tables.
export async function verifyRunningSettlementPreflight(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  running: ProgressiveRemoteReport,
  stopProof: NonNullable<ProgressiveRemoteReport["stopProof"]>,
) {
  const rollback = new Error("restore running settlement preflight journey");
  await expectFixtureRollback(db.transaction(async tx => {
    const connection = tx as unknown as DB;
    const executionId = envelope.scope.executionId;
    const sender = { executionId, solverId: envelope.solverId, promiseId: envelope.promiseId };
    expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: 1 });
    const older = structuredClone(running);
    older.status.message = "archived running diagnostic";
    older.status.completed_cases = Math.min(2, envelope.scope.units.length);
    const base = older.result!.polars[0].attempts![0];
    older.result!.polars[0].attempts = Array.from({ length: 8 }, (_, index) => ({
      ...base, case_slug: index ? `closed-preparation-history-${index}` : base.case_slug,
      aoa_deg: envelope.scope.units[index % Math.min(2, envelope.scope.units.length)].alpha,
      force_history: {
        t: Array.from({ length: 8192 }, (_, sample) => sample / 100),
        cl: Array.from({ length: 8192 }, (_, sample) => 0.4 + (sample % 7) / 1000),
        cd: Array.from({ length: 8192 }, (_, sample) => 0.03 + (sample % 5) / 10000),
        cm: Array.from({ length: 8192 }, (_, sample) => (sample % 3) / 10000),
        samples: 8192,
      },
    }));
    await storeProgressiveRemoteReport(connection, { ...sender, report: older });
    expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", sequence: 2 });
    const [stored] = await connection.execute(sql`SELECT content_signature,
      resolve_progressive_report(to_jsonb(report.*))::text AS body FROM progressive_remote_reports report
      WHERE sim_job_id=${executionId}::uuid AND sequence=2`);
    const text = String(stored.body);
    const member = reportTextIdentity(text);
    expect(member.byteSize).toBeGreaterThan(1024 * 1024);
    const metadata = JSON.stringify({ sourceKind: "remote", kind: "report", executionId, sequence: 2,
      contentSignature: stored.content_signature });
    const bytes = gzipSync(metadata.slice(0, -1) + ',"report":' + text + "}\n");
    const bundleId = randomUUID();
    const identity = { bucket: "running-preflight-test", objectKey: `${bundleId}.jsonl.gz`, generation: "7",
      mimeType: "application/gzip" as const, compression: "gzip" as const, archiveFormat: "jsonl" as const,
      storedSha256: createHash("sha256").update(bytes).digest("hex"), storedByteSize: bytes.byteLength, crc32c: crc32c(bytes) };
    await verifyProgressiveReportArchive(Readable.from([bytes]), identity);
    await connection.execute(sql`INSERT INTO progressive_report_archive_bundles
      (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
        member_count,first_sequence,last_sequence,verified_at)
      VALUES (${bundleId}::uuid,'remote',${executionId}::uuid,${identity.bucket},${identity.objectKey},'7',
        ${identity.storedSha256},${identity.storedByteSize},${identity.crc32c},1,2,2,clock_timestamp())`);
    await connection.execute(sql`INSERT INTO progressive_report_archive_members
      (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
      VALUES (${bundleId}::uuid,'remote',${executionId}::uuid,2,'report',${stored.content_signature},${member.sha256},${member.byteSize})`);
    await connection.execute(sql`UPDATE progressive_remote_reports SET archive_bundle_id=${bundleId}::uuid,
      archived_at=clock_timestamp(),report=progressive_report_compact_header(report),result_payload_hash=NULL
      WHERE sim_job_id=${executionId}::uuid AND sequence=2`);
    const read = vi.fn(async (pin: Parameters<typeof readProgressiveReportArchiveText>[1]) => {
      expect(pin).toMatchObject({ executionId, sequence: 2, signature: stored.content_signature,
        reportSha256: member.sha256, reportByteSize: member.byteSize, generation: "7" });
      return readProgressiveReportArchiveText(Readable.from([bytes]), pin);
    });
    installProgressiveReportArchiveReader({ read });
    try {
      expect(await canDeferRunningProgressiveRemoteSettlement(connection, executionId)).toBe(true);
      const faults = [
        sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET status='ingesting',ingest_lease_token='other-owner',
          ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp() WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${executionId}::uuid`,
        sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{progressive,epochId}',to_jsonb(${randomUUID()}::text))
          WHERE id=${executionId}::uuid`,
        sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"=clock_timestamp()-interval '1 second'
          WHERE id=${envelope.promiseId}::uuid`,
        sql`UPDATE sync_sweep_promises SET response_payload='{"remoteCancellation":{}}'::jsonb WHERE id=${envelope.promiseId}::uuid`,
        sql`INSERT INTO sync_remote_promise_cancellations(promise_id) VALUES (${envelope.promiseId}::uuid)`,
        sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`,
        sql`UPDATE progressive_cfd_units SET lease_until=clock_timestamp()-interval '1 second'
          WHERE id=${envelope.scope.units[0].unitId}::uuid`,
        sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${envelope.scope.generationId}::uuid`,
      ];
      for (const fault of faults) {
        const restore = new Error("restore preflight refusal");
        await expectFixtureRollback(connection.transaction(async nested => {
          const scoped = nested as unknown as DB;
          await scoped.execute(fault);
          expect(await canDeferRunningProgressiveRemoteSettlement(scoped, executionId)).toBe(false);
          throw restore;
        }), restore);
      }
      const dialect = new PgDialect();
      const observe = (afterDispatch?: () => Promise<void>, malformed = false) => {
        let retentionReads = 0;
        let changed = false;
        const scoped = new Proxy(connection, { get(target, key) {
          if (key === "execute") return async (query: Parameters<DB["execute"]>[0]) => {
            const statement = dialect.sqlToQuery(query as ReturnType<typeof sql>).sql;
            if (statement.includes("ORDER BY e.result_attempt_id LIMIT 2049")) retentionReads++;
            const rows = await target.execute(query);
            if (statement.includes("SELECT envelope, solver_id, promise_id, content_signature") && !changed) {
              changed = true;
              if (afterDispatch) await afterDispatch();
              if (malformed && rows[0]) rows[0] = { ...rows[0], envelope: { ...envelope, scope: { ...envelope.scope, tokens: [] } } };
            }
            // Keep the real automatic selectors and their actual rows, bounded
            // to this fixture's job so unrelated suites remain independent.
            if (statement.includes("WITH report_state AS MATERIALIZED") || statement.includes("WITH retained AS MATERIALIZED"))
              return rows.filter(row => row.sim_job_id === executionId);
            return rows;
          };
          return Reflect.get(target, key);
        } });
        return { scoped, retentionReads: () => retentionReads };
      };
      expect(await canDeferRunningProgressiveRemoteSettlement(observe(undefined, true).scoped, executionId)).toBe(false);
      const restoreRace = new Error("restore changed owner race");
      await expectFixtureRollback(connection.transaction(async nested => {
        const scoped = nested as unknown as DB;
        const raced = new Proxy(scoped, { get(target, key) {
          if (key === "execute") return async (query: Parameters<DB["execute"]>[0]) => {
            const rows = await target.execute(query);
            if (dialect.sqlToQuery(query as ReturnType<typeof sql>).sql.includes("SELECT envelope, solver_id, promise_id, content_signature"))
              await target.execute(sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${executionId}::uuid`);
            return rows;
          };
          return Reflect.get(target, key);
        } });
        expect(await canDeferRunningProgressiveRemoteSettlement(raced, executionId)).toBe(false);
        throw restoreRace;
      }), restoreRace);
      const next = { ...older, sequence: 3 };
      await storeProgressiveRemoteReport(connection, { ...sender, report: next });
      expect(await canDeferRunningProgressiveRemoteSettlement(connection, executionId)).toBe(false);
      read.mockClear();
      const automatic = observe();
      expect(await reconcileProgressiveRemoteProgress(automatic.scoped, { automatic: true })).toMatchObject({
        applied: 1, stopped: 0, settled: 0, waiting: 1, errors: [],
      });
      expect(automatic.retentionReads()).toBe(0);
      expect(read).not.toHaveBeenCalled();
      // Manual settlement still authenticates retained history and follows its
      // original physical-stop check, even for this positively live job.
      expect(await settleProgressiveRemoteJob(connection, executionId)).toMatchObject({ kind: "waiting", reason: "physical_stop" });
      expect(read).toHaveBeenCalled();
      const terminal = { ...older, sequence: 4, stopProof,
        status: { ...older.status, state: "failed" as const }, result: { ...older.result!, state: "failed" as const } };
      // A real signed stop arriving between the two preflight reads must fall
      // through. On the next turn it is applied and all custody checks run.
      expect(await canDeferRunningProgressiveRemoteSettlement(observe(async () => {
        await storeProgressiveRemoteReport(connection, { ...sender, report: terminal });
      }).scoped, executionId)).toBe(false);
      read.mockClear();
      const stopped = observe();
      expect(await reconcileProgressiveRemoteProgress(stopped.scoped, { automatic: true })).toMatchObject({
        applied: 1, stopped: 1, settled: 0, waiting: 1, errors: [],
      });
      expect(stopped.retentionReads()).toBeGreaterThan(0);
      expect(read).toHaveBeenCalled();
      expect(await canDeferRunningProgressiveRemoteSettlement(connection, executionId)).toBe(false);
      const [job] = await connection.execute(sql`SELECT "ingestedAt" FROM sim_jobs WHERE id=${executionId}::uuid`);
      expect(job.ingestedAt).toBeNull();
      await verifySharedClosedReportPreparation(connection, envelope, older, String(stored.content_signature), read, text);
    } finally {
      installProgressiveReportArchiveReader(null);
    }
    throw rollback;
  }), rollback);
}

async function verifySharedClosedReportPreparation(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  report: ProgressiveRemoteReport,
  reportSignature: string,
  read: ReturnType<typeof vi.fn<(pin: Parameters<typeof readProgressiveReportArchiveText>[1]) => Promise<string>>>,
  originalText: string,
) {
  const executionId = envelope.scope.executionId;
  const sources = progressiveReportedPointSources(report.result!);
  expect(sources).toHaveLength(8);
  const delivery = (index: number) => ({
    engineJobId: executionId, solverId: envelope.solverId, promiseId: envelope.promiseId,
    remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
    aoaDeg: sources[index % sources.length].point.aoa_deg,
    engineCaseSlug: sources[index % sources.length].point.case_slug ?? null,
    progressiveEvidence: { sequence: report.sequence, reportContentSignature: reportSignature,
      pointContentSignature: sources[index % sources.length].contentSignature },
  });
  const compare = async (shared: boolean) => {
    read.mockClear();
    const bodies = new Set<object>();
    const start = performance.now();
    const cpu = process.cpuUsage();
    const run = async () => {
      for (let index = 0; index < 16; index++) {
        const checked = await prepareProgressiveRemoteEvidence(db, delivery(index));
        expect(checked?.contentSignature).toBe(sources[index % sources.length].contentSignature);
        expect(checked?.point.force_history?.t).toHaveLength(8192);
        bodies.add(checked!.report);
      }
    };
    if (shared) await withSharedProgressiveRemoteEvidencePreparation(run);
    else await run();
    const used = process.cpuUsage(cpu);
    return { fullReads: read.mock.calls.length, retainedBodies: bodies.size,
      elapsedMs: Math.round(performance.now() - start), cpuMs: Math.round((used.user + used.system) / 1000) };
  };
  const baseline = await compare(false);
  const shared = await compare(true);
  expect(baseline.fullReads).toBe(16);
  expect(baseline.retainedBodies).toBe(16);
  expect(shared.fullReads).toBe(1);
  expect(shared.retainedBodies).toBe(1);
  // Only aggregate counts/times leave this fixture; never the report payload.
  console.log(JSON.stringify({ component: "closed-report-preparation-comparison", points: 8, references: 16,
    reportBytes: Buffer.byteLength(originalText), baseline, shared }));

  await withSharedProgressiveRemoteEvidencePreparation(async () => {
    const first = await prepareProgressiveRemoteEvidence(db, delivery(0));
    expect(() => { first!.point.force_history!.cl[0] = 99; }).toThrow();
    expect(() => { first!.envelope.scope.units[0].token = randomUUID(); }).toThrow();
    const derived = progressiveReportedPointSourceSets(first!.report.result!);
    expect(() => { derived.all[0].contentSignature = "0".repeat(64); }).toThrow();
    expect(() => { derived.attempts.splice(0, 1); }).toThrow();
    const wrong = delivery(1);
    wrong.progressiveEvidence.pointContentSignature = sources[0].contentSignature;
    await expect(prepareProgressiveRemoteEvidence(db, wrong)).rejects.toThrow("exact reported point");
    expect((await prepareProgressiveRemoteEvidence(db, delivery(1)))?.point).toBe(first!.report.result!.polars[0].attempts![1]);
  });

  await withSharedProgressiveRemoteEvidencePreparation(async () => {
    await prepareProgressiveRemoteEvidence(db, delivery(0));
    const changed = delivery(1);
    const dialect = new PgDialect();
    const raced = new Proxy(db, { get(target, key) {
      if (key === "execute") return async (query: Parameters<DB["execute"]>[0]) => {
        const rows = await target.execute(query);
        if (dialect.sqlToQuery(query as ReturnType<typeof sql>).sql.includes("SELECT 1 FROM sync_sweep_promises promise"))
          changed.progressiveEvidence.sequence += 1;
        return rows;
      };
      return Reflect.get(target, key);
    } });
    await expect(prepareProgressiveRemoteEvidence(raced, changed)).rejects.toThrow("input identity changed");
  });

  const restore = new Error("restore shared preparation source fence");
  await expectFixtureRollback(db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    await withSharedProgressiveRemoteEvidencePreparation(async () => {
      await prepareProgressiveRemoteEvidence(connection, delivery(0));
      await connection.execute(sql`UPDATE progressive_remote_reports SET report=report
        WHERE sim_job_id=${executionId}::uuid AND sequence=${report.sequence}`);
      await expect(prepareProgressiveRemoteEvidence(connection, delivery(1))).rejects.toThrow("source changed");
    });
    throw restore;
  }), restore);

  const restoreOwner = new Error("restore shared preparation owner fence");
  await expectFixtureRollback(db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    await withSharedProgressiveRemoteEvidencePreparation(async () => {
      await prepareProgressiveRemoteEvidence(connection, delivery(0));
      let changed = false;
      const dialect = new PgDialect();
      const raced = new Proxy(connection, { get(target, key) {
        if (key === "execute") return async (query: Parameters<DB["execute"]>[0]) => {
          const rows = await target.execute(query);
          if (!changed && dialect.sqlToQuery(query as ReturnType<typeof sql>).sql.includes("SELECT promise.request_payload")) {
            changed = true;
            await target.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`);
          }
          return rows;
        };
        return Reflect.get(target, key);
      } });
      await expect(prepareProgressiveRemoteEvidence(raced, delivery(1))).rejects.toThrow("current dispatch ownership changed");
      expect(changed).toBe(true);
    });
    throw restoreOwner;
  }), restoreOwner);

  read.mockResolvedValueOnce(originalText + " ");
  await expect(withSharedProgressiveRemoteEvidencePreparation(() => prepareProgressiveRemoteEvidence(db, delivery(0)))).rejects.toThrow();
  const cancelled = new Error("cancel shared closed-report preparation");
  const stop = new AbortController();
  let started!: () => void;
  let finish!: (body: string) => void;
  const begun = new Promise<void>(resolve => { started = resolve; });
  read.mockImplementationOnce(() => { started(); return new Promise<string>(resolve => { finish = resolve; }); });
  const aborted = withProgressiveReportReadSignal(stop.signal,
    () => withSharedProgressiveRemoteEvidencePreparation(() => prepareProgressiveRemoteEvidence(db, delivery(0))));
  const rejected = expect(aborted).rejects.toBe(cancelled);
  await begun;
  stop.abort(cancelled);
  await rejected;
  finish(originalText);
  await new Promise<void>(resolve => setImmediate(resolve));
  read.mockClear();
  await withSharedProgressiveRemoteEvidencePreparation(async () => {
    await prepareProgressiveRemoteEvidence(db, delivery(0));
    await prepareProgressiveRemoteEvidence(db, delivery(1));
  });
  expect(read).toHaveBeenCalledTimes(1);

  // Record independent original identities through the real closed-storage
  // admission path. No canonical pointer, unit release or scientific charge is
  // inferred from sharing the source report.
  await db.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"=clock_timestamp()-interval '1 minute'
    WHERE id=${envelope.promiseId}::uuid`);
  await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${executionId}::uuid`);
  await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp() WHERE sim_job_id=${executionId}::uuid`);
  await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);
  const [job] = await db.execute(sql`SELECT airfoil_id,simulation_preset_revision_id,bc_ids FROM sim_jobs WHERE id=${executionId}::uuid`);
  const columns = getTableColumns(resultAttempts);
  const identities = [];
  const cells = new Set<number>();
  for (let index = 0; index < sources.length; index++) {
    if (cells.has(sources[index].point.aoa_deg)) continue;
    cells.add(sources[index].point.aoa_deg);
    const input = delivery(index);
    const checked = await resolveProgressiveRemoteEvidence(db, input);
    const projection = progressiveRemotePointProjection(checked!);
    const [cell] = await db.execute(sql`SELECT id FROM results WHERE airfoil_id=${job.airfoil_id}::uuid
      AND simulation_preset_revision_id=${job.simulation_preset_revision_id}::uuid AND aoa_deg=${projection.aoaDeg}`);
    const values = Object.fromEntries(Object.entries(projection).filter(([key]) => Object.hasOwn(columns, key)));
    const [raw] = await db.insert(resultAttempts).values({ ...values,
      resultId: String(cell.id), airfoilId: String(job.airfoil_id), bcId: (job.bc_ids as string[])[0],
      simulationPresetRevisionId: String(job.simulation_preset_revision_id), simJobId: executionId,
      aoaDeg: projection.aoaDeg, status: projection.status, source: projection.source, regime: projection.regime, validForPolar: false,
    }).returning();
    const receipt = await recordProgressiveRemoteEvidenceReceipt(db, { ...input, resultAttemptId: raw.id, storageOnly: true });
    expect(receipt).toMatchObject({ resultAttemptId: raw.id, remoteResultId: input.remoteResultId,
      remoteResultAttemptId: input.remoteResultAttemptId, storageOnly: true });
    identities.push({ result_attempt_id: raw.id, remote_result_id: input.remoteResultId, remote_result_attempt_id: input.remoteResultAttemptId });
  }
  expect(identities).toHaveLength(2);
  const before = await db.execute(sql`SELECT to_jsonb(attempt) AS attempt,to_jsonb(unit) AS unit
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token`);
  read.mockClear();
  await withPreparedProgressiveRemoteRetention(db, executionId, undefined, async () => {
    expect(await db.execute(sql`SELECT result_attempt_id,remote_result_id,remote_result_attempt_id
      FROM progressive_remote_evidence_receipts WHERE sim_job_id=${executionId}::uuid ORDER BY result_attempt_id`))
      .toEqual(identities.sort((left, right) => left.result_attempt_id.localeCompare(right.result_attempt_id)));
  });
  expect(read).toHaveBeenCalledTimes(1);
  expect(await db.execute(sql`SELECT to_jsonb(attempt) AS attempt,to_jsonb(unit) AS unit
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    WHERE attempt.sim_job_id=${executionId}::uuid ORDER BY attempt.token`)).toEqual(before);
}

async function expectFixtureRollback(transaction: Promise<unknown>, sentinel: Error) {
  try {
    await transaction;
  } catch (error) {
    if (error !== sentinel) throw error;
    return;
  }
  throw new Error(`Fixture committed instead of rolling back: ${sentinel.message}`);
}

// Same assigned physical units and v1 writer for the sequential and paged paths.
// Each run is rolled back to the same original job, observations and receipts.
export async function verifyRepeatedProgress(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  running: ProgressiveRemoteReport,
  driver: Sql,
) {
  const job = envelope.scope.executionId;
  const baseline = new Error("restore independent repeated-progress fixture");
  const compare = async (shared: DB, paged: boolean) => {
    let snapshot: unknown;
    await expectFixtureRollback(
      shared.transaction(async (tx) => {
        const connection = tx as unknown as DB;
        await connection.execute(
          sql`UPDATE progressive_report_storage_policy SET normalization_enabled=true WHERE id=1`,
        );
        await expect(applyProgressiveRemoteProgress(connection, job)).resolves.toMatchObject({ sequence: 1 });
        const signatures = [];
        for (let n = 2; n <= 17; n++) {
          const r = structuredClone(running);
          r.sequence = n;
          const budget = r.status.solver_budget_progress!;
          budget.observed_at = new Date(
            Date.parse(running.status.solver_budget_progress!.observed_at) + n * 1000,
          ).toISOString();
          budget.cases[0]!.solver_active_seconds = n;
          if (n === 5) {
            budget.observed_at = new Date(
              Date.parse(running.status.solver_budget_progress!.observed_at) + 2500,
            ).toISOString();
            budget.cases[0]!.solver_active_seconds = 2.5;
          }
          if (n >= 10 && n <= 13) r.result = null;
          if (n >= 14) r.result!.polars[0]!.attempts![0]!.force_history!.cl[1] = 0.61;
          signatures.push(
            (
              await storeProgressiveRemoteReport(connection, {
                executionId: job,
                solverId: envelope.solverId,
                promiseId: envelope.promiseId,
                report: r,
              })
            ).contentSignature,
          );
        }
        // All reports were indexed on delivery, but their unapplied progress
        // must keep the original threshold intact until it has actually drained.
        const pressure = async (limit: number) =>
          (await connection.execute(progressiveAdmissionReportPressureSql(limit)))[0].throttled;
        const otherPending = Number(
          (
            await connection.execute(sql`SELECT count(*) AS n FROM progressive_remote_reports r
        WHERE r.sim_job_id<>${job}::uuid AND (NOT EXISTS(SELECT FROM progressive_remote_progress_receipts p WHERE p.sim_job_id=r.sim_job_id AND p.sequence=r.sequence)
          OR NOT EXISTS(SELECT FROM progressive_remote_report_inventories i WHERE i.sim_job_id=r.sim_job_id AND i.sequence=r.sequence))`)
          )[0].n,
        );
        expect(await pressure(otherPending + 16)).toBe(true);
        expect(await pressure(otherPending + 17)).toBe(false);
        const page = await prepareProgressPage(connection, job, 8);
        expect(page?.heads.map((h) => h.signature)).toEqual(signatures.slice(0, 8));
        expect(await pinsMatch(connection, job, page!, envelope)).toBe(true);
        const corrupt = Object.create(connection) as DB;
        const dialect = new PgDialect();
        const corruptRead = async (statement: Parameters<DB["execute"]>[0]) => {
          const rows = await connection.execute(statement);
          if (
            dialect.sqlToQuery(statement as ReturnType<typeof sql>).sql.includes("AS header") &&
            rows.length >= 2
          )
            rows[1] = { ...rows[1], content_signature: "0".repeat(64) };
          return rows;
        };
        corrupt.execute = corruptRead as DB["execute"];
        await expect(prepareProgressPage(corrupt, job, 8)).rejects.toThrow("immutable receipt");
        const runtimeWrites: string[] = [];
        const originalDebug = driver.options.debug;
        const originalReads: number[] = [];
        let ordinaryReads = 0;
        driver.options.debug = (id, query, params, types) => {
          if (typeof originalDebug === "function") originalDebug(id, query, params, types);
          if (query.includes("INSERT INTO progressive_cfd_runtime_progress("))
            runtimeWrites.push(analysisContentHash(params));
          if (query.includes("resolve_progressive_report(r.report,r.result_payload_hash) AS original"))
            originalReads.push(Number(params[1]));
          if (query.includes("resolve_progressive_report(to_jsonb(report.*)) AS report")) ordinaryReads++;
        };
        try {
          if (paged) {
            const receipt = await reconcileProgressiveRemoteProgress(connection, { jobIds: [job] });
            expect(receipt).toMatchObject({ applied: 16, stopped: 0, errors: [] });
          } else {
            for (let n = 2; n <= 17; n++)
              expect(await applyProgressiveRemoteProgress(connection, job)).toMatchObject({
                kind: "applied",
                sequence: n,
              });
          }
        } finally {
          driver.options.debug = originalDebug;
        }
        expect(runtimeWrites.length).toBeGreaterThan(1);
        if (paged) {
          // Sequence 14 changes the immutable force history. Authenticate both
          // payloads once; the intervening null results need no payload read.
          expect(originalReads).toEqual([2, 14]);
          expect(ordinaryReads).toBeLessThan(16);
        } else {
          expect(originalReads).toEqual([]);
          expect(ordinaryReads).toBeGreaterThanOrEqual(16);
        }
        expect(await pinsMatch(connection, job, page!, envelope)).toBe(false);
        expect(await pressure(otherPending + 1)).toBe(false);
        // The two oldest rows fall outside the four-threshold recent prefix.
        // One is missing both markers and the other only its inventory.
        const holes = new Error("restore old receipt and inventory holes");
        await expectFixtureRollback(
          connection.transaction(async (inner) => {
            await inner.execute(
              sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${job}::uuid AND sequence=1`,
            );
            await inner.execute(
              sql`DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job}::uuid AND sequence IN(1,2)`,
            );
            expect(
              (await inner.execute(progressiveAdmissionReportPressureSql(otherPending + 2)))[0].throttled,
            ).toBe(true);
            expect(
              (await inner.execute(progressiveAdmissionReportPressureSql(otherPending + 3)))[0].throttled,
            ).toBe(false);
            throw holes;
          }),
          holes,
        );
        const [result] = await connection.execute(sql`SELECT jsonb_build_object(
        'job',jsonb_build_array(j.status,j.engine_state,j.completed_cases,j.engine_job_id,j.solver_runtime_build_id),
        'receipts',(SELECT jsonb_agg(p.content_signature ORDER BY p.sequence) FROM progressive_remote_progress_receipts p
          WHERE p.sim_job_id=j.id AND p.sequence>=2),
        'inventory',(SELECT jsonb_agg(jsonb_build_array(i.inventory_signature,i.source_count) ORDER BY i.sequence)
          FROM progressive_remote_report_inventories i WHERE i.sim_job_id=j.id),
        'units',(SELECT jsonb_agg(jsonb_build_array(a.token,a.outcome,a.active_seconds,u.state,u.active_seconds,
          b.observation_signature,b.active_seconds,b.solver_running) ORDER BY a.token)
          FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
          LEFT JOIN progressive_cfd_runtime_progress b ON b.attempt_token=a.token WHERE a.sim_job_id=j.id),
        'physical',(SELECT count(*) FROM result_attempts raw WHERE raw.sim_job_id=j.id)) AS state
        FROM sim_jobs j WHERE j.id=${job}::uuid`);
        snapshot = { state: result.state, runtimeWrites };
        expect(result.state).toMatchObject({ receipts: signatures });
        throw baseline;
      }),
      baseline,
    );
    return snapshot;
  };
  await expectFixtureRollback(
    db.transaction(async (tx) => {
      const shared = tx as unknown as DB;
      // Allocate the actual runtime provenance once, so rolling back one
      // comparison cannot produce a different surrogate UUID in its sibling.
      await resolveEngineRuntimeBuild(shared, running.status.engine ?? running.result?.engine);
      expect(await compare(shared, true)).toEqual(await compare(shared, false));
      throw baseline;
    }),
    baseline,
  );
}
