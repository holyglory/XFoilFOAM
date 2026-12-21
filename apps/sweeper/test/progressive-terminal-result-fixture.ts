import { randomUUID } from "node:crypto";
import { expect } from "vitest";
import { eq, sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import {
  acknowledgeProgressiveWorkerReport,
  analysisContentHash,
  progressiveReportedPointSources,
  progressiveRemotePointProjection,
  readProgressiveRemoteAssignment,
  sealProgressiveRemoteExecution,
  settleProgressiveWorkerExpiredFinalReport,
  signProgressiveEvidenceCustodyReceipt,
  solverInFlightSql,
  syncApiSettings,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { type ArchiveFixture } from "./progressive-report-archive-fixture";
import { archiveReportFixture } from "../../../packages/db/test-support/progressive-report-archive-fixture";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { releaseUnacceptedPromiseResults } from "../src/remote-solver";

// A separate worker execution and independent hub snapshot exercise the real
// receipt, archive-custody, stale-result and mirror writers in migrated tables.
export async function verifyCompletedResultMirror(
  fixture: ArchiveFixture,
  template: ProgressiveRemoteExecutionEnvelope,
  base: string,
  token: string,
  count: 1 | 2 | 3,
) {
  const { db } = fixture;
  const id = randomUUID(),
    promiseId = randomUUID();
  const original = validateProgressiveRemoteReport(
    JSON.parse(fixture.reports[1]!.text),
    template,
  ).report;
  const terminal = validateProgressiveRemoteReport(
    JSON.parse(fixture.reports.at(-1)!.text),
    template,
  ).report;
  const alphas = Array.from({ length: count }, (_, i) => 0.125 + i / 4);
  const units = alphas.map((alpha) => ({
    ...template.scope.units[0]!,
    unitId: randomUUID(),
    token: randomUUID(),
    alpha,
  }));
  const envelope = sealProgressiveRemoteExecution({
    solverId: template.solverId,
    promiseId,
    scope: {
      ...template.scope,
      executionId: id,
      units,
      tokens: units.map((u) => u.token),
    },
    request: { ...template.request, execution_id: id, aoa: { angles: alphas } },
  });
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
    aoa_count,status,"expiresAt",source_base_url,request_payload,response_payload)
    SELECT ${promiseId}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,${count},'active',"expiresAt",source_base_url,
      request_payload||jsonb_build_object('progressiveExecutionId',${id}::text),'{}'::jsonb
    FROM sync_sweep_promises WHERE id=${fixture.promiseId}::uuid`);
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,
    status,engine_state,request_payload,total_cases,completed_cases)
    SELECT ${id}::uuid,${id},airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'done','completed',
      jsonb_build_object('syncPromiseId',${promiseId}::text,'remoteSolver',true,'upstreamBaseUrl',${base}::text,
        'remoteProgressiveExecution',${JSON.stringify(envelope)}::jsonb,'engineRequest',${JSON.stringify(envelope.request)}::jsonb),
      ${count},${count} FROM sim_jobs WHERE id=${fixture.executionId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
    VALUES(${id}::uuid,gen_random_uuid(),${envelope.contentSignature},jsonb_build_object('kind','authorized','executionId',${id}::text,'contentSignature',${envelope.contentSignature}::text))`);
  // Successful points omit the failed attempt's optional disposition. An
  // explicit undefined is not part of the signed JSON report format.
  const { failure_disposition: _disposition, ...sourcePoint } =
    progressiveReportedPointSources(original.result!)[0]!.point;
  const points = alphas.map((alpha, i) => ({
    ...sourcePoint,
    aoa_deg: alpha,
    cl: 0.2 + i / 100,
    cd: 0.01,
    cm: -0.02,
    converged: true,
    error: null,
    solver_active_seconds: 48,
    fidelity: "rans" as const,
    unsteady: false,
    evidence_artifacts: [
      {
        kind: "manifest",
        path: `a${i}/evidence/evidence_manifest.json`,
        mime_type: "application/json",
        sha256: analysisContentHash({ id, i, kind: "manifest" }),
        byte_size: 123,
      },
      {
        kind: "engine_bundle",
        path: `a${i}/evidence/engine_evidence.tar.zst`,
        mime_type: "application/zstd",
        sha256: analysisContentHash({ id, i, kind: "engine_bundle" }),
        byte_size: 456,
      },
    ],
  }));
  const proof = { ...terminal.stopProof!, job_id: id };
  // A single FAST point may arrive only on the final report. The other
  // fixtures deliver from an earlier running report and repeat at the stop.
  const finalSequence = count === 1 ? 1 : 2;
  const reports = (count === 1 ? [1] : [1, 2]).map((sequence) =>
    validateProgressiveRemoteReport(
      {
        ...original,
        executionId: id,
        promiseId,
        assignmentSignature: envelope.contentSignature,
        sequence,
        status: {
          ...original.status,
          job_id: id,
          state: sequence === finalSequence ? "completed" : "running",
          total_cases: count,
          completed_cases: count,
        },
        result: {
          ...original.result!,
          job_id: id,
          state: sequence === finalSequence ? "completed" : "running",
          polars: [{ ...original.result!.polars[0]!, points, attempts: [] }],
        },
        stopProof: sequence === finalSequence ? proof : null,
      },
      envelope,
    ),
  );
  for (const entry of reports) {
    await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
      VALUES(${id}::uuid,${entry.report.sequence},${entry.contentSignature},${JSON.stringify(entry.report)}::jsonb)`);
    await acknowledgeProgressiveWorkerReport(db, {
      executionId: id,
      solverId: envelope.solverId,
      sequence: entry.report.sequence,
      contentSignature: entry.contentSignature,
    });
    await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
      VALUES(${id}::uuid,${entry.report.sequence},${entry.contentSignature})`);
  }
  const ids: Array<{ result: string; attempt: string; point: string }> = [];
  const sources = progressiveReportedPointSources(reports[0]!.report.result!);
  for (let i = 0; i < count; i++) {
    const source = sources[i]!,
      result = randomUUID(),
      attempt = randomUUID();
    const projection = progressiveRemotePointProjection({
      ...source,
      envelope,
      report: reports[0]!.report,
    });
    ids.push({ result, attempt, point: source.contentSignature });
    await db.execute(sql`INSERT INTO results
      SELECT (jsonb_populate_record(NULL::results,to_jsonb(r)||jsonb_build_object('id',${result}::text,
        'current_result_attempt_id',NULL,'aoa_deg',${source.point.aoa_deg}::float8,'status','stale','source','queued',
        'regime','rans','fidelity','rans','unsteady',false,'cl',${projection.cl}::float8,'cd',${projection.cd}::float8,'cm',${projection.cm}::float8,'converged',true,
        'reynolds',${Math.round(projection.reynolds)}::bigint,'speed',${projection.speed}::float8,'chord',${projection.chord}::float8,'mach',${projection.mach}::float8,
        'sim_job_id',${id}::text,'engine_job_id',${id}::text,'engine_case_slug',${source.point.case_slug}::text))).*
      FROM results r WHERE r.id=(SELECT result_id FROM result_attempts WHERE id=${fixture.attemptId}::uuid)`);
    await db.execute(sql`INSERT INTO result_attempts
      SELECT (jsonb_populate_record(NULL::result_attempts,to_jsonb(a)||jsonb_build_object('id',${attempt}::text,'result_id',${result}::text,
        'sim_job_id',${id}::text,'engine_job_id',${id}::text,'engine_case_slug',${source.point.case_slug}::text,
        'aoa_deg',${source.point.aoa_deg}::float8,'status','done','source','solved','valid_for_polar',true,'converged',true,'unsteady',false,
        'cl',${projection.cl}::float8,'cd',${projection.cd}::float8,'cm',${projection.cm}::float8,'error',NULL,
        'evidence_payload',${JSON.stringify(projection.evidencePayload)}::jsonb))).*
      FROM result_attempts a WHERE a.id=${fixture.attemptId}::uuid`);
    await db.execute(
      sql`UPDATE results SET current_result_attempt_id=${attempt}::uuid WHERE id=${result}::uuid`,
    );
    await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
      SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg,'active' FROM results WHERE id=${result}::uuid`);
    for (const entry of reports)
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
      VALUES(${id}::uuid,${entry.report.sequence},${attempt}::uuid,${source.contentSignature})`);
    const canonical = {
      resultId: randomUUID(),
      resultAttemptId: randomUUID(),
      artifactId: randomUUID(),
      archiveId: randomUUID(),
    };
    const receipt = {
      kind: "retained-progressive-attempt",
      version: 1,
      executionId: id,
      sequence: 1,
      pointContentSignature: source.contentSignature,
      resultId: canonical.resultId,
      resultAttemptId: canonical.resultAttemptId,
      remoteResultId: result,
      remoteResultAttemptId: attempt,
      storageOnly: false,
      receivedAt: new Date().toISOString(),
    };
    await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
      VALUES(${id}::uuid,1,${attempt}::uuid,${source.contentSignature},${JSON.stringify(receipt)}::jsonb)`);
    const custody: ProgressiveEvidenceCustodyReceipt = {
      schemaVersion: 1,
      kind: "hub-progressive-evidence-custody",
      source: {
        solverId: envelope.solverId,
        promiseId,
        engineJobId: id,
        aoaDeg: source.point.aoa_deg,
        engineCaseSlug: source.point.case_slug!,
        remoteResultId: result,
        remoteResultAttemptId: attempt,
        progressiveEvidence: {
          sequence: 1,
          reportContentSignature: reports[0]!.contentSignature,
          pointContentSignature: source.contentSignature,
        },
      },
      brokeredUploadId: randomUUID(),
      canonical,
      boundAt: new Date().toISOString(),
      remote: {
        bucket: "fixture-bucket",
        objectKey: `${id}/${i}`,
        generation: "123456",
        crc32c: "AAAAAA==",
        storedSha256: points[i]!.evidence_artifacts[1]!.sha256,
        storedByteSize: 456,
        tarSha256: "e".repeat(64),
        tarByteSize: 1024,
        manifestSha256: points[i]!.evidence_artifacts[0]!.sha256,
        manifestByteSize: 123,
        zstdLevel: 3,
        bundledFileCount: 2,
      },
    };
    await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
      VALUES(${id}::uuid,${source.contentSignature},${custody.brokeredUploadId}::uuid,${JSON.stringify(signProgressiveEvidenceCustodyReceipt(custody, token))}::jsonb)`);
    await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
      VALUES(${id}::uuid,${source.contentSignature},clock_timestamp(),0)`);
    for (const artifact of points[i]!.evidence_artifacts)
      await db.execute(sql`INSERT INTO solver_evidence_artifacts
      (result_id,result_attempt_id,airfoil_id,sim_job_id,engine_job_id,engine_case_slug,aoa_deg,kind,storage_key,mime_type,sha256,byte_size)
      SELECT ${result}::uuid,${attempt}::uuid,airfoil_id,${id}::uuid,${id},engine_case_slug,aoa_deg,${artifact.kind},
        ${`jobs/${id}/cases/${source.point.case_slug}/${artifact.path}`},${artifact.mime_type},${artifact.sha256},${artifact.byte_size}
      FROM results WHERE id=${result}::uuid`);
  }
  const rollback = new Error("independent completed-result fixture");
  async function fork(op: (c: DB) => Promise<void>, parent = db) {
    try {
      await parent.transaction(async (t) => {
        await op(t as unknown as DB);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
  }
  let hub!: NonNullable<
    Awaited<ReturnType<typeof readProgressiveRemoteAssignment>>
  >;
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`,
    );
    await c.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
      VALUES(${id}::uuid,${promiseId}::uuid,${envelope.solverId}::uuid,1,${envelope.contentSignature},${JSON.stringify(envelope)}::jsonb)`);
    for (const entry of reports)
      await c.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
      VALUES(${id}::uuid,${entry.report.sequence},${entry.contentSignature},${JSON.stringify(entry.report)}::jsonb)`);
    await c.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${id}::uuid,${id},${envelope.scope.epochId}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},${proof.observed_at}::timestamptz)`);
    hub = (await readProgressiveRemoteAssignment(c, {
      solverId: envelope.solverId,
      executionId: id,
    }))!;
  });
  const run = (c: DB, preview = false, beforeReply?: () => Promise<void>, response: unknown = { assignment: hub }) =>
    reconcileTerminalProgressiveMirror(c, {
      promiseId,
      preview,
      fetcher: async (input, init) => {
        expect(String(input)).toBe(`${base}/progressive-executions/${id}`);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(
          token,
        );
        await beforeReply?.();
        return Response.json(response);
      },
    });
  const promise = async (c: DB) =>
    (
      await c.execute(
        sql`SELECT to_jsonb(p) AS value FROM sync_sweep_promises p WHERE p.id=${promiseId}::uuid`,
      )
    )[0];
  const prior = await promise(db);
  const first = ids[0]!;
  const reject = async (query: SQL) =>
    fork(async (c) => {
      await c.execute(query);
      expect((await run(c)).outcome).toBe("unsettled");
      expect(await promise(c)).toEqual(prior);
    });
  for (const status of ["pending", "queued", "running"])
    await reject(
      sql`UPDATE results SET status=${status} WHERE id=${first.result}::uuid`,
    );
  for (const query of [
    sql`UPDATE results SET current_result_attempt_id=NULL WHERE id=${first.result}::uuid`,
    sql`UPDATE results SET cl=cl+0.01 WHERE id=${first.result}::uuid`,
    sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${first.attempt}::uuid`,
    sql`UPDATE result_attempts SET status='failed' WHERE id=${first.attempt}::uuid`,
    sql`UPDATE result_attempts SET evidence_payload=evidence_payload||'{"error":"changed"}'::jsonb WHERE id=${first.attempt}::uuid`,
    sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid AND point_content_signature=${first.point}`,
    sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${id}::uuid AND point_content_signature=${first.point}`,
    sql`DELETE FROM progressive_worker_archive_reclaims WHERE sim_job_id=${id}::uuid AND point_content_signature=${first.point}`,
    sql`DELETE FROM solver_evidence_artifacts WHERE result_attempt_id=${first.attempt}::uuid AND kind='manifest'`,
    sql`INSERT INTO result_classifications(result_id,result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
      SELECT id,current_result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,'fixture-rejection','rejected',ARRAY['fixture rejection'] FROM results WHERE id=${first.result}::uuid`,
    sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
      VALUES(${id}::uuid,1,${first.attempt}::uuid,${first.point},gen_random_uuid(),clock_timestamp()+interval '1 hour')`,
    sql`INSERT INTO sim_jobs(id,parent_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,status,request_payload)
      SELECT gen_random_uuid(),id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'pending','{}'::jsonb
      FROM sim_jobs WHERE id=${id}::uuid`,
  ])
    await reject(query);
  const dialect = new PgDialect();
  for (const fault of ["signature", "source"] as const) {
    const bad = new Proxy(db, {
      get(target, key) {
        if (key === "execute")
          return async (query: SQL) => {
            const rows = await target.execute(query);
            if (!dialect.sqlToQuery(query).sql.includes(" AS custody"))
              return rows;
            return rows.map((row) =>
              fault === "signature"
                ? {
                    ...row,
                    custody: {
                      ...(row.custody as object),
                      receiptHmac: "0".repeat(64),
                    },
                  }
                : { ...row, evidence_payload: { changed: true } },
            );
          };
        const value = Reflect.get(target, key);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    expect((await run(bad)).outcome).toBe("unsettled");
    expect(await promise(db)).toEqual(prior);
  }
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1));
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE results SET status='done',source='solved' WHERE sim_job_id=${id}::uuid`,
    );
    await releaseUnacceptedPromiseResults(c, settings!);
    expect(
      await c.execute(
        sql`SELECT status,source FROM results WHERE sim_job_id=${id}::uuid`,
      ),
    ).toEqual(
      Array.from({ length: count }, () => ({
        status: "done",
        source: "solved",
      })),
    );
  });
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE results SET status='done',source='solved' WHERE id=${first.result}::uuid`,
    );
    await c.execute(
      sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid AND point_content_signature=${first.point}`,
    );
    await releaseUnacceptedPromiseResults(c, settings!);
    expect(
      (
        await c.execute(
          sql`SELECT status,source FROM results WHERE id=${first.result}::uuid`,
        )
      )[0],
    ).toEqual({ status: "stale", source: "queued" });
  });
  await fork(async (c) => {
    await c.execute(
      sql`UPDATE results SET status='done',source='solved' WHERE sim_job_id=${id}::uuid`,
    );
    await c.execute(sql`UPDATE sync_sweep_promises SET request_payload=jsonb_set(request_payload,'{progressiveExecutionId}',to_jsonb(${randomUUID()}::text))
      WHERE id=${promiseId}::uuid`);
    await releaseUnacceptedPromiseResults(c, settings!);
    expect(
      await c.execute(
        sql`SELECT status,source FROM results WHERE sim_job_id=${id}::uuid`,
      ),
    ).toEqual(
      Array.from({ length: count }, () => ({
        status: "stale",
        source: "queued",
      })),
    );
  });
  await fork(async (c) => {
    expect(
      (
        await run(c, false, async () => {
          await c.execute(
            sql`UPDATE results SET status='running' WHERE id=${first.result}::uuid`,
          );
        })
      ).outcome,
    ).toBe("changed");
    expect(await promise(c)).toEqual(prior);
  });
  const snapshot = (c: DB = db) =>
    c.execute(sql`SELECT
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=${id}::uuid) AS attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=${id}::uuid) AS results,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${id}::uuid) AS receipts,
    (SELECT jsonb_agg(to_jsonb(ar) ORDER BY ar.point_content_signature) FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=${id}::uuid) AS custody,
    (SELECT jsonb_agg(to_jsonb(artifact) ORDER BY artifact.id) FROM solver_evidence_artifacts artifact WHERE artifact.sim_job_id=${id}::uuid) AS artifacts,
    (SELECT encode(sha256(convert_to(string_agg(to_jsonb(report)::text,chr(10) ORDER BY report.sequence),'UTF8')),'hex')
      FROM progressive_worker_reports report WHERE report.sim_job_id=${id}::uuid) AS reports,
    (SELECT jsonb_agg(to_jsonb(classification) ORDER BY classification.id) FROM result_classifications classification
      WHERE classification.result_id IN (SELECT id FROM results WHERE sim_job_id=${id}::uuid)
        OR classification.result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=${id}::uuid)) AS classifications,
    (SELECT to_jsonb(job) FROM sim_jobs job WHERE job.id=${id}::uuid) AS job,
    (SELECT jsonb_agg(to_jsonb(intent) ORDER BY intent.sim_job_id) FROM progressive_worker_submission_intents intent
      WHERE intent.sim_job_id=${id}::uuid) AS intents`);
  // End-to-end handoff: the authenticated hub retired the scheduling promise
  // while the completed worker result and scientific receipts stay unchanged.
  await fork(async (c) => {
    await c.execute(sql`UPDATE results SET status='done',source='solved' WHERE sim_job_id=${id}::uuid`);
    await c.execute(sql`INSERT INTO result_classifications(result_id,result_attempt_id,airfoil_id,simulation_preset_revision_id,
      aoa_deg,regime,classifier_version,state)
      SELECT id,current_result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,'terminal-completion-fixture','accepted'
      FROM results WHERE sim_job_id=${id}::uuid`);
    const { job: beforeJob, ...beforeScience } = (await snapshot(c))[0]!;
    expect(await run(c)).toMatchObject({ outcome: "reconciled", sequence: finalSequence });
    const closed = await promise(c);
    expect(closed!.value).toMatchObject({ status: "cancelled", response_payload: {
      registeredTerminalMirror: { executionId: id, completedReportBinding: expect.stringMatching(/^[a-f0-9]{64}$/) },
    } });
    const state = (tx: DB) => tx.execute(sql`SELECT status,engine_state,error,"ingestedAt" IS NOT NULL AS ingested,
      total_cases,completed_cases FROM sim_jobs WHERE id=${id}::uuid`);
    if (count === 1) {
      for (const field of ["completedReportBinding", "assignmentSignature", "reportSignature", "stopProofSignature",
        "executionId", "engineJobId", "solverId", "sequence"]) {
        await fork(async tx => {
          await tx.execute(sql`UPDATE sync_sweep_promises SET response_payload=response_payload
            #- ARRAY['registeredTerminalMirror',${field}::text] WHERE id=${promiseId}::uuid`);
          expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(true);
          expect((await state(tx))[0], field).toMatchObject({ status: "cancelled", error: null });
        }, c);
      }
      for (const change of [
        sql`UPDATE sync_sweep_promises SET response_payload=response_payload||'{"authoritativeLeaseLoss":true}'::jsonb WHERE id=${promiseId}::uuid`,
        sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${envelope.solverId}::uuid`,
        sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${id}::uuid`,
        sql`UPDATE sim_jobs SET status='failed',engine_state='failed' WHERE id=${id}::uuid`,
        sql`UPDATE sim_jobs SET completed_cases=0 WHERE id=${id}::uuid`,
        sql`INSERT INTO progressive_worker_staging_failures(sim_job_id,sequence,attempt_count,retry_after,last_error)
          VALUES(${id}::uuid,1,1,clock_timestamp(),'fixture refusal')`,
        sql`INSERT INTO progressive_worker_evidence_delivery_claims(sim_job_id,sequence,result_attempt_id,point_content_signature,claim_token,claim_expires_at)
          VALUES(${id}::uuid,1,${first.attempt}::uuid,${first.point},gen_random_uuid(),clock_timestamp()+interval '1 minute')`,
        sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${id}::uuid`,
      ]) await fork(async tx => {
        await tx.execute(change);
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(true);
        expect((await state(tx))[0]).toMatchObject({ status: "cancelled", error: null });
      }, c);
      await fork(async tx => {
        await tx.execute(sql`INSERT INTO progressive_worker_report_conflicts(sim_job_id,sequence,content_signature,report,reason)
          VALUES(${id}::uuid,1,${reports[0]!.contentSignature},${JSON.stringify(reports[0]!.report)}::jsonb,'report conflict')`);
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(true);
        expect((await state(tx))[0]).toMatchObject({
          status: "cancelled", error: "Remote scope closed with recorded evidence conflicts",
        });
      }, c);
      await fork(async tx => {
        await tx.execute(sql`DELETE FROM progressive_worker_hub_receipts WHERE sim_job_id=${id}::uuid`);
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(false);
        expect((await state(tx))[0]).toMatchObject({ ingested: false });
      }, c);
      await fork(async tx => {
        const later = validateProgressiveRemoteReport({ ...reports[0]!.report, sequence: 2 }, envelope);
        await tx.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
          VALUES(${id}::uuid,2,${later.contentSignature},${JSON.stringify(later.report)}::jsonb)`);
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(false);
        await acknowledgeProgressiveWorkerReport(tx, { executionId: id, solverId: envelope.solverId,
          sequence: 2, contentSignature: later.contentSignature });
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(true);
        expect((await state(tx))[0]).toMatchObject({ status: "cancelled", error: null });
      }, c);
    } else {
      await fork(async tx => {
        // Earlier deliveries still exist. A missing final link must not pass.
        await tx.execute(sql`DELETE FROM progressive_worker_evidence_attempts WHERE sim_job_id=${id}::uuid
          AND sequence=${finalSequence} AND result_attempt_id=${first.attempt}::uuid`);
        expect(await settleProgressiveWorkerExpiredFinalReport(tx, id)).toBe(true);
        expect((await state(tx))[0]).toMatchObject({ status: "cancelled", error: null });
      }, c);
    }
    expect(await settleProgressiveWorkerExpiredFinalReport(c, id)).toBe(true);
    expect(await state(c)).toEqual([{ status: "done", engine_state: "completed", ingested: true,
      error: null, total_cases: count, completed_cases: count }]);
    expect(await settleProgressiveWorkerExpiredFinalReport(c, id)).toBe(false);
    const { job: afterJob, ...afterScience } = (await snapshot(c))[0]!;
    expect(afterScience).toEqual(beforeScience);
    expect(afterJob).toEqual({ ...(beforeJob as object), ingestedAt: expect.any(String),
      finishedAt: expect.any(String), updatedAt: expect.any(String) });
    expect(await promise(c)).toEqual(closed);

    // Archive a private copy and exercise the real drain selector with the
    // predecessor from settlement. A cancelled predecessor must still veto it.
    await c.execute(sql`CREATE TEMP TABLE progressive_worker_reports ON COMMIT DROP AS
      SELECT * FROM public.progressive_worker_reports WHERE sim_job_id=${id}::uuid`);
    await archiveReportFixture(c, "worker", id, finalSequence);
    await c.execute(sql`UPDATE sim_jobs SET ingest_lease_previous_status=status,status='ingesting',
      ingest_lease_claimed_at=clock_timestamp(),ingest_lease_expires_at=clock_timestamp()+interval '1 minute',
      ingest_lease_token=gen_random_uuid()::text WHERE id=${id}::uuid`);
    const active = () => c.execute(sql`SELECT ${solverInFlightSql()} AS busy FROM sim_jobs WHERE id=${id}::uuid`);
    expect(await active()).toEqual([{ busy: false }]);
    await c.execute(sql`UPDATE sim_jobs SET ingest_lease_previous_status='cancelled' WHERE id=${id}::uuid`);
    expect(await active()).toEqual([{ busy: true }]);
  });
  for (const layout of ["result-owned", "attempt-only", "paired"] as const) await fork(async (c) => {
    const resultOwner = layout === "result-owned";
    await c.execute(sql`INSERT INTO result_classifications(result_id,result_attempt_id,airfoil_id,simulation_preset_revision_id,
      aoa_deg,regime,classifier_version,state,reasons)
      SELECT ${resultOwner ? sql`r.id` : sql`NULL`},r.current_result_attempt_id,r.airfoil_id,r.simulation_preset_revision_id,
        r.aoa_deg,r.regime,'terminal-provisional-fixture','needs_urans',ARRAY['retained provisional steady fixture']
      FROM results r WHERE r.sim_job_id=${id}::uuid`);
    if (layout === "paired") await c.execute(sql`INSERT INTO result_classifications(result_id,airfoil_id,simulation_preset_revision_id,
      aoa_deg,regime,classifier_version,state,reasons)
      SELECT r.id,classification.airfoil_id,classification.simulation_preset_revision_id,classification.aoa_deg,
        classification.regime,classification.classifier_version,classification.state,classification.reasons
      FROM results r JOIN result_classifications classification ON classification.result_attempt_id=r.current_result_attempt_id
      WHERE r.sim_job_id=${id}::uuid`);
    const provisionalBefore = await snapshot(c);
    expect(provisionalBefore[0]!.classifications).toHaveLength(count * (layout === "paired" ? 2 : 1));
    expect(await run(c, true)).toMatchObject({ outcome: "eligible", completedResultReceipts: count });
    expect(await promise(c)).toEqual(prior);
    const isolated = async (op: (tx: DB) => Promise<void>) => {
      try {
        await c.transaction(async (tx) => {
          await op(tx as unknown as DB);
          throw rollback;
        });
      } catch (error) {
        if (error !== rollback) throw error;
      }
    };
    const classification = sql`result_attempt_id=${first.attempt}::uuid`;
    for (const query of [
      sql`UPDATE result_classifications SET state='rejected' WHERE ${classification}`,
      sql`UPDATE result_classifications SET state='superseded_by_urans' WHERE ${classification}`,
      sql`UPDATE result_classifications SET aoa_deg=aoa_deg+1 WHERE ${classification}`,
      sql`UPDATE result_classifications SET regime='urans' WHERE ${classification}`,
      sql`UPDATE result_classifications SET regime=NULL WHERE ${classification}`,
      sql`UPDATE result_classifications SET superseded_by_result_id=${first.result}::uuid WHERE ${classification}`,
      sql`UPDATE result_attempts SET valid_for_polar=false WHERE id=${first.attempt}::uuid`,
      sql`WITH classified AS (UPDATE result_classifications SET state='accepted' WHERE ${classification} RETURNING id)
        UPDATE result_attempts SET status='failed' WHERE id=${first.attempt}::uuid`,
      sql`UPDATE result_attempts SET evidence_payload=evidence_payload||'{"error":"changed"}'::jsonb WHERE id=${first.attempt}::uuid`,
      sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${id}::uuid AND point_content_signature=${first.point}`,
      sql`DELETE FROM solver_evidence_artifacts WHERE result_attempt_id=${first.attempt}::uuid AND kind='manifest'`,
      sql`INSERT INTO sim_jobs(id,parent_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,status,request_payload)
        SELECT gen_random_uuid(),id,airfoil_id,bc_ids,simulation_preset_revision_id,reference_chord_m,'pending','{}'::jsonb
        FROM sim_jobs WHERE id=${id}::uuid`,
    ]) await isolated(async (tx) => {
      await tx.execute(query);
      const changed = await snapshot(tx);
      expect((await run(tx)).outcome).toBe("unsettled");
      expect(await snapshot(tx)).toEqual(changed);
      expect(await promise(tx)).toEqual(prior);
    });
    if (layout === "attempt-only") await isolated(async (tx) => {
      // An accepted result-level row for a different observation cannot excuse
      // the provisional current attempt's exact classification requirement.
      await tx.execute(sql`INSERT INTO result_classifications(result_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state)
        SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,'conflicting-result-classification','accepted'
        FROM results WHERE id=${first.result}::uuid`);
      expect((await run(tx)).outcome).toBe("unsettled");
      expect(await promise(tx)).toEqual(prior);
    });
    if (layout === "paired") {
      const projection = sql`result_id=${first.result}::uuid AND result_attempt_id IS NULL`;
      for (const query of [
        sql`UPDATE result_classifications SET state='accepted' WHERE ${projection}`,
        sql`UPDATE result_classifications SET state='rejected' WHERE ${projection}`,
        sql`UPDATE result_classifications SET state='superseded_by_urans' WHERE ${projection}`,
        sql`UPDATE result_classifications SET reasons=array_append(reasons,'changed projection reason') WHERE ${projection}`,
        sql`UPDATE result_classifications SET classifier_version=classifier_version||'-changed' WHERE ${projection}`,
        sql`UPDATE result_classifications SET aoa_deg=aoa_deg+1 WHERE ${projection}`,
        sql`UPDATE result_classifications SET regime=NULL WHERE ${projection}`,
        sql`UPDATE result_classifications SET superseded_by_result_id=${first.result}::uuid WHERE ${projection}`,
      ]) await isolated(async (tx) => {
        await tx.execute(query);
        const changed = await snapshot(tx);
        expect((await run(tx)).outcome).toBe("unsettled");
        expect(await snapshot(tx)).toEqual(changed);
        expect(await promise(tx)).toEqual(prior);
      });
      for (const query of [
        sql`UPDATE result_classifications SET state='accepted' WHERE ${projection}`,
        sql`UPDATE result_classifications SET reasons=array_append(reasons,'changed during verification') WHERE ${projection}`,
        sql`UPDATE result_classifications SET reasons=reasons WHERE ${projection}`,
      ]) await isolated(async (tx) => {
        expect((await run(tx, false, async () => { await tx.execute(query); })).outcome).toBe("changed");
        expect(await promise(tx)).toEqual(prior);
      });
    }
    await isolated(async (tx) => {
      await tx.execute(sql`UPDATE results SET status='done',source='solved' WHERE sim_job_id=${id}::uuid`);
      await releaseUnacceptedPromiseResults(tx, settings!);
      expect(await tx.execute(sql`SELECT status,source,current_result_attempt_id FROM results WHERE sim_job_id=${id}::uuid ORDER BY id`))
        .toEqual([...ids].sort((a, b) => a.result.localeCompare(b.result)).map(row => ({
          status: "stale", source: "queued", current_result_attempt_id: row.attempt,
        })));
      expect((await snapshot(tx))[0]!.attempts).toEqual(provisionalBefore[0]!.attempts);
      expect((await snapshot(tx))[0]!.classifications).toEqual(provisionalBefore[0]!.classifications);
    });
    await isolated(async (tx) => {
      expect((await run(tx, false, undefined, { assignment: { ...hub, executionStopped: false } })).outcome)
        .toBe("no-terminal-proof");
      expect(await promise(tx)).toEqual(prior);
      expect(await snapshot(tx)).toEqual(provisionalBefore);
    });
    await isolated(async (tx) => {
      expect((await run(tx, false, async () => {
        await tx.execute(sql`UPDATE result_classifications SET state='accepted' WHERE ${classification}`);
      })).outcome).toBe("changed");
      expect(await promise(tx)).toEqual(prior);
    });
    expect(await run(c)).toMatchObject({ outcome: "reconciled", completedResultReceipts: count });
    expect(await snapshot(c)).toEqual(provisionalBefore);
    expect((await promise(c))!.value).toMatchObject({ status: "cancelled" });
    expect(await c.execute(sql`SELECT status FROM sync_sweep_promise_points WHERE promise_id=${promiseId}::uuid`))
      .toEqual(Array.from({ length: count }, () => ({ status: "cancelled" })));
  });
  const before = await snapshot();
  expect(await run(db, true)).toMatchObject({
    outcome: "eligible",
    completedResultReceipts: count,
    completedResultReceiptSetSignature: expect.stringMatching(/^[a-f0-9]{64}$/),
  });
  expect(await promise(db)).toEqual(prior);
  expect(await run(db)).toMatchObject({
    outcome: "reconciled",
    completedResultReceipts: count,
    completedResultReceiptSetSignature: expect.stringMatching(/^[a-f0-9]{64}$/),
  });
  expect(await snapshot()).toEqual(before);
  expect(before[0]!.classifications).toBeNull();
}
