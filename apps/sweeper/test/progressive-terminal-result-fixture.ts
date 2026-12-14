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
  signProgressiveEvidenceCustodyReceipt,
  syncApiSettings,
  validateProgressiveRemoteReport,
  type DB,
  type ProgressiveEvidenceCustodyReceipt,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { type ArchiveFixture } from "./progressive-report-archive-fixture";
import { reconcileTerminalProgressiveMirror } from "../src/progressive-terminal-mirror";
import { releaseUnacceptedPromiseResults } from "../src/remote-solver";

// A separate worker execution and independent hub snapshot exercise the real
// receipt, archive-custody, stale-result and mirror writers in migrated tables.
export async function verifyCompletedResultMirror(
  fixture: ArchiveFixture,
  template: ProgressiveRemoteExecutionEnvelope,
  base: string,
  token: string,
  count: 2 | 3,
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
  const reports = [1, 2].map((sequence) =>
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
          state: sequence === 1 ? "running" : "completed",
          total_cases: count,
          completed_cases: count,
        },
        result: {
          ...original.result!,
          job_id: id,
          state: sequence === 1 ? "running" : "completed",
          polars: [{ ...original.result!.polars[0]!, points, attempts: [] }],
        },
        stopProof: sequence === 2 ? proof : null,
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
        'regime','rans','fidelity','rans','cl',${projection.cl}::float8,'cd',${projection.cd}::float8,'cm',${projection.cm}::float8,'converged',true,
        'reynolds',${Math.round(projection.reynolds)}::bigint,'speed',${projection.speed}::float8,'chord',${projection.chord}::float8,'mach',${projection.mach}::float8,
        'sim_job_id',${id}::text,'engine_job_id',${id}::text,'engine_case_slug',${source.point.case_slug}::text))).*
      FROM results r WHERE r.id=(SELECT result_id FROM result_attempts WHERE id=${fixture.attemptId}::uuid)`);
    await db.execute(sql`INSERT INTO result_attempts
      SELECT (jsonb_populate_record(NULL::result_attempts,to_jsonb(a)||jsonb_build_object('id',${attempt}::text,'result_id',${result}::text,
        'sim_job_id',${id}::text,'engine_job_id',${id}::text,'engine_case_slug',${source.point.case_slug}::text,
        'aoa_deg',${source.point.aoa_deg}::float8,'status','done','source','solved','valid_for_polar',true,'converged',true,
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
  async function fork(op: (c: DB) => Promise<void>) {
    try {
      await db.transaction(async (t) => {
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
  const run = (c: DB, preview = false, beforeReply?: () => Promise<void>) =>
    reconcileTerminalProgressiveMirror(c, {
      promiseId,
      preview,
      fetcher: async (input, init) => {
        expect(String(input)).toBe(`${base}/progressive-executions/${id}`);
        expect(new Headers(init?.headers).get("x-xfoilfoam-solver-token")).toBe(
          token,
        );
        await beforeReply?.();
        return Response.json({ assignment: hub });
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
  const snapshot = () =>
    db.execute(sql`SELECT
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM result_attempts a WHERE a.sim_job_id=${id}::uuid) AS attempts,
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM results r WHERE r.sim_job_id=${id}::uuid) AS results,
    (SELECT jsonb_agg(to_jsonb(h) ORDER BY h.point_content_signature) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${id}::uuid) AS receipts,
    (SELECT jsonb_agg(to_jsonb(ar) ORDER BY ar.point_content_signature) FROM progressive_worker_archive_receipts ar WHERE ar.sim_job_id=${id}::uuid) AS custody,
    (SELECT jsonb_agg(to_jsonb(artifact) ORDER BY artifact.id) FROM solver_evidence_artifacts artifact WHERE artifact.sim_job_id=${id}::uuid) AS artifacts,
    (SELECT encode(sha256(convert_to(string_agg(to_jsonb(report)::text,chr(10) ORDER BY report.sequence),'UTF8')),'hex')
      FROM progressive_worker_reports report WHERE report.sim_job_id=${id}::uuid) AS reports,
    (SELECT count(*)::int FROM result_classifications classification JOIN results r ON r.id=classification.result_id WHERE r.sim_job_id=${id}::uuid) AS classifications`);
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
  expect(before[0]!.classifications).toBe(0);
}
