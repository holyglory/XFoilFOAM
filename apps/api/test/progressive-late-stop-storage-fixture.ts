import { createHash, randomUUID } from "node:crypto";
import type { FastifyInstance } from "fastify";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import {
  analysisContentHash,
  progressiveRemotePointProjection,
  registeredRemoteSolvers,
  resolveProgressiveRemoteEvidence,
  resultAttempts,
  syncImportConflicts,
  type DB,
  type ProgressiveRemoteEvidenceDelivery,
  type ProgressiveRemoteReport,
} from "@aerodb/db";
import { releaseResultClaimsForJob } from "@aerodb/db/result-claim-lifecycle";
import { acknowledgeLatestProgressiveRemoteStop } from "../../sweeper/src/progressive-remote-stop-receipt";
import type { importPolarPush } from "../src/sync-routes";

/** Use the existing converged URANS source without consuming its normal import. */
export async function verifyConvergedUransLateStopStorage(input: {
  db: DB;
  app: FastifyInstance;
  token: string;
  payload: Parameters<typeof importPolarPush>[0];
  delivery: ProgressiveRemoteEvidenceDelivery;
  canonicalResultId: string;
  setConnection: (connection: DB) => void;
}) {
  const { db, app, token, delivery } = input;
  const rollback = new Error("Rollback converged URANS late-stop storage");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      input.setConnection(connection);
      const source = await resolveProgressiveRemoteEvidence(connection, delivery);
      if (!source) throw new Error("Missing converged URANS late-stop source");
      expect(source.envelope.request.solver).toMatchObject({ force_transient: true });
      expect(source.point.fidelity).toBe(`urans_${source.envelope.request.solver!.urans_fidelity}`);
      expect(progressiveRemotePointProjection(source)).toMatchObject({ regime: "urans", converged: true });
      expect(source.report.stopProof).toBeNull();
      const terminal: ProgressiveRemoteReport = {
        ...structuredClone(source.report),
        sequence: source.report.sequence + 1,
        status: { ...source.report.status, state: "cancelled" },
        result: { ...source.report.result!, state: "cancelled" },
        stopProof: {
          version: 1, job_id: delivery.engineJobId, execution_stopped: true,
          producer_stopped: true, namespace_verified: true, remaining: [],
          observed_at: "2026-11-23T02:14:16.229101Z", error: null, fence: "cancel_marker",
          ownership_basis: "recorded_execution_namespace",
        },
      };
      const published = await app.inject({
        method: "POST",
        url: `/api/sync/v1/progressive-executions/${delivery.engineJobId}/reports`,
        headers: { "x-xfoilfoam-solver-token": token },
        payload: { promiseId: delivery.promiseId, report: terminal },
      });
      expect(published.statusCode, published.body).toBe(200);
      expect(published.json()).toMatchObject({
        received: true,
        receipt: { executionId: delivery.engineJobId, sequence: terminal.sequence },
      });
      await connection.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${delivery.promiseId}::uuid`);
      await connection.execute(sql`UPDATE sync_sweep_promise_points SET status='cancelled' WHERE promise_id=${delivery.promiseId}::uuid`);
      await connection.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${delivery.engineJobId}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='cancelled' WHERE sim_job_id=${delivery.engineJobId}::uuid`);
      const assertScopeUnchanged = await verifyProgressiveLateStopStorage({
        ...input, db: connection, terminal,
      });
      await assertScopeUnchanged();
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  } finally {
    input.setConnection(db);
  }
}

/** Extend the real registered-worker import journey inside its rollback scope. */
export async function verifyProgressiveLateStopStorage(input: {
  db: DB;
  app: FastifyInstance;
  token: string;
  payload: Parameters<typeof importPolarPush>[0];
  delivery: ProgressiveRemoteEvidenceDelivery;
  canonicalResultId: string;
  terminal: ProgressiveRemoteReport;
  setConnection: (connection: DB) => void;
}) {
  const { db, app, token, delivery, terminal } = input;
  const executionId = delivery.engineJobId;
  const failedSequence = delivery.progressiveEvidence.sequence;
  const inspect = (sequences = String(failedSequence), credential: string | null = token) =>
    app.inject({
      method: "GET",
      url: `/api/sync/v1/progressive-executions/${executionId}?lateStopStorageSequences=${sequences}`,
      headers: credential === null ? {} : { "x-xfoilfoam-solver-token": credential },
    });
  const storage = (payload = input.payload) => app.inject({
    method: "POST",
    url: "/api/sync/v1/retained-progressive-evidence",
    headers: { "x-xfoilfoam-solver-token": token },
    payload,
  });
  const rollbackCase = async (label: string, run: (connection: DB) => Promise<void>) => {
    const rollback = new Error(`Rollback late-stop ${label}`);
    try {
      await db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        input.setConnection(connection);
        await run(connection);
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    } finally {
      input.setConnection(db);
    }
  };
  await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=true WHERE data_type='sweeps'`);
  // Model completed cancellation through the existing claim-release helper;
  // the cancelled source cannot still own a queued/running canonical cell.
  await releaseResultClaimsForJob(db, executionId, ["pending", "queued", "running", "stale", "failed"]);
  await db.execute(sql`UPDATE progressive_cfd_units SET state='blocked',
    lease_token=NULL,lease_owner=NULL,lease_until=NULL
    WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`);

  const readScope = async () => {
    const [snapshot] = await db.execute(sql`
      WITH owner AS (SELECT campaign_id,airfoil_id FROM sim_jobs WHERE id=${executionId}::uuid),
      generations AS (SELECT generation.* FROM progressive_generations generation,owner
        WHERE generation.campaign_id=owner.campaign_id),
      work AS (SELECT work.* FROM progressive_work work JOIN generations ON generations.id=work.generation_id),
      units AS (SELECT unit.* FROM progressive_cfd_units unit JOIN work ON work.id=unit.work_id),
      attempts AS (SELECT attempt.* FROM progressive_cfd_attempts attempt JOIN units ON units.id=attempt.unit_id)
      SELECT jsonb_build_object(
        'campaign',(SELECT to_jsonb(campaign) FROM sim_campaigns campaign,owner WHERE campaign.id=owner.campaign_id),
        'jobs',(SELECT jsonb_agg(to_jsonb(job) ORDER BY job.id) FROM sim_jobs job,owner WHERE job.campaign_id=owner.campaign_id),
        'dispatches',(SELECT jsonb_agg(to_jsonb(dispatch) ORDER BY dispatch.sim_job_id)
          FROM progressive_remote_dispatches dispatch JOIN sim_jobs job ON job.id=dispatch.sim_job_id,owner
          WHERE job.campaign_id=owner.campaign_id),
        'reports',(SELECT jsonb_agg(to_jsonb(report) ORDER BY sequence) FROM progressive_remote_reports report WHERE sim_job_id=${executionId}::uuid),
        'generations',(SELECT jsonb_agg(to_jsonb(generations) ORDER BY id) FROM generations),
        'work',(SELECT jsonb_agg(to_jsonb(work) ORDER BY id) FROM work),
        'units',(SELECT jsonb_agg(to_jsonb(units) ORDER BY id) FROM units),
        'attempts',(SELECT jsonb_agg(to_jsonb(attempts) ORDER BY token) FROM attempts),
        'contributions',(SELECT jsonb_agg(to_jsonb(evidence) ORDER BY evidence.attempt_token,evidence.result_attempt_id)
          FROM progressive_cfd_evidence evidence JOIN attempts ON attempts.token=evidence.attempt_token),
        'canonical',(SELECT jsonb_agg(to_jsonb(result) ORDER BY result.id) FROM results result,owner WHERE result.airfoil_id=owner.airfoil_id),
        'fits',(SELECT jsonb_agg(to_jsonb(fit) ORDER BY fit.id) FROM polar_fit_sets fit,owner WHERE fit.airfoil_id=owner.airfoil_id),
        'publicFits',(SELECT jsonb_agg(to_jsonb(fit) ORDER BY fit.id) FROM polar_compatibility_fit_sets fit,owner WHERE fit.airfoil_id=owner.airfoil_id),
        'promise',(SELECT to_jsonb(promise) FROM sync_sweep_promises promise WHERE id=${delivery.promiseId}::uuid),
        'promisePoints',(SELECT jsonb_agg(to_jsonb(point) ORDER BY point.id) FROM sync_sweep_promise_points point WHERE promise_id=${delivery.promiseId}::uuid)
      ) AS state
    `);
    return snapshot.state;
  };
  const before = await readScope();
  const [finalReport] = await db.execute(sql`SELECT content_signature FROM progressive_remote_reports
    WHERE sim_job_id=${executionId}::uuid AND sequence=${terminal.sequence}`);
  const finalPayload = {
    ...input.payload,
    results: [{ ...input.payload.results[0], progressiveEvidence: {
      ...delivery.progressiveEvidence,
      sequence: terminal.sequence,
      reportContentSignature: String(finalReport.content_signature),
    } }],
  };
  const assertScopeUnchanged = async () => expect(await readScope()).toEqual(before);
  const readImports = async () => Array.from(await db.execute(sql`
    SELECT to_jsonb(receipt) AS receipt FROM progressive_remote_evidence_receipts receipt
    WHERE sim_job_id=${executionId}::uuid ORDER BY point_content_signature
  `));
  const importsBefore = await readImports();
  expect(importsBefore).toHaveLength(0);
  const readAttempts = async () => Array.from(await db.execute(sql`SELECT to_jsonb(attempt) AS attempt
    FROM result_attempts attempt WHERE sim_job_id=${executionId}::uuid ORDER BY id`));
  const attemptsBefore = await readAttempts();
  const assertNoImport = async () => {
    expect(await readImports()).toEqual(importsBefore);
    expect(await readAttempts()).toEqual(attemptsBefore);
    await assertScopeUnchanged();
  };

  // Possessing a final report is insufficient: the real hub stop receipt has
  // not been written yet. Preserve this exact refusal for the worker recovery.
  expect(await db.execute(sql`SELECT sim_job_id FROM progressive_cfd_execution_stops
    WHERE sim_job_id=${executionId}::uuid`)).toHaveLength(0);
  for (const payload of [input.payload, finalPayload]) {
    const unacknowledged = await storage(payload);
    expect(unacknowledged.statusCode, unacknowledged.body).toBe(409);
    expect(unacknowledged.json()).toEqual({
      error: "Stopped storage requires closed ownership and its exact stop acknowledgement",
    });
  }
  const inspectionBefore = await inspect();
  expect(inspectionBefore.statusCode, inspectionBefore.body).toBe(409);
  expect(inspectionBefore.json()).toEqual({
    error: "Late-stop storage requires the original cancelled owner without active work, leases or import conflicts",
  });
  await assertNoImport();

  // Build each invalid receipt before its first insert. Stop acknowledgements
  // are immutable, so updating the real acknowledgement cannot probe the API.
  if (!terminal.stopProof) throw new Error("Missing terminal late-stop proof");
  const otherProof = { ...terminal.stopProof,
    observed_at: new Date(Date.parse(terminal.stopProof.observed_at) - 1000).toISOString() };
  for (const [label, proof, observedAt, acknowledgedAt, error] of [
    ["different valid stop proof", otherProof, sql`${otherProof.observed_at}::timestamptz`, sql`clock_timestamp()`,
      "Late-stop final hub report and acknowledged stop are not paired"],
    ["observed time differs from proof", terminal.stopProof,
      sql`${terminal.stopProof.observed_at}::timestamptz-interval '1 second'`, sql`clock_timestamp()`,
      "Late-stop storage stop proof or immutable dispatch differs"],
    ["observed time is one microsecond off the legacy projection", terminal.stopProof,
      sql`date_trunc('milliseconds',${terminal.stopProof.observed_at}::timestamptz)+interval '1 microsecond'`, sql`clock_timestamp()`,
      "Late-stop storage stop proof or immutable dispatch differs"],
    ["acknowledgement precedes observation", terminal.stopProof,
      sql`${terminal.stopProof.observed_at}::timestamptz`,
      sql`${terminal.stopProof.observed_at}::timestamptz-interval '1 second'`,
      "Late-stop storage stop proof or immutable dispatch differs"],
    ["acknowledgement is one microsecond before signed observation", terminal.stopProof,
      sql`date_trunc('milliseconds',${terminal.stopProof.observed_at}::timestamptz)`,
      sql`${terminal.stopProof.observed_at}::timestamptz-interval '1 microsecond'`,
      "Late-stop storage stop proof or immutable dispatch differs"],
  ] as const) await rollbackCase(label, async (connection) => {
    const inserted = await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops
      (sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at,acknowledged_at)
      SELECT sim_job_id,sim_job_id::text,(envelope->'scope'->>'epochId')::uuid,
        ${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},${observedAt},${acknowledgedAt}
      FROM progressive_remote_dispatches WHERE sim_job_id=${executionId}::uuid RETURNING sim_job_id`);
    expect(inserted, label).toHaveLength(1);
    const refused = await inspect();
    expect.soft(refused.statusCode, `${label}: ${refused.body}`).toBe(409);
    expect.soft(refused.json(), label).toEqual({ error });
    const deniedStorage = await storage();
    expect.soft(deniedStorage.statusCode, `${label}: ${deniedStorage.body}`).toBe(409);
  });
  await assertNoImport();
  const [failure] = await db.execute(sql`SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC',
    'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS at`);

  // Read and authenticate the final report through the production hub helper;
  // neither a forged receipt nor a manually assigned acknowledgement time is used.
  expect(await acknowledgeLatestProgressiveRemoteStop(db, executionId)).toBe(true);
  const [stop] = await db.execute(sql`SELECT proof,proof_signature,
    to_char(observed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS observed_at,
    to_char(acknowledged_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS acknowledged_at,
    acknowledged_at>${String(failure.at)}::timestamptz AS after_failure
    FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`);
  expect(stop.after_failure).toBe(true);
  expect(stop.proof).toEqual(terminal.stopProof);
  expect(stop.proof_signature).toBe(analysisContentHash(terminal.stopProof));
  expect(stop.observed_at).toBe(terminal.stopProof.observed_at);
  expect(terminal.sequence).toBeGreaterThan(failedSequence);
  const reports = await db.execute(sql`SELECT sequence,content_signature FROM progressive_remote_reports
    WHERE sim_job_id=${executionId}::uuid AND sequence IN (${failedSequence},${terminal.sequence}) ORDER BY sequence`);
  expect(reports).toHaveLength(2);
  expect(String(reports[0].content_signature)).toBe(delivery.progressiveEvidence.reportContentSignature);
  const inspected = await inspect();
  expect(inspected.statusCode, inspected.body).toBe(200);
  const inspection = inspected.json();
  expect(inspection.assignment.envelope.contentSignature).toBe(terminal.assignmentSignature);
  expect(inspection.lateStopStorage).toEqual({
    version: 1,
    executionId,
    promiseId: delivery.promiseId,
    assignmentSignature: terminal.assignmentSignature,
    closedOwner: true,
    stop: { proof: terminal.stopProof, proofSignature: stop.proof_signature, acknowledgedAt: stop.acknowledged_at },
    finalReport: { sequence: terminal.sequence, reportContentSignature: String(reports[1].content_signature) },
    reports: reports.map((report) => ({ sequence: Number(report.sequence), reportContentSignature: String(report.content_signature) })),
  });
  const replay = await inspect();
  expect(replay.statusCode, replay.body).toBe(200);
  expect(replay.json()).toEqual(inspection);
  const finalSource = await inspect(String(terminal.sequence));
  expect(finalSource.statusCode, finalSource.body).toBe(200);
  expect(finalSource.json().lateStopStorage).toEqual({
    ...inspection.lateStopStorage,
    reports: [inspection.lateStopStorage.finalReport],
  });
  const ordinary = await app.inject({
    method: "POST", url: "/api/sync/v1/polars",
    headers: { "x-xfoilfoam-solver-token": token }, payload: input.payload,
  });
  expect(ordinary.statusCode, ordinary.body).toBe(409);
  expect(ordinary.json()).toEqual({ code: "promise_inactive", error: "promise is not active" });
  await assertNoImport();
  await rollbackCase("legacy millisecond stop timestamp projection", async (connection) => {
    await connection.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${executionId}::uuid`);
    await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops
      (sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at,acknowledged_at)
      SELECT sim_job_id,sim_job_id::text,(envelope->'scope'->>'epochId')::uuid,
        ${JSON.stringify(terminal.stopProof)}::jsonb,${analysisContentHash(terminal.stopProof)},
        date_trunc('milliseconds',${terminal.stopProof.observed_at}::timestamptz),clock_timestamp()
      FROM progressive_remote_dispatches WHERE sim_job_id=${executionId}::uuid`);
    const legacyInspection = await inspect();
    expect(legacyInspection.statusCode, legacyInspection.body).toBe(200);
    expect(legacyInspection.json().lateStopStorage).toMatchObject({
      ...inspection.lateStopStorage,
      stop: {
        proof: terminal.stopProof,
        proofSignature: analysisContentHash(terminal.stopProof),
        acknowledgedAt: expect.any(String),
      },
    });
    const legacyStorage = await storage(finalPayload);
    expect(legacyStorage.statusCode, legacyStorage.body).toBe(200);
    expect(legacyStorage.json().progressiveEvidenceReceipts).toHaveLength(1);
  });
  const source = await resolveProgressiveRemoteEvidence(db, delivery);
  if (!source) throw new Error("Missing late-stop storage source");
  const projection = progressiveRemotePointProjection(source);
  for (const [label, payload, sequence] of [
    ["original report", input.payload, failedSequence],
    ["final report", finalPayload, terminal.sequence],
  ] as const) await rollbackCase(`failed source is the ${label}`, async (connection) => {
    const accepted = await storage(payload);
    expect(accepted.statusCode, accepted.body).toBe(200);
    expect(accepted.json().attempts).toBe(1);
    expect(accepted.json().conflictIds).toEqual([]);
    expect(accepted.json().fulfilledAoas).toEqual([]);
    expect(accepted.json().progressiveEvidenceReceipts).toMatchObject([{
      storageOnly: true, executionId, sequence, resultId: input.canonicalResultId,
      pointContentSignature: delivery.progressiveEvidence.pointContentSignature,
      remoteResultId: delivery.remoteResultId, remoteResultAttemptId: delivery.remoteResultAttemptId,
    }]);
    const receipt = accepted.json().progressiveEvidenceReceipts[0];
    const [attempt] = await connection.select().from(resultAttempts)
      .where(eq(resultAttempts.id, receipt.resultAttemptId));
    expect(attempt).toMatchObject({
      simJobId: executionId, engineJobId: executionId,
      engineCaseSlug: delivery.engineCaseSlug, aoaDeg: delivery.aoaDeg,
      regime: projection.regime, cl: projection.cl, cd: projection.cd, cm: projection.cm,
      converged: projection.converged, unsteady: projection.unsteady,
      validForPolar: Boolean(projection.converged),
    });
    expect(analysisContentHash(attempt.evidencePayload)).toBe(analysisContentHash(projection.evidencePayload));
    const replay = await storage(payload);
    expect(replay.statusCode, replay.body).toBe(200);
    expect(replay.json().progressiveEvidenceReceipts).toEqual(accepted.json().progressiveEvidenceReceipts);
    expect(replay.json().attempts).toBe(0);
    for (const changedIdentity of [
      { remoteResultId: randomUUID() },
      { remoteResultAttemptId: randomUUID() },
    ]) {
      const changed = await storage({
        ...payload, results: [{ ...payload.results[0], ...changedIdentity }],
      });
      expect(changed.statusCode, changed.body).toBe(409);
      expect(changed.json()).toEqual({ error: "Progressive delivery changed its immutable remote evidence identity" });
    }
    expect(await connection.select().from(resultAttempts)
      .where(eq(resultAttempts.simJobId, executionId))).toEqual([attempt]);
    await assertScopeUnchanged();
  });
  await assertNoImport();

  for (const credential of [null, "wrong-late-stop-credential"]) {
    const unauthorized = await inspect(String(failedSequence), credential);
    expect(unauthorized.statusCode, unauthorized.body).toBe(401);
  }
  await rollbackCase("foreign registered worker", async (connection) => {
    const otherToken = `isolated-foreign-late-stop-${randomUUID()}`;
    await connection.insert(registeredRemoteSolvers).values({
      instanceId: randomUUID(), instanceName: "Isolated foreign late-stop worker",
      authTokenHash: createHash("sha256").update(otherToken).digest("hex"),
      credentialVersion: 1,
    });
    const foreign = await inspect(String(failedSequence), otherToken);
    expect(foreign.statusCode, foreign.body).toBe(404);
    expect(foreign.json()).toEqual({ error: "progressive assignment not found" });
  });
  await rollbackCase("revoked worker", async (connection) => {
    await connection.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${delivery.solverId}::uuid`);
    expect((await inspect()).statusCode).toBe(401);
    expect((await storage()).statusCode).toBe(401);
  });
  await rollbackCase("fetch permission", async (connection) => {
    await connection.execute(sql`UPDATE sync_api_permissions SET can_fetch=false WHERE data_type='sweeps'`);
    const denied = await inspect();
    expect(denied.statusCode, denied.body).toBe(403);
    expect(denied.json()).toEqual({ error: "fetch disabled for sweeps" });
  });
  await rollbackCase("read grants no push authority", async (connection) => {
    await connection.execute(sql`UPDATE sync_api_permissions SET can_push=false WHERE data_type='polars'`);
    const allowedRead = await inspect();
    expect(allowedRead.statusCode, allowedRead.body).toBe(200);
    const deniedPush = await storage();
    expect(deniedPush.statusCode, deniedPush.body).toBe(403);
    expect(deniedPush.json()).toEqual({ error: "push disabled for polars" });
  });
  for (const sequences of ["", "0", "-1", "1.5", "1,2,3,4,5,6,7,8,9"]) {
    const malformed = await inspect(sequences);
    expect(malformed.statusCode, malformed.body).toBe(400);
  }
  const repeatedSequence = await inspect(`${failedSequence},${failedSequence}`);
  expect(repeatedSequence.statusCode, repeatedSequence.body).toBe(409);
  expect(repeatedSequence.json()).toEqual({ error: "Late-stop inspection requires 1..8 exact failed report sequences" });
  const laterSequence = await inspect(String(terminal.sequence + 1));
  expect(laterSequence.statusCode, laterSequence.body).toBe(409);
  expect(laterSequence.json()).toEqual({ error: "Late-stop failed source is later than the final report" });

  const unavailableOwner = "Late-stop storage requires the original cancelled owner without active work, leases or import conflicts";
  for (const [label, mutation] of [
    ["active promise", sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${delivery.promiseId}::uuid`],
    ["expired promise", sql`UPDATE sync_sweep_promises SET status='expired' WHERE id=${delivery.promiseId}::uuid`],
    ["fulfilled promise", sql`UPDATE sync_sweep_promises SET status='fulfilled' WHERE id=${delivery.promiseId}::uuid`],
    ["active promise point", sql`UPDATE sync_sweep_promise_points SET status='active' WHERE promise_id=${delivery.promiseId}::uuid`],
    ["running source", sql`UPDATE sim_jobs SET status='running' WHERE id=${executionId}::uuid`],
    ["settlement lease", sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()},ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${executionId}::uuid`],
    ["live unit lease", sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,
      lease_owner='late-stop-competing-worker',lease_until=clock_timestamp()+interval '1 minute'
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${executionId}::uuid)`],
    ["running result claim", sql`UPDATE results SET status='running',sim_job_id=${executionId}::uuid
      WHERE id=${input.canonicalResultId}::uuid`],
  ] as const) {
    await rollbackCase(label, async (connection) => {
      await connection.execute(mutation);
      const refused = await inspect();
      expect.soft(refused.statusCode, `${label}: ${refused.body}`).toBe(409);
      expect.soft(refused.json(), label).toEqual({ error: unavailableOwner });
    });
  }
  // A conflict arriving after a successful inspection must defeat a fresh
  // read. It remains pending; inspection never resolves it as a side effect.
  for (const conflictSource of [
    { incomingPayload: { engineJobId: executionId } },
    { incomingPayload: { promiseId: delivery.promiseId } },
    { incomingPayload: {}, artifactManifest: { promiseId: delivery.promiseId } },
  ]) await rollbackCase("fresh import conflict", async (connection) => {
    const [conflict] = await connection.insert(syncImportConflicts).values({
      dataType: "polars", naturalKey: `late-stop-${executionId}`,
      sourceInstanceId: input.payload.sourceInstanceId,
      ...conflictSource,
    }).returning();
    const refused = await inspect();
    expect.soft(refused.statusCode, refused.body).toBe(409);
    expect.soft(refused.json()).toEqual({ error: unavailableOwner });
    const [unchanged] = await connection.execute(sql`SELECT status FROM sync_import_conflicts WHERE id=${conflict.id}::uuid`);
    expect(unchanged.status).toBe("pending");
  });
  await rollbackCase("unrelated conflict stays outside the exact owner", async (connection) => {
    await connection.insert(syncImportConflicts).values({
      dataType: "polars", naturalKey: `unrelated-late-stop-${randomUUID()}`,
      incomingPayload: { engineJobId: randomUUID(), promiseId: randomUUID() },
      artifactManifest: { promiseId: randomUUID() },
    });
    const allowed = await inspect();
    expect(allowed.statusCode, allowed.body).toBe(200);
    expect(allowed.json()).toEqual(inspection);
  });

  // Database refusal is a separate boundary from the pre-insert API probes.
  // A rejected statement must abort only its own savepoint, allowing every
  // remaining positive and negative case to run on the original evidence.
  for (const mutation of [
    sql`UPDATE progressive_cfd_execution_stops SET proof=${JSON.stringify(otherProof)}::jsonb,
      proof_signature=${analysisContentHash(otherProof)},observed_at=${otherProof.observed_at}::timestamptz
      WHERE sim_job_id=${executionId}::uuid`,
    sql`UPDATE progressive_cfd_execution_stops SET observed_at=observed_at-interval '1 second' WHERE sim_job_id=${executionId}::uuid`,
    sql`UPDATE progressive_cfd_execution_stops SET acknowledged_at=observed_at-interval '1 second' WHERE sim_job_id=${executionId}::uuid`,
  ]) {
    await expect(db.transaction(transaction => transaction.execute(mutation))).rejects.toMatchObject({
      code: "P0001", message: "progressive artifacts and sealed scope are immutable",
    });
  }
  await rollbackCase("immutable request differs", async (connection) => {
    await connection.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{engineRequest,expected_execution_pool}', '"foreign-late-stop-pool"'::jsonb)
      WHERE id=${executionId}::uuid`);
    const refused = await inspect();
    expect.soft(refused.statusCode, refused.body).toBe(409);
    expect.soft(refused.json()).toEqual({ error: "Late-stop storage stop proof or immutable dispatch differs" });
  });
  await expect(db.transaction(transaction => transaction.execute(sql`
    UPDATE progressive_remote_reports SET content_signature=${"0".repeat(64)}
    WHERE sim_job_id=${executionId}::uuid AND sequence=${failedSequence}
  `))).rejects.toMatchObject({
    code: "P0001", message: "Progressive remote report content and custody are immutable",
  });
  const unchangedInspection = await inspect();
  expect(unchangedInspection.statusCode, unchangedInspection.body).toBe(200);
  expect(unchangedInspection.json()).toEqual(inspection);
  await rollbackCase("missing failed source", async (connection) => {
    await connection.execute(sql`DELETE FROM progressive_remote_reports
      WHERE sim_job_id=${executionId}::uuid AND sequence=${failedSequence}`);
    const refused = await inspect();
    expect(refused.statusCode, refused.body).toBe(409);
    expect(refused.json()).toEqual({ error: "Late-stop original or final hub report is missing" });
  });
  await assertNoImport();
  return assertScopeUnchanged;
}
