// Governed private PostgreSQL journey. Production verifier functions are used
// unchanged; every schema, assignment, account and byte is synthetic.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { PassThrough } from "node:stream";
import { inspectOwner, lockedOwner, cloudBinding, compareOwners, OwnerRefusal, OWNER_FAILURE_REASONS } from "../../scripts/deploy/raw-interrupted-owner.mjs";
import { canonical, parseFrame, PrivateFrames } from "../../scripts/deploy/hz-held-node.mjs";
import * as custody from "../../scripts/deploy/raw-interrupted-ack.mjs";
const root = resolve(import.meta.dirname, "../..");
const require = createRequire(root + "/packages/db/package.json");
const postgres = require("postgres"), { drizzle } = require("drizzle-orm/postgres-js"), { sql } = require("drizzle-orm");
const execution = require("./src/progressive-remote-execution.ts");
const reports = require("./src/progressive-remote-report.ts");
const { analysisContentHash } = require("./src/analysis-target.ts");
const { registeredWorkerArchiveOwner } = require("./src/registered-worker-archive-owner.ts");
const { OPENCFD_2606_ENGINE } = require("../engine-client/src/engine-identity.ts");
const { REMOTE_HUB_SYNC_PATH } = require("@aerodb/core");
const hubBase = "https://hub.example.org" + REMOTE_HUB_SYNC_PATH;
const input = JSON.parse(readFileSync(0, "utf8"));
assert.ok(process.env.DEVCOORDINATOR_RUN_ID);
const scope = input.scope, b = scope.binding, hub = randomUUID(), campaign = randomUUID(), plan = randomUUID(), other = randomUUID();
// Cross both decimal boundaries in the real PostgreSQL reader: an unqualified
// ORDER BY sequence can bind the text projection and sort 1,10,100,...,2.
b.stop.sequence = 111;
const units = b.units.map(unit => ({ ...unit, activeBudgetSeconds: 900 }));
// The end-to-end private protocol uses an existing compact trusted seed, like
// actual submitted requests. Keep the 12k-point benchmark in the original DB
// tests: duplicating it in paired/six-owner frames exceeds their unchanged
// 65,536-node structural cap before any custody operation can run.
const geometryPath = input.persistent ? "/packages/db/seed/selig-database/n0012.dat"
  : "/tests/fixtures/naca0012/n0012points_superbig_clust_fix.dat";
const dimensions = input.persistent ? 2 : 3;
const geometryRows = readFileSync(root + geometryPath, "utf8")
  .trim().split(/\r?\n/).map(line => line.trim().split(/\s+/).map(Number))
  .filter(row => row.length === dimensions && row.every(Number.isFinite));
assert.ok(geometryRows.length > 10 && (dimensions === 2 || geometryRows.every(row => row[2] === 0)));
const geometry = geometryRows.map(row => row.slice(0, 2).map(value => Object.is(value, -0) ? 0 : value));
const engineRequest = { execution_id: b.engineJobId, expected_engine: { ...OPENCFD_2606_ENGINE },
  expected_execution_pool: "raw-fixture-pool", expected_mesh_recovery_version: 1, expected_solver_budget_version: 2,
  airfoil: { name: "existing-naca0012-test-fixture", points: geometry }, chord_lengths: [12], speeds: [34],
  fluid: { rho: 1.225, nu: 1.5e-5 },
  aoa: { angles: units.map(unit => unit.alpha) }, solver: { warm_start: true },
  resources: { case_concurrency: 1, case_solver_allocations: units.map(unit =>
    ({ chord: 12, speed: 34, aoa_deg: unit.alpha, limit_seconds: unit.activeBudgetSeconds })) } };
const envelope = execution.sealProgressiveRemoteExecution({ solverId: b.registeredSolverId, promiseId: b.promiseId,
  request: engineRequest, scope: { executionContract: "progressive-cfd-v1", executionId: b.engineJobId,
    epochId: b.epochId, generationId: b.generationId, targetId: "e".repeat(64), recipeId: "f".repeat(64),
    stage: 3, units, tokens: units.map(unit => unit.token) } });
b.assignmentSignature = b.stop.assignmentSignature = envelope.contentSignature;
const stopProof = { version: 1, job_id: b.engineJobId, execution_stopped: true, producer_stopped: true,
  namespace_verified: true, ownership_basis: "recorded_execution_namespace", fence: "cancel_marker",
  remaining: [], observed_at: "2026-01-01T00:00:00Z", error: null };
const runtime = { ...OPENCFD_2606_ENGINE, build_id: "synthetic-only", application_source_sha256: "9".repeat(64) };
const terminal = { version: 1, solverId: b.registeredSolverId, promiseId: b.promiseId, executionId: b.engineJobId,
  assignmentSignature: b.assignmentSignature, sequence: b.stop.sequence,
  status: { job_id: b.engineJobId, state: "cancelled", total_cases: units.length, completed_cases: b.completedCases },
  result: { job_id: b.engineJobId, state: "cancelled", engine: runtime, polars: b.completedCases ? [{ chord: 12, speed: 34, reynolds: 12 * 34 / 1.5e-5,
    points: units.slice(0, b.completedCases).map(unit => ({ aoa_deg: unit.alpha, case_slug: "c12_u34",
      converged: false, unsteady: true, solver_active_seconds: 900, engine: runtime })) }] : [] }, stopProof };
if (input.watchdog) {
  assert.equal(units.length, 1);
  assert.equal(b.completedCases, 0);
  Object.assign(stopProof, { fence: "terminal_result", observed_at: "2026-01-01T10:01:00Z" });
  Object.assign(terminal.status, input.watchdog, { engine: runtime });
  Object.assign(terminal.result, { state: "failed", message: input.watchdog.message });
}
// Exercise the real historical/current signed readers with a >9 MiB private
// transport frame, including the bulk field in the original content signature.
if (input.persistent && b.completedCases) terminal.status.message = "raw-fixture-private-" + "x".repeat(7418073);
b.stop.contentSignature = reports.validateProgressiveRemoteReport(terminal, envelope).contentSignature;
const admin = postgres(process.env.DATABASE_URL, { max: 1, onnotice: () => {} });
const clients = [], schemas = [];
const deps = { sql, ...execution, ...reports, registeredWorkerArchiveOwner };
const peers = [];
assert.equal(new OwnerRefusal("synthetic-private-exception-token").reason, "owner-check-failed");
assert.equal(new OwnerRefusal("owner-job-finish").message, "Raw interrupted owner refused");
try {
  for (const role of ["hz", "hub"]) {
    const schema = "raw_owner_" + randomUUID().replaceAll("-", ""); schemas.push(schema);
    await admin.unsafe(`CREATE SCHEMA ${schema}`);
    const client = postgres(process.env.DATABASE_URL, { max: 1, onnotice: () => {}, connection: { search_path: schema } });
    clients.push(client); const db = drizzle(client);
    await client.unsafe(`
      CREATE TABLE sim_jobs (id uuid PRIMARY KEY,engine_job_id text,status text,engine_state text,
        "finishedAt" timestamptz,"ingestedAt" timestamptz,"polledAt" timestamptz,"updatedAt" timestamptz,
        ingest_lease_token text,ingest_lease_expires_at timestamptz,completed_cases int,total_cases int,
        campaign_id uuid,parent_job_id uuid,request_payload jsonb);
      CREATE TABLE sync_api_settings (id int,instance_id uuid,remote_solver_registered_id uuid,
        remote_solver_enabled bool,upstream_base_url text,remote_solver_auth_token text);
      CREATE TABLE sync_sweep_promises (id uuid PRIMARY KEY,status text,registered_solver_id uuid,source_instance_id text,source_base_url text);
      CREATE TABLE registered_remote_solvers (id uuid PRIMARY KEY,instance_id text,revoked_at timestamptz);
      CREATE TABLE progressive_worker_submission_intents (sim_job_id uuid,assignment_signature text,"authorization" jsonb);
      CREATE TABLE progressive_remote_dispatches (sim_job_id uuid,promise_id uuid,solver_id uuid,content_signature text,envelope jsonb);
      CREATE TABLE progressive_worker_reports (sim_job_id uuid,sequence bigint,content_signature text,assignment_signature text,acknowledged_at timestamptz);
      CREATE TABLE progressive_remote_reports (sim_job_id uuid,sequence bigint,content_signature text);
      CREATE TABLE progressive_remote_report_obligations (sim_job_id uuid);
      CREATE TABLE result_attempts (id uuid PRIMARY KEY,sim_job_id uuid,engine_job_id text,aoa_deg float8,engine_case_slug text);
      CREATE TABLE results (sim_job_id uuid,engine_job_id text,aoa_deg float8);
      CREATE TABLE solver_evidence_artifacts (sim_job_id uuid,engine_job_id text,aoa_deg float8);
      CREATE TABLE progressive_cfd_attempts (sim_job_id uuid,outcome text);
      CREATE TABLE progressive_worker_evidence_delivery_claims (sim_job_id uuid);
      CREATE TABLE progressive_worker_archive_deliveries (sim_job_id uuid,claim_token uuid);
      CREATE TABLE progressive_worker_archive_reclaims (sim_job_id uuid,claim_token uuid,completed_at timestamptz);
      CREATE TABLE progressive_worker_report_conflicts (sim_job_id uuid);
      CREATE TABLE sync_brokered_evidence_uploads (engine_job_id text,claim_expires_at timestamptz,state text,revoked_at timestamptz);
      CREATE TABLE progressive_worker_evidence_attempts (sim_job_id uuid,result_attempt_id uuid,point_content_signature text);
      CREATE TABLE progressive_worker_hub_receipts (sim_job_id uuid,result_attempt_id uuid,point_content_signature text,receipt jsonb);
      CREATE TABLE progressive_remote_evidence_receipts (sim_job_id uuid,result_attempt_id uuid,remote_result_attempt_id uuid,point_content_signature text);
      CREATE TABLE progressive_remote_report_sources (sim_job_id uuid,point_content_signature text);
    `);
    if (role === "hub") {
      await client.unsafe(`CREATE TABLE calculation_epochs (id uuid PRIMARY KEY,"current" boolean);
        CREATE TABLE sim_campaigns (id uuid PRIMARY KEY,status text,current_plan_revision_id uuid);
        CREATE TABLE progressive_generations (id uuid PRIMARY KEY,epoch_id uuid,campaign_id uuid,plan_revision_id uuid,status text)`);
      await db.execute(sql`INSERT INTO calculation_epochs VALUES (${b.epochId}::uuid,true)`);
      await db.execute(sql`INSERT INTO sim_campaigns VALUES (${campaign}::uuid,'active',${plan}::uuid)`);
      await db.execute(sql`INSERT INTO progressive_generations VALUES (${b.generationId}::uuid,${b.epochId}::uuid,
        ${campaign}::uuid,${plan}::uuid,'active')`);
    }
    const authorization = { kind: "authorized", executionId: b.engineJobId, contentSignature: b.assignmentSignature,
      authorizedAt: "2026-01-01T00:00:00Z", expiresAt: "2026-01-01T00:15:00Z" };
    const payload = role === "hz" ? { remoteSolver: true, syncPromiseId: b.promiseId,
      upstreamBaseUrl: hubBase, remoteProgressiveExecution: envelope }
      : { engineRequest, remoteStartAuthorization: authorization };
    const jobStatus = input.watchdog && role === "hub" ? "failed" : "cancelled";
    await db.execute(sql`INSERT INTO sim_jobs VALUES (${b.engineJobId}::uuid,${b.engineJobId},${jobStatus},${terminal.status.state},
      now(),now(),now(),now(),NULL,NULL,${b.completedCases},${units.length},${role === "hub" ? campaign : null}::uuid,NULL,${JSON.stringify(payload)}::jsonb)`);
    await db.execute(sql`INSERT INTO sync_api_settings VALUES (1,${role === "hz" ? b.sourceInstanceId : hub},
      ${b.registeredSolverId}::uuid,${role === "hz"},${hubBase},'synthetic-private-worker-token')`);
    await db.execute(sql`INSERT INTO sync_sweep_promises VALUES (${b.promiseId}::uuid,'cancelled',${b.registeredSolverId}::uuid,
      ${b.sourceInstanceId},${hubBase})`);
    await db.execute(sql`INSERT INTO registered_remote_solvers VALUES (${b.registeredSolverId}::uuid,${b.sourceInstanceId},NULL)`);
    await db.execute(sql`INSERT INTO progressive_worker_submission_intents VALUES (${b.engineJobId}::uuid,
      ${b.assignmentSignature},${JSON.stringify(authorization)}::jsonb)`);
    await db.execute(sql`INSERT INTO progressive_remote_dispatches VALUES (${b.engineJobId}::uuid,${b.promiseId}::uuid,
      ${b.registeredSolverId}::uuid,${b.assignmentSignature},${JSON.stringify(envelope)}::jsonb)`);
    for (let sequence = 1; sequence <= b.stop.sequence; sequence++) {
      const signature = sequence === b.stop.sequence ? b.stop.contentSignature : analysisContentHash({ sequence });
      await db.execute(sql`INSERT INTO progressive_worker_reports VALUES (${b.engineJobId}::uuid,${sequence},${signature},${b.assignmentSignature},now())`);
      await db.execute(sql`INSERT INTO progressive_remote_reports VALUES (${b.engineJobId}::uuid,${sequence},${signature})`);
    }
    // Both sides independently name the actual immutable prior attempt IDs.
    for (let index = 0; index < b.completedCases; index++) {
      const worker = `61000000-2222-4222-8222-${String(index).padStart(12, "0")}`;
      const hubAttempt = `62000000-2222-4222-8222-${String(index).padStart(12, "0")}`;
      const signature = reports.progressiveReportedPointSources(terminal.result)[index].contentSignature;
      await db.execute(sql`INSERT INTO result_attempts VALUES (${role === "hz" ? worker : hubAttempt}::uuid,
        ${b.engineJobId}::uuid,${b.engineJobId},${units[index].alpha},'c12_u34')`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts VALUES (${b.engineJobId}::uuid,${worker}::uuid,${signature})`);
      await db.execute(sql`INSERT INTO progressive_worker_hub_receipts VALUES (${b.engineJobId}::uuid,${worker}::uuid,${signature},
        ${JSON.stringify({ resultAttemptId: hubAttempt })}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_remote_evidence_receipts VALUES (${b.engineJobId}::uuid,${hubAttempt}::uuid,${worker}::uuid,${signature})`);
      await db.execute(sql`INSERT INTO progressive_remote_report_sources VALUES (${b.engineJobId}::uuid,${signature})`);
    }
    const request = { role, scope, scopeSha256: input.scopeSha256, terminalReport: terminal, hubInstanceId: hub,
      nodeRuntimeSha256: (role === "hz" ? "7" : "8").repeat(64) };
    const proof = await db.transaction(tx => inspectOwner(tx, request, deps), { accessMode: "read only" });
    const expectedReports = Array.from({ length: b.stop.sequence }, (_, index) => {
      const sequence = index + 1;
      return { sequence: String(sequence), content_signature: sequence === b.stop.sequence
        ? b.stop.contentSignature : analysisContentHash({ sequence }) };
    });
    assert.equal(proof.reportsSha256, analysisContentHash(expectedReports));
    // Both empty and populated real driver Results must remain forbidden by
    // the shared canonical codec. The ACTUAL owner response must serialize,
    // preserving every tuple, after assembly into a plain array.
    for (const statement of [sql`SELECT 1 AS n WHERE false`, sql`SELECT 1 AS n`]) {
      const tuples = await db.execute(statement);
      assert.equal(Array.isArray(tuples), true);
      assert.notEqual(Object.getPrototypeOf(tuples), Array.prototype);
      assert.throws(() => canonical(tuples));
    }
    assert.equal(Object.getPrototypeOf(proof.points), Array.prototype);
    assert.equal(Reflect.ownKeys(proof.points).length, proof.points.length + 1);
    const incoming = new PassThrough(), outgoing = new PassThrough(), chunks = [];
    outgoing.on("data", chunk => chunks.push(chunk));
    const privateFrames = new PrivateFrames(incoming, outgoing, Date.now() + 30000);
    try { await privateFrames.send(proof, 2097152); }
    finally { privateFrames.close(); incoming.destroy(); outgoing.end(); }
    assert.deepEqual(parseFrame(Buffer.concat(chunks), 2097152), proof);
    if (role === "hz") {
      assert.equal(proof.localCampaignId, null);
      assert.equal(proof.campaignOwner, null);
      const [absent] = await db.execute(sql`SELECT to_regclass('progressive_generations') IS NULL
        AND to_regclass('calculation_epochs') IS NULL AND to_regclass('sim_campaigns') IS NULL AS absent`);
      assert.equal(absent.absent, true); // No invented local owner facts exist.
    } else assert.deepEqual(proof.campaignOwner, { campaignId: campaign, generationId: b.generationId,
      epochId: b.epochId, planRevisionId: plan, campaignStatus: "active", generationStatus: "active" });
    let handshake = 0;
    await lockedOwner(db, request, proof, async () => {
      handshake++;
      const observer = postgres(process.env.DATABASE_URL, { max: 1, connection: { search_path: schema } });
      try {
        await assert.rejects(observer.begin(tx => tx.unsafe(`SELECT id FROM sim_jobs FOR UPDATE NOWAIT`)), error => error.code === "55P03");
      } finally { await observer.end(); }
    }, deps);
    assert.equal(handshake, 1);
    const [times] = await db.execute(sql`SELECT "finishedAt"::text AS finished,"ingestedAt"::text AS ingested FROM sim_jobs`);
    const refuse = reason => assert.rejects(inspectOwner(db, request, deps), error => error instanceof OwnerRefusal
      && OWNER_FAILURE_REASONS.includes(error.reason) && (!reason || error.reason === reason));
    for (const [bad, repair, reason] of [
      [sql`UPDATE sim_jobs SET status='running'`, sql`UPDATE sim_jobs SET status=${jobStatus}`, "owner-job-state"],
      [sql`UPDATE sim_jobs SET "finishedAt"=NULL`, sql`UPDATE sim_jobs SET "finishedAt"=${times.finished}::timestamptz`, "owner-job-finish"],
      [sql`UPDATE sim_jobs SET "ingestedAt"=NULL`, sql`UPDATE sim_jobs SET "ingestedAt"=${times.ingested}::timestamptz`, "owner-job-finish"],
      [sql`UPDATE sim_jobs SET ingest_lease_token='active'`, sql`UPDATE sim_jobs SET ingest_lease_token=NULL`, "owner-job-lease"],
      [sql`UPDATE sim_jobs SET ingest_lease_expires_at='2026-01-01'`, sql`UPDATE sim_jobs SET ingest_lease_expires_at=NULL`, "owner-job-lease"],
      [sql`UPDATE sim_jobs SET total_cases=1000`, sql`UPDATE sim_jobs SET total_cases=${units.length}`, "owner-job-counts"],
      [sql`INSERT INTO progressive_cfd_attempts VALUES (${b.engineJobId}::uuid,'running')`, sql`DELETE FROM progressive_cfd_attempts`, "owner-running-attempt"],
      [sql`UPDATE sync_sweep_promises SET status='active'`, sql`UPDATE sync_sweep_promises SET status='cancelled'`, "owner-promise"],
      [[sql`UPDATE progressive_worker_reports SET sequence=1001 WHERE sequence=10`,
        sql`UPDATE progressive_remote_reports SET sequence=1001 WHERE sequence=10`],
       [sql`UPDATE progressive_worker_reports SET sequence=10 WHERE sequence=1001`,
        sql`UPDATE progressive_remote_reports SET sequence=10 WHERE sequence=1001`], "owner-report-history"],
      [[sql`UPDATE progressive_worker_submission_intents SET assignment_signature=${"0".repeat(64)}`,
        sql`UPDATE progressive_remote_dispatches SET content_signature=${"0".repeat(64)}`],
       [sql`UPDATE progressive_worker_submission_intents SET assignment_signature=${b.assignmentSignature}`,
        sql`UPDATE progressive_remote_dispatches SET content_signature=${b.assignmentSignature}`], "owner-assignment"],
      [sql`INSERT INTO results VALUES (${b.engineJobId}::uuid,${b.engineJobId},${units[b.completedCases].alpha})`, sql`DELETE FROM results`, "owner-stored-results"],
      [sql`UPDATE sync_api_settings SET instance_id=${other}`, sql`UPDATE sync_api_settings SET instance_id=${role === "hz" ? b.sourceInstanceId : hub}`,
        role === "hz" ? "owner-registration" : "owner-hub-identity"],
      [sql`UPDATE sync_sweep_promises SET registered_solver_id=${other}::uuid`, sql`UPDATE sync_sweep_promises SET registered_solver_id=${b.registeredSolverId}::uuid`, "owner-row"],
    ]) {
      for (const statement of Array.isArray(bad) ? bad : [bad]) await db.execute(statement);
      await refuse(reason);
      for (const statement of Array.isArray(repair) ? repair : [repair]) await db.execute(statement);
    }
    await assert.rejects(inspectOwner(db, { ...request, terminalReport: { ...terminal, stopProof: { ...stopProof, producer_stopped: false } } }, deps));
    const wrongUnits = b.units.length === 1 ? [{ ...b.units[0], token: other }] : [...b.units].reverse();
    await assert.rejects(inspectOwner(db, { ...request, scope: { ...scope, binding: { ...b, units: wrongUnits } } }, deps));
    if (input.watchdog) {
      for (const key of ["status", "result"]) await assert.rejects(inspectOwner(db, { ...request,
        terminalReport: { ...terminal, [key]: { ...terminal[key], message: "other failure" } } }, deps));
    }
    for (const field of ["epochId", "generationId", "promiseId", "registeredSolverId", "engineJobId"])
      await assert.rejects(inspectOwner(db, { ...request, scope: { ...scope, binding: { ...b, [field]: other } } }, deps));
    if (role === "hz") {
      for (const [bad, repair] of [
        [sql`UPDATE sync_api_settings SET remote_solver_auth_token=''`, sql`UPDATE sync_api_settings SET remote_solver_auth_token='synthetic-private-worker-token'`],
        [sql`UPDATE sync_sweep_promises SET source_base_url='https://other.example.org/api/sync/v1'`, sql`UPDATE sync_sweep_promises SET source_base_url=${hubBase}`],
        [sql`UPDATE progressive_worker_submission_intents SET "authorization"='{}'::jsonb`, sql`UPDATE progressive_worker_submission_intents SET "authorization"=${JSON.stringify(authorization)}::jsonb`],
        [sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,'{remoteProgressiveExecution,scope,epochId}',${JSON.stringify(other)}::jsonb)`,
         sql`UPDATE sim_jobs SET request_payload=${JSON.stringify(payload)}::jsonb`],
      ]) { await db.execute(bad); await refuse(); await db.execute(repair); }
    } else {
      for (const [bad, repair] of [
        [sql`UPDATE sim_jobs SET campaign_id=NULL`, sql`UPDATE sim_jobs SET campaign_id=${campaign}::uuid`],
        [sql`UPDATE sim_jobs SET campaign_id=${other}::uuid`, sql`UPDATE sim_jobs SET campaign_id=${campaign}::uuid`],
        [sql`UPDATE sim_campaigns SET status='cancelled'`, sql`UPDATE sim_campaigns SET status='active'`],
        [sql`UPDATE sim_campaigns SET current_plan_revision_id=${other}::uuid`, sql`UPDATE sim_campaigns SET current_plan_revision_id=${plan}::uuid`],
        [sql`UPDATE calculation_epochs SET "current"=false`, sql`UPDATE calculation_epochs SET "current"=true`],
        [sql`UPDATE progressive_generations SET status='cancelled'`, sql`UPDATE progressive_generations SET status='active'`],
        [sql`UPDATE progressive_generations SET campaign_id=${other}::uuid`, sql`UPDATE progressive_generations SET campaign_id=${campaign}::uuid`],
        [sql`UPDATE progressive_generations SET epoch_id=${other}::uuid`, sql`UPDATE progressive_generations SET epoch_id=${b.epochId}::uuid`],
        [sql`UPDATE progressive_generations SET id=${other}::uuid`, sql`UPDATE progressive_generations SET id=${b.generationId}::uuid`],
        [sql`UPDATE progressive_generations SET plan_revision_id=${other}::uuid`, sql`UPDATE progressive_generations SET plan_revision_id=${plan}::uuid`],
        [sql`UPDATE progressive_remote_dispatches SET envelope=jsonb_set(envelope,'{scope,generationId}',${JSON.stringify(other)}::jsonb)`,
         sql`UPDATE progressive_remote_dispatches SET envelope=${JSON.stringify(envelope)}::jsonb`],
      ]) { await db.execute(bad); await refuse(); await db.execute(repair); }
    }
    const after = await inspectOwner(db, request, deps); assert.deepEqual(after, proof);
    // A changed identity between dry review and final row locking must refuse.
    await db.execute(sql`UPDATE sim_jobs SET engine_state=${input.watchdog ? "cancelled" : "failed"}`);
    await assert.rejects(lockedOwner(db, request, proof, () => assert.fail("changed owner entered handoff"), deps));
    await db.execute(sql`UPDATE sim_jobs SET engine_state=${terminal.status.state}`);
    if (role === "hub") {
      await cloudBinding(db, request, deps);
      await db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=now()`);
      await assert.rejects(cloudBinding(db, request, deps));
      await db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=NULL`);
    }
    if (process.env.XFOIL_TEST_RAW_RELEASE === "1") {
      assert.ok(input.persistent && !b.completedCases);
      await client.unsafe(readFileSync(root + "/tests/fixtures/raw-interrupted-release.sql", "utf8"));
      if (role === "hz") {
        await client.unsafe("DELETE FROM progressive_remote_reports; DELETE FROM progressive_remote_dispatches");
        await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
          jsonb_build_object('engineRequest',${JSON.stringify(engineRequest)}::jsonb)`);
        await db.execute(sql`UPDATE progressive_worker_reports SET stopped_engine_job_id=${b.engineJobId},
          report=${JSON.stringify(terminal)}::jsonb
          WHERE sequence=${b.stop.sequence}`);
      } else {
        await client.unsafe("ALTER TABLE progressive_generations ADD COLUMN benchmark_only boolean DEFAULT false, ADD COLUMN retained_benchmark_campaign_id uuid");
        await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload ||
          jsonb_build_object('progressive',${JSON.stringify(envelope.scope)}::jsonb)`);
        await db.execute(sql`UPDATE progressive_remote_reports SET report=${JSON.stringify(terminal)}::jsonb
          WHERE sequence=${b.stop.sequence}`);
        for (const unit of b.units) {
          await db.execute(sql`INSERT INTO progressive_cfd_units(id,aoa_deg) VALUES (${unit.unitId}::uuid,${unit.alpha})`);
          await db.execute(sql`INSERT INTO progressive_cfd_attempts(sim_job_id,token,unit_id,finished_at,outcome)
            VALUES (${b.engineJobId}::uuid,${unit.token}::uuid,${unit.unitId}::uuid,now(),${jobStatus})`);
        }
        await db.execute(sql`INSERT INTO progressive_cfd_execution_stops VALUES
          (${b.engineJobId}::uuid,${b.engineJobId},${b.epochId}::uuid,${JSON.stringify(stopProof)}::jsonb,
           ${analysisContentHash(stopProof)},${stopProof.observed_at}::timestamptz,clock_timestamp())`);
      }
      peers.push({ request, proof: await inspectOwner(db, request, deps), db, schema });
    } else peers.push({ request, proof, db, schema });
  }
  assert.equal(peers[0].proof.envelopeSha256, peers[1].proof.envelopeSha256);
  assert.deepEqual(peers[0].proof.points, peers[1].proof.points);
  compareOwners(peers[0].proof, peers[1].proof);
  for (const field of ["generationId", "epochId", "executionId", "solverId", "promiseId"]) {
    const divergent = structuredClone(peers[0].proof);
    divergent.assignmentOwner[field] = other;
    assert.throws(() => compareOwners(divergent, peers[1].proof));
  }
  const foreignCampaign = { ...peers[0].proof, localCampaignId: other };
  assert.throws(() => compareOwners(foreignCampaign, peers[1].proof));
  assert.throws(() => compareOwners({ ...peers[0].proof, campaignOwner: peers[1].proof.campaignOwner }, peers[1].proof));
  if (input.acknowledgement || input.persistent) {
    for (const peer of peers) {
      const freshInput = { ...peer.request, nodeRuntimeSha256: "f".repeat(64) };
      const changedRuntime = await inspectOwner(peer.db, freshInput, deps);
      assert.notEqual(changedRuntime.ownerSha256, peer.proof.ownerSha256);
      await custody.verifyCapturedOwner(peer.db, freshInput, peer.proof, { inspectOwner }, deps);
      const [original] = await peer.db.execute(sql`SELECT request_payload FROM sim_jobs`);
      try {
        // This extra immutable job fact is deliberately outside semanticOwner.
        // Changing the runtime must not conceal its change on either side.
        await peer.db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload || '{"testOwnerMetadata":"changed"}'::jsonb`);
        await assert.rejects(custody.verifyCapturedOwner(peer.db, freshInput, peer.proof, { inspectOwner }, deps));
      } finally {
        await peer.db.execute(sql`UPDATE sim_jobs SET request_payload=${JSON.stringify(original.request_payload)}::jsonb`);
      }
    }
    const originals = peers.map(peer => peer.proof);
    assert.match(custody.ownerBridge(originals, originals, originals), /^[a-f0-9]{64}$/);
    for (const role of [0, 1]) {
      const divergent = structuredClone(originals);
      divergent[role].assignmentOwner.generationId = randomUUID();
      assert.throws(() => custody.ownerBridge(originals, divergent, originals));
    }
    const peer = peers[1];
    const migration = readFileSync(root + "/packages/db/migrations/0267_raw_interrupted_custody_acknowledgements.sql", "utf8")
      .replaceAll("public.", `"${peer.schema}".`)
      .replaceAll("search_path = pg_catalog, public", `search_path = pg_catalog, "${peer.schema}"`);
    for (const statement of migration.split("--> statement-breakpoint")) await peer.db.execute(sql.raw(statement));
    if (!input.persistent) {
    const digest = value => createHash("sha256").update(value).digest("hex");
    const scopeBytes = custody.canonical(scope), bindingBytes = custody.canonical(b), scopeSha = digest(scopeBytes);
    const ownerPair = Object.fromEntries(peers.map(({ proof }) => [proof.role,
      { ownerSha256: proof.ownerSha256, nodeRuntimeSha256: proof.nodeRuntimeSha256 }]));
    const pins = Object.fromEntries(custody.PIN_FIELDS.map(key => [key, "1".repeat(64)]));
    const terminalBytes = Buffer.from(custody.canonical(terminal));
    Object.assign(pins, { terminalSha256: digest(terminalBytes), resultSha256: digest(custody.canonical(terminal.result)),
      statusSha256: digest(custody.canonical(terminal.status)), stopSha256: digest(custody.canonical(terminal.stopProof)) });
    Object.assign(pins, { scopeSha256: scopeSha, bindingSha256: digest(bindingBytes), captureSha256: "3".repeat(64),
      semanticOwnerSha256: custody.ownerBridge(peers.map(p => p.proof), peers.map(p => p.proof), peers.map(p => p.proof)),
      hzSemanticSha256: digest(custody.canonical(custody.semanticOwner(peers[0].proof))),
      hubSemanticSha256: digest(custody.canonical(custody.semanticOwner(peer.proof))) });
    const reader = { revision: "1".repeat(40), packageSha256: pins.historicalPackageSha256,
      ownerSha256: "1".repeat(64), rawSha256: "1".repeat(64), baseSha256: "1".repeat(64),
      hzNodeRevision: "3".repeat(40), hubNodeRevision: "3".repeat(40), hzEngineRevision: "4".repeat(40), hubEngineRevision: "4".repeat(40) };
    const object = (sha256, suffix, byteSize) => ({ bucket: "test-bucket", key:
      "solver-evidence-forensic-held-hz/v1/raw-interrupted/v2/" + scopeSha + "/" + sha256 + suffix,
      generation: "9007199254740993", sha256, byteSize, crc32c: "AAAAAA==" });
    const doc = { schemaVersion: 1, purpose: custody.PURPOSE, hubInstanceId: hub,
      scope: Buffer.from(scopeBytes).toString("base64"), binding: Buffer.from(bindingBytes).toString("base64"), pins,
      objects: { archive: object("2".repeat(64), ".tar.gz", 100), proof: object("4".repeat(64), ".json", 100),
        capture: object(pins.captureSha256, ".capture.json", 100) },
      verification: { envelopeFormat: "raw-interrupted-ustar-gzip-v2", envelopeSha256: "2".repeat(64), envelopeBytes: 100,
        streamSha256: "5".repeat(64), streamBytes: 10240, restoredFiles: 2, verifiedLinks: 0, dualReaderSha256: "6".repeat(64) },
      readers: { historical: reader, current: { ...reader, revision: "2".repeat(40) } },
      owners: { captured: ownerPair, historical: ownerPair, current: ownerPair },
      operator: { operationId: randomUUID(), actor: "governed-fixture", reason: "private raw preservation" },
      authorizesCleanup: false, authorizesPublication: false, authorizesReplay: false };
    const pin = digest(custody.canonical(doc));
    const owners = peers.map(({ proof }) => ({ ...proof, scopeSha256: scopeSha }));
    const groups = { current: owners, captured: owners, historical: owners };
    const runtime = owners[1].nodeRuntimeSha256;
    const stage = custody.terminalStage(Date.now() + 30000);
    const put = (bytes = Buffer.from(terminalBytes), source = groups, expected = pin) =>
      stage.put(bytes, expected, source, { resultSha256: pins.resultSha256 }, runtime, runtime);
    const take = (key, selected = doc, expected = pin) => stage.take(key, selected, expected, runtime, runtime);
    const handle = put();
    assert.throws(() => put(), custody.AcknowledgementRefusal);
    assert.deepEqual(take(handle), terminal);
    assert.throws(() => take(handle), custody.AcknowledgementRefusal);
    const fresh = put();
    assert.throws(() => take(handle), custody.AcknowledgementRefusal);
    assert.throws(() => take(fresh), custody.AcknowledgementRefusal);
    const alteredTerminal = Buffer.from(terminalBytes), changed = put(alteredTerminal);
    alteredTerminal[0] ^= 1;
    assert.throws(() => take(changed), custody.AcknowledgementRefusal);
    const wrongSource = structuredClone(groups);
    wrongSource.current[1].workerInstanceId = other;
    assert.throws(() => take(put(undefined, wrongSource)), custody.AcknowledgementRefusal);
    const changedReview = structuredClone(doc);
    changedReview.operator.reason = "different review";
    assert.throws(() => take(put(), changedReview, digest(custody.canonical(changedReview))), custody.AcknowledgementRefusal);
    assert.throws(() => custody.terminalStage(Date.now() - 1).put(terminalBytes, pin, groups, {}, runtime, runtime),
      error => error.reason === "deadline");
    const closed = put();
    stage.clear();
    assert.throws(() => take(closed), custody.AcknowledgementRefusal);
    const registeredDeps = { ...deps, verifyCurrentOwner: async (tx, anchors) => {
      const current = await inspectOwner(tx, peer.request, deps);
      assert.equal(digest(custody.canonical(custody.semanticOwner(current))), anchors.pins.hubSemanticSha256);
    } };
    await peer.db.execute(sql`UPDATE calculation_epochs SET "current"=false`);
    await assert.rejects(custody.insertAcknowledgement(peer.db, doc, pin, registeredDeps));
    await peer.db.execute(sql`UPDATE calculation_epochs SET "current"=true`);
    // Exercise SQL itself, independently of the stricter private JS adapter.
    // JSON null must never slip through a three-valued SQL regex predicate.
    for (const path of [["owners", "historical", "hz", "ownerSha256"], ["readers", "current", "hzNodeRevision"],
      ["verification", "streamSha256"], ["verification", "streamBytes"], ["operator", "operationId"],
      ["objects", "capture", "bucket"]]) {
      const bad = structuredClone(doc);
      let target = bad;
      for (const key of path.slice(0, -1)) target = target[key];
      target[path.at(-1)] = null;
      const body = custody.canonical(bad), b = scope.binding;
      await assert.rejects(peer.db.execute(sql`INSERT INTO raw_interrupted_custody_acknowledgements
        (sim_job_id,dispatch_epoch_id,dispatch_generation_id,promise_id,registered_solver_id,source_instance_id,
          engine_job_id,scope_sha256,acknowledgement_sha256,anchors)
        VALUES (${b.engineJobId}::uuid,${b.epochId}::uuid,${b.generationId}::uuid,${b.promiseId}::uuid,
          ${b.registeredSolverId}::uuid,${b.sourceInstanceId},${b.engineJobId},${scopeSha},${digest(body)},${body})`));
    }
    // Drop a positive reply AFTER executing the real command. Neither a lost
    // COMMIT nor a lost rollback/release can be promoted to retry authority.
    const certified = async (lostReply, overrides = {}) => {
      const client = clients[1];
      const wrapped = { options: client.options, reserve: async () => {
        const session = await client.reserve(), { unsafe, release } = session;
        session.unsafe = (query, ...args) => {
          const result = unsafe(query, ...args);
          if (query !== lostReply) return result;
          return result.then(() => { throw new Error("private synthetic transport loss"); });
        };
        session.release = () => {
          release();
          if (lostReply === "release") throw new Error("private synthetic release loss");
        };
        return session;
      } };
      return custody.certifiedAcknowledgement(wrapped, drizzle, doc, pin,
        { ...registeredDeps, PostgresError: postgres.PostgresError, ...overrides }, Date.now() + 30000);
    };
    const refused = reason => error => error instanceof custody.AcknowledgementRefusal && error.reason === reason;
    await admin.begin(async tx => {
      await tx.unsafe(`SELECT id FROM "${peer.schema}".sim_campaigns FOR UPDATE`);
      assert.deepEqual(await certified(), { kind: "raw-ack-nowait-rolled-back-v1" });
      await assert.rejects(certified("ROLLBACK"), refused("ack-rollback-unconfirmed"));
      await assert.rejects(certified("release"), refused("ack-release-unconfirmed"));
    });
    await admin.begin(async tx => {
      await tx.unsafe(`SELECT id FROM "${peer.schema}".sim_jobs FOR UPDATE`);
      assert.deepEqual(await certified(), { kind: "raw-ack-nowait-rolled-back-v1" });
    });
    for (const code of ["55P03", "40001"]) {
      const refusal = new postgres.PostgresError({ code, message: 'could not obtain lock on row in relation "sim_jobs"' });
      await assert.rejects(certified(null, { verifyCurrentOwner: async () => { throw refusal; } }), error => error === refusal);
    }
    // Same SQLSTATE for an ordinary lock timeout. The real trigger's NOWAIT
    // row lock is never reached and no certificate may be issued.
    await admin.begin(async tx => {
      await tx.unsafe(`LOCK TABLE "${peer.schema}".sim_jobs IN ACCESS EXCLUSIVE MODE`);
      await assert.rejects(certified(), error => (error.cause ?? error).code === "55P03");
    });
    assert.equal((await peer.db.execute(sql`SELECT id FROM raw_interrupted_custody_acknowledgements`)).length, 0);
    await assert.rejects(certified("COMMIT"), refused("ack-commit-unconfirmed"));
    const rows = await peer.db.execute(sql`SELECT id FROM raw_interrupted_custody_acknowledgements`);
    assert.equal(rows.length, 1);
    const acknowledgement = await custody.readAcknowledgement(peer.db, rows[0].id, pin, deps);
    assert.deepEqual(await custody.insertAcknowledgement(peer.db, doc, pin, registeredDeps), acknowledgement);
    assert.deepEqual(await custody.readAcknowledgement(peer.db, acknowledgement.id, pin, deps), acknowledgement);
    const altered = structuredClone(doc); altered.operator.reason = "different immutable request";
    await assert.rejects(custody.insertAcknowledgement(peer.db, altered, digest(custody.canonical(altered)), registeredDeps));
    for (const statement of [sql`UPDATE raw_interrupted_custody_acknowledgements SET source_instance_id='changed'`,
      sql`DELETE FROM raw_interrupted_custody_acknowledgements`, sql`TRUNCATE raw_interrupted_custody_acknowledgements`])
      await assert.rejects(peer.db.execute(statement), /immutable/);
    const [stored] = await peer.db.execute(sql`SELECT anchors FROM raw_interrupted_custody_acknowledgements`);
    assert.equal(stored.anchors, custody.canonical(doc));
    assert.ok(!stored.anchors.includes("solver_active_seconds") && !stored.anchors.includes("coordinates"));
    }
  }
  process.stdout.write(JSON.stringify({ scope, engineRequest, terminal, hub, owners: peers.map(peer => peer.proof),
    ...(input.persistent ? { fixtureSchemas: Object.fromEntries(peers.map(peer => [peer.request.role, peer.schema])) } : {}) }));
} finally {
  await Promise.all(clients.map(client => client.end({ timeout: 2 })));
  if (!input.persistent) for (const schema of schemas) await admin.unsafe(`DROP SCHEMA ${schema} CASCADE`);
  await admin.end({ timeout: 2 });
}
