// Versioned private peer for an explicit ordinary restore; never a new HTTP authority.
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const require = createRequire(resolve('apps/sweeper/src/closed-progressive-retention.ts'));
const { sql } = require('drizzle-orm');
const { registeredWorkerArchiveOwner, verifyProgressiveRemoteExecution,
  verifyProgressiveEvidenceCustodyReceipt, canonicalAnalysisJson, analysisContentHash } = require('@aerodb/db');
const { readRegisteredArchive } = require('@aerodb/core/registered-archive-read');
const equal = (a, b) => canonicalAnalysisJson(a) === canonicalAnalysisJson(b);
const must = (ok, reason) => { if (!ok) throw Error(reason); };
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const SHA = /^[0-9a-f]{64}$/;

export function validateSelection(request) {
  const p = request.ordinaryArchive;
  must(request.version === 1 && UUID.test(request.nonce) && p &&
    ['uploadId','sourceSolverId','sourceJobId','sourceResultAttemptId','sourceResultId','canonicalResultId','canonicalResultAttemptId'].every(k => UUID.test(p[k])) &&
    typeof p.sourceInstanceId === 'string' && p.sourceInstanceId.length > 0 &&
    typeof p.bucket === 'string' && p.bucket.length > 0 && typeof p.objectKey === 'string' && p.objectKey.length > 0 &&
    /^[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(p.engineCaseSlug) && /^a[0-9]+\/evidence$/.test(p.evidenceBase) &&
    typeof p.generation === 'string' && /^[1-9][0-9]{0,19}$/.test(p.generation) && BigInt(p.generation) < 2n ** 64n &&
    ['storedSha256','tarSha256','manifestSha256','memberSetSha256'].every(k => SHA.test(p[k])) &&
    ['storedByteSize','tarByteSize','manifestByteSize','bundledFileCount'].every(k => Number.isSafeInteger(p[k]) && p[k] > 0) &&
    typeof p.crc32c === 'string' && /^[A-Za-z0-9+/]{6}==$/.test(p.crc32c), 'Invalid exact ordinary archive selector');
  return p;
}

// The mirror retains the upstream signature and all setup values. Only the
// catalogue identities rewritten by ensureRemoteRevision may differ locally.
// This helper is called only with the fresh authenticated assignment below.
export function ordinarySetupMapping(local, canonical, expected) {
  const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
  must(UUID.test(local.simulation_preset_revision_id) && UUID.test(local.setup_preset_id) &&
    canonical && UUID.test(canonical.id) && typeof canonical.signatureHash === 'string' && canonical.signatureHash.length > 0 &&
    local.setup_signature === canonical.signatureHash && object(local.setup_snapshot) && object(canonical.snapshot) &&
    object(local.setup_snapshot.preset) && object(canonical.snapshot.preset) &&
    object(local.setup_snapshot.flowState) && object(canonical.snapshot.flowState) &&
    local.setup_snapshot.preset.id === local.setup_preset_id,
    'Ordinary source has no exact peer-local setup mapping');
  const snapshot = local.setup_snapshot;
  const identities = (values, upstream, keys) => {
    const restored = {...values};
    for (const key of keys) {
      if (Object.hasOwn(upstream,key)) restored[key] = upstream[key];
      else delete restored[key];
    }
    return restored;
  };
  const projected = {...snapshot,
    preset:identities(snapshot.preset,canonical.snapshot.preset,['id','slug','legacyBoundaryConditionId','enabled']),
    flowState:identities(snapshot.flowState,canonical.snapshot.flowState,['mediumId'])};
  must(equal(projected, canonical.snapshot), 'Ordinary peer-local setup values changed');
  const canonicalSetup = {revisionId:canonical.id, signatureHash:canonical.signatureHash,
    snapshotSha256:analysisContentHash(canonical.snapshot)};
  must(expected === undefined || equal(expected, canonicalSetup), 'Ordinary canonical setup changed');
  return {canonicalSetup, setupSnapshotSha256:analysisContentHash(snapshot)};
}

async function jsonResponse(response) {
  must(response.status === 200 && response.body && !response.headers.get('content-encoding') &&
    response.headers.get('content-type')?.split(';')[0] === 'application/json', 'Registered assignment unavailable');
  const chunks = []; let size = 0;
  try {
    for await (const chunk of response.body) {
      size += chunk.length;
      must(size <= 1024 ** 2, 'Registered assignment exceeds its bound');
      chunks.push(Buffer.from(chunk));
    }
    const length = response.headers.get('content-length');
    must(length === null || length === String(size), 'Incomplete registered assignment');
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch (error) { await response.body?.cancel().catch(() => {}); throw error; }
}

export async function ordinaryAuthority(db, request, signal = AbortSignal.timeout(30_000)) {
  const p = validateSelection(request), job = p.sourceJobId;
  const owner = await registeredWorkerArchiveOwner(db, job);
  must(owner.envelope.solverId === p.sourceSolverId, 'Ordinary source solver changed');
  const rows = await db.execute(sql`SELECT a.id,a.result_id,a.aoa_deg,a.simulation_preset_revision_id,
    ar.receipt,ar.point_content_signature,h.receipt AS hub,mf.sha256 AS manifest_sha,mf.byte_size AS manifest_bytes,
    report.content_signature AS report_signature,report.assignment_signature,
    last.sequence AS stopped_sequence,last.content_signature AS stopped_signature,last.stopped_engine_job_id,
    last.acknowledged_at AS stopped_ack,last.assignment_signature AS stopped_assignment,
    j.request_payload,revision.preset_id AS setup_preset_id,
    revision.signature_hash AS setup_signature,revision.snapshot AS setup_snapshot
    FROM progressive_worker_archive_receipts ar
    JOIN progressive_worker_hub_receipts h USING(sim_job_id,point_content_signature)
    JOIN progressive_worker_archive_reclaims reclaimed USING(sim_job_id,point_content_signature)
    JOIN sim_jobs j ON j.id=ar.sim_job_id AND j.engine_job_id=j.id::text
      AND j.status IN ('done','cancelled','failed') AND j."ingestedAt" IS NOT NULL
      AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at <= clock_timestamp())
    JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=j.id AND a.engine_job_id=j.id::text
      AND a.id=${p.sourceResultAttemptId}::uuid AND a.engine_case_slug=${p.engineCaseSlug}
      AND a.simulation_preset_revision_id=j.simulation_preset_revision_id
    JOIN simulation_preset_revisions revision ON revision.id=a.simulation_preset_revision_id
    JOIN sync_sweep_promises mirrored ON mirrored.id=${owner.envelope.promiseId}::uuid
      AND mirrored.id::text=j.request_payload->>'syncPromiseId'
      AND mirrored.registered_solver_id=${p.sourceSolverId}::uuid
      AND mirrored.simulation_preset_revision_id=revision.id
    JOIN progressive_worker_reports report ON report.sim_job_id=j.id
      AND report.sequence=(ar.receipt#>>'{receipt,source,progressiveEvidence,sequence}')::bigint
      AND report.acknowledged_at IS NOT NULL
    JOIN LATERAL (SELECT r.* FROM progressive_worker_reports r WHERE r.sim_job_id=j.id ORDER BY sequence DESC LIMIT 1) last ON true
    JOIN solver_evidence_artifacts mf ON mf.result_attempt_id=a.id AND mf.result_id=a.result_id
      AND mf.engine_job_id=j.id::text AND mf.kind='manifest'
      AND mf.storage_key=${'jobs/'+job+'/cases/'+p.engineCaseSlug+'/'+p.evidenceBase+'/evidence_manifest.json'}
    WHERE ar.sim_job_id=${job}::uuid AND ar.brokered_upload_id=${p.uploadId}::uuid AND reclaimed.completed_at IS NOT NULL
      AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts c WHERE c.sim_job_id=j.id)
      AND NOT EXISTS(SELECT FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=j.id AND attempt.outcome='running')
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.id<>j.id AND child.status IN ('pending','submitted','running','ingesting')
        AND (child.parent_job_id=j.id OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.id::text
          OR child.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'=j.id::text))
    LIMIT 2 FOR SHARE OF revision`);
  must(rows.length === 1, 'No unique stopped ordinary source without competing work');
  const r = rows[0], signed = r.receipt;
  must(typeof r.simulation_preset_revision_id === 'string' && UUID.test(r.simulation_preset_revision_id),
    'Ordinary source has no immutable setup revision');
  const receipt = verifyProgressiveEvidenceCustodyReceipt(signed, owner.authToken, signed?.receipt);
  const s = receipt.source, remote = receipt.remote;
  must(receipt.brokeredUploadId === p.uploadId && s.solverId === p.sourceSolverId && s.engineJobId === job &&
    s.promiseId === owner.envelope.promiseId && s.engineCaseSlug === p.engineCaseSlug &&
    s.remoteResultAttemptId === p.sourceResultAttemptId && s.remoteResultId === r.result_id &&
    s.aoaDeg === Number(r.aoa_deg) && s.progressiveEvidence.pointContentSignature === r.point_content_signature &&
    s.progressiveEvidence.reportContentSignature === r.report_signature && r.assignment_signature === owner.envelope.contentSignature &&
    receipt.canonical.resultId === r.hub.resultId && receipt.canonical.resultAttemptId === r.hub.resultAttemptId &&
    s.remoteResultId === p.sourceResultId && receipt.canonical.resultId === p.canonicalResultId &&
    receipt.canonical.resultAttemptId === p.canonicalResultAttemptId && owner.workerInstance === p.sourceInstanceId &&
    remote.bucket === p.bucket && remote.objectKey === p.objectKey &&
    r.manifest_sha === p.manifestSha256 && Number(r.manifest_bytes) === p.manifestByteSize &&
    ['generation','storedSha256','storedByteSize','tarSha256','tarByteSize','manifestSha256','manifestByteSize','bundledFileCount','crc32c']
      .every(k => remote[k] === p[k]), 'Ordinary signed custody, setup or catalog identity changed');
  must(r.stopped_engine_job_id === job && r.stopped_ack && r.stopped_assignment === owner.envelope.contentSignature,
    'Source lacks the latest acknowledged physical stop');
  const observed = await jsonResponse(await readRegisteredArchive(owner.baseUrl+'/progressive-executions/'+job,
    owner.authToken, signal, 'application/json'));
  const a = observed.assignment;
  verifyProgressiveRemoteExecution(a?.envelope, {executionId:job,solverId:s.solverId,promiseId:s.promiseId,
    contentSignature:owner.envelope.contentSignature});
  must(a.executionStopped === true && a.receivedSequence === Number(r.stopped_sequence) &&
    a.terminalReceipt?.reportSignature === r.stopped_signature &&
    observed.continuation?.kind === 'stop' && a.promise?.id === s.promiseId &&
    ['fulfilled','cancelled','expired'].includes(a.promise.status) && ['done','failed','cancelled'].includes(a.job?.status) &&
    ['completed','failed','cancelled'].includes(a.job?.engineState), 'Registered source has active or changed ownership');
  // The upstream ID is authoritative only through this authenticated assignment;
  // it is never supplied by a saved proof or inferred from the worker UUID.
  const setup = ordinarySetupMapping(r, a.promise.setupRevision, request.canonicalSetup);
  must(request.kind !== 'legacy-checkpoint-live-request-v1' || request.canonicalSetup,
    'Live checkpoint proof requires its canonical setup challenge');
  const facts = {solverId:s.solverId,sourceInstanceId:owner.workerInstance,sourceJobId:job,resultAttemptId:r.id,
    caseSlug:p.engineCaseSlug,evidenceBase:p.evidenceBase,aoaDeg:s.aoaDeg,
    setupRevisionId:r.simulation_preset_revision_id,...setup,assignmentSignature:owner.envelope.contentSignature,
    request:owner.envelope.request,requestSha256:analysisContentHash(owner.envelope.request),
    signedReceipt:signed,remote,stoppedSequence:Number(r.stopped_sequence),
    stoppedReportSignature:r.stopped_signature};
  return {facts, owner};
}

export async function withOrdinarySource(db, request, perform) {
  return db.transaction(async tx => {
    const p = validateSelection(request);
    await tx.execute(sql`SET LOCAL lock_timeout='500ms'`);
    await tx.execute(sql`SET LOCAL statement_timeout='30s'`);
    // Existing source/FK and registration locks remain held through the native late guard.
    await tx.execute(sql`SELECT id FROM sync_api_settings WHERE id=1 FOR SHARE`);
    await tx.execute(sql`SELECT id FROM sim_jobs WHERE id=${p.sourceJobId}::uuid FOR UPDATE`);
    await tx.execute(sql`SELECT p.id FROM sync_sweep_promises p JOIN sim_jobs j ON p.id::text=j.request_payload->>'syncPromiseId'
      WHERE j.id=${p.sourceJobId}::uuid FOR SHARE OF p`);
    const initial = await ordinaryAuthority(tx, request);
    const current = async () => {
      const next = await ordinaryAuthority(tx, request);
      must(equal(initial.facts, next.facts), 'Ordinary authority changed after verification');
      return next.facts;
    };
    return perform(initial.facts, current, async () => {
      const {owner, facts} = await ordinaryAuthority(tx, request);
      must(equal(initial.facts, facts), 'Ordinary archive authority changed');
      const response = await readRegisteredArchive(owner.baseUrl+'/evidence-uploads/'+p.uploadId+'/download',
        owner.authToken, AbortSignal.timeout(20*60_000), 'application/zstd');
      must(response.status === 200 && response.body && !response.headers.get('content-encoding') &&
        response.headers.get('content-type')?.split(';')[0] === 'application/zstd' &&
        response.headers.get('content-length') === String(p.storedByteSize) &&
        response.headers.get('x-content-sha256') === p.storedSha256 && response.headers.get('x-gcs-generation') === p.generation,
        'Registered ordinary download identity changed');
      return response.body;
    });
  });
}

export async function peer() {
  const lines = createInterface({input:process.stdin,crlfDelay:Infinity})[Symbol.asyncIterator]();
  const next = async () => { const r = await lines.next(); must(!r.done && r.value.length <= 2*1024**2,'Lost private authority peer'); return JSON.parse(r.value); };
  const send = async value => { if (!process.stdout.write(JSON.stringify(value)+'\n')) await new Promise(resolve => process.stdout.once('drain',resolve)); };
  const boot = await next();
  must(process.env.AIRFOILFOAM_DEPLOYMENT_ROLE === 'remote-solver' && !process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim(),
    'Ordinary restore requires the existing credentialless registered worker');
  const {createClient} = require('@aerodb/db/client');
  const client = createClient({max:1,connection:{application_name:'ordinary-original-restore',idle_in_transaction_session_timeout:'25min'}});
  try {
    await withOrdinarySource(client.db, boot.request, async (facts,current,download) => {
      await send({op:'authority',facts});
      for (;;) {
        const command = await next();
        if (command.op === 'finish') return;
        if (command.op === 'guard') await send({op:'guard',facts:await current()});
        else if (command.op === 'download' && boot.mode !== 'prove-local') {
          let size = 0;
          for await (const chunk of await download()) {
            size += chunk.length; must(size <= boot.request.ordinaryArchive.storedByteSize,'Oversized ordinary archive');
            // Bound every private wire frame, regardless of the transport chunk size.
            for (let offset=0;offset<chunk.length;offset+=128*1024)
              await send({op:'chunk',body:Buffer.from(chunk.subarray(offset,offset+128*1024)).toString('base64')});
          }
          must(size === boot.request.ordinaryArchive.storedByteSize,'Incomplete ordinary archive');
          await send({op:'downloaded'});
        } else throw Error('Unexpected ordinary restore operation');
      }
    });
  } finally { await client.sql.end(); }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  peer().catch(error => { console.error(error.message); process.exitCode=1; });
}
