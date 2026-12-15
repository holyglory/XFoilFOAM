import { createHash, randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { link, lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { afterAll, afterEach, beforeAll, expect, it, vi } from 'vitest';
import { sql } from 'drizzle-orm';
import { canonicalAnalysisJson, createClient, PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS, sealProgressiveRemoteExecution,
  signProgressiveEvidenceCustodyReceipt, syncBrokeredEvidenceUploads, syncApiPermissions,
  type DB, type ProgressiveRemoteExecutionEnvelope } from '@aerodb/db';
import type { EngineClient, EngineEvidenceArtifact } from '@aerodb/engine-client';
import { checkpointBindingUnchanged, pollProgressiveCheckpointStage, stageProgressiveCheckpoint } from '../src/progressive-checkpoint-stage';
import { submitProgressiveRemoteJob } from '../src/progressive-remote-submission';
import { progressiveRemoteReportInventory } from '@aerodb/db/progressive-remote-inventory';
import { withArchiveFixture } from './progressive-report-archive-fixture';
import { register } from 'tsx/cjs/api';
// The API owns Fastify. Resolve it from that workspace in a clean pnpm install.
const requireApi = createRequire(new URL('../../api/package.json', import.meta.url));
const Fastify: () => Awaited<ReturnType<typeof import('../../api/src/server').buildServer>> = requireApi('fastify');
const unregister = register();
const { ordinaryAuthority, ordinarySetupMapping, withOrdinarySource } = await import('../../../scripts/deploy/hz-ordinary-original-authority.mjs');

// The API and authority share the worker transaction, including its temporary
// custody tables. Coordinator disposes of the committed case clone afterwards.
const connection = vi.hoisted(() => ({db:null as unknown}));
vi.mock('../../api/src/db', async original => ({
  ...await original<typeof import('../../api/src/db')>(),
  get db() { return connection.db; }, get syncDb() { return connection.db; },
}));
// Capacity and runtime ownership belong to their existing registered checks.
// Keep the real submission SQL/intent and authenticated archive wire in this case.
vi.mock('../src/submit-lifecycle', () => ({
  withGlobalAdmissionPermit: async (db: DB, _id: string, _lane: string, _request: unknown,
    operation: (connection: DB) => Promise<unknown>) => ({ kind: 'accepted', value: await operation(db) }),
}));
const client = createClient({max:1});
beforeAll(() => {
  expect(process.env.DATABASE_URL, 'This assertion requires its governed PostgreSQL case').toBeTruthy();
  expect(process.env.PROGRESSIVE_REPORT_ARCHIVE_DISPOSABLE_DB).toBe('1');
});
afterAll(async () => { await client.sql.end(); unregister(); });
afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

it('refuses unpinned, mismatched and shared databases before committing ordinary worker fixtures', async () => {
  const unexpected = vi.fn(async () => { throw new Error('Entered an unguarded fixture'); });
  const options = {serviceAcceptance:'ordinary-original'} as const;
  for (const [name,value] of [
    ['ORDINARY_ORIGINAL_CASE',undefined], ['PROGRESSIVE_REPORT_ARCHIVE_DISPOSABLE_DB','0'],
    ['DEVCOORDINATOR_RUN_ID','t20000101T000000Z-000000'], ['DEVCOORDINATOR_CHECK_NAME','registered-campaign'],
    ['PGDATABASE','aerodb'], ['PGDATABASE','postgres'], ['PGDATABASE','shared_report_service'],
    ['PGDATABASE','dc2_case_' + '0'.repeat(32)], ['PGHOST','example.invalid'],
    ['PGPORT','5432'], ['PGPORT','5544'], ['PGUSER','postgres'], ['PGPASSWORD','mismatched'],
    ['DATABASE_URL',undefined],
  ] as const) {
    vi.stubEnv(name,value);
    try {
      await expect(withArchiveFixture(client,'worker',unexpected,options))
        .rejects.toThrow('Ordinary restore requires its own Coordinator PostgreSQL case clone');
    } finally {
      vi.unstubAllEnvs();
    }
  }
  await expect(withArchiveFixture(client,'remote',unexpected,options)).rejects.toThrow('requires a worker source');
  for (const mode of ['ordinary','pending'] as const) {
    await expect(withArchiveFixture(client,'worker',unexpected,{serviceAcceptance:mode}))
      .rejects.toThrow('Committed shared-report service fixtures require their isolated PG16 database');
    await expect(withArchiveFixture(client,'remote',unexpected,{serviceAcceptance:mode}))
      .rejects.toThrow('Committed shared-report service fixtures require their isolated PG16 database');
  }
  expect(unexpected).not.toHaveBeenCalled();
});

it('authenticates ordinary restore through the real registered API and PG custody, refuses changed owners and exact generation drift', async () => {
  let executionId = '';
  const body = Buffer.from('The Python suite authenticates the real complete tar+zstd member stream.');
  const sha = createHash('sha256').update(body).digest('hex');
  const metadata = {evidenceBase:'a0/evidence',uncompressedTarSha256:'2'.repeat(64),uncompressedTarByteSize:8192,
    zstdLevel:10,bundledFileCount:2,localEvidenceDisposition:'volume'};
  const checkpointArtifacts:EngineEvidenceArtifact[] = [
    {kind:'engine_bundle',path:'a0/evidence/engine_evidence.tar.zst',mime_type:'application/zstd',sha256:sha,byte_size:body.length,metadata},
    {kind:'manifest',path:'a0/evidence/evidence_manifest.json',mime_type:'application/json',sha256:'3'.repeat(64),byte_size:512},
  ];
  await withArchiveFixture(client,'worker',async f => {
    executionId = f.executionId;
    expect(f.source).toBe('worker');
    expect(f.attemptId).toBeDefined();
    const db = f.db;
    connection.db = db;
    vi.stubEnv('AIRFOILFOAM_DEPLOYMENT_ROLE','remote-solver');
    const token = 'isolated-ordinary-solver', control = 'isolated-ordinary-engine';
    const app = Fastify(), engine = Fastify();
    const { env } = await import('../../api/src/env');
    const prior = {engineUrl:env.engineUrl,engineControlPlaneToken:env.engineControlPlaneToken};
    let wrongGeneration = false, corruptBody = false, unavailable = false, engineReads = 0;
    let downloadGate:Promise<void>|undefined;
    const [j] = await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${f.executionId}::uuid`);
    const envelope = (j.request_payload as {remoteProgressiveExecution:Record<string,any>}).remoteProgressiveExecution;
    const [a] = await db.execute(sql`SELECT id,result_id,aoa_deg,engine_case_slug,airfoil_id FROM result_attempts WHERE id=${f.attemptId}::uuid`);
    const report = f.reports[1]!;
    const inventory = progressiveRemoteReportInventory(JSON.parse(report.text));
    expect(inventory.reportContentSignature).toBe(report.contentSignature);
    expect(inventory.sources).toMatchObject([{aoa_deg:Number(a.aoa_deg),case_slug:a.engine_case_slug}]);
    const point = inventory.sources[0]!.point_content_signature, upload = randomUUID(), generation = '1793123873666597';
    const remote = {bucket:'isolated-ordinary',objectKey:`solver-evidence/v1/sha256/${sha.slice(0,2)}/${sha}.tar.zst`,
      generation,storedSha256:sha,storedByteSize:body.length,tarSha256:'2'.repeat(64),tarByteSize:8192,
      manifestSha256:'3'.repeat(64),manifestByteSize:512,zstdLevel:10,bundledFileCount:2,crc32c:'AAAAAA=='};
    const receipt = {schemaVersion:1 as const,kind:'hub-progressive-evidence-custody' as const,
      brokeredUploadId:upload,source:{solverId:String(envelope.solverId),promiseId:f.promiseId,engineJobId:f.executionId,
        remoteResultAttemptId:String(a.id),remoteResultId:String(a.result_id),engineCaseSlug:String(a.engine_case_slug),
        aoaDeg:Number(a.aoa_deg),progressiveEvidence:{sequence:report.sequence,reportContentSignature:report.contentSignature,pointContentSignature:point}},
      remote,canonical:{resultId:randomUUID(),resultAttemptId:randomUUID(),artifactId:randomUUID(),archiveId:randomUUID()},
      boundAt:new Date().toISOString()};
    const signed = signProgressiveEvidenceCustodyReceipt(receipt,token);
    try {
      engine.post('/internal/evidence-uploads/download',async(req,reply) => {
        expect(req.headers.authorization).toBe('Bearer '+control);
        expect(req.body).toMatchObject({brokeredUploadId:upload,promiseId:f.promiseId,
          solverId:String(envelope.solverId),sourceInstanceId:String(settings.instance_id),
          remoteResultId:String(a.result_id),remoteResultAttemptId:String(a.id),
          engineJobId:f.executionId,engineCaseSlug:String(a.engine_case_slug),
          bucket:remote.bucket,objectKey:remote.objectKey,generation,crc32c:remote.crc32c,
          storedSha256:sha,storedSize:body.length,tarSha256:remote.tarSha256,tarSize:remote.tarByteSize,
          manifestSha256:remote.manifestSha256,manifestSize:remote.manifestByteSize,
          zstdLevel:remote.zstdLevel,bundledFileCount:remote.bundledFileCount});
        engineReads++;
        if (downloadGate) await downloadGate;
        if (unavailable) return reply.code(503).send({error:'isolated archive temporarily unavailable'});
        return reply.type('application/zstd').header('content-length',body.length).header('x-content-sha256',sha)
          .header('x-gcs-generation',wrongGeneration?'1793123873666598':generation).send(corruptBody?Buffer.alloc(body.length):body);
      });
      env.engineUrl = await engine.listen({host:'127.0.0.1',port:0});
      env.engineControlPlaneToken = control;
      const { registerSyncRoutes } = await import('../../api/src/sync-routes');
      await registerSyncRoutes(app);
      const origin = await app.listen({host:'127.0.0.1',port:0});
      const base = origin+'/api/sync/v1';
      const [settings] = await db.execute(sql`SELECT instance_id FROM sync_api_settings WHERE id=1`);
      await db.execute(sql`UPDATE registered_remote_solvers SET instance_id=${String(settings.instance_id)},
        auth_token_hash=${createHash('sha256').update(token).digest('hex')} WHERE id=${String(envelope.solverId)}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_auth_token=${token},
        remote_solver_registered_id=${String(envelope.solverId)}::uuid,upstream_base_url=${base},remote_solver_enabled=true WHERE id=1`);
      await db.insert(syncApiPermissions).values({dataType:'sweeps',canFetch:true,canPush:true}).onConflictDoUpdate({
        target:syncApiPermissions.dataType,set:{canFetch:true,canPush:true}});
      await db.execute(sql`UPDATE sync_sweep_promises SET source_base_url=${base} WHERE id=${f.promiseId}::uuid`);
      await db.execute(sql`UPDATE sim_jobs SET request_payload=request_payload||jsonb_build_object('upstreamBaseUrl',${base}::text)
        WHERE id=${f.executionId}::uuid`);
      // Reuse migrated constraints/defaults/indexes; temp copies keep the wire
      // fixture isolated from unrelated data and drop automatically on commit.
      for (const name of ['progressive_worker_hub_receipts','progressive_worker_archive_receipts',
        'progressive_worker_archive_reclaims','solver_evidence_artifacts','sync_brokered_evidence_uploads'])
        await db.execute(sql`CREATE TEMP TABLE ${sql.identifier(name)} (LIKE public.${sql.identifier(name)} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES) ON COMMIT DROP`);
      await db.execute(sql`INSERT INTO progressive_worker_hub_receipts(sim_job_id,sequence,result_attempt_id,point_content_signature,receipt)
        VALUES(${f.executionId}::uuid,${report.sequence},${String(a.id)}::uuid,${point},
          ${JSON.stringify({resultId:receipt.canonical.resultId,resultAttemptId:receipt.canonical.resultAttemptId})}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
        VALUES(${f.executionId}::uuid,${point},${upload}::uuid,${JSON.stringify(signed)}::jsonb)`);
      // This wire fixture has no local archive files to reclaim. Completion
      // still requires its measured byte count under the migrated constraint.
      await db.execute(sql`INSERT INTO progressive_worker_archive_reclaims(sim_job_id,point_content_signature,completed_at,reclaimed_bytes)
        VALUES(${f.executionId}::uuid,${point},clock_timestamp(),0)`);
      await db.execute(sql`INSERT INTO solver_evidence_artifacts(result_id,result_attempt_id,engine_job_id,engine_case_slug,airfoil_id,kind,storage_key,mime_type,sha256,byte_size)
        VALUES(${String(a.result_id)}::uuid,${String(a.id)}::uuid,${f.executionId},${String(a.engine_case_slug)},${String(a.airfoil_id)}::uuid,
          'manifest',${'jobs/'+f.executionId+'/cases/'+a.engine_case_slug+'/a0/evidence/evidence_manifest.json'},'application/json',${remote.manifestSha256},${remote.manifestByteSize})`);
      await db.execute(sql`INSERT INTO solver_evidence_artifacts(result_id,result_attempt_id,engine_job_id,engine_case_slug,airfoil_id,kind,storage_key,mime_type,sha256,byte_size,metadata)
        VALUES(${String(a.result_id)}::uuid,${String(a.id)}::uuid,${f.executionId},${String(a.engine_case_slug)},${String(a.airfoil_id)}::uuid,
          'engine_bundle',${'jobs/'+f.executionId+'/cases/'+a.engine_case_slug+'/a0/evidence/engine_evidence.tar.zst'},'application/zstd',${sha},${body.length},${JSON.stringify(metadata)}::jsonb)`);
      await db.insert(syncBrokeredEvidenceUploads).values({id:upload,idempotencyKey:randomUUID(),promiseId:f.promiseId,promisePointId:randomUUID(),
        solverId:String(envelope.solverId),sourceInstanceId:String(settings.instance_id),remoteResultId:String(a.result_id),remoteResultAttemptId:String(a.id),
        aoaDeg:Number(a.aoa_deg),engineJobId:f.executionId,engineCaseSlug:String(a.engine_case_slug),...remote,
        state:'bound',verifiedAt:new Date(),boundAt:new Date(),canonicalResultId:receipt.canonical.resultId,
        canonicalResultAttemptId:receipt.canonical.resultAttemptId,canonicalArtifactId:receipt.canonical.artifactId});
      // The assignment route uses its ordinary dispatch and real acknowledged
      // remote-report metadata; preserve the fixture's original immutable report.
      await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,cpu_slots,content_signature,envelope)
        VALUES(${f.executionId}::uuid,${f.promiseId}::uuid,${String(envelope.solverId)}::uuid,1,${String(envelope.contentSignature)},${JSON.stringify(envelope)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report)
        SELECT sim_job_id,sequence,content_signature,report FROM progressive_worker_reports WHERE sim_job_id=${f.executionId}::uuid`);
      // withArchiveFixture has already acknowledged the settled reports.
      // Changing those timestamps would violate the same guard used in production.
      const [ack] = await db.execute(sql`SELECT count(*)::int AS total, count(acknowledged_at)::int AS acknowledged
        FROM progressive_worker_reports WHERE sim_job_id=${f.executionId}::uuid`);
      expect(ack).toMatchObject({total:f.reports.length,acknowledged:f.reports.length});
      const pin = {uploadId:upload,sourceSolverId:String(envelope.solverId),sourceJobId:f.executionId,sourceResultAttemptId:String(a.id),
        engineCaseSlug:String(a.engine_case_slug),evidenceBase:'a0/evidence',...remote,memberSetSha256:'4'.repeat(64),
        sourceResultId:String(a.result_id),sourceInstanceId:String(settings.instance_id),
        canonicalResultId:receipt.canonical.resultId,canonicalResultAttemptId:receipt.canonical.resultAttemptId};
      const request = {version:1 as const,nonce:randomUUID(),ordinaryArchive:pin};
      const url = base+'/evidence-uploads/'+upload+'/download';
      expect((await fetch(url)).status).toBe(401);
      expect((await fetch(url,{headers:{'x-xfoilfoam-sync-secret':'operator-assertion'}})).status).toBe(401);
      expect((await fetch(url,{headers:{'x-xfoilfoam-solver-token':'wrong-registered-owner'}})).status).toBe(401);
      expect(engineReads).toBe(0);
      const response = await fetch(url,{headers:{'x-xfoilfoam-solver-token':token}});
      expect(response.status,await response.clone().text()).toBe(200);
      expect(Buffer.from(await response.arrayBuffer())).toEqual(body);
      expect(response.headers.get('x-gcs-generation')).toBe(generation);
      const known = await ordinaryAuthority(db,request);
      expect(known.facts.signedReceipt).toEqual(signed);
      const [local] = await db.execute(sql`SELECT revision.id AS simulation_preset_revision_id,
        revision.preset_id AS setup_preset_id,revision.signature_hash AS setup_signature,revision.snapshot AS setup_snapshot
        FROM simulation_preset_revisions revision JOIN sim_jobs job ON job.simulation_preset_revision_id=revision.id
        WHERE job.id=${f.executionId}::uuid`);
      const snapshot = local.setup_snapshot as Record<string,any>;
      const canonical = {id:String(local.simulation_preset_revision_id),signatureHash:String(local.setup_signature),snapshot};
      expect(known.facts.canonicalSetup).toEqual({revisionId:canonical.id,signatureHash:canonical.signatureHash,
        snapshotSha256:createHash('sha256').update(canonicalAnalysisJson(snapshot)).digest('hex')});
      // Mirroring keeps the upstream signature while replacing local catalogue
      // identities. Every other snapshot value, including output, remains exact.
      const peerPreset = randomUUID();
      const peer = {simulation_preset_revision_id:randomUUID(),setup_preset_id:peerPreset,setup_signature:canonical.signatureHash,
        setup_snapshot:{...snapshot,preset:{...snapshot.preset,id:peerPreset,slug:'isolated-peer-preset',enabled:false,
          legacyBoundaryConditionId:randomUUID()},flowState:{...snapshot.flowState,mediumId:randomUUID()}}};
      const mapping = ordinarySetupMapping(peer,canonical,known.facts.canonicalSetup);
      expect(peer.simulation_preset_revision_id).not.toBe(canonical.id);
      expect(mapping.canonicalSetup).toEqual(known.facts.canonicalSetup);
      expect(mapping.setupSnapshotSha256).not.toBe(mapping.canonicalSetup.snapshotSha256);
      // Older catalogue snapshots can omit optional identity keys. Preserve
      // absence exactly instead of hashing newly introduced undefined values.
      const historical = structuredClone(canonical);
      delete historical.snapshot.preset.legacyBoundaryConditionId;
      delete historical.snapshot.preset.enabled;
      delete historical.snapshot.flowState.mediumId;
      expect(ordinarySetupMapping(peer,historical).canonicalSetup.snapshotSha256)
        .toBe(createHash('sha256').update(canonicalAnalysisJson(historical.snapshot)).digest('hex'));
      for (const [section,key,value] of [
        ['solver','transientMaxCourant',Number(snapshot.solver.transientMaxCourant ?? 0)+0.1],
        ['mesh','nSurface',Number(snapshot.mesh.nSurface)+1],['output','writeImages',!snapshot.output.writeImages],
        ['flowState','speedMps',Number(snapshot.flowState.speedMps)+1],
        ['referenceGeometry','referenceLengthM',Number(snapshot.referenceGeometry.referenceLengthM)+1],
      ] as const) {
        const changed = structuredClone(peer);
        (changed.setup_snapshot as Record<string,any>)[section][key] = value;
        expect(()=>ordinarySetupMapping(changed,canonical,known.facts.canonicalSetup)).toThrow('setup values changed');
      }
      expect(()=>ordinarySetupMapping({...peer,setup_signature:'foreign-signature'},canonical)).toThrow('setup mapping');
      expect(()=>ordinarySetupMapping({...peer,setup_preset_id:randomUUID()},canonical)).toThrow('setup mapping');
      await expect(ordinaryAuthority(db,{...request,canonicalSetup:{...known.facts.canonicalSetup,revisionId:randomUUID()}}))
        .rejects.toThrow('canonical setup changed');
      await expect(ordinaryAuthority(db,{...request,kind:'legacy-checkpoint-live-request-v1'}))
        .rejects.toThrow('canonical setup challenge');
      for (const changed of [{sourceJobId:randomUUID()},{engineCaseSlug:'different-original'},
        {generation:'1793123873666598'},{canonicalResultAttemptId:randomUUID()}])
        await expect(ordinaryAuthority(db,{...request,ordinaryArchive:{...pin,...changed}})).rejects.toThrow();
      const mediaRoot = await mkdtemp(join(tmpdir(),'progressive-checkpoint-'));
      vi.stubEnv('MEDIA_DIR',mediaRoot);
      try {
        const producer = envelope as unknown as ProgressiveRemoteExecutionEnvelope;
        const hub = {baseUrl:base,authToken:token};
        const child = (changes:Partial<ProgressiveRemoteExecutionEnvelope['scope']> = {}, requestChanges = {}) => {
          const id = randomUUID(), unit = {...producer.scope.units[0]!,token:randomUUID()};
          return sealProgressiveRemoteExecution({solverId:producer.solverId,promiseId:randomUUID(),
            scope:{...producer.scope,executionId:id,units:[unit],tokens:[unit.token],
              continuation:{extensionId:unit.unitId,sourceResultAttemptId:receipt.canonical.resultAttemptId,
                engineJobId:f.executionId,engineCaseSlug:String(a.engine_case_slug),extensionSeconds:120},...changes},
            request:{...producer.request,execution_id:id,continue_from:{engine_job_id:f.executionId,case_slug:String(a.engine_case_slug)},
              expected_urans_recovery_version:2,budget_override_s:120,...requestChanges}});
        };
        const target = (candidate:ProgressiveRemoteExecutionEnvelope) => join(mediaRoot,'.continuation-inputs',candidate.scope.executionId,'engine_evidence.tar.zst');
        const noPending = async (candidate:ProgressiveRemoteExecutionEnvelope) => {
          const files = await readdir(dirname(target(candidate))).catch((error:NodeJS.ErrnoException) => {
            if (error.code === 'ENOENT') return []; throw error;
          });
          expect(files.filter(name=>name.startsWith('.pending-'))).toEqual([]);
        };
        const [before] = await db.execute(sql`SELECT to_jsonb(j) AS job,
          (SELECT jsonb_agg(to_jsonb(r)) FROM progressive_worker_archive_reclaims r WHERE r.sim_job_id=j.id) AS reclaim
          FROM sim_jobs j WHERE j.id=${f.executionId}::uuid`);
        const registerChild = async (continuation:ProgressiveRemoteExecutionEnvelope) => {
          await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,
          aoa_count,status,"expiresAt",source_base_url,request_payload)
          SELECT ${continuation.promiseId}::uuid,registered_solver_id,airfoil_id,simulation_preset_revision_id,1,'active',
            clock_timestamp()+interval '1 hour',source_base_url,${JSON.stringify(continuation)}::jsonb
          FROM sync_sweep_promises WHERE id=${f.promiseId}::uuid`);
          await db.execute(sql`INSERT INTO sim_jobs(id,airfoil_id,simulation_preset_revision_id,bc_ids,reference_chord_m,status,request_payload)
          SELECT ${continuation.scope.executionId}::uuid,airfoil_id,simulation_preset_revision_id,bc_ids,reference_chord_m,'pending',
            ${JSON.stringify({remoteSolver:true,syncPromiseId:continuation.promiseId,upstreamBaseUrl:base,
              remoteProgressiveExecution:continuation,engineRequest:continuation.request})}::jsonb
          FROM sim_jobs WHERE id=${f.executionId}::uuid`);
        };
        const continuation = child();
        await registerChild(continuation);
        const start = vi.fn(async () => {
          const now = new Date(), expires = new Date(now.getTime()+PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS);
          expect((await lstat(target(continuation))).nlink).toBe(1);
          return new Response(JSON.stringify({checkedAt:now.toISOString(),decision:{kind:'authorized',
            executionId:continuation.scope.executionId,contentSignature:continuation.contentSignature,
            authorizedAt:now.toISOString(),expiresAt:expires.toISOString()}}));
        });
        const submitPolar = vi.fn(async () => {
          expect(await readFile(target(continuation))).toEqual(body);
          expect((await lstat(target(continuation))).nlink).toBe(1);
          const [intent] = await db.execute(sql`SELECT assignment_signature FROM progressive_worker_submission_intents
            WHERE sim_job_id=${continuation.scope.executionId}::uuid`);
          expect(intent.assignment_signature).toBe(continuation.contentSignature);
          return {job_id:continuation.scope.executionId,state:'pending' as const,total_cases:1,completed_cases:0};
        });
        const client = {submitPolar} as unknown as EngineClient;
        expect(await submitProgressiveRemoteJob(db,client,continuation.scope.executionId,start)).toMatchObject({kind:'waiting'});
        expect(start).not.toHaveBeenCalled(); expect(submitPolar).not.toHaveBeenCalled();
        expect(await db.execute(sql`SELECT token FROM progressive_worker_submission_intents
          WHERE sim_job_id=${continuation.scope.executionId}::uuid`)).toHaveLength(0);
        await vi.waitFor(async () => expect(await submitProgressiveRemoteJob(db,client,continuation.scope.executionId,start))
          .toMatchObject({kind:'submitted'}),{timeout:70_000});
        expect(start).toHaveBeenCalledTimes(1); expect(submitPolar).toHaveBeenCalledTimes(1);
        expect(await submitProgressiveRemoteJob(db,client,continuation.scope.executionId,start)).toMatchObject({kind:'observe'});
        expect(submitPolar).toHaveBeenCalledTimes(1);
        await noPending(continuation);
        // The helper owns only the consumer cache. The original source and
        // reclamation rows are unchanged, and no source-case path was recreated.
        const [after] = await db.execute(sql`SELECT to_jsonb(j) AS job,
          (SELECT jsonb_agg(to_jsonb(r)) FROM progressive_worker_archive_reclaims r WHERE r.sim_job_id=j.id) AS reclaim
          FROM sim_jobs j WHERE j.id=${f.executionId}::uuid`);
        expect(after).toEqual(before);
        await expect(lstat(join(mediaRoot,'jobs',f.executionId))).rejects.toMatchObject({code:'ENOENT'});
        // Settle only this simulated consumer so the ordinary-authority checks
        // below continue to prove that no live child competes with the producer.
        await db.execute(sql`UPDATE sim_jobs SET status='failed',"ingestedAt"=clock_timestamp()
          WHERE id=${continuation.scope.executionId}::uuid`);

        const reads = engineReads;
        const cached = await stageProgressiveCheckpoint(db,continuation,hub);
        expect(cached.kind).toBe('ready'); expect(engineReads).toBe(reads);
        if (cached.kind !== 'ready') throw new Error('Expected authenticated checkpoint cache');
        const signedRe = JSON.parse(report.text).result.polars[0].reynolds as number;
        const [cell] = await db.execute(sql`SELECT reynolds::text,speed,chord FROM results WHERE id=${String(a.result_id)}::uuid`);
        expect(Number(cell.reynolds)).toBe(Math.round(signedRe));
        expect(Number(cell.reynolds)).not.toBe(signedRe);
        expect(cell).toMatchObject({speed:19.876543,chord:0.987654});
        expect(await checkpointBindingUnchanged(db,continuation,cached.proof)).toBe(true);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET receipt=receipt||jsonb_build_object('resultId',${randomUUID()}::text)
          WHERE sim_job_id=${f.executionId}::uuid`);
        expect(await checkpointBindingUnchanged(db,continuation,cached.proof)).toBe(false);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts
          SET receipt=${JSON.stringify({resultId:receipt.canonical.resultId,resultAttemptId:receipt.canonical.resultAttemptId})}::jsonb
          WHERE sim_job_id=${f.executionId}::uuid`);
        await writeFile(target(continuation),Buffer.alloc(body.length));
        expect(await stageProgressiveCheckpoint(db,continuation,hub)).toMatchObject({kind:'stop_required'});
        expect(engineReads).toBe(reads); // cache hits must hash all bytes
        await rm(dirname(target(continuation)),{recursive:true});
        for (const candidate of [child({generationId:randomUUID()}),child({epochId:randomUUID()}),
          child({}, {speeds:[19.876544]}),child({}, {mesh:{n_surface:123}})]) {
          expect(await stageProgressiveCheckpoint(db,candidate,hub)).toMatchObject({kind:'stop_required'});
          await expect(lstat(target(candidate))).rejects.toMatchObject({code:'ENOENT'});
        }
        expect(engineReads).toBe(reads);
        const storeSigned = async (value:unknown) => db.execute(sql`UPDATE progressive_worker_archive_receipts
          SET receipt=${JSON.stringify(value)}::jsonb WHERE sim_job_id=${f.executionId}::uuid`);
        const refused=child();
        await registerChild(refused);
        await storeSigned({...signed,receiptHmac:'0'.repeat(64)});
        expect(await submitProgressiveRemoteJob(db,client,refused.scope.executionId,start)).toMatchObject({kind:'waiting'});
        await vi.waitFor(async()=>expect(await pollProgressiveCheckpointStage(db,refused,hub)).toMatchObject({kind:'stop_required'}));
        expect(await submitProgressiveRemoteJob(db,client,refused.scope.executionId,start)).toMatchObject({kind:'stop_required'});
        expect(await db.execute(sql`SELECT token FROM progressive_worker_submission_intents
          WHERE sim_job_id=${refused.scope.executionId}::uuid`)).toHaveLength(0);
        expect(start).toHaveBeenCalledTimes(1); expect(submitPolar).toHaveBeenCalledTimes(1);
        await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${refused.scope.executionId}::uuid`);
        for (const changed of [
          {...signed,receiptHmac:'0'.repeat(64)},
          signProgressiveEvidenceCustodyReceipt({...receipt,canonical:{...receipt.canonical,resultAttemptId:randomUUID()}},token),
          ...[{solverId:randomUUID()},{engineJobId:randomUUID()},{engineCaseSlug:'foreign-case'},
            {remoteResultAttemptId:randomUUID()},{aoaDeg:1},
            {progressiveEvidence:{...receipt.source.progressiveEvidence,sequence:report.sequence+1}}]
            .map(source=>signProgressiveEvidenceCustodyReceipt({...receipt,source:{...receipt.source,...source}},token)),
        ]) {
          await storeSigned(changed);
          expect(await stageProgressiveCheckpoint(db,child(),hub)).toMatchObject({kind:'stop_required'});
        }
        await storeSigned(signed); expect(engineReads).toBe(reads);
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET result_attempt_id=${randomUUID()}::uuid
          WHERE sim_job_id=${f.executionId}::uuid`);
        expect(await stageProgressiveCheckpoint(db,child(),hub)).toMatchObject({kind:'stop_required'});
        await db.execute(sql`UPDATE progressive_worker_hub_receipts SET result_attempt_id=${String(a.id)}::uuid
          WHERE sim_job_id=${f.executionId}::uuid`);
        await db.execute(sql`UPDATE solver_evidence_artifacts SET metadata=metadata||'{"evidenceBase":"wrong/evidence"}'::jsonb
          WHERE result_attempt_id=${String(a.id)}::uuid AND kind='engine_bundle'`);
        expect(await stageProgressiveCheckpoint(db,child(),hub)).toMatchObject({kind:'stop_required'});
        await db.execute(sql`UPDATE solver_evidence_artifacts SET metadata=${JSON.stringify(metadata)}::jsonb
          WHERE result_attempt_id=${String(a.id)}::uuid AND kind='engine_bundle'`);
        await db.execute(sql`UPDATE results SET reynolds=reynolds+1 WHERE id=${String(a.result_id)}::uuid`);
        expect(await stageProgressiveCheckpoint(db,child(),hub)).toMatchObject({kind:'stop_required'});
        await db.execute(sql`UPDATE results SET reynolds=${String(cell.reynolds)}::bigint WHERE id=${String(a.result_id)}::uuid`);
        // A live producer is deferred. Its acknowledged physical stop permits
        // a warm continuation even before the original scheduling lease expires.
        await db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${f.executionId}::uuid`);
        expect(await stageProgressiveCheckpoint(db,child(),hub)).toMatchObject({kind:'waiting'});
        await db.execute(sql`UPDATE sim_jobs SET status='failed' WHERE id=${f.executionId}::uuid`);
        await db.execute(sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${f.promiseId}::uuid`);
        const stillLeased=child();
        expect(await stageProgressiveCheckpoint(db,stillLeased,hub)).toMatchObject({kind:'ready'});
        await db.execute(sql`UPDATE sync_sweep_promises SET status='expired',"expiresAt"='2026-01-01' WHERE id=${f.promiseId}::uuid`);

        for (const kind of ['generation','body','unavailable'] as const) {
          wrongGeneration=kind==='generation'; corruptBody=kind==='body'; unavailable=kind==='unavailable';
          const candidate=child();
          // The API maps upstream generation rejection and storage outage to
          // the same 409; neither response is allowed to create an intent.
          expect(await stageProgressiveCheckpoint(db,candidate,hub)).toMatchObject({kind:kind==='body'?'stop_required':'waiting'});
          await expect(lstat(target(candidate))).rejects.toMatchObject({code:'ENOENT'});
          await noPending(candidate);
        }
        wrongGeneration=false; corruptBody=false; unavailable=false;
        const unsafe=child(), outside=join(mediaRoot,'outside');
        await mkdir(outside);
        await symlink(outside,dirname(target(unsafe)));
        expect(await stageProgressiveCheckpoint(db,unsafe,hub)).toMatchObject({kind:'stop_required'});
        expect(await readdir(outside)).toEqual([]);
        const hardlinked=child();
        expect(await stageProgressiveCheckpoint(db,hardlinked,hub)).toMatchObject({kind:'ready'});
        await link(target(hardlinked),join(mediaRoot,'alias'));
        expect(await stageProgressiveCheckpoint(db,hardlinked,hub)).toMatchObject({kind:'stop_required'});

        await db.execute(sql`DELETE FROM progressive_worker_archive_receipts WHERE sim_job_id=${f.executionId}::uuid`);
        const warm=child(), sourcePath=join(mediaRoot,'jobs',f.executionId,'cases',String(a.engine_case_slug),'a0/evidence/engine_evidence.tar.zst');
        const warmReads=engineReads;
        expect(await stageProgressiveCheckpoint(db,warm,hub)).toMatchObject({kind:'waiting'});
        await mkdir(dirname(sourcePath),{recursive:true}); await writeFile(sourcePath,body);
        expect(await stageProgressiveCheckpoint(db,warm,hub)).toMatchObject({kind:'ready'});
        expect(await readFile(sourcePath)).toEqual(body); expect(engineReads).toBe(warmReads);
        await writeFile(sourcePath,Buffer.alloc(body.length));
        expect(await stageProgressiveCheckpoint(db,warm,hub)).toMatchObject({kind:'stop_required'});
        await db.execute(sql`INSERT INTO progressive_worker_archive_receipts(sim_job_id,point_content_signature,brokered_upload_id,receipt)
          VALUES(${f.executionId}::uuid,${point},${upload}::uuid,${JSON.stringify(signed)}::jsonb)`);

        let release!:()=>void;
        downloadGate=new Promise<void>(resolve=>{release=resolve;});
        const slow=child(), priorReads=engineReads;
        try {
          expect(await pollProgressiveCheckpointStage(db,slow,hub)).toMatchObject({kind:'waiting'});
          await vi.waitFor(()=>expect(engineReads).toBe(priorReads+1));
          expect(await pollProgressiveCheckpointStage(db,child(),hub)).toMatchObject({kind:'waiting'});
          // Ordinary executions bypass the stage entirely while the real
          // authenticated transfer is still blocked in the upstream reader.
          expect(await pollProgressiveCheckpointStage(db,producer,hub)).toEqual({kind:'ready',proof:null});
          expect(engineReads).toBe(priorReads+1);
        } finally {
          release(); downloadGate=undefined;
          await vi.waitFor(async()=>expect(await pollProgressiveCheckpointStage(db,slow,hub)).toMatchObject({kind:'ready'}),{timeout:70_000});
        }
        const aborted=new AbortController(); aborted.abort();
        expect(await stageProgressiveCheckpoint(db,child(),hub,aborted.signal)).toMatchObject({kind:'waiting'});
      } finally { await rm(mediaRoot,{recursive:true,force:true}); }
      await db.execute(sql`UPDATE sim_jobs SET status='running' WHERE id=${f.executionId}::uuid`);
      await expect(ordinaryAuthority(db,request)).rejects.toThrow('No unique stopped ordinary source');
      await db.execute(sql`UPDATE sim_jobs SET status='failed' WHERE id=${f.executionId}::uuid`);
      await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=${JSON.stringify({...signed,receiptHmac:'0'.repeat(64)})}::jsonb
        WHERE sim_job_id=${f.executionId}::uuid`);
      await expect(ordinaryAuthority(db,request)).rejects.toThrow('signature');
      await db.execute(sql`UPDATE progressive_worker_archive_receipts SET receipt=${JSON.stringify(signed)}::jsonb
        WHERE sim_job_id=${f.executionId}::uuid`);

      await withOrdinarySource(db,request,async(facts,current,download) => {
        expect(await current()).toEqual(facts);
        const pieces:Uint8Array[]=[];
        for await (const chunk of await download()) pieces.push(chunk);
        expect(Buffer.concat(pieces)).toEqual(body);
      });
      wrongGeneration=true;
      expect((await fetch(url,{headers:{'x-xfoilfoam-solver-token':token}})).status).toBe(409);
      wrongGeneration=false;
      await db.execute(sql`UPDATE registered_remote_solvers SET revoked_at=clock_timestamp() WHERE id=${String(envelope.solverId)}::uuid`);
      expect((await fetch(url,{headers:{'x-xfoilfoam-solver-token':token}})).status).toBe(401);
      await expect(ordinaryAuthority(db,request)).rejects.toThrow();
    } finally {
      env.engineUrl=prior.engineUrl; env.engineControlPlaneToken=prior.engineControlPlaneToken;
      await app.close(); await engine.close();
    }
  },{normalized:false,reportCount:3,serviceAcceptance:'ordinary-original',checkpointArtifacts});
  // An independent session must see the real committed worker, failed attempt
  // and acknowledged physical stop after the transaction-local tables are gone.
  const reader = createClient({max:1});
  try {
    const [persisted] = await reader.sql`SELECT current_database() AS database,
      count(*)::int AS reports, count(r.acknowledged_at)::int AS acknowledged,
      count(*) FILTER (WHERE r.stopped_engine_job_id = j.id::text AND r.sequence = 3)::int AS stops
      FROM sim_jobs j JOIN progressive_worker_reports r ON r.sim_job_id = j.id
      JOIN result_attempts a ON a.sim_job_id = j.id AND a.simulation_preset_revision_id = j.simulation_preset_revision_id
      WHERE j.id = ${executionId}::uuid AND j.request_payload->>'remoteSolver' = 'true'
        AND a.status = 'failed' AND NOT a.valid_for_polar`;
    expect(persisted).toMatchObject({database:process.env.PGDATABASE,reports:3,acknowledged:3,stops:1});
  } finally {
    await reader.sql.end();
  }
},120_000);
