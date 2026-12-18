"""Historical cancellation custody: retain originals; remove only proven time-field copies.

This module intentionally has no whole-job removal operation. The historical
reader still owns the original manifest path even after the hub holds the raw
bundle. Mixed canonical/historical jobs need their own complete custody proof.
"""
import contextlib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import select
import shlex
import stat
import subprocess
import time

BASIS = "cancelled-historical-working-files-v1"
INTENT = "cancelled_historical_working_files.intent.json"
DONE = "cancelled_historical_working_files.complete.json"
SHA = re.compile(r"[a-f0-9]{64}\Z")
DEPENDENCIES = ('closed_progressive_retention.py', 'evidence_store.py', 'evidence_runtime.py')


def fence(query, hub):
    # Fence inserts as well as existing owners. A new continuation, upload or
    # checkpoint must not race the read/verify/unlink interval.
    tables = ['sim_jobs', 'sync_sweep_promises', 'progressive_cfd_attempts',
              'progressive_cfd_budget_extensions', 'progressive_cfd_evidence', 'progressive_cfd_units',
              'progressive_work', 'sim_campaigns', 'result_attempts',
              'results', 'result_media', 'result_media_repairs', 'solver_evidence_artifacts',
              'remote_asset_references', 'field_render_cache', 'solver_evidence_incomplete_quarantines',
              'solver_evidence_orphan_quarantines', 'sim_urans_requests', 'sim_urans_verify_queue',
              'progressive_cfd_recovery_plans', 'result_interpretation_recovery_actions']
    tables += (['progressive_remote_dispatches', 'progressive_remote_reports',
                'progressive_remote_report_sources', 'progressive_cfd_execution_stops',
                'registered_remote_solvers', 'calculation_epochs', 'progressive_generations',
                'progressive_historical_raw_archives', 'sync_brokered_evidence_uploads',
                'progressive_remote_evidence_receipts', 'progressive_remote_diagnostic_receipts'] if hub else
               ['sync_api_settings', 'progressive_worker_submission_intents', 'progressive_worker_reports',
                'progressive_worker_evidence_attempts', 'progressive_worker_hub_receipts',
                'progressive_worker_archive_receipts', 'progressive_worker_archive_deliveries',
                'progressive_worker_archive_reclaims', 'progressive_worker_report_conflicts',
                'progressive_worker_evidence_delivery_claims'])
    query('LOCK TABLE ' + ','.join(sorted(tables)) + ' IN SHARE MODE NOWAIT')


def require(value, reason):
    if not value:
        raise ValueError(reason)


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def owner_sql(n, pairs, hub):
    """Use the same epoch, continuation and unspent-checkpoint authority as ordinary retirement."""
    shared = n["N"]
    if hub:
        join = "JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id JOIN sync_sweep_promises p ON p.id=d.promise_id"
        role = f"""j.status IN ('cancelled','failed') AND j.campaign_id='{shared['CAMPAIGN']}'
          AND d.solver_id='{shared['SOLVER']}' AND d.content_signature=c.signature
          AND d.envelope#>>'{{scope,executionId}}'=j.id::text
          AND d.envelope#>>'{{scope,epochId}}'='{shared['CURRENT']}'
          AND d.envelope#>>'{{scope,generationId}}'='{n['GENERATION']}'
          AND EXISTS(SELECT FROM calculation_epochs WHERE current AND id='{shared['CURRENT']}')
          AND EXISTS(SELECT FROM progressive_generations WHERE id='{n['GENERATION']}'
              AND campaign_id=j.campaign_id AND epoch_id='{shared['CURRENT']}' AND status='active' AND NOT benchmark_only)
          AND j.completed_cases=(SELECT count(*) FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
          AND NOT EXISTS(SELECT FROM progressive_remote_evidence_receipts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_remote_diagnostic_receipts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text)
          AND {n['retained_checkpoint_sql']()}"""
    else:
        join = """JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
          JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'"""
        role = f"""j.status='cancelled' AND j.\"ingestedAt\" IS NOT NULL
          AND i.assignment_signature=c.signature AND j.request_payload->>'remoteSolver'='true'
          AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{shared['CURRENT']}'
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{n['GENERATION']}'
          AND EXISTS(SELECT FROM sync_api_settings settings WHERE settings.id=1
              AND settings.remote_solver_registered_id='{shared['SOLVER']}'
              AND settings.upstream_base_url=j.request_payload->>'upstreamBaseUrl'
              AND settings.upstream_base_url=p.source_base_url)
          AND j.completed_cases=(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims h WHERE h.sim_job_id=j.id AND h.claim_expires_at>now())
          AND NOT EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id
              AND (w.acknowledged_at IS NULL OR w.assignment_signature IS DISTINCT FROM c.signature))
          AND (SELECT count(*) FROM progressive_worker_reports w WHERE w.sim_job_id=j.id
              AND w.stopped_engine_job_id=j.id::text AND w.assignment_signature=c.signature)=1
          AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions h
              LEFT JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=h.source_attempt_token
              LEFT JOIN result_attempts source ON source.id=receipt.result_attempt_id
              WHERE h.source_engine_job_id=j.id::text OR source.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
              AND (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text
                OR a.status IS DISTINCT FROM 'failed' OR a.valid_for_polar IS NOT FALSE))"""
    return f"""WITH chosen(id,signature) AS {n['selection'](pairs)}
      SELECT j.id,j.engine_state,j.completed_cases,p.id FROM chosen c JOIN sim_jobs j ON j.id=c.id {join}
      WHERE {role} AND j.engine_job_id=j.id::text AND j.engine_state IN ('cancelled','failed')
        AND j.completed_cases BETWEEN 1 AND 64 AND j.\"finishedAt\" IS NOT NULL AND j.ingest_lease_token IS NULL
        AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at<=now())
        AND p.registered_solver_id='{shared['SOLVER']}' AND p.status IN ('cancelled','expired')
        AND {n['released_child_sql']("o.request_payload#>>'{engineRequest,continue_from,engine_job_id}'")}
        AND {n['released_child_sql']("o.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'")}
        AND NOT EXISTS(SELECT FROM sim_jobs o WHERE o.id<>j.id AND o.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM results r WHERE (r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
          AND (r.sim_job_id IS DISTINCT FROM j.id OR r.engine_job_id IS DISTINCT FROM j.id::text
            OR NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND a.engine_job_id=j.id::text
              AND a.result_id=r.id AND a.engine_case_slug IS NOT DISTINCT FROM r.engine_case_slug
              AND a.aoa_deg=r.aoa_deg)))
        AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND a.result_id IS NOT NULL
          AND NOT EXISTS(SELECT FROM results r WHERE r.id=a.result_id))
        AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
        AND NOT COALESCE(j.strip_report ?| ARRAY['workerRetirement','historicalRawFiles','terminalRanks',
            'postCloseRanks','closedProcessorFileRead','closedProgressiveSiblingFiles'],false)
        AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.sim_job_id=j.id OR q.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.sim_job_id=j.id OR q.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM result_media m WHERE m.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.id::text)
          OR m.storage_key LIKE 'jobs/'||j.id::text||'/%')
        AND NOT EXISTS(SELECT FROM result_media_repairs m WHERE m.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND m.completed_at IS NULL)
        AND NOT EXISTS(SELECT FROM solver_evidence_artifacts a WHERE
          (a.sim_job_id=j.id OR a.engine_job_id=j.id::text) AND
          (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text OR
            NOT EXISTS(SELECT FROM result_attempts owner WHERE owner.id=a.result_attempt_id AND owner.sim_job_id=j.id)))
        AND NOT EXISTS(SELECT FROM field_render_cache f WHERE f.storage_key LIKE 'jobs/'||j.id::text||'/%')
        AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.latest_result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','running'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans r WHERE r.parent_job_id=j.id)
        AND NOT EXISTS(SELECT FROM sim_urans_requests r WHERE r.continue_from_result_id IN
          (SELECT id FROM results WHERE sim_job_id=j.id OR engine_job_id=j.id::text)
          AND r.state IN ('pending','submitted','running','ingesting'))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions r WHERE r.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND r.requested_action='continue_exact_case'
          AND r.state IN ('pending','routing','routed','waiting','blocked'))
      ORDER BY j.id FOR UPDATE OF j NOWAIT"""


def rows_sql(n, pairs, hub, expected=None):
    prefix = f"WITH chosen(id,signature) AS {n['selection'](pairs)} "
    if hub:
        return prefix + """SELECT h.sim_job_id,jsonb_build_object('historicalRaw',to_jsonb(h),
          'case',s.case_slug,'alpha',s.aoa_deg,'stop',stop.proof)
          FROM chosen c JOIN progressive_historical_raw_archives h ON h.sim_job_id=c.id AND h.assignment_signature=c.signature
          JOIN progressive_remote_dispatches d ON d.sim_job_id=c.id AND d.promise_id=h.promise_id
            AND d.solver_id=h.solver_id AND d.content_signature=h.assignment_signature
          JOIN registered_remote_solvers owner ON owner.id=h.solver_id AND owner.instance_id=h.source_instance_id AND owner.revoked_at IS NULL
          JOIN progressive_remote_reports r ON (r.sim_job_id,r.sequence,r.content_signature)=(h.sim_job_id,h.sequence,h.report_signature)
          JOIN progressive_remote_report_sources s ON (s.sim_job_id,s.sequence,s.point_content_signature)=(h.sim_job_id,h.sequence,h.point_content_signature)
          JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=c.id AND stop.engine_job_id=c.id::text AND stop.proof_signature=h.stop_signature
          ORDER BY h.sim_job_id,h.point_content_signature FOR SHARE OF h,d,owner,r,s,stop NOWAIT"""
    exact = ''
    if expected is not None:
        entries = []
        for job, group in expected.items():
            require(n['UUID'].fullmatch(job), 'invalid historical report execution')
            for entry in group[3]:
                h = entry['historicalRaw']
                require(type(h['sequence']) is int and 0 < h['sequence'] <= 2**53-1
                        and SHA.fullmatch(h['point_content_signature']), 'invalid historical report selector')
                entries.append(f"('{job}'::uuid,{h['sequence']}::bigint,'{h['point_content_signature']}')")
        require(entries, 'empty historical report selection')
        exact = " AND (e.sim_job_id,e.sequence,e.point_content_signature) IN (VALUES " + ','.join(entries) + ')'
    return prefix + """SELECT a.sim_job_id,jsonb_build_object('attempt',a.id,'result',a.result_id,
          'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
          'point',e.point_content_signature,'seq',e.sequence,'report',w.content_signature,
          'artifacts',(SELECT jsonb_agg(jsonb_build_object('kind',f.kind,'storage_key',f.storage_key,
            'byte_size',f.byte_size,'sha256',f.sha256,'mime_type',f.mime_type,'metadata',f.metadata) ORDER BY f.storage_key,f.kind)
            FROM solver_evidence_artifacts f WHERE f.result_attempt_id=a.id
              AND f.sim_job_id=a.sim_job_id AND f.engine_job_id=a.engine_job_id
              AND f.engine_case_slug=a.engine_case_slug AND f.result_id IS NOT DISTINCT FROM a.result_id))
          FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id AND a.engine_job_id=c.id::text
          JOIN progressive_worker_evidence_attempts e ON e.sim_job_id=c.id AND e.result_attempt_id=a.id""" + exact + """
          JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence=e.sequence
            AND w.assignment_signature=c.signature AND w.acknowledged_at IS NOT NULL
          WHERE NOT EXISTS(SELECT FROM solver_evidence_artifacts f WHERE f.result_attempt_id=a.id AND
            (f.sim_job_id IS DISTINCT FROM a.sim_job_id OR f.engine_job_id IS DISTINCT FROM a.engine_job_id
             OR f.engine_case_slug IS DISTINCT FROM a.engine_case_slug OR f.result_id IS DISTINCT FROM a.result_id))
          ORDER BY a.sim_job_id,a.id,e.sequence FOR SHARE OF a,e,w NOWAIT"""


def snapshot(n, query, pairs, hub, expected=None):
    ready = {}
    for row in query(owner_sql(n, pairs, hub)):
        job, engine, count, promise = row.split("|")
        require(job not in ready, "ambiguous historical owner")
        ready[job] = [engine, int(count), promise, []]
    if ready:
        for row in query(rows_sql(n, [p for p in pairs if p[0] in ready], hub, expected)):
            job, item = row.split("|", 1)
            ready[job][3].append(json.loads(item))
    held = {}
    for job, _ in pairs:
        group = ready.get(job)
        rows = group[3] if group else []
        keys = [r['historicalRaw']['point_content_signature'] if hub else r['attempt'] for r in rows]
        if group is None or len(rows) != group[1] or len(set(keys)) != len(rows):
            held[job] = "historical-hub-ownership-or-inventory" if hub else "historical-worker-ownership-or-inventory"
            ready.pop(job, None)
    return ready, held


# Use the existing signed-report resolver and exact-generation GCS contract.
# Credentials stay in the hub process. Return the original signed point for
# comparison with local history; canonical CFD results are never created.
AUTHORITY = r'''
import {readFileSync} from 'node:fs';
import {createClient,prepareProgressiveRemoteEvidence,analysisContentHash,validateProgressiveExecutionStopProof} from '@aerodb/db';
import {pinExactGcsGeneration} from '@aerodb/core/gcs-exact-generation';
import {installApiReportArchiveReader} from './src/progressive-report-archive-reader.ts';
import {verifiedProgressiveReportMember} from '@aerodb/db/progressive-report-reader';
import {verifyRetainedReportGeneration} from './src/progressive-report-archive-reader.ts';
import {brokerArchiveStorage,stageBrokerArchive} from './src/report-archive-broker.ts';
const groups=JSON.parse(readFileSync(0,'utf8')), result={}, client=brokerArchiveStorage();
const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if(!bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE!=='hub') throw Error('hub required');
const {db,sql}=createClient({max:1});
const must=(v,s)=>{if(!v)throw Error(s)};
await installApiReportArchiveReader();
try {
 for(const [job,group] of Object.entries(groups)) {
  result[job]=[];
  for(const entry of group[3]) {
   const h=entry.historicalRaw;
   validateProgressiveExecutionStopProof(entry.stop);
   must(entry.stop.job_id===job && analysisContentHash(entry.stop)===h.stop_signature,'stop changed');
   const source=await prepareProgressiveRemoteEvidence(db,{engineJobId:job,solverId:h.solver_id,
     promiseId:h.promise_id,engineCaseSlug:entry.case,aoaDeg:entry.alpha,
     progressiveEvidence:{sequence:h.sequence,reportContentSignature:h.report_signature,pointContentSignature:h.point_content_signature}});
   must(source && source.envelope.contentSignature===h.assignment_signature,'signed owner changed');
   const member=verifiedProgressiveReportMember(source.report);
   if(member) await verifyRetainedReportGeneration(member.identity);
   const f=pinExactGcsGeneration(client.bucket(bucket).file(h.object_key),h.generation),[m]=await f.getMetadata();
   const expected={'airfoilfoam-schema-version':'1',format:'tar+zstd','stored-sha256':h.stored_sha256,
    'stored-size':String(h.stored_bytes),'tar-sha256':h.tar_sha256,'tar-size':String(h.tar_bytes),
    'manifest-sha256':h.manifest_sha256,'manifest-size':String(h.manifest_bytes),
    'zstd-level':String(h.zstd_level),'bundled-file-count':String(h.bundled_file_count)};
   must(h.bucket===bucket && m.generation===h.generation && m.size===String(h.stored_bytes) &&
    m.crc32c===h.crc32c && !m.timeDeleted && !m.contentEncoding && m.contentType==='application/zstd' &&
    Object.keys(m.metadata??{}).length===Object.keys(expected).length &&
    Object.entries(expected).every(([k,v])=>m.metadata[k]===v),'historical generation changed');
   const staged=await stageBrokerArchive(f.createReadStream({validation:'crc32c',decompress:false}),
    {sha256:h.stored_sha256,byteSize:h.stored_bytes},h.crc32c,1024**3);
   await staged.remove();
   result[job].push({...entry,signedPoint:source.point,polar:{chord:source.polar.chord,speed:source.polar.speed,
    reynolds:source.polar.reynolds,mach:source.polar.mach??null}});
  }
 }
 console.log(JSON.stringify(result));
} finally {await sql.end();}
'''

WORKER_AUTHORITY = r'''
import {readFileSync} from 'node:fs';
import {createClient,registeredWorkerArchiveOwner} from '@aerodb/db';
import {assertRegisteredCheckpointReleased} from './apps/sweeper/src/registered-retention-owner.ts';
import {assertWorkingPathsUnreferenced} from './apps/sweeper/src/closed-progressive-retention.ts';
const q=JSON.parse(readFileSync(0,'utf8')), {db,sql}=createClient({max:1});
try {
 const owner=await registeredWorkerArchiveOwner(db,q.job);
 if(owner.envelope.contentSignature!==q.assignment) throw Error('registered assignment changed');
 const released=await assertRegisteredCheckpointReleased(db,q.job,AbortSignal.timeout(55000),{historical:true});
 if(released!==q.assignment) throw Error('registered checkpoint owner changed');
 await assertWorkingPathsUnreferenced(db,q.job,q.paths);
 console.log(JSON.stringify({assignment:released,unreferenced:true}));
} finally {await sql.end();}
'''


def read_line(stream, deadline):
    value = bytearray()
    while True:
        left = deadline - time.monotonic()
        require(left > 0 and select.select([stream], [], [], left)[0], 'historical proof deadline')
        block = os.read(stream.fileno(), 65536)
        require(block, 'historical proof interrupted')
        value.extend(block)
        require(len(value) <= 32 * 1024**2, 'historical proof exceeded bound')
        if b'\n' in value:
            line, _, rest = value.partition(b'\n')
            require(not rest, 'unexpected historical proof frame')
            return json.loads(line)


def match(job, assignment, hub, worker):
    require(hub[1:3] == worker[1:3], "historical count or promise changed")
    signed = {e['historicalRaw']['point_content_signature']: e for e in hub[3]}
    require(len(signed) == hub[1] == len(worker[3]), "historical source inventory changed")
    proofs = []
    seen = set()
    for local in worker[3]:
        entry = signed.pop(local['point'], None)
        require(entry is not None, "unmatched historical attempt")
        h, point = entry['historicalRaw'], entry['signedPoint']
        key = (local['case'], local['alpha'])
        require(key not in seen and h['sim_job_id'] == job and h['assignment_signature'] == assignment
                and h['promise_id'] == worker[2] and h['sequence'] == local['seq']
                and h['report_signature'] == local['report'] and entry['case'] == local['case']
                and entry['alpha'] == local['alpha'] and point['method_key'] == local['method']
                and point['case_slug'] == local['case'] and point['aoa_deg'] == local['alpha']
                and point.get('converged') is False
                and not any(point.get(k) for k in ('images', 'mean_images', 'video')),
                "historical attempt identity changed")
        seen.add(key)
        artifacts = local['artifacts']
        require(type(artifacts) is list and artifacts, "historical artifacts missing")
        manifests = [f for f in artifacts if f['kind'] == 'manifest']
        bundles = [f for f in artifacts if f['kind'] == 'engine_bundle']
        require(len(manifests) == len(bundles) == 1, "historical archive binding ambiguous")
        mf, bundle = manifests[0], bundles[0]
        directory = str(PurePosixPath(mf['storage_key']).parent)
        prefix = f'jobs/{job}/'
        require(directory.startswith(prefix) and directory.endswith('/evidence')
                and directory.startswith(prefix + 'cases/' + local['case'] + '/')
                and mf['storage_key'] == directory + '/evidence_manifest.json'
                and bundle['storage_key'] == directory + '/engine_evidence.tar.zst'
                and (mf['sha256'], mf['byte_size']) == (h['manifest_sha256'], h['manifest_bytes'])
                and (bundle['sha256'], bundle['byte_size']) == (h['stored_sha256'], h['stored_bytes']),
                "historical archive binding changed")
        meta = bundle['metadata']
        evidence_base = directory.removeprefix(prefix + 'cases/' + local['case'] + '/')
        require(meta['uncompressedTarSha256'] == h['tar_sha256'] and meta['uncompressedTarByteSize'] == h['tar_bytes']
                and meta['bundledFileCount'] == h['bundled_file_count'] and meta['zstdLevel'] == h['zstd_level']
                and meta['evidenceBase'] == evidence_base and mf['metadata']['evidenceBase'] == evidence_base
                and meta['archiveFormat'] == 'tar+zstd' and meta['compression'] == 'zstd'
                and meta['storageBackend'] == 'volume' and meta['localEvidenceDisposition'] == 'volume'
                and mf['mime_type'] == 'application/json' and bundle['mime_type'] == 'application/zstd',
                "historical archive metadata changed")
        catalog = '\n'.join(sorted(f"{f['kind']}\t{f['storage_key']}\t{f['byte_size']}\t{f['sha256']}" for f in artifacts))
        proofs.append(dict(directory=directory[len(prefix):], catalogSha256=hashlib.sha256(catalog.encode()).hexdigest(),
                           manifestSha256=h['manifest_sha256'], manifestByteSize=h['manifest_bytes'],
                           generation=h['generation'], historicalRaw=h, signedPoint=point, polar=entry['polar'],
                           **({'regime': 'urans'} if local['method'] == 'openfoam.urans' else {})))
    require(not signed, "unmatched historical custody")
    return sorted(proofs, key=lambda p: p['directory'])


def native(root, engine, proofs, authority, expected=None, dependencies=None, lock_identity=None, guard=None):
    """Read and authenticate the whole job before the first unlink; retain every original."""
    from airfoilfoam import closed_progressive_retention as c
    from airfoilfoam.evidence_runtime import _atomic_create_json
    from airfoilfoam.evidence_store import _size_and_sha256

    deadline = time.monotonic() + 120
    require(dependencies is not None and set(dependencies) == set(DEPENDENCIES), 'historical verifier source is unpinned')
    for name in DEPENDENCIES:
        path = Path(c.__file__).with_name(name)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == dependencies[name], 'historical verifier source changed')
    require(root.resolve(strict=True) == root and root.is_dir(), "unsafe historical root")
    require(lock_identity is not None and set(lock_identity) == {'.execute.lock', '.publication.lock'}, 'historical lock identity missing')
    def check_locks():
        for name, identity in lock_identity.items():
            st = (root / name).lstat()
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and [st.st_dev, st.st_ino] == identity,
                    'historical execution lock changed')
    check_locks()
    require(c._json(root / 'request.json', 8 * 1024**2)['execution_id'] == root.name, 'historical request changed')
    state = c._json(root / 'status.json', 1024**2)
    require(state['job_id'] == root.name and state['state'] == engine
            and state['active_pids'] == [] and state['completed_cases'] == len(proofs), "historical engine unsettled")
    result = c._json(root / 'result.json', 192 * 1024**2)
    require(result['job_id'] == root.name and result['state'] == engine, "historical result changed")
    remaining = {p['directory']: p for p in proofs}
    seen = set()
    for polar in result['polars']:
        for point in (polar.get('points') or []) + (polar.get('attempts') or []):
            key = (point['case_slug'], point['aoa_deg'])
            source = next((p for p in proofs if (p['signedPoint']['case_slug'], p['signedPoint']['aoa_deg']) == key), None)
            require(source is not None and point == source['signedPoint']
                    and {k: polar.get(k) for k in ('chord', 'speed', 'reynolds', 'mach')} == source['polar'],
                    "local result differs from signed historical report")
            seen.add(source['directory'])
    require(seen == set(remaining), "historical report missing from local result")
    # This existing verifier streams every tar.zst to EOF, authenticates every
    # member, and rejects unregistered archives, forensic files and local media.
    c._historical_inventory(root, proofs, None, None, False, {})
    reported = c._result_manifests(root)
    candidates = {}
    for proof in proofs:
        directory = PurePosixPath(proof['directory'])
        folder = root / directory
        data = (folder / 'evidence_manifest.json').read_bytes()
        _, post, members = c._checked_point_manifest(root, directory, proof, reported[proof['directory']], None,
            data, proof['historicalRaw']['stored_bytes'], proof['historicalRaw']['stored_sha256'])
        h = proof['historicalRaw']
        member_set = [(m['path'], m['sha256'], m['byteSize']) for m in members]
        member_set.append(('evidence_manifest.json', hashlib.sha256(data).hexdigest(), len(data)))
        member_hash = hashlib.sha256()
        for name, sha, size in sorted(member_set):
            member_hash.update(f'{name}\0{sha}\0{size}\n'.encode())
        require(len(members) == h['bundled_file_count'] and member_hash.hexdigest() == h['manifest_set_sha256'],
                'historical manifest member-set changed')
        for member in members:
            parts = PurePosixPath(member['path']).parts
            # Report/force/log history and originals never enter this plan.
            if len(parts) < 3 or parts[0] != 'time_directories' or c._time(parts[1]) <= 0 or parts[2] == 'uniform':
                continue
            path = root / post / PurePosixPath(*parts[1:])
            if not os.path.lexists(path):
                continue
            st = path.lstat()
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and path.resolve(strict=True) == path,
                    "shared or redirected historical working field")
            require(_size_and_sha256(path) == (member['byteSize'], member['sha256']), "historical working field changed")
            name = path.relative_to(root).as_posix()
            item = [name, member['byteSize'], member['sha256']]
            require(name not in candidates or candidates[name] == item, "ambiguous historical working field")
            candidates[name] = item
    # Any other archive, including a sibling with a different spelling, blocks
    # the complete job. Authentication of one archive never covers another.
    allowed = {p['directory'] + '/engine_evidence.tar.zst' for p in proofs}
    for path in root.rglob('*'):
        if re.search(r'\.tar(?:\..*)?$|\.(?:tgz|tbz2?|txz|tzst|zip|7z|rar)$', path.name, re.I):
            require(path.relative_to(root).as_posix() in allowed, "extra historical archive")
    saved = c._json(root / INTENT, 32 * 1024**2) if (root / INTENT).exists() else None
    rows = saved['workingFiles'] if saved is not None else sorted(candidates.values())
    require(len({r[0] for r in rows}) == len(rows) and all(candidates.get(r[0]) == r for r in rows if r[0] in candidates)
            and set(candidates) <= {r[0] for r in rows}, "historical working inventory changed")
    plan = dict(version=1, basis=BASIS, job=root.name, authority=authority, workingFiles=rows,
                proofs=digest(proofs), files=len(rows), bytes=sum(r[1] for r in rows))
    plan['plan'] = digest(plan)
    require(saved is None or saved == plan, "different historical working intent")
    done = c._json(root / DONE, 32 * 1024**2) if (root / DONE).exists() else None
    require(done is None or done == dict(plan, state='complete') and not candidates, "historical completion changed")
    if expected is None:
        return plan
    require(SHA.fullmatch(expected) and expected == plan['plan'], "historical preview changed")
    require(callable(guard) and guard(plan) is True, 'historical registered authority not affirmed')
    # Prove every candidate again before writing the immutable intent or unlinking.
    for name, size, sha in candidates.values():
        require(_size_and_sha256(root / name) == (size, sha), "historical working field changed")
    check_locks()
    require(time.monotonic() < deadline, 'historical proof deadline')
    if saved is None:
        _atomic_create_json(root / INTENT, plan)
    for name in sorted(candidates):
        require(time.monotonic() < deadline, 'historical proof deadline')
        (root / name).unlink()
    for parent in {str((root / name).parent) for name in candidates}:
        fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    if done is None:
        _atomic_create_json(root / DONE, dict(plan, state='complete'))
    return plan


def remote(n, code, dependencies, pairs, hub, plans):
    n['check_volume']()
    result, held = {}, {}
    with n['database'](False) as query:
        query('BEGIN')
        fence(query, False)
        transaction, = query('SELECT txid_current()::text')
        worker, held = snapshot(n, query, pairs, False, hub)
        live = n['N']['in_use'](n['VOLUME'])
        for job, assignment in pairs:
            if job not in worker:
                continue
            try:
                require(job not in live, 'historical execution in use')
                proofs = match(job, assignment, hub[job], worker[job])
                root, sub = n['position'](n['VOLUME'], job)
                mount = subprocess.check_output(['docker','inspect','--format',
                    '{{range .Mounts}}{{if eq .Destination "/data/airfoilfoam"}}{{.Source}}{{end}}{{end}}',
                    'hz-solver2-worker-1'], text=True).strip()
                require(mount == str(n['VOLUME']), 'historical worker volume changed')
                with contextlib.ExitStack() as locks:
                    for path in (sub / '.submission.lock', root / '.execute.lock', root / '.publication.lock'):
                        locks.enter_context(n['N']['locked'](path))
                    require(n['N']['stable_read'](sub / '.submission-accepted.json', job)['state'] == 'accepted', 'acceptance missing')
                    if worker[job][0] == 'cancelled':
                        require(n['N']['stable_read'](sub / '.submission-cancelled.json', job)['state'] == 'cancelled', 'cancellation missing')
                    authority = digest([BASIS, job, assignment, hub[job], worker[job], dependencies, hashlib.sha256(code.encode()).hexdigest()])
                    require(query('SELECT txid_current_if_assigned()::text') == [transaction], 'lost historical worker ownership')
                    boot = """import json,sys
from pathlib import Path
sys.path.insert(0,'/app/src')
q=json.loads(sys.stdin.readline());m={};exec(q['code'],m)
def guard(plan):
 print(json.dumps({'op':'plan','plan':plan}),flush=True)
 reply=m['read_line'](sys.stdin.buffer,m['time'].monotonic()+65)
 return reply=={'plan':plan['plan'],'authorized':True}
item=m['native'](Path(q['root']),q['engine'],q['proofs'],q['authority'],q['expected'],q['dependencies'],q['locks'],guard)
print(json.dumps({'op':'result','result':item}),flush=True)
"""
                    identities = {name: [st.st_dev, st.st_ino] for name in ('.execute.lock', '.publication.lock')
                                  for st in [(root / name).lstat()]}
                    payload = dict(code=code, root='/data/airfoilfoam/jobs/' + job, engine=worker[job][0],
                                   proofs=proofs, authority=authority, expected=plans[job] if plans is not None else None,
                                   dependencies=dependencies, locks=identities)
                    cmd = ['docker', 'exec', '-i', 'hz-solver2-worker-1', 'python', '-IB', '-c', boot]
                    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
                        try:
                            proc.stdin.write((encode(payload)+'\n').encode()); proc.stdin.flush()
                            response = read_line(proc.stdout, time.monotonic()+125)
                            if plans is not None:
                                require(response['op'] == 'plan' and response['plan']['plan'] == plans[job], 'historical plan challenge changed')
                                require(query('SELECT txid_current_if_assigned()::text') == [transaction], 'lost historical worker ownership')
                                auth = dict(job=job, assignment=assignment, paths=[r[0] for r in response['plan']['workingFiles']])
                                auth_cmd = ['docker','exec','-i','-w','/app','hz-solver2-sweeper-1','node','--import','tsx','--input-type=module','-e',WORKER_AUTHORITY]
                                checked = subprocess.run(auth_cmd,input=encode(auth),text=True,stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL,timeout=60,check=True)
                                require(json.loads(checked.stdout) == dict(assignment=assignment,unreferenced=True), 'historical registered owner differs')
                                require(query('SELECT txid_current_if_assigned()::text') == [transaction], 'lost historical worker ownership')
                                proc.stdin.write((encode(dict(plan=plans[job],authorized=True))+'\n').encode()); proc.stdin.flush()
                                response = read_line(proc.stdout, time.monotonic()+30)
                            require(response['op'] == 'result', 'historical native result missing')
                            item = response['result']
                            require(proc.wait(timeout=10) == 0, 'historical native verification failed')
                        finally:
                            if proc.poll() is None:
                                proc.kill(); proc.wait(timeout=10)
                    require(query('SELECT txid_current_if_assigned()::text') == [transaction], 'lost historical worker ownership')
                    require(item['job'] == job and item['authority'] == authority and item['plan'] == digest({k:v for k,v in item.items() if k != 'plan'}),
                            'historical native receipt changed')
                    if plans is not None:
                        # The originals and all evidence/report/binding tables are left intact.
                        value = encode(dict(item, state='complete'))
                        require("'" not in value, 'invalid historical receipt')
                        require(query(f"UPDATE sim_jobs SET strip_report=COALESCE(strip_report,'{{}}'::jsonb)||jsonb_build_object('historicalCancelledWorkingFiles','{value}'::jsonb) WHERE id='{job}' RETURNING id") == [job], 'historical receipt not recorded')
                    result[job] = [item['plan'], item['bytes'], item['files']]
            except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as exc:
                held[job] = str(exc)[:65] if type(exc) is ValueError else type(exc).__name__
        query('COMMIT' if plans is not None else 'ROLLBACK')
    print(encode(dict(ok=result, held=held)), flush=True)


def controller(n, code, source, values, discard):
    repo = Path(n['__file__']).resolve().parents[2]
    dependencies = {name: hashlib.sha256((repo / 'src/airfoilfoam' / name).read_bytes()).hexdigest() for name in DEPENDENCIES}
    if discard is None:
        pairs, plans = n['roster'](values), None
    else:
        require(all(len(v) == 3 and SHA.fullmatch(v[2]) for v in values) and digest(sorted(values)) == discard,
                'exact historical reviewed plan required')
        pairs = n['roster']([v[:2] for v in values])
        plans = {v[0]: v[2] for v in values}
    all_ready = {}
    # A small bounded group keeps both database ownership leases alive during
    # signed-report and complete archive verification. No admission bypass.
    for pair in pairs:
        job = pair[0]
        with n['database'](True) as query:
            query('BEGIN')
            try:
                fence(query, True)
                tx, = query('SELECT txid_current()::text')
                hub, held = snapshot(n, query, [pair], True)
                if hub:
                    command = ['docker', 'exec', '-i', '-w', '/app/apps/api', 'app-node-api-1',
                               'node', '--import', 'tsx', '--input-type=module', '-e', AUTHORITY]
                    proc = subprocess.run(n['N']['ssh']('airfoils.pro') + [shlex.join(command)], input=encode(hub),
                        text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=60, check=True)
                    checked = json.loads(proc.stdout)
                    require(set(checked) == {job} and len(checked[job]) == hub[job][1], 'historical hub proof incomplete')
                    hub[job][3] = checked[job]
                    require(query('SELECT txid_current_if_assigned()::text') == [tx], 'lost historical hub ownership')
                    boot = source + '\nH={};exec(' + repr(code) + ',H);H["remote"](globals(),' + repr(code) + ',' + repr(dependencies) + ',*json.loads(' + repr(encode([[pair],hub,plans])) + '))\n'
                    proc = subprocess.run(n['N']['ssh']('hz-solver2') + ['ionice -c3 nice -n19 python3 -IB -'],
                        input=boot, text=True, stdout=subprocess.PIPE, timeout=170, check=True)
                    require(query('SELECT txid_current_if_assigned()::text') == [tx], 'lost historical hub ownership')
                    out = json.loads(proc.stdout)
                    require(set(out['ok']).isdisjoint(out['held']) and set(out['ok']) | set(out['held']) == {job}, 'historical worker response incomplete')
                    all_ready.update(out['ok'])
                    print(encode(out), flush=True)
                else:
                    print(encode(dict(ok={}, held=held)), flush=True)
            finally:
                query('ROLLBACK')
    print(encode(dict(count=len(all_ready), mode='historical-working-files',
                      sha=digest([[j,s,all_ready[j][0]] for j,s in pairs if j in all_ready]))), flush=True)
