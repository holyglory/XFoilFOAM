#!/usr/bin/env python3
"""Explicit ordinary archive restoration and a leased, nonce-bound local checkpoint proof.

Uses the existing registered ordinary upload and assignment APIs. Historical
restoration is deliberately separate. prove-local never retrieves an archive.
"""
from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import selectors
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ARCHIVE = 'engine_evidence.tar.zst'
SIDECARS = ('brokered_hub_binding.database.json', 'brokered_local_reclaim.intent.json', 'brokered_local_reclaim.json')
SHA = re.compile(r'[a-f0-9]{64}')
UUID = re.compile(r'[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}')
FRAME = 2 * 1024**2
LEASE_SECONDS = 120


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def read_regular(path, limit):
    require(path.resolve(strict=True) == path, 'Redirected original metadata')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and 0 < st.st_size <= limit, 'Unsafe original metadata')
        raw = stream.read(st.st_size + 1)
        now = path.lstat()
        require(len(raw) == st.st_size and os.path.samestat(st, now) and st.st_ctime_ns == now.st_ctime_ns,
                'Original metadata changed while reading')
        return raw


def archive_identity(path):
    import google_crc32c
    sha, crc = hashlib.sha256(), google_crc32c.Checksum()
    require(path.resolve(strict=True) == path, 'Archive path is linked')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, 'Archive is not a private regular file')
        for block in iter(lambda: stream.read(1024**2), b''):
            sha.update(block)
            crc.update(block)
        now = path.lstat()
        require(os.path.samestat(st, now) and st.st_ctime_ns == now.st_ctime_ns, 'Archive changed during authentication')
    return (sha.hexdigest(), st.st_size, base64.b64encode(crc.digest()).decode()), st


def sidecar_object(value, fields, label):
    require(isinstance(value, dict), f'Invalid ordinary sidecar {label}: expected an object')
    missing = [field for field in fields if field not in value]
    require(not missing, f'Invalid ordinary sidecar {label}: missing required fields {missing}')
    return value


def sidecar_receipt_shape(value, expected, label):
    """Check nested receipt types against authenticated authority before equality.

    In particular, Python bool/number equality must not disguise a malformed
    JSON field. Exact receipt identity is still checked by the custody guard.
    """
    if isinstance(expected, dict):
        sidecar_object(value, expected, label)
        for key, child in expected.items():
            sidecar_receipt_shape(value[key], child, f'{label}.{key}')
    elif isinstance(expected, list):
        require(isinstance(value, list) and len(value) == len(expected),
                f'Invalid ordinary sidecar {label}: expected the receipt array shape')
        for index, child in enumerate(expected):
            sidecar_receipt_shape(value[index], child, f'{label}[{index}]')
    else:
        if type(expected) in (int, float):
            valid = type(value) in (int, float) and (type(value) is int or math.isfinite(value))
        else:
            valid = type(value) is type(expected)
        require(valid, f'Invalid ordinary sidecar {label}: unexpected receipt value type')


def ordinary_sidecars(raws, receipt):
    rows = []
    required = (('state', 'authorization'), ('authorization', 'paths', 'plannedPathCount'),
                ('state', 'authorization', 'deletedPaths', 'intentSha256'))
    for name, fields in zip(SIDECARS, required):
        def invalid_constant(_value):
            raise ValueError('non-finite JSON value')
        try:
            row = json.loads(raws[name], parse_constant=invalid_constant)
            # Also reject overflowed JSON numbers anywhere in the document,
            # before canonical intent hashing or nested custody comparisons.
            encoded(row)
        except (ValueError, RecursionError) as exc:
            raise ValueError(f'Invalid ordinary sidecar {name}: invalid JSON') from exc
        sidecar_object(row, fields, name)
        auth = sidecar_object(row['authorization'], ('jobId', 'caseSlug', 'evidenceBase', 'receipt'),
                              f'{name}.authorization')
        for key in ('jobId', 'caseSlug', 'evidenceBase'):
            require(isinstance(auth[key], str) and auth[key],
                    f'Invalid ordinary sidecar {name}.authorization.{key}: expected a nonempty string')
        sidecar_receipt_shape(auth['receipt'], receipt, f'{name}.authorization.receipt')
        if 'state' in fields:
            require(isinstance(row['state'], str), f'Invalid ordinary sidecar {name}.state: expected a string')
        rows.append(row)
    ack, intent, done = rows
    require(isinstance(intent['paths'], list),
            f'Invalid ordinary sidecar {SIDECARS[1]}.paths: expected an array')
    for index, path in enumerate(intent['paths']):
        label = f'{SIDECARS[1]}.paths[{index}]'
        sidecar_object(path, ('name',), label)
        require(isinstance(path['name'], str) and path['name'],
                f'Invalid ordinary sidecar {label}.name: expected a nonempty string')
    require(type(intent['plannedPathCount']) is int and intent['plannedPathCount'] == len(intent['paths']),
            f'Invalid ordinary sidecar {SIDECARS[1]}.plannedPathCount: expected the array length')
    require(isinstance(done['deletedPaths'], list) and all(isinstance(path, str) and path for path in done['deletedPaths']),
            f'Invalid ordinary sidecar {SIDECARS[2]}.deletedPaths: expected an array of nonempty strings')
    require(isinstance(done['intentSha256'], str) and SHA.fullmatch(done['intentSha256']),
            f'Invalid ordinary sidecar {SIDECARS[2]}.intentSha256: expected a SHA-256 digest')
    return ack, intent, done


def original_metadata(root, folder, request, facts):
    p = request['ordinaryArchive']
    raws = {name: read_regular(folder / name, 1024**2) for name in SIDECARS}
    ack, intent, done = ordinary_sidecars(raws, facts['signedReceipt']['receipt'])
    auth = ack['authorization']
    require(ack['state'] == 'hub_progressive_custody' and auth == intent['authorization'] == done['authorization']
            and auth['receipt'] == facts['signedReceipt']['receipt'] and auth['jobId'] == root.name
            and auth['caseSlug'] == p['engineCaseSlug'] and auth['evidenceBase'] == p['evidenceBase']
            and done['state'] == 'complete' and ARCHIVE in done['deletedPaths']
            and done['intentSha256'] == digest(encoded(intent)), 'Ordinary reclaim custody changed')
    status = read_regular(root / 'status.json', 2 * 1024**2)
    state = json.loads(status)
    require(state.get('job_id') == root.name and state.get('state') in ('completed', 'failed', 'cancelled'),
            'Native source is not stopped')
    source_request = read_regular(root / 'request.json', 64 * 1024**2)
    # Compare parsed native request to the trusted original assignment, never to an operator assertion.
    from airfoilfoam.models import PolarRequest
    require(PolarRequest.model_validate_json(source_request).model_dump(mode='json') ==
            PolarRequest.model_validate(facts['request']).model_dump(mode='json'),
            'Native setup differs from its authenticated assignment')
    result = read_regular(root / 'result.json', 64 * 1024**2)
    manifest = read_regular(folder / 'evidence_manifest.json', 8 * 1024**2)
    require((digest(manifest), len(manifest)) == (p['manifestSha256'], p['manifestByteSize']), 'Original manifest changed')
    return {**raws, 'status.json': status, 'request.json': source_request, 'result.json': result,
            'evidence_manifest.json': manifest}


def reader_proof(root, folder, archive, raws, facts, request, scratch, engine):
    from airfoilfoam.evidence_store import manifest_bundle_member_set_sha256, verify_local_archive_manifest_members
    from airfoilfoam.models import EngineIdentity
    from airfoilfoam.pipeline import stage_continuation_case

    p = request['ordinaryArchive']
    identity, info = archive_identity(archive)
    require(identity == (p['storedSha256'], p['storedByteSize'], p['crc32c']), 'Ordinary archive bytes differ')
    manifest = raws['evidence_manifest.json']
    member_count, member_set = manifest_bundle_member_set_sha256(manifest)
    require((member_count, member_set) == (p['bundledFileCount'] + 1, p['memberSetSha256']), 'Ordinary manifest membership differs')
    record, count = verify_local_archive_manifest_members(archive, expected_manifest=manifest,
                                                         level=facts['remote']['zstdLevel'])
    require((record.tar_sha256, record.tar_size, record.stored_sha256, record.stored_size, count) ==
            (p['tarSha256'], p['tarByteSize'], p['storedSha256'], p['storedByteSize'], p['bundledFileCount']),
            'Full ordinary archive authentication failed')
    doc = json.loads(manifest)
    case = root / 'cases' / p['engineCaseSlug']
    declared = PurePosixPath(doc['casePath'])
    canonical = PurePosixPath('/data/airfoilfoam/jobs') / root.name / 'cases' / case.name
    require(declared in (PurePosixPath(case), canonical), 'Manifest identifies another source case')
    post = PurePosixPath(doc['postPath'])
    require(post.parent == declared and re.fullmatch(r'transient(?:_a[0-9]+)?', post.name), 'Manifest has no exact transient')
    # Force the deployed reader to exercise THIS archive, even if a mutable source survives.
    # Only temporary scratch contains this shadow job; the original dictionaries/fields are untouched.
    shadow = scratch / 'source' / root.name
    shadow_case = shadow / 'cases' / case.name
    shadow_evidence = shadow_case / p['evidenceBase']
    shadow_evidence.mkdir(parents=True)
    for name in ('request.json', 'result.json', 'status.json'):
        (shadow / name).write_bytes(raws[name])
    (shadow_evidence / 'evidence_manifest.json').write_bytes(manifest)
    os.link(archive, shadow_evidence / ARCHIVE, follow_symlinks=False)
    try:
        logical = EngineIdentity.model_validate({k: engine[k] for k in
            ('family', 'distribution', 'version', 'numerics_revision', 'adapter_contract_version')})
        staged = stage_continuation_case(shadow_case, scratch / 'staged', aoa_deg=facts['aoaDeg'], expected_engine=logical)
    finally:
        (shadow_evidence / ARCHIVE).unlink()
    require(math.isfinite(staged.transient_start) and math.isfinite(staged.resume_from)
            and staged.resume_from > staged.transient_start, 'Reader found no usable original trajectory')
    rows = doc['files']
    times = sorted({float(row['path'].split('/')[1]) for row in rows
                    if row['path'].startswith('time_directories/') and len(row['path'].split('/')) > 2
                    and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?', row['path'].split('/')[1])
                    and float(row['path'].split('/')[1]) > 0})
    require(times and staged.resume_from == times[-1], 'Reader resumed from a different checkpoint')
    chosen = {times[0], times[len(times)//2], times[-1]}
    representatives = [row for row in rows if
        (row['path'].startswith('time_directories/') and len(row['path'].split('/')) == 3
         and row['path'].split('/')[2] in ('U','p','U.gz','p.gz')
         and float(row['path'].split('/')[1]) in chosen)]
    require(all(any(row['path'].split('/')[2].removesuffix('.gz') == field and
                    float(row['path'].split('/')[1]) == moment for row in representatives)
                for moment in chosen for field in ('U','p')), 'Representative original checkpoints are unavailable')
    return {'storedSha256':identity[0], 'storedByteSize':identity[1], 'crc32c':identity[2],
            'tarSha256':record.tar_sha256, 'tarByteSize':record.tar_size,
            'manifestSha256':digest(manifest), 'manifestByteSize':len(manifest),
            'memberSetSha256':member_set, 'authenticatedMemberCount':member_count, 'missingMemberCount':0,
            'checkpointReader':'stage_continuation_case', 'stagedTransientSubdir':staged.transient_subdir,
            'transientStart':staged.transient_start, 'resumeFrom':staged.resume_from,
            'sourceRequestSha256':facts['requestSha256'], 'sourceRequestFileSha256':digest(raws['request.json']),
            'timeDirectoryCount':len(times),
            'representativeCheckpoints':representatives, 'ranCfd':False}, post.name, info


def recover(volume, request, facts, mode, exchange, deployment):
    from airfoilfoam.automatic_retention import named_owner
    from airfoilfoam.evidence_store import _safe_extraction_capacity

    p = request['ordinaryArchive']
    require(mode in ('verify','restore','prove-local') and request['version'] == 1 and UUID.fullmatch(request['nonce'])
            and UUID.fullmatch(p['sourceJobId']) and facts['sourceJobId'] == p['sourceJobId']
            and facts['solverId'] == p['sourceSolverId'] and facts['resultAttemptId'] == p['sourceResultAttemptId']
            and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', p['engineCaseSlug'])
            and re.fullmatch(r'a[0-9]+/evidence', p['evidenceBase']), 'Invalid ordinary native source')
    canonical_setup = facts.get('canonicalSetup')
    require(isinstance(canonical_setup, dict) and isinstance(canonical_setup.get('revisionId'), str)
            and UUID.fullmatch(canonical_setup['revisionId'])
            and isinstance(canonical_setup.get('signatureHash'), str) and canonical_setup['signatureHash']
            and isinstance(canonical_setup.get('snapshotSha256'), str) and SHA.fullmatch(canonical_setup['snapshotSha256'])
            and isinstance(facts.get('setupRevisionId'), str) and UUID.fullmatch(facts['setupRevisionId'])
            and isinstance(facts.get('setupSnapshotSha256'), str) and SHA.fullmatch(facts['setupSnapshotSha256'])
            and (request.get('kind') != 'legacy-checkpoint-live-request-v1' or 'canonicalSetup' in request)
            and ('canonicalSetup' not in request or request['canonicalSetup'] == canonical_setup),
            'Ordinary peer-local setup proof differs from its challenge')
    root = volume / 'jobs' / p['sourceJobId']
    folder = root / 'cases' / p['engineCaseSlug'] / p['evidenceBase']
    require(folder.resolve(strict=True) == folder and folder.is_dir(), 'Original evidence directory moved')
    target = folder / ARCHIVE
    with named_owner(root, None, True) as owner:
        raws = original_metadata(root, folder, request, facts)
        parent = folder.stat()
        present = target.exists() or target.is_symlink()
        require(mode != 'prove-local' or present, 'Exact ordinary archive is not restored; prove-local never retrieves it')
    # Same-filesystem private scratch permits atomic no-replace publication; no source paths are deleted.
    scratch_root = volume / '.ordinary-original-recovery'
    scratch_root.mkdir(mode=0o700, exist_ok=True)
    s = scratch_root.lstat()
    require(scratch_root.resolve(strict=True) == scratch_root and stat.S_ISDIR(s.st_mode)
            and s.st_dev == parent.st_dev and s.st_uid == os.geteuid() and not s.st_mode & 0o077,
            'Private ordinary restore workspace unavailable')
    require(p['storedByteSize'] + 2*p['tarByteSize'] <= _safe_extraction_capacity(scratch_root / 'probe'),
            'Insufficient space for authenticated original archive and reader proof')
    with tempfile.TemporaryDirectory(dir=scratch_root) as name:
        scratch = Path(name)
        archive = target if present else scratch / ARCHIVE
        if not present:
            count = 0
            with archive.open('xb') as stream:
                for block in exchange('download', None):
                    count += len(block)
                    require(count <= p['storedByteSize'], 'Ordinary download exceeds signed size')
                    stream.write(block)
                require(count == p['storedByteSize'], 'Incomplete ordinary download')
                stream.flush()
                os.fsync(stream.fileno())
        verification, transient, info = reader_proof(root, folder, archive, raws, facts, request, scratch, deployment['engine'])
        with named_owner(root, owner, True):
            require(original_metadata(root, folder, request, facts) == raws and os.path.samestat(parent, folder.lstat()),
                    'Original source changed after archive authentication')
            require(exchange('guard', None) == facts, 'Fresh ordinary authority changed')
            require(original_metadata(root, folder, request, facts) == raws and os.path.samestat(parent, folder.lstat()),
                    'Original source changed during late authority check')
            # Re-authenticate bytes after scratch staging and before publication or leased proof.
            require(archive_identity(archive)[0] == (p['storedSha256'],p['storedByteSize'],p['crc32c']),
                    'Archive changed before late guard')
            now_present = target.exists() or target.is_symlink()
            if now_present:
                require(archive_identity(target)[0] == (p['storedSha256'],p['storedByteSize'],p['crc32c']),
                        'A different original occupies the target')
            state = 'already-present' if now_present else 'verified-only'
            if mode == 'restore' and not now_present:
                fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    require(os.path.samestat(parent, os.fstat(fd)), 'Original directory moved before publication')
                    os.chmod(archive, 0o200 | (stat.S_IMODE((folder/'evidence_manifest.json').stat().st_mode) & 0o444))
                    with archive.open('rb') as stream:
                        os.fsync(stream.fileno())
                    try:
                        os.link(archive, ARCHIVE, dst_dir_fd=fd, follow_symlinks=False)
                        state = 'restored'
                    except FileExistsError:
                        require(archive_identity(target)[0] == (p['storedSha256'],p['storedByteSize'],p['crc32c']),
                                'A competing publisher owns different archive bytes')
                        state = 'already-present'
                    os.fsync(fd)
                finally:
                    os.close(fd)
            require(all(0 <= int(pair[0]) <= 2**53-1 and 0 < int(pair[1]) <= 2**53-1 for pair in owner.values()),
                    'Native owner cannot be represented exactly by the backend')
            result = {'version':1, 'kind':'ordinary-archive-local-usability', 'nonce':request['nonce'],
                'checkedAt':datetime.now(timezone.utc).isoformat(), 'state':state, 'archive':p,
                'deployment':deployment, 'source':{'solverId':facts['solverId'], 'jobId':root.name,
                    'resultAttemptId':facts['resultAttemptId'],
                    'canonicalResultAttemptId':facts['signedReceipt']['receipt']['canonical']['resultAttemptId'],
                    'sourceInstanceId':facts['sourceInstanceId'],
                    'setupRevisionId':facts['setupRevisionId'], 'canonicalSetup':canonical_setup,
                    'setupSnapshotSha256':facts['setupSnapshotSha256'], 'assignmentSignature':facts['assignmentSignature'],
                    'caseSlug':p['engineCaseSlug'], 'evidenceBase':p['evidenceBase'], 'transientSubdir':transient,
                    'restoredArchivePath':str(target), 'manifestPostPath':json.loads(raws['evidence_manifest.json'])['postPath']},
                'verification':verification, 'owner':{name:{'device':int(pair[0]),'inode':int(pair[1])} for name,pair in owner.items()}}
            if mode == 'prove-local':
                require(target.is_file(), 'Local proof requires an already restored original')
                # The fixed supervisor keeps this native lock and deployment/DB guards held through release.
                release = exchange('proof', result)
                require(release.get('kind') == 'legacy-checkpoint-proof-release-v1'
                        and release.get('nonce') == request['nonce']
                        and release.get('outcome') in ('committed','refused'), 'Invalid proof lease release')
            return result


_FRAME_BUFFERS = {}


def timed_line(stream, timeout=LEASE_SECONDS):
    fd = stream.fileno()
    buffer = _FRAME_BUFFERS.setdefault(fd, bytearray())
    deadline = time.monotonic() + timeout
    with selectors.DefaultSelector() as selector:
        selector.register(fd, selectors.EVENT_READ)
        while b'\n' not in buffer:
            remaining = deadline - time.monotonic()
            require(remaining > 0 and selector.select(remaining), 'Private proof peer timed out')
            chunk = os.read(fd, 65536)
            require(chunk, 'Lost private proof peer before lease release')
            buffer.extend(chunk)
            require(len(buffer) <= FRAME + 65536, 'Oversized private proof frame')
    line, _, tail = buffer.partition(b'\n')
    require(len(line) <= FRAME, 'Oversized private proof frame')
    buffer[:] = tail
    return json.loads(line)


def send(stream, value):
    stream.write(encoded(value) + b'\n')
    stream.flush()


WORKER_BOOT = r'''import base64,json,sys
from pathlib import Path
sys.path.insert(0,'/app/src')
q=json.loads(sys.stdin.buffer.readline())
m={'__name__':'_ordinary_original'}
exec(compile(q['source'],'<versioned ordinary recovery>','exec'),m)
def rpc(op,value):
 m['send'](sys.stdout.buffer,{'op':op,'value':value})
 if op=='download':
  def chunks():
   while True:
    r=m['timed_line'](sys.stdin.buffer,1500)
    if r['op']=='downloaded':return
    m['require'](r['op']=='chunk','Unexpected ordinary archive frame')
    yield base64.b64decode(r['body'],validate=True)
  return chunks()
 r=m['timed_line'](sys.stdin.buffer)
 return r['facts'] if op=='guard' else r
result=m['recover'](Path('/data/airfoilfoam'),q['request'],q['facts'],q['mode'],rpc,q['deployment'])
m['send'](sys.stdout.buffer,{'op':'result','value':result})
'''


def host_main(package):
    require(package['mode'] in ('verify','restore','prove-local'), 'Invalid ordinary operation')
    expected = package['request']['expectedDeployment']
    worker_name, sweeper_name = 'hz-solver2-worker-1', 'hz-solver2-sweeper-1'
    lock_path = Path('/tmp/airfoils-pro-deploy.lock')
    with os.fdopen(os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as deploy_lock:
        lock_stat = os.fstat(deploy_lock.fileno())
        require(stat.S_ISREG(lock_stat.st_mode) and lock_stat.st_nlink == 1
                and lock_path.resolve(strict=True) == lock_path and os.path.samestat(lock_stat,lock_path.lstat()),
                'Canonical deployment lock is missing or redirected')
        fcntl.flock(deploy_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        marker = read_regular(Path('/opt/airfoils-pro/app/.deployment-source.json'), 1024**2)
        def containers():
            rows = json.loads(subprocess.check_output(['docker','inspect',worker_name,sweeper_name]))
            return [{k:row[k] for k in ('Id','Image','Mounts')} |
                    {'State':{k:row['State'][k] for k in ('Running','StartedAt')},
                     'Config':{'Labels':row['Config']['Labels']}} for row in rows]
        topology = containers()
        worker, sweeper = topology
        for view, service in ((worker,'worker'),(sweeper,'sweeper')):
            require(SHA.fullmatch(view['Id']) and view['State']['Running'] and
                    view['Config']['Labels']['com.docker.compose.service'] == service, 'Installed HZ container changed')
        mounts = lambda view: [(m['Type'],m['Source'],m.get('Name')) for m in view['Mounts']
                              if m['Destination'] == '/data/airfoilfoam' and m['RW']]
        require(len(mounts(worker)) == 1 and mounts(worker) == mounts(sweeper), 'Worker and authority do not share the original volume')
        runtime = "import json,sys;sys.path.insert(0,'/app/src');from airfoilfoam.config import get_settings;print(json.dumps(get_settings().engine_runtime_identity().model_dump(mode='json')))"
        native = json.loads(subprocess.check_output(['docker','exec',worker['Id'],'python','-IB','-c',runtime]))
        keys = ('family','distribution','version','numerics_revision','adapter_contract_version','build_id','application_source_sha256')
        deployment = {'sourceRevision':json.loads(marker)['sourceRevision'], 'sourceIdentitySha256':digest(marker),
            'workerContainerId':worker['Id'], 'workerImageId':worker['Image'], 'workerStartedAt':worker['State']['StartedAt'],
            'engine':{k:native[k] for k in keys}}
        require(re.fullmatch(r'[a-f0-9]{40}',deployment['sourceRevision'])
                and SHA.fullmatch(deployment['engine']['application_source_sha256'])
                and isinstance(deployment['engine']['build_id'],str) and deployment['engine']['build_id']
                and re.fullmatch(r'sha256:[a-f0-9]{64}',deployment['workerImageId'])
                and deployment == expected, 'Reviewed deployment or native engine identity changed')
        node_source = package['authority'] + '\nawait peer();\n'
        node_cmd = ['docker','exec','-i','-w','/app',sweeper['Id'],'node','--import','tsx','--input-type=module','-e',node_source]
        worker_cmd = ['docker','exec','-i','-w','/app',worker['Id'],'python','-IB','-c',WORKER_BOOT]
        with subprocess.Popen(node_cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as node:
            send(node.stdin, {'request':package['request'],'mode':package['mode']})
            initial = timed_line(node.stdout)
            require(initial['op'] == 'authority', 'Missing ordinary database authority')
            try:
                with subprocess.Popen(worker_cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
                    send(process.stdin, {'source':package['source'],'request':package['request'],'mode':package['mode'],
                         'facts':initial['facts'],'deployment':deployment})
                    try:
                        while True:
                            event = timed_line(process.stdout, 1500)
                            require(os.path.samestat(lock_stat,lock_path.lstat())
                                    and read_regular(Path('/opt/airfoils-pro/app/.deployment-source.json'),1024**2) == marker
                                    and containers() == topology,
                                    'Installed HZ deployment changed during proof')
                            op = event['op']
                            if op in ('download','guard'):
                                require(op != 'download' or package['mode'] != 'prove-local', 'Local proof cannot retrieve an archive')
                                send(node.stdin, {'op':op})
                                while True:
                                    answer = timed_line(node.stdout,1500)
                                    send(process.stdin, answer)
                                    if answer['op'] != 'chunk':
                                        break
                            elif op == 'proof':
                                send(sys.stdout.buffer, event['value'])
                                send(process.stdin, timed_line(sys.stdin.buffer))
                            elif op == 'result':
                                require(process.wait(timeout=15) == 0, 'Native proof reader failed')
                                send(node.stdin, {'op':'finish'})
                                require(node.wait(timeout=15) == 0, 'Ordinary source transaction failed')
                                if package['mode'] != 'prove-local':
                                    send(sys.stdout.buffer,event['value'])
                                return
                            else:
                                raise ValueError('Unexpected native recovery operation')
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.wait(timeout=15)
            finally:
                if node.poll() is None:
                    node.kill()
                    node.wait(timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('verify','restore','prove-local'))
    parser.add_argument('--request-stdin', action='store_true', required=True)
    parser.add_argument('--source-sha256', required=True)
    parser.add_argument('--authority-sha256', required=True)
    args = parser.parse_args()
    source = Path(__file__).resolve().read_bytes()
    authority = Path(__file__).resolve().with_name('hz-ordinary-original-authority.mjs').read_bytes()
    require(SHA.fullmatch(args.source_sha256) and digest(source) == args.source_sha256
            and SHA.fullmatch(args.authority_sha256) and digest(authority) == args.authority_sha256, 'Versioned recovery helper changed')
    request = timed_line(sys.stdin.buffer)
    require(request.get('version') == 1 and UUID.fullmatch(request.get('nonce','')), 'Fresh backend challenge required')
    package = {'source':source.decode(),'authority':authority.decode(),'mode':args.mode,'request':request}
    boot = "import json,sys;q=json.loads(sys.stdin.buffer.readline());m={'__name__':'_ordinary_host'};exec(compile(q['source'],'<versioned ordinary supervisor>','exec'),m);m['host_main'](q)"
    command = ['ssh','-T','-oBatchMode=yes','-oForwardAgent=no','-oStrictHostKeyChecking=yes','-oClearAllForwardings=yes',
               '-oConnectTimeout=8','hz-solver2',shlex.join(['python3','-IB','-c',boot])]
    with subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as peer:
        try:
            send(peer.stdin,package)
            proof = timed_line(peer.stdout,1500)
            require(proof.get('nonce') == request['nonce'] and proof.get('deployment') == request['expectedDeployment'],
                    'Fresh HZ proof identity changed')
            send(sys.stdout.buffer,proof)
            if args.mode == 'prove-local':
                send(peer.stdin,timed_line(sys.stdin.buffer))
            require(peer.wait(timeout=30) == 0, 'HZ ordinary proof lease failed')
        finally:
            if peer.poll() is None:
                peer.kill()
                peer.wait(timeout=15)


if __name__ == '__main__':
    main()
