"""Explicit ordinary restoration crosses the real archive and continuation readers.

Only upstream authority is isolated here; the DB/registered HTTP half has its
own governed integration suite. No native solver or production I/O is invoked.
"""
from copy import deepcopy
from hashlib import sha256
import base64
import fcntl
import json
from pathlib import Path
import runpy
import shutil
from types import SimpleNamespace
from uuid import uuid4

import google_crc32c
import pytest

from airfoilfoam.evidence_store import create_tar_zst, manifest_bundle_member_set_sha256
import test_continuation as saved

OPERATOR = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/deploy/hz-restore-ordinary-original.py'))
recover = OPERATOR['recover']
encode = OPERATOR['encoded']


def fixture(tmp_path, coordinates, native_subdir="transient"):
    job, upload, solver, attempt = (str(uuid4()) for _ in range(4))
    volume = tmp_path / 'volume'
    root = volume / 'jobs' / job
    case = root / 'cases' / 'ordinary'
    request = saved._make_compressible_saved_case(case, coordinates)
    transient = case / 'transient'
    if native_subdir != 'transient':
        transient = transient.rename(case / native_subdir)
    for moment in ('0.05','0.075'):
        saved._write_compressible_time_dir(transient, moment)
    evidence = case / 'a0' / 'evidence'
    evidence.mkdir(parents=True)
    shutil.copytree(transient / 'system', evidence / 'openfoam/transient/system')
    shutil.copytree(transient / 'constant', evidence / 'openfoam/transient/constant')
    shutil.copytree(transient / 'postProcessing', evidence / 'openfoam/postProcessing')
    marker = saved.pipeline.TRANSIENT_START_MARKER
    (evidence / 'openfoam/transient' / marker).write_bytes((transient / marker).read_bytes())
    for moment in ('0','0.05','0.075','0.1'):
        shutil.copytree(transient / moment, evidence / 'time_directories' / moment)
    log = evidence / 'openfoam/logs/transient/log.rhoPimpleFoam'
    log.parent.mkdir(parents=True)
    log.write_text('Retained native-shaped fixture log.\n')
    vtk = evidence / 'vtk/original.vtu'
    vtk.parent.mkdir()
    vtk.write_text('<VTKFile type="UnstructuredGrid"></VTKFile>\n')
    manifest = {'schemaVersion':2,'aoaDeg':saved.SPEC.aoa_deg,'engine':saved.OPENCFD_2606_IDENTITY.model_dump(mode='json'),
        'engineNamespace':saved.OPENCFD_2606_IDENTITY.compatibility_key,
        'casePath':str(case),'postPath':str(transient),'bundleExcludes':[], 'files':[
            {'path':p.relative_to(evidence).as_posix(),'byteSize':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}
            for p in sorted(evidence.rglob('*')) if p.is_file()]}
    raw = encode(manifest)
    (evidence / 'evidence_manifest.json').write_bytes(raw)
    archive = evidence / 'engine_evidence.tar.zst'
    record = create_tar_zst(evidence, archive)
    body = archive.read_bytes()
    for name in ('openfoam','time_directories','vtk'):
        shutil.rmtree(evidence / name)
    shutil.rmtree(transient)
    archive.unlink()
    shutil.rmtree(case / 'evidence')
    p = {'uploadId':upload,'sourceSolverId':solver,'sourceJobId':job,'sourceResultAttemptId':attempt,
         'engineCaseSlug':case.name,'evidenceBase':'a0/evidence','generation':'1793123873666597',
         'storedSha256':sha256(body).hexdigest(),'storedByteSize':len(body),'tarSha256':record.tar_sha256,
         'tarByteSize':record.tar_size,'manifestSha256':sha256(raw).hexdigest(),'manifestByteSize':len(raw),
         'bundledFileCount':len(manifest['files']),'memberSetSha256':manifest_bundle_member_set_sha256(raw)[1],
         'crc32c':base64.b64encode(google_crc32c.Checksum(body).digest()).decode()}
    point_path = root / 'result.json'
    result = json.loads(point_path.read_bytes())
    result['polars'][0]['attempts'][0]['continuation_transient_subdir'] = native_subdir
    result['polars'][0]['attempts'][0]['evidence_artifacts'] = [
        {'kind':'engine_bundle','path':'a0/evidence/'+archive.name,'sha256':p['storedSha256'],'byte_size':len(body)}]
    point_path.write_bytes(encode(result))
    status = json.loads((root / 'status.json').read_bytes())
    status.update(job_id=job,state='cancelled')
    (root / 'status.json').write_bytes(encode(status))
    (root / '.execute.lock').touch()
    remote = {k:p[k] for k in ('generation','storedSha256','storedByteSize','tarSha256','tarByteSize',
        'manifestSha256','manifestByteSize','bundledFileCount','crc32c')}
    remote.update(zstdLevel=10,bucket='isolated-original',objectKey='solver-evidence/v1/sha256/'+p['storedSha256'][:2]+'/'+p['storedSha256']+'.tar.zst')
    receipt = {'brokeredUploadId':upload,'source':{'engineJobId':job,'solverId':solver,'engineCaseSlug':case.name},
        'remote':remote,'canonical':{'resultAttemptId':str(uuid4())}}
    facts = {'sourceJobId':job,'solverId':solver,'resultAttemptId':attempt,'sourceInstanceId':str(uuid4()),
        'setupRevisionId':str(uuid4()),'canonicalSetup':{'revisionId':str(uuid4()),
            'signatureHash':'c'*32,'snapshotSha256':'d'*64},'setupSnapshotSha256':'e'*64,
        'assignmentSignature':'a'*64,'aoaDeg':saved.SPEC.aoa_deg,
        'signedReceipt':{'receipt':receipt,'receiptHmac':'b'*64},'remote':remote,
        'request':request.model_dump(mode='json'),'requestSha256':sha256(encode(request.model_dump(mode='json'))).hexdigest()}
    auth = {'jobId':job,'caseSlug':case.name,'evidenceBase':p['evidenceBase'],'receipt':receipt}
    intent = {'authorization':auth,'paths':[{'name':archive.name}],'plannedPathCount':1}
    sidecars = [
        {'state':'hub_progressive_custody','authorization':auth},intent,
        {'state':'complete','authorization':auth,'deletedPaths':[archive.name],'intentSha256':sha256(encode(intent)).hexdigest()}]
    for name, value in zip(OPERATOR['SIDECARS'], sidecars):
        (evidence / name).write_bytes(encode(value))
    protected = {p:p.read_bytes() for p in root.rglob('*') if p.is_file()}
    deployment = {'engine':saved.OPENCFD_2606_IDENTITY.model_dump(mode='json')}
    request_packet = {'version':1,'nonce':str(uuid4()),'ordinaryArchive':p,'expectedDeployment':deployment,
        'canonicalSetup':deepcopy(facts['canonicalSetup'])}
    calls = []
    def exchange(op, value):
        calls.append(op)
        if op == 'download':
            return iter((body[:31],body[31:]))
        if op == 'guard':
            return facts
        if op == 'proof':
            return {'kind':'legacy-checkpoint-proof-release-v1','nonce':request_packet['nonce'],'outcome':'refused'}
        raise AssertionError(op)
    return SimpleNamespace(volume=volume,root=root,case=case,folder=evidence,archive=archive,body=body,
        facts=facts,request=request_packet,deployment=deployment,exchange=exchange,calls=calls,protected=protected)


def invoke(f, mode='restore', exchange=None):
    return recover(f.volume,f.request,f.facts,mode,exchange or f.exchange,f.deployment)


def unchanged(f):
    assert all(path.read_bytes() == raw for path,raw in f.protected.items())


def test_ordinary_restore_authenticates_all_members_and_real_restart_reader_without_changing_originals(tmp_path,naca0012_selig_text):
    f = fixture(tmp_path,naca0012_selig_text)
    verified = invoke(f,'verify')
    assert verified['state'] == 'verified-only' and not f.archive.exists()
    result = invoke(f)
    assert result['state'] == 'restored' and f.archive.read_bytes() == f.body
    v = result['verification']
    assert v['checkpointReader'] == 'stage_continuation_case' and v['stagedTransientSubdir'] == 'transient'
    assert v['resumeFrom'] == pytest.approx(.1) and v['timeDirectoryCount'] == 3
    assert v['authenticatedMemberCount'] == f.request['ordinaryArchive']['bundledFileCount'] + 1
    assert len(v['representativeCheckpoints']) == 6 and v['missingMemberCount'] == 0 and v['ranCfd'] is False
    assert result['archive'] == f.request['ordinaryArchive']
    assert v['sourceRequestSha256'] == f.facts['requestSha256']
    assert v['sourceRequestFileSha256'] == sha256((f.root/'request.json').read_bytes()).hexdigest()
    assert result['source']['canonicalResultAttemptId'] == f.facts['signedReceipt']['receipt']['canonical']['resultAttemptId']
    assert all(type(pair['device']) is int and type(pair['inode']) is int for pair in result['owner'].values())
    unchanged(f)


@pytest.mark.parametrize('native_subdir', ['transient', 'transient_a0'])
def test_local_proof_keeps_distinct_peer_local_and_canonical_setups(tmp_path, naca0012_selig_text, native_subdir):
    f = fixture(tmp_path, naca0012_selig_text, native_subdir=native_subdir)
    f.request['kind'] = 'legacy-checkpoint-live-request-v1'
    assert f.facts['setupRevisionId'] != f.facts['canonicalSetup']['revisionId']
    restored = invoke(f)
    proof = invoke(f, 'prove-local')
    for result in (restored, proof):
        assert result['source']['setupRevisionId'] == f.facts['setupRevisionId']
        assert result['source']['canonicalSetup'] == f.request['canonicalSetup']
        assert result['source']['setupSnapshotSha256'] == f.facts['setupSnapshotSha256']
        assert result['source']['transientSubdir'] == native_subdir
        assert result['verification']['stagedTransientSubdir'] == 'transient'
        assert result['verification']['ranCfd'] is False
    assert f.archive.read_bytes() == f.body
    unchanged(f)


@pytest.mark.parametrize('fault', ['missing-canonical', 'changed-canonical-id', 'changed-canonical-values',
                                 'invalid-worker-id', 'missing-worker-hash', 'nonstring-revision', 'missing-challenge'])
def test_ordinary_restore_refuses_unbound_setup_mapping_before_archive_io(tmp_path, naca0012_selig_text, fault):
    f = fixture(tmp_path, naca0012_selig_text)
    f.request['kind'] = 'legacy-checkpoint-live-request-v1'
    if fault == 'missing-canonical':
        del f.facts['canonicalSetup']
    elif fault == 'changed-canonical-id':
        f.facts['canonicalSetup']['revisionId'] = str(uuid4())
    elif fault == 'changed-canonical-values':
        f.facts['canonicalSetup']['snapshotSha256'] = 'f' * 64
    elif fault == 'invalid-worker-id':
        f.facts['setupRevisionId'] = 'unbound-revision'
    elif fault == 'missing-worker-hash':
        del f.facts['setupSnapshotSha256']
    elif fault == 'nonstring-revision':
        f.facts['canonicalSetup']['revisionId'] = True
    else:
        del f.request['canonicalSetup']
    with pytest.raises(ValueError, match='peer-local setup proof'):
        invoke(f)
    assert f.calls == [] and not f.archive.exists()
    unchanged(f)


@pytest.mark.parametrize('field', ['canonicalSetup', 'setupSnapshotSha256'])
def test_ordinary_restore_rechecks_peer_local_mapping_before_publication(tmp_path, naca0012_selig_text, field):
    f = fixture(tmp_path, naca0012_selig_text)
    def exchange(op, value):
        answer = f.exchange(op, value)
        if op == 'guard':
            changed = deepcopy(answer)
            if field == 'canonicalSetup':
                changed[field]['revisionId'] = str(uuid4())
            else:
                changed[field] = 'f' * 64
            return changed
        return answer
    with pytest.raises(ValueError, match='Fresh ordinary authority changed'):
        invoke(f, exchange=exchange)
    assert f.calls == ['download', 'guard'] and not f.archive.exists()
    unchanged(f)


def test_unpinned_explicit_restore_still_derives_setup_from_authenticated_authority(tmp_path, naca0012_selig_text):
    f = fixture(tmp_path, naca0012_selig_text)
    del f.request['canonicalSetup']
    result = invoke(f)
    assert result['source']['canonicalSetup'] == f.facts['canonicalSetup']
    unchanged(f)


def test_ordinary_restore_replay_retains_exact_existing_archive_and_never_fetches_again(tmp_path,naca0012_selig_text):
    f = fixture(tmp_path,naca0012_selig_text)
    invoke(f)
    f.calls.clear()
    assert invoke(f)['state'] == 'already-present'
    assert 'download' not in f.calls and f.archive.read_bytes() == f.body
    unchanged(f)


@pytest.mark.parametrize('fault',['corrupt','truncated','extra'])
def test_ordinary_restore_rejects_corrupted_or_incomplete_archive_without_publication(tmp_path,naca0012_selig_text,fault):
    f = fixture(tmp_path,naca0012_selig_text)
    damaged = f.body[:-1] if fault == 'truncated' else f.body + b'extra' if fault == 'extra' else f.body[:-1]+bytes([f.body[-1]^1])
    calls = []
    def exchange(op,value):
        calls.append(op)
        return iter((damaged,)) if op == 'download' else f.exchange(op,value)
    with pytest.raises((ValueError,RuntimeError,OSError)):
        invoke(f,exchange=exchange)
    assert calls == ['download']  # Integrity refusal precedes late authority/publication.
    assert not f.archive.exists()
    unchanged(f)


@pytest.mark.parametrize('fault',['sidecar','sidecar-intent','sidecar-completion','status','competing-archive','directory'])
def test_ordinary_restore_rechecks_late_owner_and_never_overwrites_a_competing_source(tmp_path,naca0012_selig_text,fault):
    f = fixture(tmp_path,naca0012_selig_text)
    def exchange(op,value):
        if op == 'guard':
            if fault in ('sidecar', 'sidecar-intent', 'sidecar-completion'):
                index = ('sidecar', 'sidecar-intent', 'sidecar-completion').index(fault)
                (f.folder / OPERATOR['SIDECARS'][index]).write_text('{}')
            elif fault == 'status':
                (f.root / 'status.json').write_text(json.dumps({'job_id':f.root.name,'state':'running'}))
            elif fault == 'competing-archive':
                f.archive.write_bytes(b'preserve this competing original')
            else:
                old = f.folder.with_name('retained-original')
                f.folder.rename(old)
                f.folder.mkdir()
                for name in ('evidence_manifest.json',*OPERATOR['SIDECARS']):
                    shutil.copy2(old/name,f.folder/name)
        return f.exchange(op,value)
    with pytest.raises((ValueError,RuntimeError,OSError)):
        invoke(f,exchange=exchange)
    assert f.calls == ['download','guard']  # The real archive/restart reader passed first.
    if fault == 'competing-archive':
        assert f.archive.read_bytes() == b'preserve this competing original'
    else:
        assert not f.archive.exists()


def reject_malformed_sidecar(f, sidecar, raw, when, message='Invalid ordinary sidecar'):
    """Use the real recovery/reader path and observe refusal before publication."""
    path = f.folder / OPERATOR['SIDECARS'][sidecar]
    if when == 'initial':
        path.write_bytes(raw)

    def exchange(op, value):
        if op == 'guard' and when == 'late':
            path.write_bytes(raw)
        return f.exchange(op, value)

    with pytest.raises(ValueError, match=message):
        invoke(f, exchange=exchange)
    assert f.calls == ([] if when == 'initial' else ['download', 'guard'])
    assert not f.archive.exists()
    assert path.read_bytes() == raw
    assert all(p.read_bytes() == original for p, original in f.protected.items() if p != path)


@pytest.mark.parametrize('when', ['initial', 'late'])
@pytest.mark.parametrize('sidecar', [0, 1, 2], ids=['binding', 'intent', 'completion'])
@pytest.mark.parametrize('raw', [
    pytest.param(b'{}', id='missing-fields'),
    pytest.param(b'[]', id='array'),
    pytest.param(b'[{}]', id='array-of-objects'),
    pytest.param(b'null', id='null'),
    pytest.param(b'false', id='boolean'),
    pytest.param(b'1', id='number'),
    pytest.param(b'"metadata"', id='string'),
    pytest.param(b'{', id='invalid-json'),
    pytest.param(b'{"state":NaN}', id='nonfinite-json'),
    pytest.param(b'{"state":1e999}', id='overflowed-json-number'),
    pytest.param(bytes([255]), id='invalid-encoding'),
])
def test_ordinary_restore_rejects_malformed_sidecars(tmp_path, naca0012_selig_text, when, sidecar, raw):
    f = fixture(tmp_path, naca0012_selig_text)
    reject_malformed_sidecar(f, sidecar, raw, when,
        message='Invalid ordinary sidecar ' + OPERATOR['SIDECARS'][sidecar].replace('.', r'\.'))


# Every authorization is independently untrusted, even when the binding row
# remains valid. Receipt children use the authenticated receipt's exact shape.
_SIDECAR_FIELD_FAULTS = [
    pytest.param(index, path, value, id=f'{label}-{name}')
    for index, label in enumerate(('binding', 'intent', 'completion'))
    for name, path, value in (
        ('missing-auth', ('authorization',), 'DELETE'),
        ('null-auth', ('authorization',), None),
        ('array-auth', ('authorization',), []),
        ('empty-auth', ('authorization',), {}),
        ('missing-job', ('authorization', 'jobId'), 'DELETE'),
        ('array-job', ('authorization', 'jobId'), []),
        ('object-case', ('authorization', 'caseSlug'), {}),
        ('empty-base', ('authorization', 'evidenceBase'), ''),
        ('missing-receipt', ('authorization', 'receipt'), 'DELETE'),
        ('array-receipt', ('authorization', 'receipt'), []),
        ('empty-receipt', ('authorization', 'receipt'), {}),
        ('array-receipt-source', ('authorization', 'receipt', 'source'), []),
        ('missing-receipt-source-job', ('authorization', 'receipt', 'source', 'engineJobId'), 'DELETE'),
        ('object-receipt-source-job', ('authorization', 'receipt', 'source', 'engineJobId'), {}),
        ('null-receipt-remote', ('authorization', 'receipt', 'remote'), None),
        ('array-receipt-remote', ('authorization', 'receipt', 'remote'), []),
        ('missing-receipt-size', ('authorization', 'receipt', 'remote', 'storedByteSize'), 'DELETE'),
        ('boolean-receipt-size', ('authorization', 'receipt', 'remote', 'storedByteSize'), True),
        ('string-receipt-size', ('authorization', 'receipt', 'remote', 'storedByteSize'), '1'),
        ('array-receipt-canonical', ('authorization', 'receipt', 'canonical'), []),
        ('missing-receipt-attempt', ('authorization', 'receipt', 'canonical', 'resultAttemptId'), 'DELETE'),
    )
] + [
    pytest.param(index, path, value, id=name)
    for name, index, path, value in (
        ('missing-binding-state', 0, ('state',), 'DELETE'),
        ('array-binding-state', 0, ('state',), []),
        ('missing-intent-paths', 1, ('paths',), 'DELETE'),
        ('object-intent-paths', 1, ('paths',), {}),
        ('string-intent-paths', 1, ('paths',), 'engine_evidence.tar.zst'),
        ('array-intent-path', 1, ('paths',), [[]]),
        ('null-intent-path', 1, ('paths',), [None]),
        ('missing-intent-path-name', 1, ('paths',), [{}]),
        ('array-intent-path-name', 1, ('paths',), [{'name': []}]),
        ('missing-intent-count', 1, ('plannedPathCount',), 'DELETE'),
        ('boolean-intent-count', 1, ('plannedPathCount',), True),
        ('array-intent-count', 1, ('plannedPathCount',), []),
        ('missing-completion-state', 2, ('state',), 'DELETE'),
        ('object-completion-state', 2, ('state',), {}),
        ('missing-deleted-paths', 2, ('deletedPaths',), 'DELETE'),
        ('string-deleted-paths', 2, ('deletedPaths',), 'engine_evidence.tar.zst'),
        ('object-deleted-paths', 2, ('deletedPaths',), {'engine_evidence.tar.zst': True}),
        ('array-deleted-path', 2, ('deletedPaths',), ['engine_evidence.tar.zst', []]),
        ('object-deleted-path', 2, ('deletedPaths',), ['engine_evidence.tar.zst', {}]),
        ('missing-intent-digest', 2, ('intentSha256',), 'DELETE'),
        ('array-intent-digest', 2, ('intentSha256',), []),
        ('invalid-intent-digest', 2, ('intentSha256',), 'not-a-digest'),
    )
]


@pytest.mark.parametrize('when', ['initial', 'late'])
@pytest.mark.parametrize('sidecar,path,value', _SIDECAR_FIELD_FAULTS)
def test_ordinary_restore_rejects_malformed_sidecar_fields(
    tmp_path, naca0012_selig_text, when, sidecar, path, value,
):
    f = fixture(tmp_path, naca0012_selig_text)
    doc = json.loads((f.folder / OPERATOR['SIDECARS'][sidecar]).read_bytes())
    parent = doc
    for part in path[:-1]:
        parent = parent[part]
    if value == 'DELETE':
        del parent[path[-1]]
    else:
        parent[path[-1]] = deepcopy(value)
    reject_malformed_sidecar(f, sidecar, encode(doc), when)


def test_local_proof_refuses_missing_archive_without_implicit_download(tmp_path,naca0012_selig_text):
    f = fixture(tmp_path,naca0012_selig_text)
    with pytest.raises(ValueError,match='never retrieves'):
        invoke(f,'prove-local')
    assert f.calls == [] and not f.archive.exists()
    unchanged(f)


@pytest.mark.parametrize('outcome',['committed','refused','wrong-nonce','missing-release'])
def test_nonce_bound_local_proof_holds_native_owner_until_explicit_release(tmp_path,naca0012_selig_text,outcome):
    f = fixture(tmp_path,naca0012_selig_text)
    invoke(f)
    f.calls.clear()
    proofs = []
    def exchange(op,value):
        if op != 'proof':
            return f.exchange(op,value)
        proofs.append(value)
        assert value['nonce'] == f.request['nonce'] and value['verification']['ranCfd'] is False
        with (f.root / '.execute.lock').open('rb') as lock:
            with pytest.raises(BlockingIOError):
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return {} if outcome == 'missing-release' else {'kind':'legacy-checkpoint-proof-release-v1',
            'nonce':str(uuid4()) if outcome == 'wrong-nonce' else f.request['nonce'],'outcome':outcome}
    if outcome in ('wrong-nonce','missing-release'):
        with pytest.raises(ValueError,match='lease release'):
            invoke(f,'prove-local',exchange)
    else:
        assert invoke(f,'prove-local',exchange)['state'] == 'already-present'
    assert len(proofs) == 1 and f.calls == ['guard']
    assert proofs[0]['verification']['checkpointReader'] == 'stage_continuation_case'
    assert 'download' not in f.calls and f.archive.read_bytes() == f.body
    unchanged(f)


def test_proof_wire_preserves_coalesced_frames():
    import os
    read, write = os.pipe()
    try:
        os.write(write,b'{"nonce":"first"}\n{"nonce":"release"}\n')
        with os.fdopen(read,'rb',buffering=0) as stream:
            assert OPERATOR['timed_line'](stream,.1) == {'nonce':'first'}
            assert OPERATOR['timed_line'](stream,.1) == {'nonce':'release'}
    finally:
        os.close(write)
        OPERATOR['_FRAME_BUFFERS'].pop(read,None)


@pytest.mark.parametrize('kind',['eof','timeout'])
def test_proof_wire_refuses_eof_or_timeout_before_release(kind):
    import os
    read, write = os.pipe()
    try:
        if kind == 'eof':
            os.close(write)
            write = None
        with os.fdopen(read,'rb',buffering=0) as stream:
            with pytest.raises(ValueError,match='peer|timed out'):
                OPERATOR['timed_line'](stream,.01)
    finally:
        if write is not None:
            os.close(write)
        OPERATOR['_FRAME_BUFFERS'].pop(read,None)
