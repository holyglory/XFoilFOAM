"""Manual whole-directory extension of cancelled historical custody.

No credentials or network clients live here. The operator's existing signed
report/GCS reader and held database gates supply authority. Unknown files keep
the entire source. Redundant history is discarded only after semantic proof
against Google-held reports; disposable control metadata is never copied.
"""
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import stat
import time

if 'H' not in globals():
    import cancelled_historical_receipts as historical
    H = vars(historical)

BASIS = 'cancelled-historical-directory-v2'
JOURNAL = '.retiring-' + BASIS + '.json'
EXTRA_DEPENDENCIES = ('worker_retirement.py', 'automatic_retention.py')
MAX_ENTRIES = 100_000
MAX_JOURNAL = 32 * 1024**2
require = H['require']
digest = H['digest']
encode = H['encode']


def identity(st, directory=False):
    row = [st.st_dev, st.st_ino, st.st_mode]
    if not directory:
        row += [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink]
    return row


def read_file(path, limit=192 * 1024**2):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_size <= limit,
                'shared, special or oversized file: ' + path.name)
        data = stream.read(limit + 1)
        require(len(data) == before.st_size and identity(os.fstat(stream.fileno())) == identity(before)
                and identity(path.lstat()) == identity(before), 'file changed during read: ' + path.name)
    return data


def fence(sub, job):
    """Keep the cancellation tombstone and accepted dispatch outside the job."""
    required = {'.submission.lock', '.submission-accepted.json', '.submission-cancelled.json'}
    require(required <= set(os.listdir(sub)) <= required | {'.submission-dispatching.json', JOURNAL},
            'unsettled historical submission')
    records = []
    for name in sorted(set(os.listdir(sub)) & (required | {'.submission-dispatching.json'})):
        path = sub / name
        data = read_file(path, 65536)
        if name == '.submission.lock':
            require(not data, 'historical submission lock is not empty')
        else:
            value = json.loads(data)
            require(value.get('job_id') == job and value.get('state') == name[12:-5],
                    'historical submission identity changed')
        records.append([name, identity(path.lstat()), hashlib.sha256(data).hexdigest()])
    return [identity(sub.lstat(), True), records]


def directory_references_sql(job):
    """Owned artifact rows remain history; unrelated path consumers block detach."""
    require(re.fullmatch(r'[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}', job), 'invalid historical execution')
    arms = []
    for table, field in (('result_media', 'storage_key'), ('field_render_cache', 'storage_key'),
                         ('remote_asset_references', 'local_storage_key'),
                         ('remote_asset_references', 'cached_storage_key')):
        arms.append(f"EXISTS(SELECT FROM {table} WHERE starts_with({field},'jobs/{job}/'))")
    arms.append(f"""EXISTS(SELECT FROM solver_evidence_artifacts f
      WHERE starts_with(f.storage_key,'jobs/{job}/') AND NOT
        (f.sim_job_id IS NOT DISTINCT FROM '{job}'::uuid AND f.engine_job_id IS NOT DISTINCT FROM '{job}'
         AND EXISTS(SELECT FROM result_attempts a WHERE a.id=f.result_attempt_id AND a.sim_job_id='{job}'
           AND a.engine_job_id='{job}' AND a.result_id IS NOT DISTINCT FROM f.result_id
           AND a.engine_case_slug IS NOT DISTINCT FROM f.engine_case_slug)))""")
    return 'SELECT ' + ' OR '.join(arms)


@contextlib.contextmanager
def held_commit(n, query, pair, hub, pinned, expected=None, paths=None, seconds=5):
    with H['held_final_commit'](n, query, pair, hub, pinned, expected, None, seconds) as active:
        require(active(directory_references_sql(pair[0])) == ['f'], 'historical directory acquired a reference')
        yield active


def metadata(root, proofs):
    """Account for redundant evidence and disposable control state without copies.

    The caller has already compared every full point (including force history)
    with its signed report. Headers must also match verified Google reports;
    unknown extra evidence is not reclassified as disposable metadata.
    """
    raw = {'result.json': read_file(root / 'result.json')}
    result = json.loads(raw['result.json'])
    header = {k: v for k, v in result.items() if k != 'polars'}
    require(proofs and all(p.get('reportsGcsVerified') is True
                          and p.get('resultHeader') == header for p in proofs),
            'result metadata lacks equivalent Google-held report')
    by_case = {}
    for polar in result['polars']:
        points = (polar.get('points') or []) + (polar.get('attempts') or [])
        require(points, 'unreported empty historical polar')
        for point in points:
            source = next((p for p in proofs if p['signedPoint'] == point), None)
            require(source is not None and source.get('polarHeader') ==
                    {k: v for k, v in polar.items() if k not in ('points', 'attempts')},
                    'polar metadata lacks equivalent Google-held report')
        for collection in ('points', 'attempts'):
            for point in polar.get(collection, []):
                case = by_case.setdefault(point['case_slug'], {
                    **{k: polar.get(k) for k in ('speed', 'chord', 'reynolds', 'mach')}, 'points': [], 'attempts': []})
                require(all(case[k] == polar.get(k) for k in ('speed', 'chord', 'reynolds', 'mach')),
                        'ambiguous continuation polar')
                case[collection].append(point)
    names = {name for name in ('request.json', 'status.json', 'result.json', 'runtime.json',
             '.execution-owner.json', '.stripped.json', H['INTENT'], H['DONE']) if os.path.lexists(root / name)}
    sidecars = root / 'continuation-metadata'
    if os.path.lexists(sidecars):
        require(sidecars.resolve(strict=True) == sidecars and sidecars.is_dir(), 'unsafe continuation metadata')
        for path in sidecars.iterdir():
            data = read_file(path)
            value = json.loads(data)
            case = value.get('case_slug')
            require(case in by_case and path.name == hashlib.sha256(case.encode()).hexdigest() + '.json'
                    and value == dict(schema_version=1, case_slug=case, job_id=root.name,
                                      requested_engine=result.get('requested_engine'), engine=result.get('engine'),
                                      polars=[by_case[case]]), 'unreported continuation metadata: ' + path.name)
            names.add(path.relative_to(root).as_posix())
            raw[path.relative_to(root).as_posix()] = data
    for proof in proofs:
        marker = proof['directory'] + '/historical_raw_custody.database.json'
        if os.path.lexists(root / marker):
            names.add(marker)
    for name in names - raw.keys():
        raw[name] = read_file(root / name)
    return {name: (len(data), hashlib.sha256(data).hexdigest()) for name, data in raw.items()}


def archived_files(root, proofs):
    """Bind every alias to its actual archived role, including every processor rank."""
    from airfoilfoam.closed_progressive_retention import _case_path
    result = {}
    meshes = {}
    def add(name, size, sha):
        result.setdefault(str(name), set()).add((size, sha))
    for proof in proofs:
        directory = PurePosixPath(proof['directory'])
        body = read_file(root / directory / 'evidence_manifest.json', 8 * 1024**2)
        manifest = json.loads(body)
        case = PurePosixPath(*directory.parts[:2])
        post = _case_path(root.name, manifest['postPath'], case)
        custody = proof['historicalRaw']
        add(directory / 'evidence_manifest.json', len(body), custody['manifest_sha256'])
        add(directory / 'engine_evidence.tar.zst', custody['stored_bytes'], custody['stored_sha256'])
        excluded = [PurePosixPath(p) for p in (*manifest.get('bundleExcludes', []), 'frames')]
        for member in manifest['files']:
            name = PurePosixPath(member['path'])
            if any(name.is_relative_to(p) for p in excluded):
                continue
            size, sha = member['byteSize'], member['sha256']
            add(directory / name, size, sha)
            if name.parts[0] == 'time_directories':
                add(post / PurePosixPath(*name.parts[1:]), size, sha)
            elif name.parts[:2] == ('openfoam', 'transient'):
                add(post / PurePosixPath(*name.parts[2:]), size, sha)
            elif name.parts[:2] in (('openfoam', 'constant'), ('openfoam', 'system')):
                add(case / PurePosixPath(*name.parts[1:]), size, sha)
            elif name.parts[:2] == ('openfoam', 'postProcessing'):
                add(post / PurePosixPath(*name.parts[1:]), size, sha)
            elif name.parts[:3] == ('openfoam', 'logs', post.name):
                add(post / PurePosixPath(*name.parts[3:]), size, sha)
            elif len(name.parts) > 2 and name.parts[0] == 'openfoam' and re.fullmatch(r'processor[0-9]+', name.parts[1]):
                add(case / PurePosixPath(*name.parts[1:]), size, sha)
            if name.parts[:3] in (('openfoam', 'constant', 'polyMesh'),
                                  ('openfoam', 'transient', 'constant')) and 'polyMesh' in name.parts:
                tail = PurePosixPath(*name.parts[name.parts.index('polyMesh') + 1:]).as_posix()
                meshes.setdefault(tail, set()).add((size, sha))
    return result, meshes


def scan(root, allowed=None, disposable=None, *, sealed=None, native_locks=None):
    """One complete traversal, no ignored prefixes, no hardlinks or external mounts."""
    device = root.lstat().st_dev
    # Do not let creation of an empty publication fence change a reviewed plan,
    # even if it causes the root directory itself to allocate another block.
    entries, allocated, files = [], 0, 0
    known = {r[0]: r for r in sealed} if sealed is not None else None
    stack = [root]
    while stack:
        folder = stack.pop()
        with os.scandir(folder) as stream:
            children = sorted(stream, key=lambda x: x.name)
        for child in children:
            path = Path(child.path)
            name = path.relative_to(root).as_posix()
            st = child.stat(follow_symlinks=False)
            require(st.st_dev == device, 'foreign mount: ' + name)
            if native_locks is not None and name in native_locks:
                require(identity(st) == native_locks[name] and read_file(path, 0) == b'',
                        'historical native lock changed')
                continue
            row = [name, identity(st, stat.S_ISDIR(st.st_mode))]
            if known is not None:
                require(name in known and row == known[name][:2], 'unverified entry during removal')
            if stat.S_ISDIR(st.st_mode):
                stack.append(path)
            elif stat.S_ISLNK(st.st_mode):
                require(st.st_nlink == 1 and path.name in ('polyMesh', 'uniform'), 'unproved source link: ' + name)
                raw = os.readlink(path)
                row.append(['link', raw])
                if sealed is None:
                    target = Path(os.path.normpath(path.parent / raw))
                    require(target.is_relative_to(root) and target.resolve(strict=True) == target and target.is_dir(),
                            'external or redirected source link: ' + name)
                    require(path.name == 'uniform' or target.is_relative_to(root / 'meshes')
                            and target.parts[-2:] == ('constant', 'polyMesh'), 'unproved mesh link: ' + name)
                files += 1
            else:
                require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, 'shared, linked or special source: ' + name)
                files += 1
                if allowed is not None:
                    sha = hashlib.sha256()
                    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as source:
                        require(identity(os.fstat(source.fileno())) == row[1], 'source replaced: ' + name)
                        for block in iter(lambda: source.read(1024**2), b''):
                            sha.update(block)
                        require(identity(os.fstat(source.fileno())) == row[1] == identity(path.lstat()), 'source changed: ' + name)
                    actual = (st.st_size, sha.hexdigest())
                    require(actual == (disposable or {}).get(name) or actual in allowed.get(name, ()),
                            'missing exact archive proof: ' + name)
                    row.append(sha.hexdigest())
            require(len(entries) < MAX_ENTRIES, 'historical directory exceeds inventory bound')
            entries.append(row)
            allocated += st.st_blocks * 512
    entries.sort()
    if sealed is not None:
        require(all(r[0] in known and r[:2] == known[r[0]][:2]
                    and (not stat.S_ISLNK(r[1][2]) or r == known[r[0]]) for r in entries),
                'unverified entry during removal')
    return entries, files, allocated


def validate_journal(sub, authority, expected):
    value = json.loads(read_file(sub / JOURNAL, MAX_JOURNAL))
    item = value['receipt']
    require(item['job'] == sub.name and item['authority'] == authority and item['basis'] == BASIS
            and (expected is None or item['plan'] == expected)
            and item['plan'] == digest({k: v for k, v in item.items() if k != 'plan'})
            and item['inventory'] == digest([value['owner'], value['fence'], value['entries']]),
            'historical retirement journal changed')
    native_locks = value.get('nativeLocks')
    require(type(native_locks) is dict and set(native_locks) == {'.execute.lock', '.publication.lock'},
            'invalid historical native lock inventory')
    for saved in native_locks.values():
        require(type(saved) is list and len(saved) == 7 and all(type(v) is int for v in saved)
                and stat.S_ISREG(saved[2]) and saved[3] == 0 and saved[-1] == 1,
                'invalid historical native lock identity')
    require(not any(r[0] in native_locks for r in value['entries']), 'historical native locks overlap inventory')
    return value


def native(root, engine, proofs, authority, expected=None, dependencies=None, lock_identity=None,
           guard=None, guard_deadline=None):
    from airfoilfoam import closed_progressive_retention as c
    from airfoilfoam.worker_retirement import _lock, _publish_journal
    require(dependencies is not None and set(dependencies) == set(H['DEPENDENCIES']) | set(EXTRA_DEPENDENCIES),
            'historical directory verifier is unpinned')
    for name, sha in dependencies.items():
        require(hashlib.sha256(Path(c.__file__).with_name(name).read_bytes()).hexdigest() == sha,
                'historical directory verifier changed')
    require(root.is_absolute() and re.fullmatch(r'[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}', root.name)
            and engine in ('cancelled', 'failed') and H['SHA'].fullmatch(authority), 'invalid historical directory owner')
    sub = root.parent.parent / 'submissions' / root.name
    require(root.parent.resolve(strict=True) == root.parent and sub.resolve(strict=True) == sub and sub.is_dir()
            and sub.stat().st_dev == root.parent.stat().st_dev, 'unsafe historical submission')
    with contextlib.ExitStack() as locks:
        locks.enter_context(_lock(sub / '.submission.lock'))
        pinned_fence = fence(sub, root.name)
        journal = validate_journal(sub, authority, expected) if os.path.lexists(sub / JOURNAL) else None
        native_locks = {}
        present = os.path.lexists(root)
        if present:
            require(root.resolve(strict=True) == root and root.is_dir(), 'unsafe historical source')
            for name in ('.execute.lock', '.publication.lock'):
                path = root / name
                if os.path.lexists(path):
                    locks.enter_context(_lock(path))
                    native_locks[name] = identity(path.lstat())
                    require(read_file(path, 0) == b'', 'nonempty historical directory lock')
                else:
                    native_locks[name] = None
            if journal is None:
                require(native_locks['.execute.lock'] is not None, 'missing historical directory lock: .execute.lock')
                identities = {name: saved[:2] if saved is not None else None for name, saved in native_locks.items()}
                H['native'](root, engine, proofs, authority,
                            dependencies={k: dependencies[k] for k in H['DEPENDENCIES']}, lock_identity=identities)
                disposable = metadata(root, proofs)
                allowed, mesh_members = archived_files(root, proofs)
                for path in (root / 'meshes').rglob('*'):
                    if path.is_file() and 'polyMesh' in path.parts:
                        tail = PurePosixPath(*path.parts[path.parts.index('polyMesh') + 1:]).as_posix()
                        allowed[path.relative_to(root).as_posix()] = mesh_members.get(tail, set())
                if os.path.lexists(root / 'cancelled'):
                    require(read_file(root / 'cancelled', 9) == b'cancelled', 'invalid historical cancel marker')
                    allowed['cancelled'] = {(9, hashlib.sha256(b'cancelled').hexdigest())}
                entries, files, allocated = scan(root, allowed, disposable, native_locks=native_locks)
                owner = [identity(root.parent.lstat(), True), identity(root.lstat(), True)]
                item = dict(version=2, basis=BASIS, job=root.name, authority=authority,
                            inventory=digest([owner, pinned_fence, entries]), files=files,
                            allocatedBytes=allocated, workingFiles=[])
                item['plan'] = digest(item)
                require("'" not in encode(item), 'historical directory receipt contains unsupported path quoting')
                if expected is None:
                    return item
                require(item['plan'] == expected, 'historical directory changed since preview')
                # Native lock files are disposable fences, excluded from the
                # plan inventory. A crash before publishing the journal can
                # therefore retry the same plan after creating this empty lock.
                if native_locks['.publication.lock'] is None:
                    path = root / '.publication.lock'
                    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                    locks.callback(os.close, fd)
                    os.fsync(fd)
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    native_locks['.publication.lock'] = identity(os.fstat(fd))
                    require(identity(path.lstat()) == native_locks['.publication.lock'], 'historical publication lock changed')
                    H['sync_directory'](root)
                value = dict(receipt=item, owner=owner, fence=pinned_fence, entries=entries, nativeLocks=native_locks)
                body = encode(value).encode()
                require(len(body) <= MAX_JOURNAL, 'historical directory exceeds journal bound')
                _publish_journal(sub / JOURNAL, body)
            else:
                value, item = journal, journal['receipt']
                require([identity(root.parent.lstat(), True), identity(root.lstat(), True)] == value['owner']
                        and value['fence'] == pinned_fence, 'historical retirement owner changed')
                require(all(saved is None or saved == value['nativeLocks'][name]
                            for name, saved in native_locks.items()), 'historical native lock changed')
                # Authenticate every survivor before the short database gate.
                # Missing archives are allowed only as this journal's already
                # removed entries; fresh Google custody is checked by the hub.
                allowed = {r[0]: {(r[1][3], r[2])} for r in value['entries'] if stat.S_ISREG(r[1][2])}
                remaining, _, _ = scan(root, allowed, sealed=value['entries'], native_locks=native_locks)
                require(all(native_locks.values()) or not remaining,
                        'historical native barrier missing before final directory removal')
                if expected is None:
                    return item
        else:
            require(journal is not None, 'missing source or authenticated retirement journal')
            value, item = journal, journal['receipt']
            require(value['fence'] == pinned_fence and identity(root.parent.lstat(), True) == value['owner'][0],
                    'historical retirement owner changed')
            if expected is None:
                return item
        require(expected == item['plan'], 'historical directory changed since preview')
        require(callable(guard) and guard(item) is True and callable(guard_deadline),
                'historical directory authority not held')
        lease = guard_deadline()
        require(type(lease) in (float, int) and math.isfinite(lease) and lease > 0, 'invalid historical directory commit lease')
        deadline = min(time.monotonic() + H['COMMIT_SECONDS'], lease)
        def held():
            require(time.monotonic() < deadline and fence(sub, root.name) == pinned_fence,
                    'historical directory commit lease or cancellation fence changed')
        held()
        if present:
            require(root.resolve(strict=True) == root and root.is_dir()
                    and [identity(root.parent.lstat(), True), identity(root.lstat(), True)] == value['owner'],
                    'historical directory changed before removal')
            remaining, _, _ = scan(root, sealed=value['entries'], native_locks=native_locks)
            # Unlink in place. No source bytes are ever renamed or copied into
            # submissions, a staging directory, or another history location.
            for row in sorted(remaining, key=lambda r: (r[0].count('/'), r[0]), reverse=True):
                held()
                path = root / row[0]
                directory = stat.S_ISDIR(row[1][2])
                require(identity(path.lstat(), directory) == row[1], 'historical entry changed before unlink')
                path.rmdir() if directory else path.unlink()
            # Keep both native fences until every content entry is gone. An
            # interruption here leaves only empty locks; the permanent locked
            # submission/cancellation fence protects that final retry.
            for name in ('.publication.lock', '.execute.lock'):
                if native_locks[name] is not None:
                    held()
                    path = root / name
                    require(identity(path.lstat()) == native_locks[name], 'historical native lock changed')
                    path.unlink()
            held()
            root.rmdir()
            H['sync_directory'](root.parent)
        held()
        require(not os.path.lexists(root), 'historical directory remains')
        # Only this hash journal survives until the database confirms commit.
        return item


def committed_receipt(n, query, pair, expected):
    """Read an exact committed removal, including after a lost COMMIT reply."""
    job, _ = pair
    require(H['SHA'].fullmatch(expected), 'invalid historical confirmation plan')
    rows = query(f"""WITH chosen(id,signature) AS {n['selection']([pair])}
      SELECT j.strip_report->'workerRetirement' FROM chosen c JOIN sim_jobs j ON j.id=c.id
      WHERE j.status='cancelled' AND j.engine_state IN ('cancelled','failed')
        AND j.engine_job_id=j.id::text AND j."ingestedAt" IS NOT NULL
        AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
        AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
        AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{n['N']['CURRENT']}'
        AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{n['GENERATION']}'
        AND j.strip_report ? 'workerRetirement'""")
    if not rows:
        return None
    require(len(rows) == 1, 'ambiguous committed historical removal')
    value = json.loads(rows[0])
    require(value.pop('state', None) == value.pop('status', None) == 'removed'
            and value.pop('authorizedAt', None) and value.pop('removedAt', None)
            and value.get('job') == job and value.get('basis') == BASIS and value.get('version') == 2
            and value.get('plan') == expected
            and value['plan'] == digest({k: v for k, v in value.items() if k != 'plan'}),
            'committed historical removal differs')
    return value


def confirm_removal(root, item):
    """Prune only a hash journal after the caller reads the committed receipt.

    No history or settings are read or transferred here. A replay after pruning
    is a no-op; an interrupted removal keeps its journal and original source.
    """
    import fcntl
    sub = root.parent.parent / 'submissions' / root.name
    require(root.is_absolute() and sub.resolve(strict=True) == sub and sub.is_dir()
            and root.parent.resolve(strict=True) == root.parent, 'unsafe historical confirmation')
    path = sub / '.submission.lock'
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as lock:
        before = os.fstat(lock.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, 'unsafe historical confirmation lock')
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(identity(path.lstat()) == identity(before), 'historical confirmation lock changed')
        pinned = fence(sub, root.name)
        require(not os.path.lexists(root), 'historical removal remains')
        if not os.path.lexists(sub / JOURNAL):
            return
        value = validate_journal(sub, item['authority'], item['plan'])
        require(value['receipt'] == item and value['fence'] == pinned
                and identity(root.parent.lstat(), True) == value['owner'][0],
                'committed historical journal differs')
        (sub / JOURNAL).unlink()
        H['sync_directory'](sub)
