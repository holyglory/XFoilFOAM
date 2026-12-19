"""Manual cancelled-job retirement with bijective historical/registered custody.

No default retention, diagnostic, orphan or conflict path uses this extension.
Byte verification and transport precede the existing bounded database fences.
"""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shlex
import stat
import subprocess
import time

SECONDS = 5


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def owner_sql(n, pairs, hub):
    sql = n['locked_sql'](pairs, hub)
    if hub:
        old = 'AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)'
        require(sql.count(old) == 1, 'historical alias owner guard changed')
        sql = sql.replace(old, '''AND j.completed_cases=(SELECT count(*) FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM progressive_remote_evidence_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT result_attempt_id) FROM progressive_remote_evidence_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM sync_brokered_evidence_uploads x WHERE x.engine_job_id=j.id::text)
          AND NOT EXISTS(SELECT FROM progressive_remote_diagnostic_receipts x WHERE x.sim_job_id=j.id)''')
    suffix = 'ORDER BY j.id FOR UPDATE OF j SKIP LOCKED'
    require(sql.endswith(suffix), 'historical alias owner lock changed')
    extra = '''AND j.status='cancelled' AND j.engine_state='cancelled' AND p.status='cancelled'
      AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at<=now())
      AND NOT EXISTS(SELECT FROM sim_jobs child WHERE child.parent_job_id=j.id
        OR child.request_payload#>>'{engineRequest,continue_from,engine_job_id}'=j.id::text
        OR child.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'=j.id::text)
      AND NOT EXISTS(SELECT FROM result_media m WHERE starts_with(m.storage_key,'jobs/'||j.id::text||'/'))
      AND NOT EXISTS(SELECT FROM field_render_cache m WHERE starts_with(m.storage_key,'jobs/'||j.id::text||'/'))
      AND NOT EXISTS(SELECT FROM remote_asset_references m WHERE
        starts_with(m.local_storage_key,'jobs/'||j.id::text||'/') OR starts_with(m.cached_storage_key,'jobs/'||j.id::text||'/'))
      AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines x WHERE x.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines x WHERE x.engine_job_id=j.id::text)
      AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.latest_result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','running'))
      AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans q WHERE q.parent_job_id=j.id)
      AND NOT EXISTS(SELECT FROM sim_urans_requests q WHERE q.continue_from_result_id IN
        (SELECT result_id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','submitted','running','ingesting'))
      AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions q WHERE q.result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.requested_action='continue_exact_case'
        AND q.state IN ('pending','routing','routed','waiting','blocked'))
    '''
    if not hub:
        extra += f'''AND j.request_payload#>>'{{remoteProgressiveExecution,solverId}}'='{n['N']['SOLVER']}'
          AND j.request_payload#>>'{{remoteProgressiveExecution,promiseId}}'=p.id::text
          AND EXISTS(SELECT FROM sync_api_settings settings WHERE settings.id=1
            AND settings.remote_solver_registered_id='{n['N']['SOLVER']}'
            AND settings.upstream_base_url=j.request_payload->>'upstreamBaseUrl'
            AND settings.upstream_base_url=p.source_base_url)
          AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts x WHERE x.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims x WHERE x.sim_job_id=j.id AND x.claim_expires_at>now())
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_hub_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT result_attempt_id) FROM progressive_worker_hub_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_archive_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(DISTINCT brokered_upload_id) FROM progressive_worker_archive_receipts x WHERE x.sim_job_id=j.id)
          AND j.completed_cases=(SELECT count(*) FROM progressive_worker_archive_reclaims x WHERE x.sim_job_id=j.id)
        '''
    return sql[:-len(suffix)] + extra + ' ORDER BY j.id'


def aliases_sql(n, pairs):
    # Explicit value-level equality: a newer registered report sequence may
    # name the same immutable bytes; no other field gets an alias exception.
    fields = ('solver_id', 'source_instance_id', 'promise_id', 'stored_sha256', 'tar_sha256',
              'manifest_sha256', 'bundled_file_count', 'zstd_level', 'bucket', 'object_key',
              'generation', 'crc32c', 'verified_at')
    match = ' AND '.join(f'h.{key}=u.{key}' for key in fields)
    return f'''WITH chosen(id,signature) AS {n['selection'](pairs)}
      SELECT h.sim_job_id,jsonb_build_object('point',h.point_content_signature,'alias',to_jsonb(h))
      FROM chosen c JOIN progressive_historical_raw_archives h ON h.sim_job_id=c.id AND h.assignment_signature=c.signature
      JOIN progressive_remote_evidence_receipts r ON r.sim_job_id=h.sim_job_id
        AND r.point_content_signature=h.point_content_signature AND h.sequence<=r.sequence
      JOIN progressive_remote_dispatches d ON d.sim_job_id=h.sim_job_id AND d.promise_id=h.promise_id
        AND d.solver_id=h.solver_id AND d.content_signature=h.assignment_signature
      JOIN sync_sweep_promises p ON p.id=h.promise_id AND p.source_instance_id=h.source_instance_id
      JOIN registered_remote_solvers owner ON owner.id=h.solver_id AND owner.instance_id=h.source_instance_id
        AND owner.revoked_at IS NULL
      JOIN sync_brokered_evidence_uploads u ON u.engine_job_id=h.sim_job_id::text
        AND u.canonical_result_attempt_id=r.result_attempt_id AND {match}
        AND h.stored_bytes=u.stored_byte_size AND h.tar_bytes=u.tar_byte_size AND h.manifest_bytes=u.manifest_byte_size
      ORDER BY h.sim_job_id,h.point_content_signature'''


def snapshot(n, query, pairs, hub):
    ready, held = {}, {}
    for line in query(owner_sql(n, pairs, hub)):
        job, engine, count, promise, sibling = line.split('|', 4)
        require(job not in ready and 0 < int(count) <= 64 and json.loads(sibling) is None,
                'historical alias unexpected execution')
        ready[job] = [engine, int(count), promise, [], None]
    selected = [pair for pair in pairs if pair[0] in ready]
    if selected:
        sql = n['points_sql'](selected, hub)
        tail = ' FOR SHARE OF ' + ('a,u,s,b' if hub else 'a,h,l,t') + ' NOWAIT'
        require(sql.endswith(tail), 'historical alias point lock changed')
        for line in query(sql[:-len(tail)]):
            job, item = line.split('|', 1)
            ready[job][3].append(json.loads(item))
        if hub:
            aliases = {}
            for line in query(aliases_sql(n, selected)):
                job, value = line.split('|', 1)
                value = json.loads(value)
                key = (job, value['point'])
                require(key not in aliases, 'historical alias ambiguous custody')
                aliases[key] = value['alias']
            for job, group in ready.items():
                for point in group[3]:
                    point['alias'] = aliases.pop((job, point['point']), None)
            require(not aliases, 'historical alias unmatched custody')
    for job, (_, count, _, points, _) in list(ready.items()):
        if not n['complete_inventory'](points, count, hub) or (hub and any(not p.get('alias') for p in points)):
            held[job] = 'historical-alias-bijection'
            del ready[job]
    for job, _ in pairs:
        if job not in ready and job not in held:
            held[job] = 'hub-alias-owner' if hub else 'worker-alias-owner'
    return ready, held


def read_only(n, query, pairs, hub):
    query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
    try:
        return snapshot(n, query, pairs, hub)
    finally:
        query('ROLLBACK')


@contextlib.contextmanager
def final_gate(n, gates, query, pair, hub, pinned, *, until=None):
    query('BEGIN')
    try:
        deadline = min(time.monotonic() + SECONDS, until if until is not None else float('inf'))
        def active(sql):
            left = int((deadline - time.monotonic()) * 1000)
            require(left > 0, 'historical alias commit deadline')
            result = query(f"SET LOCAL statement_timeout='{left}ms'; " + sql)
            require(time.monotonic() < deadline, 'historical alias commit deadline')
            return result
        active.deadline = deadline
        # Reuse the proven FK barriers and the short NOWAIT phantom gate.
        # No hashing, cloud reader or ordinary snapshot uses these locks.
        gates['fence'](n, active, [pair], hub)
        gates['commit_fence'](active, hub)
        if hub:
            chosen = n['selection']([pair])
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT r.result_attempt_id FROM progressive_remote_evidence_receipts r
              JOIN chosen c ON c.id=r.sim_job_id ORDER BY r.result_attempt_id FOR SHARE OF r NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT s.id FROM solver_evidence_archives s
              JOIN result_attempts a ON a.id=s.result_attempt_id JOIN chosen c ON c.id=a.sim_job_id
              ORDER BY s.id FOR SHARE OF s NOWAIT''')
            active(f'''WITH chosen(id,signature) AS {chosen} SELECT b.id FROM solver_evidence_blobs b
              JOIN solver_evidence_archives s ON s.blob_id=b.id JOIN result_attempts a ON a.id=s.result_attempt_id
              JOIN chosen c ON c.id=a.sim_job_id ORDER BY b.id FOR SHARE OF b NOWAIT''')
        current, held = snapshot(n, active, [pair], hub)
        require(not held and current == pinned, 'historical alias ownership changed')
        transaction, = active('SELECT txid_current()::text')
        active.transaction = transaction
        yield active
        require(active('SELECT txid_current_if_assigned()::text') == [transaction], 'historical alias gate lost')
        active('COMMIT')
    except BaseException:
        query('ROLLBACK')
        raise


def raw_files(n, root, folder, point):
    require(set(os.listdir(folder)) == {'engine_evidence.tar.zst', 'evidence_manifest.json', 'openfoam', 'time_directories'},
            'historical alias raw layout')
    manifest = n['checked_bytes'](folder / 'evidence_manifest.json', 64 * 1024**2)
    require(len(manifest) == point['manifestSize'] and hashlib.sha256(manifest).hexdigest() == point['manifest'],
            'historical alias manifest differs')
    m = json.loads(manifest)
    case = folder.parent.parent
    containers = (case, Path('/data/airfoilfoam/jobs') / root.name / case.relative_to(root))
    require(any(m.get('casePath') == str(path) for path in containers), 'historical alias case identity differs')
    require(m.get('bundleExcludes') == ['frames'] and type(m.get('files')) is list and m['files']
            and not any((m.get('media') or {}).get(k) for k in ('requestedFields', 'instantaneous', 'mean', 'video')),
            'historical alias unaccounted outputs')
    expected = {}
    for entry in m['files']:
        rel = Path(entry['path'])
        require(not rel.is_absolute() and '..' not in rel.parts and len(rel.parts) > 1
                and rel.parts[0] in ('openfoam', 'time_directories') and str(rel) == entry['path']
                and rel not in expected, 'historical alias member path')
        expected[rel] = (entry['sha256'], entry['byteSize'])
    bundle = folder / 'engine_evidence.tar.zst'
    archive = n['verify_aborted_bundle'](root, folder, point['manifest'])
    require(list(archive) == [point['sha'], point['size'], point['tarSha'], point['tarSize'], point['members']]
            and point['members'] == len(expected) and n['streamed_digest'](bundle) == (point['sha'], point['size']),
            'historical alias archive differs')
    actual = set()
    for path in folder.rglob('*'):
        st = path.lstat()
        require(not path.is_symlink() and (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode)),
                'historical alias linked or special member')
        if stat.S_ISDIR(st.st_mode) or path in (bundle, folder / 'evidence_manifest.json'):
            continue
        rel = path.relative_to(folder)
        require(rel in expected and n['streamed_digest'](path) == expected[rel], 'historical alias unpacked member differs')
        actual.add(rel)
    require(actual == set(expected), 'historical alias missing unpacked member')
    return {folder / rel for rel in expected} | {bundle}


def scientific(n, root, engine, points):
    require(points and all(p.get('alias') and 'diagnostic' not in p for p in points.values()),
            'historical alias point proof missing')
    paths, raw = set(), []
    def verify(local_root, folder, point):
        raw.append(folder)
        return raw_files(n, local_root, folder, point)
    folders = n['scientific'](root, engine, points, raw_validator=verify, raw_paths=paths)
    require(1 <= len(raw) <= 3, 'historical alias raw folder count')
    return folders, paths


def identity(st):
    return [st.st_dev, st.st_ino, st.st_mode] + ([] if stat.S_ISDIR(st.st_mode) else
            [st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink])


def removal_plan(root):
    # Seal every pathname, including empty directories, before the final gate.
    entries = []
    for path in root.rglob('*'):
        st = path.lstat()
        require(st.st_dev == root.lstat().st_dev and
                (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode)),
                'historical alias foreign entry')
        entries.append([path.relative_to(root).as_posix(), identity(st)])
    require(len(entries) <= 100_000, 'historical alias entry limit')
    return sorted(entries, key=lambda row: (-len(Path(row[0]).parts), row[0]))


def remove(stage, entries, publication, deadline):
    # No recursive rediscovery and no unbounded rmtree under the database gate.
    # A partial removal remains held; it never becomes a new custody proof.
    for name, before in entries:
        require(time.monotonic() < deadline, 'historical alias removal deadline')
        path = stage / name
        st = path.lstat()
        require(identity(st) == before, 'historical alias entry changed before unlink')
        path.rmdir() if stat.S_ISDIR(st.st_mode) else path.unlink()
    require(publication is not None, 'historical alias publication fence missing')
    lock = stage / '.publication.lock'
    st = lock.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_size == 0 and st.st_nlink == 1
            and [st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns] == publication
            and time.monotonic() < deadline, 'historical alias publication fence changed')
    lock.unlink()
    stage.rmdir()


def grant_deadline(reply, job, plan, started):
    require(type(reply) is dict and set(reply) == {'job','plan','authorized','maxAgeSeconds'}
            and reply['job'] == job and reply['plan'] == plan and reply['authorized'] is True
            and type(reply['maxAgeSeconds']) in (int,float) and 0 < reply['maxAgeSeconds'] <= SECONDS,
            'historical alias hub gate missing')
    # Start before sending the challenge. Charging the full round trip is
    # conservative even when the two hosts' monotonic clocks differ.
    deadline = started + reply['maxAgeSeconds']
    require(time.monotonic() < deadline, 'historical alias hub grant expired')
    return deadline


def remote(n, gates, pair, hub, cloud, plans, code_sha):
    job, signature = pair
    n['check_volume']()
    with n['database'](False) as query:
        worker, held = read_only(n, query, [pair], False)
        if held:
            print(n['encode'](dict(op='result', result=dict(ok={}, held=held))), flush=True)
            return
        # compare annotates its private copy with native signed custody.
        points = n['compare'](job, json.loads(n['encode'](hub[job])), worker[job])
        for point in points.values():
            pointer, alias = point['receipt']['remote'], point['alias']
            require(pointer.get('zstdLevel') == alias['zstd_level'],
                    'historical alias signed pointer differs')
        proof = n['digest'](['cancelled-delivered-historical-aliases-v1', pair, hub, worker, cloud, code_sha])
        apply = plans is not None
        with contextlib.ExitStack() as held_gate:
            active = None
            def guard(item):
                nonlocal active
                require(item['plan'] == plans[job], 'historical alias reviewed plan differs')
                started = time.monotonic()
                print(n['encode'](dict(op='commit', job=job, plan=plans[job])), flush=True)
                reply = gates['read_line'](sys_stdin(), time.monotonic() + 15)
                until = grant_deadline(reply, job, plans[job], started)
                active = held_gate.enter_context(final_gate(n, gates, query, pair, False, worker, until=until))
                return active.deadline
            live = n['N']['in_use'](n['VOLUME'])
            def lease():
                return active is None or (time.monotonic() < active.deadline
                    and active('SELECT txid_current_if_assigned()::text') == [active.transaction])
            info = n['retire'](n['VOLUME'], job, worker[job][0], points, proof, live, lease, apply,
                               plans[job] if apply else None, alias_mode=globals(), final_guard=guard)
            if apply:
                require(active is not None and active(n['record_sql'](job, info)) == [job], 'historical alias record mismatch')
        if apply:
            n['confirm_retirement'](n['VOLUME'], job, info)
    print(n['encode'](dict(op='result', result=dict(ok={job: [info['plan'], info['allocatedBytes'], info['files']]}, held={}))), flush=True)


def sys_stdin():
    import sys
    return sys.stdin.buffer


def controller(n, code, gate_code, source, values, discard):
    gates = {}
    exec(compile(gate_code, '<historical commit gates>', 'exec'), gates)
    if discard is None:
        pairs, plans = n['roster'](values), None
    else:
        require(all(len(row) == 3 and n['SHA'].fullmatch(row[2]) for row in values)
                and n['digest'](sorted(values)) == discard, 'exact reviewed alias plan required')
        pairs = n['roster']([row[:2] for row in values])
        plans = {row[0]: row[2] for row in values}
    done = {}
    code_sha = hashlib.sha256((source + code + gate_code).encode()).hexdigest()
    for pair in pairs:
        job = pair[0]
        try:
            with n['database'](True) as query:
                hub, held = read_only(n, query, [pair], True)
                if held:
                    print(n['encode'](dict(ok={}, held=held)), flush=True)
                    continue
                cloud = n['cloud_check'](hub, historical_aliases=True)
                require(set(cloud) == {job} and cloud[job].get('checked') == len(hub[job][3])
                        + sum(p['history'] is not None for p in hub[job][3]) and not cloud[job].get('error'),
                        'historical alias cloud pin not verified')
                current, held = read_only(n, query, [pair], True)
                require(not held and current == hub, 'historical alias changed during cloud verification')
                boot = source + '\nA={};G={};exec(' + repr(code) + ',A);exec(' + repr(gate_code) + ',G);' + \
                    'A["remote"](globals(),G,*json.loads(' + repr(n['encode']([pair, hub, cloud, plans, code_sha])) + '))\n'
                command = 'ionice -c3 nice -n19 ' + shlex.join(['python3', '-IB', '-c',
                    "import json,sys;exec(compile(json.loads(sys.stdin.buffer.readline()),'<historical alias operator>','exec'))"])
                with subprocess.Popen(n['N']['ssh']('hz-solver2') + [command], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
                    try:
                        proc.stdin.write((n['encode'](boot) + '\n').encode()); proc.stdin.flush()
                        response = gates['read_line'](proc.stdout, time.monotonic() + 1800)
                        authorized = False
                        if plans is not None and response.get('op') == 'commit':
                            require(response == dict(op='commit', job=job, plan=plans[job]), 'historical alias worker challenge changed')
                            with final_gate(n, gates, query, pair, True, hub) as active:
                                left = active.deadline - time.monotonic()
                                require(left > 0, 'historical alias hub grant expired')
                                proc.stdin.write((n['encode'](dict(job=job, plan=plans[job], authorized=True,
                                                                 maxAgeSeconds=left)) + '\n').encode())
                                proc.stdin.flush()
                                authorized = True
                                response = gates['read_line'](proc.stdout, active.deadline)
                        require(response.get('op') == 'result' and (plans is None or authorized or response['result'].get('held')),
                                'historical alias worker result missing')
                        out = response['result']
                        require(set(out['ok']).isdisjoint(out['held']) and set(out['ok']) | set(out['held']) == {job}
                                and proc.wait(timeout=2) == 0, 'historical alias worker result incomplete')
                        current, held = read_only(n, query, [pair], True)
                        require(not held and current == hub, 'historical alias ownership changed after worker action')
                        done.update(out['ok'])
                        print(n['encode'](out), flush=True)
                    finally:
                        if proc.poll() is None:
                            proc.kill(); proc.wait(timeout=2)
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            print(n['encode'](dict(ok={}, held={job: str(error)[:160]})), flush=True)
    print(n['encode'](dict(count=len(done), mode='historical-alias-discard' if plans is not None else 'historical-alias-preview',
                          sha=n['digest']([[j, s, done[j][0]] for j, s in pairs if j in done]))), flush=True)
