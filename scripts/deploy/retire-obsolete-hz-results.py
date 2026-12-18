#!/usr/bin/env python3
"""Discard HZ-only calculations of the October reset, never shared points.

The result table can keep the *first* assignment as owner after a newer
campaign has contributed a second attempt. An obsolete owner is insufficient.
Use the pre-removal identifier and storage inventories, the signed assignment
roster, both deployed databases, and locks around each complete result family.
This tool has no cloud writer and does not change any guard or access policy.
"""
import argparse
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import re
import runpy
import shlex
import subprocess
import time

prior = Path(__file__).with_name("retire-obsolete-hz-reports.py")
if hashlib.sha256(prior.read_bytes()).hexdigest() != "14726b1d37d60a106948876a66cbb5cf38d20bdd9e1dea0eeaaa949e06ecfe87":
    raise ValueError("unexpected report retirement rules")
reports = runpy.run_path(str(prior))
reset = reports["source"]
require, check_db, digest = (reset[k] for k in ("require", "check_db", "digest"))
assertion, database = reports["assertion"], reports["database"]
HZ, HUB = reports["HZ"], reports["HUB"]
ATTEMPTS = "19ec69ab6d4edb13cacd47890e1e587334d70a0c55352656ab3aca1c6239b71c"
HISTORY = "e4ce4698a6d9bbcfcdbaa82177c2b7424b6ec2068407decae41ae25217d0cec3"
POINTS = "e856879923db61254f3a053b9d93a49bd05e24ee0a8e782d043f278935e38089"
PAYLOADS = {
    "47563093b2ad055deebcd0167903f4314bea829d42cafaf92162946a2b4f147c": 8182615,
    "479eeab9a719cea91a71ae1f88deaf8c2660f71a7fb32f025a9ba6cba954afcc": 11061325,
    "99d28328c20585fd355554c4175b139b563448fc3f688586c7a07fd30f878a2f": 17051673,
    "dca48dbf521f7ac7d1f3d57bc94e3fd6e085e2190c2091fd1de83da7084ca4e2": 13836033,
}
CUTOFF = "2026-10-27 00:56:43+00"
SEAL = digest("obsolete-only-v1:" + reports["SEAL"] + ATTEMPTS + HISTORY + POINTS + json.dumps(PAYLOADS, sort_keys=True))


def read(path, expected):
    with gzip.open(path, "rb") as stream:
        raw = stream.read(8 * 1024**2 + 1)
    require(len(raw) <= 8 * 1024**2 and hashlib.sha256(raw).hexdigest() == expected, "wrong or incomplete inventory")
    return [line.split("|") for line in raw.decode("ascii").splitlines()]


def ids(values):
    return reports["scoped"](sorted(set(values)))


def uuid(value):
    return re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", value)


def families(rows, jobs):
    candidates = defaultdict(list)
    shared, seen = set(), set()
    for attempt, job, result, owner, exclusive in rows:
        require(uuid(attempt) and uuid(result) and job in jobs and owner in jobs and
                exclusive in ("t", "f") and attempt not in seen, "unregistered attempt")
        seen.add(attempt)
        if exclusive == "f":
            shared.add(result)
        else:
            candidates[result].append((attempt, job, owner))
    require(shared.isdisjoint(candidates) and all(len({row[2] for row in group}) == 1
            for group in candidates.values()), "mixed result family")
    return candidates, shared


def inventory(args):
    signed = check_db(HZ, reset["INVENTORY"])
    jobs = reset["roster"](signed)
    require(check_db(HUB, reset["hub_proof"](jobs)) == "|".join(["t"] * 10), "hub reset is not proven")
    require(check_db(HZ, reset["worker_access"](jobs)) == "|".join(["t"] * 9), "worker reference changed")
    bindings = dict(zip(jobs, signed.splitlines(), strict=True))
    candidates, shared = families(read(args.attempts, ATTEMPTS), bindings)
    require(len(candidates) == 2496 and sum(map(len, candidates.values())) == 2735
            and len(shared) == 2476, "result count changed")
    stamps = {}
    for result, job, _, _, sha in read(args.points, POINTS):
        require(result in candidates and job == candidates[result][0][2] and result not in stamps
                and re.fullmatch("[0-9a-f]{64}", sha), "wrong result owner")
        stamps[result] = sha
    require(stamps.keys() == candidates.keys(), "result roster differs")
    copies = {}
    for entry in read(args.history, HISTORY):
        kind, exclusive, archive, result, attempt, job, bucket, key, generation, sha, size, crc, instance, raw, n, envelope, m = entry
        if exclusive == "f":
            require(result in shared, "unknown history")
            continue
        require(exclusive == "t" and result in candidates and kind in ("force", "attempt")
                and any(pair[:2] == (attempt, job) for pair in candidates[result]), "history ownership")
        require(uuid(archive) and uuid(instance) and re.fullmatch("[0-9a-f]{64}", sha)
                and int(size) > 0 and sha not in copies, "invalid or duplicated history")
        leaf = f"{sha[:2]}/{sha}"
        if kind == "force":
            relative = f"point-histories/v1/{leaf}.json.gz"
        else:
            require(key == f"attempt-evidence/v1/{instance}/{attempt}/{raw}/{sha}.json.gz", "foreign key")
            identity = [instance, attempt, result, job, bucket, key, generation, raw, int(n),
                        envelope, int(m), sha, int(size), crc]
            address = digest(json.dumps(identity, separators=(",", ":")))
            relative = f"attempt-histories/v1/{address}/{leaf}.jsonl.gz"
        copies[sha] = (relative, int(size), archive, result)
    require(len(copies) == 2766, "history count changed")
    return bindings, candidates, shared, copies, stamps


def reference_check(candidates, shared):
    attempts = sorted(row[0] for group in candidates.values() for row in group)
    # A worker id can occur on the hub as a remote id even without a local FK.
    # Split the lists only to respect the bounded roster reader.
    def literals(keys):
        return " || ".join(ids(keys[n:n+1800]) for n in range(0, len(keys), 1800))
    retired = literals(sorted(candidates))
    owned = literals(attempts)
    answer = check_db(HUB, f"""WITH r AS MATERIALIZED(SELECT unnest({retired}) id),
        a AS MATERIALIZED(SELECT unnest({owned}) id)
        SELECT NOT EXISTS(SELECT FROM results WHERE id IN (SELECT id FROM r)),
          NOT EXISTS(SELECT FROM result_attempts WHERE id IN (SELECT id FROM a) OR result_id IN (SELECT id FROM r)),
          NOT EXISTS(SELECT FROM progressive_remote_evidence_receipts
            WHERE remote_result_id IN (SELECT id FROM r) OR remote_result_attempt_id IN (SELECT id FROM a)),
          NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads
            WHERE remote_result_id IN (SELECT id FROM r) OR remote_result_attempt_id IN (SELECT id FROM a))""")
    require(answer == "t|t|t|t", "hub references a selected calculation")
    # Keep every family once touched by a new campaign, even if a newer
    # transfer has not yet become the canonical selection on this worker.
    used = literals(sorted(shared))
    query = f"""WITH r AS MATERIALIZED(SELECT unnest({retired}) id), a AS MATERIALIZED(SELECT unnest({owned}) id),
        s AS MATERIALIZED(SELECT unnest({used}) id)
        SELECT (SELECT count(*) FROM results WHERE id IN (SELECT id FROM s)),
          NOT EXISTS (SELECT FROM result_attempts WHERE result_id IN (SELECT id FROM r) AND id NOT IN (SELECT id FROM a)),
          NOT EXISTS (SELECT FROM result_attempts WHERE result_id NOT IN (SELECT id FROM r) AND id IN (SELECT id FROM a)),
          NOT EXISTS (SELECT FROM attempt_evidence_storage_policy
            WHERE canary_attempt_id IN (SELECT id FROM a) OR canonical_history_canary_result_id IN (SELECT id FROM r)
            OR short_proof_canary_attempt_id IN (SELECT id FROM a) OR tiny_history_canary_attempt_id IN (SELECT id FROM a)),
          NOT EXISTS (SELECT FROM result_classifications WHERE superseded_by_result_id IN (SELECT id FROM r)),
          NOT EXISTS (SELECT FROM sync_sweep_promise_points
            WHERE result_id IN (SELECT id FROM r) OR result_attempt_id IN (SELECT id FROM a)),
          NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts
            WHERE remote_result_id IN (SELECT id FROM r) OR remote_result_attempt_id IN (SELECT id FROM a)),
          NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads
            WHERE remote_result_id IN (SELECT id FROM r) OR remote_result_attempt_id IN (SELECT id FROM a))"""
    answer = check_db(HZ, query)
    require(answer == f"{len(shared)}|t|t|t|t|t|t|t", "worker references changed: " + answer[:50])
    return check_db(HZ, f"SELECT id FROM results WHERE id=ANY({retired}) ORDER BY id").splitlines()


def values(rows):
    require(rows and all(all(uuid(k) or re.fullmatch("[0-9a-f]{64}", k) for k in row) for row in rows),
            "unsafe identifier")
    return ",".join("(" + ",".join("'" + k + "'" for k in row) + ")" for row in rows)


def release_expired_assignments(bindings, commit):
    """Remove dispatch-only mirrors after revocation, keeping the signed request.

    Expired promises still participate in the remote observation join. Removing
    a stop report without retiring its promise makes that join poll a removed
    workspace forever, even after its CPU reservation is gone.
    """
    rows = [line.split("|") for line in bindings.values()]
    require(len(rows) == reset["COUNT"] and len({row[2] for row in rows}) == len(rows),
            "assignment or expiry scope changed")
    reset["roster"]("\n".join(bindings.values()))
    sql = """BEGIN;
    SET LOCAL search_path=pg_catalog,public;
    SET LOCAL statement_timeout='100s';
    SET LOCAL lock_timeout='1400ms';
    SET LOCAL idle_in_transaction_session_timeout='60s';
    SET LOCAL jit=off;
    SET CONSTRAINTS ALL IMMEDIATE;
    """ + reports["owner_check"]()
    sql += f"""CREATE TEMP TABLE leases(id uuid PRIMARY KEY,sig text,promise uuid UNIQUE NOT NULL) ON COMMIT DROP;
    INSERT INTO leases VALUES {values(rows)};
    ANALYZE leases;
    CREATE TEMP TABLE closed_jobs(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO closed_jobs
      SELECT j.id FROM sim_jobs j JOIN pg_temp.leases l ON l.id=j.id
      JOIN sync_sweep_promises p ON p.id=l.promise AND p.id::text=j.request_payload->>'syncPromiseId'
      JOIN sync_api_settings s ON s.id=1 AND p.source_base_url=s.upstream_base_url
      WHERE {reset["SCOPE"]} AND p.registered_solver_id='{reset["SOLVER"]}'
        AND p.request_payload->>'solverId'=p.registered_solver_id::text
        AND p.status IN ('cancelled','expired') AND p."expiresAt"<now()
        AND j.status IN ('failed','cancelled','done') AND j.engine_state IN ('completed','failed','cancelled')
        AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL AND j."createdAt"<'{CUTOFF}'
        AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
        AND (j.engine_job_id=j.id::text OR (
          j.engine_job_id IS NULL AND j."submittedAt" IS NULL AND j.completed_cases=0
          AND j.status='cancelled' AND j.engine_state='cancelled'
          AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS (SELECT FROM results r WHERE r.sim_job_id=j.id)))
        AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=l.sig
        AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
      ORDER BY j.id FOR UPDATE OF j,p;
    """
    sql += assertion(f"(SELECT count(*) FROM pg_temp.closed_jobs)={len(rows)}", "unsettled assignments")
    sql += assertion("""NOT EXISTS(SELECT FROM sim_jobs x JOIN pg_temp.leases l
        ON x.request_payload->>'syncPromiseId'=l.promise::text WHERE x.id<>l.id)""", "shared promise")
    for relation, key, src in (
        ("progressive_worker_submission_intents", "sim_job_id", "id"),
        ("progressive_worker_reports", "sim_job_id", "id"),
        ("progressive_worker_delivery_points", "sim_job_id", "id"),
        ("progressive_worker_evidence_delivery_claims", "sim_job_id", "id"),
        ("progressive_report_archive_bundles", "sim_job_id", "id"),
        ("progressive_remote_reports", "sim_job_id", "id"),
        ("progressive_remote_dispatches", "promise_id", "promise"),
        ("sync_remote_hub_binding_receipts", "promise_id", "promise"),
        ("sim_rans_polar_promotions", "sync_promise_id", "promise"),
        ("progressive_historical_raw_archives", "promise_id", "promise"),
        ("sync_brokered_evidence_uploads", "promise_id", "promise"),
    ):
        sql += assertion(f"NOT EXISTS(SELECT FROM {relation} WHERE {key} IN (SELECT {src} FROM pg_temp.leases))",
                         "retained lease reference in " + relation)
    sql += """CREATE TEMP TABLE old_deliveries(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO old_deliveries
      SELECT d.id FROM sync_remote_result_deliveries d JOIN pg_temp.leases l ON l.promise=d.promise_id
      WHERE d.sim_job_id=l.id AND d.state IN ('superseded','blocked') AND d.claim_token IS NULL
        AND (d.claim_expires_at IS NULL OR d.claim_expires_at<=now()) FOR UPDATE OF d;
    CREATE TEMP TABLE old_cancellations(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO old_cancellations
      SELECT c.promise_id FROM sync_remote_promise_cancellations c JOIN pg_temp.leases l ON l.promise=c.promise_id
      WHERE c.state='delivered' FOR UPDATE OF c;
    CREATE TEMP TABLE old_angles(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO old_angles
      SELECT a.id FROM sync_sweep_promise_points a JOIN pg_temp.leases l ON l.promise=a.promise_id
      WHERE a.status IN ('expired','cancelled') AND a.result_id IS NULL AND a.result_attempt_id IS NULL
      FOR UPDATE OF a;
    """
    for relation, table, column in (
        ("sync_remote_result_deliveries", "old_deliveries", "id"),
        ("sync_remote_promise_cancellations", "old_cancellations", "promise_id"),
        ("sync_sweep_promise_points", "old_angles", "id"),
    ):
        sql += assertion(f"""NOT EXISTS(SELECT FROM {relation} c JOIN pg_temp.leases l ON l.promise=c.promise_id
                WHERE NOT EXISTS(SELECT FROM pg_temp.{table} o WHERE c.{column}=o.id))""",
                         "unsettled or shared " + relation)
    sql += """DELETE FROM sync_remote_result_deliveries WHERE id IN (SELECT id FROM pg_temp.old_deliveries);
    DELETE FROM sync_remote_promise_cancellations WHERE promise_id IN (SELECT id FROM pg_temp.old_cancellations);
    DELETE FROM sync_sweep_promise_points WHERE id IN (SELECT id FROM pg_temp.old_angles);
    DELETE FROM sync_sweep_promises WHERE id IN (SELECT promise FROM pg_temp.leases);
    SET CONSTRAINTS ALL IMMEDIATE;
    """
    sql += assertion("""NOT EXISTS(SELECT FROM sync_sweep_promises p JOIN pg_temp.leases l ON l.promise=p.id)""",
                     "retired promise still observable")
    sql += """SELECT (SELECT count(*) FROM pg_temp.closed_jobs),(SELECT count(*) FROM pg_temp.old_angles),
        (SELECT count(*) FROM pg_temp.old_deliveries),(SELECT count(*) FROM pg_temp.old_cancellations);
    """
    return sql + ("COMMIT;\n" if commit else "ROLLBACK;\n")


def protected_delete(keys, candidates, bindings, copies, stamps, commit):
    require(0 < len(keys) <= 64 and len(set(keys)) == len(keys), "invalid case count")
    source = [(a, j, rid, owner) for rid in keys for a, j, owner in candidates[rid]]
    members = sorted({item[i] for item in source for i in [1, 3]})
    selected = [bindings[job].split("|") for job in members]
    expect = [(archive, result, sha) for sha, (_, _, archive, result) in copies.items() if result in keys]
    sql = """BEGIN;
    SET LOCAL search_path=pg_catalog,public;
    SET LOCAL statement_timeout='55s';
    SET LOCAL lock_timeout='1400ms';
    SET LOCAL idle_in_transaction_session_timeout='60s';
    SET LOCAL max_parallel_workers_per_gather=0;
    SET LOCAL jit=off;
    SET CONSTRAINTS ALL IMMEDIATE;
    """ + reports["owner_check"]()
    sql += f"""CREATE TEMP TABLE jobs(id uuid PRIMARY KEY,sig text,promise uuid) ON COMMIT DROP;
    INSERT INTO jobs VALUES {values(selected)};
    CREATE TEMP TABLE pins(id uuid PRIMARY KEY, sha text) ON COMMIT DROP;
    INSERT INTO pins VALUES {values([(k, stamps[k]) for k in keys])};
    CREATE TEMP TABLE evidence(id uuid PRIMARY KEY,job uuid,result_id uuid,owner uuid) ON COMMIT DROP;
    INSERT INTO evidence VALUES {values(source)};
    CREATE TEMP TABLE expected(id uuid PRIMARY KEY,result_id uuid,sha text) ON COMMIT DROP;
    """
    if expect:
        sql += f"INSERT INTO expected VALUES {values(expect)};\n"
    sql += f"""CREATE TEMP TABLE released(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO released
       SELECT j.id FROM pg_temp.jobs t JOIN sim_jobs j USING (id)
       WHERE {reset["SCOPE"]} AND t.promise::text=j.request_payload->>'syncPromiseId'
         AND NOT EXISTS (SELECT FROM sync_sweep_promises p WHERE p.id=t.promise)
         AND j.status IN ('failed','cancelled','done')
         AND j.engine_state IN ('completed','failed','cancelled') AND j.engine_job_id=j.id::text
         AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
         AND j."createdAt"<'{CUTOFF}'
         AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
         AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=t.sig
         AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
       ORDER BY j.id FOR UPDATE OF j SKIP LOCKED;
    """
    sql += assertion(f"(SELECT count(*) FROM pg_temp.released)={len(members)}", "active or changed job")
    for table in ("progressive_worker_submission_intents", "progressive_worker_reports",
                  "progressive_worker_delivery_points", "progressive_worker_evidence_delivery_claims",
                  "progressive_report_archive_bundles", "progressive_remote_reports",
                  "progressive_worker_report_conflicts", "progressive_historical_raw_archives"):
        sql += assertion(f"NOT EXISTS(SELECT FROM {table} JOIN pg_temp.jobs j ON j.id=sim_job_id)",
                         "reference in " + table)
    sql += f"""CREATE TEMP TABLE removed_points(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO removed_points SELECT r.id FROM results r
        JOIN (SELECT DISTINCT result_id,owner FROM pg_temp.evidence) listed ON listed.result_id=r.id
        WHERE r.sim_job_id=listed.owner AND r.engine_job_id=listed.owner::text
          AND r."createdAt"<'{CUTOFF}' AND encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex')=
              (SELECT sha FROM pg_temp.pins WHERE id=r.id)
          AND r.current_canonical_selection_id IS NULL AND r.current_result_interpretation_id IS NULL
          AND r.steady_history_archive_id IS NULL AND r.frame_track_archive_id IS NULL
          AND r.frame_track_subtree_id IS NULL AND r.steady_history_subtree_id IS NULL
          AND r.status IN ('done','failed')
        ORDER BY r.id FOR UPDATE OF r SKIP LOCKED;
    CREATE TEMP TABLE locked_attempts(id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO locked_attempts SELECT a.id FROM result_attempts a JOIN pg_temp.evidence e
      ON a.id=e.id AND a.sim_job_id=e.job AND a.engine_job_id=e.job::text AND a.result_id=e.result_id
      WHERE a."createdAt"<'{CUTOFF}' ORDER BY a.id FOR UPDATE OF a SKIP LOCKED;
    """
    sql += assertion(f"(SELECT count(*) FROM pg_temp.removed_points)={len(keys)} AND "
                     f"(SELECT count(*) FROM pg_temp.locked_attempts)={len(source)}", "point owner changed")
    sql += assertion("""NOT EXISTS (SELECT FROM result_attempts a JOIN pg_temp.removed_points r
              ON a.result_id=r.id WHERE NOT EXISTS (SELECT FROM pg_temp.evidence e WHERE e.id=a.id))""",
                     "another campaign contributed an attempt")
    # The locked point set has just been proven to equal these signed keys.
    # An unanalysed temporary join here otherwise scans all ten million
    # archived artifact rows for every page, competing with solver ingestion.
    sql += assertion(f"""NOT EXISTS(SELECT FROM solver_evidence_artifacts a
        WHERE a.result_id=ANY({ids(keys)})
          AND NOT EXISTS(SELECT FROM pg_temp.evidence x WHERE x.id=a.result_attempt_id
          AND x.job=a.sim_job_id AND x.result_id=a.result_id AND a.engine_job_id=x.job::text))""",
                     "another campaign contributed an artifact")
    sql += assertion("""NOT EXISTS(SELECT FROM sync_remote_result_deliveries d
        WHERE (d.result_id IN (SELECT id FROM pg_temp.removed_points)
           OR d.result_attempt_id IN (SELECT id FROM pg_temp.evidence))
          AND (d.state NOT IN ('delivered','superseded','conflict','blocked')
            OR d.claim_expires_at>clock_timestamp() OR NOT EXISTS
              (SELECT FROM pg_temp.jobs j WHERE j.id=d.sim_job_id AND j.promise=d.promise_id)))""",
                     "unsettled or shared remote delivery")
    sql += assertion("""NOT EXISTS(SELECT FROM result_media_repairs
              WHERE result_id IN (SELECT id FROM pg_temp.removed_points) AND state<>'done')""",
                     "unsettled media")
    for relation, key, src in (
        ("sync_sweep_promise_points", "result_id", "removed_points"),
        ("sync_sweep_promise_points", "result_attempt_id", "evidence"),
        ("result_classifications", "superseded_by_result_id", "removed_points"),
        ("sim_campaign_points", "result_id", "removed_points"),
        ("sim_campaign_lane_steps", "solved_result_id", "removed_points"),
        ("sim_urans_requests", "continue_from_result_id", "removed_points"),
        ("sim_urans_verify_queue", "verify_result_id", "removed_points"),
        ("sim_precalc_obligations", "source_result_id", "removed_points"),
        ("solver_cutover_continuation_checks", "evidence_result_id", "removed_points"),
        ("progressive_cfd_evidence", "result_attempt_id", "evidence"),
        ("progressive_polar_model_evidence", "result_attempt_id", "evidence"),
        ("progressive_worker_evidence_attempts", "result_attempt_id", "evidence"),
        ("result_history_archives", "result_id", "removed_points"),
        ("result_history_subtree_refs", "result_id", "removed_points"),
        ("result_review_verdicts", "result_id", "removed_points"),
        ("solver_evidence_archives", "result_id", "removed_points"),
    ):
        sql += assertion(f"NOT EXISTS(SELECT FROM {relation} WHERE {key} IN (SELECT id FROM pg_temp.{src}))",
                         "retained identity in " + relation)
    sql += assertion("""NOT EXISTS(WITH actual AS (
            SELECT id,result_id,stored_sha256 AS sha FROM attempt_evidence_archives
              WHERE result_attempt_id IN (SELECT id FROM pg_temp.evidence)
            UNION ALL SELECT id,result_id,stored_sha256 FROM solver_history_archives
              WHERE result_id IN (SELECT id FROM pg_temp.removed_points))
         (SELECT * FROM actual EXCEPT ALL SELECT * FROM pg_temp.expected)
         UNION ALL (SELECT * FROM pg_temp.expected EXCEPT ALL SELECT * FROM actual))""", "history changed")
    # Use the product's ordinary parent delete. All declared constraints and
    # immutable triggers stay enabled throughout, including in the rehearsal.
    sql += """WITH removed AS (
        DELETE FROM public.results WHERE id IN (SELECT id FROM pg_temp.removed_points) RETURNING id
    ) SELECT count(*) FROM removed;
    SET CONSTRAINTS ALL IMMEDIATE;
    """
    for relation, key, src in (("results", "id", "removed_points"),
                               ("result_attempts", "id", "evidence"),
                               ("result_media", "result_id", "removed_points"),
                               ("solver_evidence_artifacts", "result_id", "removed_points"),
                               ("attempt_evidence_archives", "id", "expected"),
                               ("solver_history_archives", "id", "expected")):
        selection = f"=ANY({ids(keys)})" if src == "removed_points" else f" IN (SELECT id FROM pg_temp.{src})"
        sql += assertion(f"NOT EXISTS(SELECT FROM {relation} WHERE {key}{selection})",
                         "cleanup incomplete in " + relation)
    return sql + ("COMMIT;\n" if commit else "ROLLBACK;\n")


def working_files(copies, apply):
    records = {row[0]: [row[1], sha] for sha, row in copies.items()}
    require(len(records) == len(copies), "shared path")
    data = json.dumps(records, sort_keys=True, separators=(",", ":"))
    script = f"expected={digest(data)!r}\napply={apply!r}\nfiles={data}\n" + r"""
import hashlib, json, os, stat
from pathlib import Path
if hashlib.sha256(json.dumps(files,sort_keys=True,separators=(',',':')).encode()).hexdigest()!=expected:
    raise ValueError('truncated plan')
root=Path('/var/lib/docker/volumes/hz-solver2_results/_data')
found={}
for name,(size,sha) in files.items():
    path=root/name
    if not os.path.lexists(path): continue
    if path.resolve(strict=True)!=path or not path.is_relative_to(root) or path.stat().st_dev!=root.stat().st_dev:
        raise ValueError('unsafe path')
    with os.fdopen(os.open(path,os.O_NOFOLLOW|os.O_NONBLOCK|os.O_RDONLY),'rb') as f:
        s=os.fstat(f.fileno())
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_size!=size or hashlib.sha256(f.read()).hexdigest()!=sha:
            raise ValueError('working file or owner changed')
        found[path]=s
if apply:
    for path,s in found.items():
        parent=path.parent
        if parent.resolve(strict=True)!=parent:
            raise ValueError('changed directory')
        d=os.open(parent,os.O_DIRECTORY|os.O_NOFOLLOW|os.O_RDONLY)
        try:
            now=os.stat(path.name,dir_fd=d,follow_symlinks=False)
            if not os.path.samestat(s,now) or now.st_ctime_ns!=s.st_ctime_ns or now.st_nlink!=1:
                raise ValueError('working file changed')
            os.unlink(path.name,dir_fd=d)
            os.fsync(d)
        finally:
            os.close(d)
        if path.is_relative_to(root/'attempt-histories/v1'):
            for empty in (parent,parent.parent):
                try: empty.rmdir()
                except OSError: break
    if any(os.path.lexists(root/name) for name in files):
        raise ValueError('working file remains')
print(json.dumps(dict(files=len(found),bytes=sum(s.st_size for s in found.values()),removed=len(found) if apply else 0)))
"""
    raw = subprocess.run(reset["ssh"](HZ) + ["ionice -c3 nice -n19 python3 -IB -"], input=script,
                         check=True, capture_output=True, timeout=160, text=True)
    return json.loads(raw.stdout)


def dispose_unreferenced(copies):
    # No job or calculation references may remain. A retained equal hash
    # protects the file even when the path on the worker would differ.
    keys = ",".join("'" + sha + "'" for sha in copies)
    for table in ("solver_history_archives", "result_history_archives", "attempt_evidence_archives"):
        require(check_db(HZ, f"SELECT NOT EXISTS(SELECT FROM {table} WHERE stored_sha256 IN ({keys}))") == "t",
                "surviving history reference")
    # The four content-addressed report fragments were identified in the same
    # obsolete assignment range before the last reports were retired. Use the
    # ordinary two-reader FK and trigger, independently of the history sweep.
    sql = """BEGIN; SET LOCAL lock_timeout='1400ms'; SET LOCAL statement_timeout='55s';\n"""
    sql += reports["owner_check"]()
    sql += f"""WITH fragments(hash,n) AS (VALUES {','.join(f"('{h}',{n})" for h,n in PAYLOADS.items())}),
        removed AS (DELETE FROM progressive_report_result_payloads p USING fragments f
        WHERE p.content_hash=f.hash AND p.byte_size=f.n
          AND NOT EXISTS(SELECT FROM progressive_worker_reports w WHERE w.result_payload_hash=p.content_hash)
          AND NOT EXISTS(SELECT FROM progressive_remote_reports r WHERE r.result_payload_hash=p.content_hash)
        RETURNING p.byte_size) SELECT count(*),coalesce(sum(byte_size),0) FROM removed; COMMIT;"""
    summary = database(sql)
    return dict(history=working_files(copies, True), payloads=summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("attempts", "history", "points"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--phase", choices=("preview", "check-expired", "release-expired", "rehearse", "purge", "files"), default="preview")
    parser.add_argument("--limit", type=int, default=1)
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--discard")
    args = parser.parse_args()
    require(1 <= args.limit <= 2496 and 1 <= args.batch <= 64, "invalid limit")
    require(args.phase == "preview" or args.discard == SEAL, "review the plan first")
    bindings, candidates, shared, copies, stamps = inventory(args)
    remaining = reference_check(candidates, shared)
    require(set(remaining) <= candidates.keys(), "scope changed")
    print(json.dumps(dict(phase=args.phase, plan=SEAL, eligible=len(remaining), shared=len(shared))), flush=True)
    if args.phase == "preview":
        print(json.dumps(working_files(copies, False)))
        return
    require(not reports["pending"](list(bindings)), "retire reports and reservations before any points")
    if args.phase in ("check-expired", "release-expired"):
        commit = args.phase == "release-expired"
        result = database(release_expired_assignments(bindings, commit), timeout=420)
        print(json.dumps(dict(released=result, committed=commit)))
        return
    if args.phase == "files":
        require(not remaining, "retire exclusive points first")
        print(json.dumps(dispose_unreferenced(copies)))
        return
    start = time.monotonic()
    keys = remaining[:args.limit]
    commit = args.phase == "purge"
    for i in range(0, len(keys), args.batch):
        require(time.monotonic() - start < 900, "renew scope before next batch")
        page = keys[i:i+args.batch]
        query = protected_delete(page, candidates, bindings, copies, stamps, commit)
        require(database(query) == str(len(page)), "unexpected removal count")
        print(json.dumps(dict(results=i+len(page), elapsed=round(time.monotonic()-start,1), committed=commit)), flush=True)
    after = reference_check(candidates, shared)
    require(after == (remaining[len(keys):] if commit else remaining), "unexpected postcondition")
    print(json.dumps(dict(remaining=len(after), shared=len(shared), committed=commit)))


if __name__ == "__main__":
    main()
