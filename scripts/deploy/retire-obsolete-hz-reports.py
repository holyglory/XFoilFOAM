#!/usr/bin/env python3
"""Retire ONLY the HZ report copies from the explicitly discarded October reset.

Read the signed assignment inventory from the worker and confirm the reset on
the hub on each invocation. Supply the pre-deletion inventory of archive keys
(no report bodies). It makes interruption between database and file cleanup
recoverable. Refuse any additional assignment, shared file, unacknowledged
report, active lease or changed archive. Never upload obsolete data.
"""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import re
import runpy
import shlex
import subprocess
import sys
import time

base = Path(__file__).with_name("retire-obsolete-hz-generation.py")
if hashlib.sha256(base.read_bytes()).hexdigest() != "d9c2bbc3f4a9b0620a736e30e26cb9b466a187506d68e902064f6d34d2966bf7":
    raise ValueError("review the changed generation check")
source = runpy.run_path(str(base))
require = source["require"]
check_db = source["check_db"]
digest = source["digest"]
SCOPE = source["SCOPE"]
SOLVER = source["SOLVER"]
HZ = "hz-solver2"
HUB = "airfoils.pro"
BUNDLES = "7a90125e34421ee3273c407388e03e5e6e713b63fdf290b6404c616d642f9638"
FILES = "03dc9125daf37005b5c4b126e08161f37f9c2c49c29fa0f156be548068507218"
SEAL = digest("report-retirement-v1|" + source["ASSIGNMENTS"] + "|" + BUNDLES + "|" + FILES)
UNIQUE = 12897
PROOFS = (
    "progressive_worker_report_science_proofs",
    "progressive_report_archive_members",
    "progressive_report_archive_bundles",
)
INDEX = "hz_reset_90327c7b_report_bundles_idx"
DB = ["docker", "exec", "-i", "hz-solver2-postgres-1", *source["PSQL"]]


def catalog(path, jobs):
    with gzip.open(path, "rt", encoding="ascii") as stream:
        raw = stream.read(24 * 1024 * 1024)
        require(not stream.read(1) and digest(raw) == BUNDLES, "wrong archive inventory")
    items, files = {}, {}
    for line in raw.splitlines():
        job, uid, sha, size, count, bucket, key, generation, local = line.split("|")
        require(job in jobs and uid not in items and re.fullmatch("[0-9a-f-]{36}", uid)
                and re.fullmatch("[0-9a-f]{64}", sha) and int(size) > 0 and int(count) > 0
                and local == f"report-archives/v1/{sha[:2]}/{sha}.jsonl.gz"
                and files.setdefault(sha, size) == size, "conflicting bundle")
        # No client-supplied path, bucket or object name is passed to the remover.
        items[uid] = (job, sha, size, count)
    require(len(items) == 15264 and len(files) == UNIQUE and
            digest(",".join(k + "|" + files[k] for k in sorted(files))) == FILES,
            "changed content-addressed keys")
    return items, files


def scoped(ids):
    require(ids and len(ids) <= source["COUNT"] and len(set(ids)) == len(ids)
            and all(re.fullmatch("[0-9a-f-]{36}", key) for key in ids), "invalid execution")
    return f"string_to_array('{','.join(ids)}', ',')::uuid[]"


def require_exclusive(items, files, jobs):
    retained = set(check_db(HUB, """SELECT stored_sha256 FROM progressive_report_archive_bundles
        UNION SELECT substring(legacy_local_storage_key from '/([0-9a-f]{64})[.]jsonl')
        FROM progressive_report_archive_bundles WHERE legacy_local_storage_key IS NOT NULL""").splitlines())
    require(not retained.intersection(files), "hub also references a retired file")
    seen = set()
    for line in check_db(HZ, f"""SELECT id,sim_job_id,stored_sha256,stored_byte_size,member_count,
        (source_kind='worker' AND legacy_read_mode='hub-local-reader' AND
         legacy_local_verified_at IS NOT NULL AND legacy_solver_id='{SOLVER}' AND
         legacy_local_storage_key='report-archives/v1/'||left(stored_sha256,2)||'/'||stored_sha256||'.jsonl.gz')
        FROM progressive_report_archive_bundles WHERE sim_job_id=ANY({scoped(jobs)})""").splitlines():
        uid, job, sha, size, count, bound = line.split("|")
        require(bound == "t" and items.get(uid) == (job, sha, size, count) and uid not in seen,
                "unexpected obsolete binding")
        seen.add(uid)
    # A missing bundle is expected only after a prior committed retirement.
    shared = check_db(HZ, f"""SELECT stored_sha256 FROM progressive_report_archive_bundles
        WHERE sim_job_id<>ALL({scoped(jobs)})
        UNION SELECT substring(legacy_local_storage_key from '/([0-9a-f]{{64}})[.]jsonl')
        FROM progressive_report_archive_bundles WHERE legacy_local_storage_key IS NOT NULL
          AND sim_job_id<>ALL({scoped(jobs)})""")
    require(not set(shared.splitlines()).intersection(files), "HZ file belongs to a retained result")
    return len(seen)


def authorize(path):
    signed = check_db(HZ, source["INVENTORY"])
    jobs = source["roster"](signed)
    require(check_db(HUB, source["hub_proof"](jobs)) == "|".join(["t"] * 10), "hub reset is not proven")
    require(check_db(HZ, source["worker_access"](jobs)) == "|".join(["t"] * 9), "worker reference changed")
    items, files = catalog(path, set(jobs))
    left = require_exclusive(items, files, jobs)
    return signed, jobs, files, left


def database(sql, timeout=180):
    run = subprocess.run(source["ssh"](HZ) + [shlex.join(DB)], input=sql,
                         capture_output=True, timeout=timeout, text=True)
    if run.returncode:
        # Never log a result body or a database connection string.
        failure = next((line for line in run.stderr.splitlines() if "ERROR:" in line), "")
        raise ValueError(failure[:160] if re.fullmatch(r"""[a-zA-Z0-9: _./()"'-]{1,160}""", failure)
                         else "worker transaction failed")
    return run.stdout.strip()


def assertion(predicate, reason):
    return f"DO $check$ BEGIN IF ({predicate}) IS NOT TRUE THEN RAISE EXCEPTION '{reason}'; END IF; END $check$;\n"


def owner_check():
    return assertion(f"""EXISTS (SELECT FROM sync_api_settings WHERE id=1 AND remote_solver_enabled
        AND NOT remote_solver_transfer_paused AND remote_solver_registered_id='{SOLVER}')""", "remote owner changed")


def assist_index(create):
    # Deleting one archive must not cause a scan of four million live rows.
    command = (f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX} ON public.progressive_worker_reports"
               " (archive_bundle_id) WHERE archive_bundle_id IS NOT NULL;" if create else
               f"DROP INDEX CONCURRENTLY IF EXISTS public.{INDEX};")
    expected = f"CREATE INDEX {INDEX} ON public.progressive_worker_reports USING btree (archive_bundle_id) WHERE (archive_bundle_id IS NOT NULL)"
    check = assertion(f"""to_regclass('public.{INDEX}') IS NULL OR EXISTS(
        SELECT FROM pg_index WHERE indexrelid=to_regclass('public.{INDEX}')
          AND pg_get_indexdef(indexrelid)='{expected}')""", "unexpected cleanup index")
    return database("SET statement_timeout='15min'; SET lock_timeout='3s'; SET max_parallel_maintenance_workers=0;\n"
                    + owner_check() + check + command + "\n" + check +
                    f"SELECT coalesce((SELECT indisvalid::text FROM pg_index WHERE indexrelid=to_regclass('public.{INDEX}')),'absent');", 950)


def bind_guard(table):
    require(table in PROOFS, "unapproved proof class")
    name = table + "_immutable"
    registered = (f"CREATE TRIGGER {name} BEFORE DELETE OR UPDATE ON public.{table} "
                  "FOR EACH ROW EXECUTE FUNCTION reject_progressive_artifact_update()")
    unchanged = assertion(f"""EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.{table}'::regclass
        AND tgname='{name}' AND tgenabled='O' AND NOT tgisinternal
        AND tgfoid='public.reject_progressive_artifact_update()'::regprocedure
        AND pg_get_triggerdef(oid)='{registered}')""", "unexpected guard on " + table)
    install = registered.replace("CREATE TRIGGER", "CREATE OR REPLACE TRIGGER")
    return (unchanged + install.replace("reject_progressive_artifact_update()",
            "public.hz_retire_90327c7b_report()") + ";\n", install + ";\n" + unchanged)


def purge_sql(identities, commit, *, reservations_only=False):
    """Use a transaction-private delete rule only for the exact locked jobs.

    The normal immutable rule is verified at both boundaries. There is no
    trigger-free interval. Other sessions cannot write until the ordinary
    rule is restored. Updates and non-retired rows are always rejected.
    """
    require(1 <= len(identities) <= 64, "invalid batch")
    values = []
    for line in identities:
        job, signature, promise = line.split("|")
        scoped([job, promise])
        require(re.fullmatch("[0-9a-f]{64}", signature), "assignment digest")
        values.append(f"('{job}','{signature}','{promise}')")
    active = ("progressive_worker_evidence_delivery_claims", "progressive_worker_archive_deliveries",
              "progressive_worker_archive_reclaims")
    ordered = (
        "progressive_worker_report_science_proofs", "progressive_worker_report_conflicts",
        "progressive_worker_staging_copies", "progressive_worker_staging_failures",
        "progressive_worker_staging_keys", "progressive_worker_archive_reclaims",
        "progressive_worker_archive_deliveries", "progressive_worker_archive_receipts",
        "progressive_worker_delivery_failures", "progressive_worker_evidence_delivery_claims",
        "progressive_worker_delivery_order", "progressive_worker_hub_receipts",
        "progressive_worker_evidence_attempts", "progressive_worker_evidence_receipts",
        "progressive_worker_delivery_points", "progressive_worker_reports",
        "progressive_report_archive_members", "progressive_report_archive_bundles",
    )
    sql = """BEGIN;
    SET LOCAL search_path=pg_catalog,public;
    SET LOCAL lock_timeout='1400ms';
    SET LOCAL statement_timeout='55s';
    SET LOCAL idle_in_transaction_session_timeout='60s';
    SET LOCAL jit=off;
    SET LOCAL max_parallel_workers_per_gather=0;
    SET LOCAL enable_seqscan=off;
    SET CONSTRAINTS ALL IMMEDIATE;
    """ + owner_check()
    sql += assertion(f"""EXISTS(SELECT FROM pg_index i WHERE i.indexrelid=to_regclass('public.{INDEX}')
                  AND i.indisvalid AND i.indrelid='public.progressive_worker_reports'::regclass)""",
                     "report reference index required")
    sql += f"""CREATE TEMP TABLE retirement_input (id uuid PRIMARY KEY, signature text, promise uuid) ON COMMIT DROP;
    INSERT INTO retirement_input VALUES {','.join(values)};
    CREATE TEMP TABLE old_ids (id uuid PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO old_ids
        SELECT j.id FROM retirement_input x JOIN sim_jobs j ON j.id=x.id
        JOIN sync_sweep_promises p ON p.id=x.promise AND (j.request_payload->>'syncPromiseId')::uuid=p.id
        WHERE {SCOPE}
          AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=x.signature
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
          AND p.registered_solver_id='{SOLVER}' AND p.status IN ('cancelled','expired')
          AND j.status IN ('cancelled','done','failed') AND j.engine_state IN ('completed','cancelled','failed')
          AND j."ingestedAt" IS NOT NULL AND j."finishedAt" IS NOT NULL
          AND j."createdAt" < '2026-10-27 00:56:43+00'
          AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
          AND (j.engine_job_id IS NULL OR j.engine_job_id=j.id::text)
          AND NOT EXISTS (SELECT FROM progressive_worker_submission_intents i
              WHERE i.sim_job_id=x.id AND i.assignment_signature IS DISTINCT FROM x.signature)
        ORDER BY j.id FOR UPDATE OF j,p SKIP LOCKED;
    ANALYZE old_ids;
    SELECT string_agg(id::text,',' ORDER BY id) FROM old_ids;
    SELECT count(*) FROM progressive_worker_reports WHERE sim_job_id IN (SELECT id FROM old_ids);
    """
    for table in active:
        sql += assertion(f"""NOT EXISTS (SELECT FROM {table} JOIN old_ids o ON o.id=sim_job_id
            WHERE (claim_token IS NULL) <> (claim_expires_at IS NULL)
               OR claim_expires_at>clock_timestamp())""", "active transfer")
    for table in ("progressive_worker_hub_report_links", "progressive_worker_report_result_anchors",
                  "progressive_remote_reports", "progressive_historical_raw_archives"):
        sql += assertion(f"NOT EXISTS (SELECT FROM {table} JOIN old_ids o ON o.id=sim_job_id)",
                         "retained identity in " + table)
    if reservations_only:
        sql += assertion("""NOT EXISTS (SELECT FROM progressive_worker_reports
            WHERE sim_job_id IN (SELECT id FROM old_ids))""", "reports remain on reservation")
    # solverCpuReservedJobIdsSql treats an intent without its stop as live.
    # Remove the matching obsolete intent in the same transaction as the stop.
    sql += """DELETE FROM progressive_worker_submission_intents i USING old_ids o, retirement_input x
              WHERE i.sim_job_id=o.id AND x.id=o.id AND i.assignment_signature=x.signature;
    """
    sql += assertion("""NOT EXISTS (SELECT FROM progressive_worker_submission_intents
        WHERE sim_job_id IN (SELECT id FROM old_ids))""", "reservation survived")
    if reservations_only:
        return sql + ("COMMIT;\n" if commit else "ROLLBACK;\n")
    sql += assertion("""NOT EXISTS (SELECT FROM progressive_worker_reports r JOIN old_ids o ON o.id=r.sim_job_id
        WHERE r.acknowledged_at IS NULL)""", "unacknowledged report")
    sql += assertion(f"""NOT EXISTS (SELECT FROM progressive_report_archive_bundles b JOIN old_ids o ON o.id=b.sim_job_id
        WHERE (b.source_kind='worker' AND b.legacy_read_mode='hub-local-reader' AND
               b.legacy_solver_id='{SOLVER}' AND b.legacy_local_verified_at IS NOT NULL) IS NOT TRUE)""",
                     "foreign bundle")
    sql += assertion("""NOT EXISTS (SELECT FROM progressive_report_archive_members m JOIN old_ids o ON o.id=m.sim_job_id
        JOIN progressive_report_archive_bundles b ON b.id=m.bundle_id
        WHERE m.source_kind<>'worker' OR m.sim_job_id IS DISTINCT FROM b.sim_job_id)""", "foreign archive member")
    sql += """LOCK TABLE public.progressive_worker_report_science_proofs,
        public.progressive_report_archive_members,public.progressive_report_archive_bundles
        IN SHARE ROW EXCLUSIVE MODE;
    CREATE FUNCTION public.hz_retire_90327c7b_report() RETURNS trigger LANGUAGE plpgsql
    SECURITY INVOKER SET search_path=pg_catalog,public AS $scope$
    BEGIN
      IF TG_OP='DELETE' AND TG_TABLE_SCHEMA='public' AND EXISTS(
          SELECT FROM pg_temp.old_ids o WHERE o.id=OLD.sim_job_id) THEN
          RETURN OLD;
      END IF;
      RAISE EXCEPTION 'immutable retained evidence';
    END $scope$;
    """
    guards = [bind_guard(table) for table in PROOFS]
    sql += "".join(before for before, after in guards)
    for table in ordered:
        sql += f"DELETE FROM public.{table} WHERE sim_job_id IN (SELECT id FROM pg_temp.old_ids);\n"
    sql += "SET CONSTRAINTS ALL IMMEDIATE;\n"
    sql += "".join(after for before, after in guards)
    sql += "DROP FUNCTION public.hz_retire_90327c7b_report();\n"
    for table in ordered:
        sql += assertion(f"NOT EXISTS (SELECT FROM public.{table} WHERE sim_job_id IN (SELECT id FROM pg_temp.old_ids))",
                         "old report remains in " + table)
    return sql + ("COMMIT;\n" if commit else "ROLLBACK;\n")


def print_checked_files(files, delete):
    # Data arrives over stdin. Never write a copy of the roster to the worker.
    check = r'''
import hashlib, json, os, re, stat
from pathlib import Path
root = Path("/var/lib/docker/volumes/hz-solver2_results/_data")
if (root.resolve(strict=True) != root or len(files) != 12897 or
    hashlib.sha256(",".join(k+"|"+files[k] for k in sorted(files)).encode()).hexdigest()!=pin):
    raise ValueError("review file identity")
found = {}
for k, size in files.items():
    if not re.fullmatch("[0-9a-f]{64}", k):
        raise ValueError("key")
    path = root/"report-archives"/"v1"/k[:2]/(k+".jsonl.gz")
    if not os.path.lexists(path):
        continue
    stat1 = path.lstat()
    if not (path.resolve(strict=True) == path and stat.S_ISREG(stat1.st_mode) and stat1.st_nlink==1 and
            stat1.st_size==int(size) and stat1.st_dev==root.stat().st_dev):
        raise ValueError("unexpected file")
    digest = hashlib.sha256()
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW),"rb") as f:
        for chunk in iter(lambda:f.read(1048576), b""):
            digest.update(chunk)
    if digest.hexdigest()!=k:
        raise ValueError("unexpected report contents")
    found[path]=(stat1.st_ino,stat1.st_size,stat1.st_ctime_ns)
if delete:
    for path, key in found.items():
        s=path.lstat()
        if path.resolve(strict=True)!=path or (s.st_ino,s.st_size,s.st_ctime_ns)!=key:
            raise ValueError("changed file")
        path.unlink()
    if any(os.path.lexists(p) for p in found):
        raise ValueError("reappeared")
v=os.statvfs(root)
print(json.dumps(dict(verified=len(found),bytes=sum(s[1] for s in found.values()),removed=len(found) if delete else 0,
                      free=v.f_bavail*v.f_frsize)))
'''
    run = subprocess.run(source["ssh"](HZ) + ["ionice -c3 nice -n19 python3 -IB -"],
                         input=f"files={files!r}\npin={FILES!r}\ndelete={delete!r}\n" + check,
                         text=True, timeout=900)
    require(run.returncode == 0, "archive checksum or file reference changed")


def pending(jobs):
    raw = check_db(HZ, f"""WITH retired AS MATERIALIZED (SELECT unnest({scoped(jobs)}) AS id)
        SELECT sim_job_id, count(*) FROM progressive_worker_reports
        WHERE sim_job_id IN (SELECT id FROM retired) GROUP BY 1
        UNION ALL SELECT i.sim_job_id, 0 FROM progressive_worker_submission_intents i
        WHERE i.sim_job_id IN (SELECT id FROM retired) AND NOT EXISTS
            (SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=i.sim_job_id)
        ORDER BY 1""")
    return {key: int(count) for key, count in (line.split("|") for line in raw.splitlines())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path, help="gzip inventory with the pinned generation checksum")
    parser.add_argument("--phase", choices=("preview","prepare","rehearse","purge","files","finish"), default="preview")
    parser.add_argument("--discard", help="exact preview digest")
    parser.add_argument("--only", action="append", default=[], help="subset of the approved inventory")
    parser.add_argument("--limit", type=int, default=1)
    args = parser.parse_args()
    require(args.phase == "preview" or args.discard == SEAL, "supply the checked plan")
    require(1 <= args.limit <= source["COUNT"], "invalid page limit")
    signed, jobs, files, bundles = authorize(args.inventory)
    rows = dict(zip(jobs, signed.splitlines(), strict=True))
    require(len(set(args.only)) == len(args.only) and set(args.only) <= rows.keys(), "not the approved scope")
    waiting = pending(jobs)
    print(json.dumps(dict(phase=args.phase, jobs=len(waiting), reports=sum(waiting.values()),
                          bundles=bundles, plan=SEAL)), flush=True)
    if args.phase == "preview":
        print_checked_files(files, False)
    elif args.phase == "prepare":
        require(assist_index(True) == "true", "reference index is not valid")
    elif args.phase in ("files", "finish"):
        require(bundles == 0 and not waiting, "retire all database dependencies first")
        if args.phase == "files":
            print_checked_files(files, True)
        else:
            require(assist_index(False) == "absent", "cleanup index remains")
            print_checked_files(files, False)
    else:
        selected = [k for k in (args.only or jobs) if k in waiting][:args.limit]
        if any(waiting[key] == 0 for key in selected):
            selected = [key for key in selected if waiting[key] == 0]
        batches = []
        batch = []
        count = 0
        for key in selected:
            if batch and (len(batch) == 64 or count + waiting[key] > 4200):
                batches.append(batch)
                batch = []
                count = 0
            batch.append(key)
            count += waiting[key]
        if batch:
            batches.append(batch)
        started = time.monotonic()
        finished, skipped = set(), set()
        for ix, batch in enumerate(batches):
            require(time.monotonic()-started < 900, "renew reset proof before the next page")
            result = database(purge_sql([rows[j] for j in batch], args.phase == "purge",
                                        reservations_only=all(waiting[j] == 0 for j in batch)))
            fields = result.splitlines()
            cleared = set(fields[0].split(",")) if len(fields) == 2 else set()
            require(cleared <= set(batch) and int(fields[-1]) == sum(waiting[j] for j in cleared),
                    "report inventory changed")
            finished.update(cleared)
            skipped.update(set(batch)-cleared)
            if ix % 10 == 0 or ix+1 == len(batches):
                print(json.dumps(dict(step=ix+1, eligible=len(finished), reports=sum(waiting[j] for j in finished),
                                      held=len(skipped), elapsed=round(time.monotonic()-started, 2))), flush=True)
        if finished:
            left = pending(sorted(finished))
            require(not left if args.phase == "purge" else left == {key:waiting[key] for key in finished},
                    "postcondition failed")
        print(json.dumps(dict(completed=len(finished), held=sorted(skipped), committed=args.phase == "purge")))


if __name__ == "__main__":
    main()
