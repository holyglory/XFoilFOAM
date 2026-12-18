#!/usr/bin/env python3
"""Discard HZ scratch from the superseded October 2026 solver generation.

An old job status, a missing hub job, or a worker-local epoch is insufficient.
Pin all signed assignments, require the exact hub reset and prove no current
reference uses an old execution. Never use this for ordinary result retention.
The default operation is a read-only inventory. No archive is written.
"""
import argparse
import contextlib
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import sys
import time

OLD = "90327c7b-673a-450c-8f8e-b494345716cc"
GENERATION = "6954273e-d0dc-468b-9f17-9d05fca79602"
CURRENT = "010e645c-89f2-49c1-9fe8-52773d2d3955"
CAMPAIGN = "c24047fa-743f-4ae5-bcd6-f3071ff79fb4"
SOLVER = "b4276a63-7bda-431c-b796-de5eb1366094"
COUNT = 2445
ID_DIGEST = "7229d51ffae8ab8783f1a7e99d2d95fcbb4d2846f9e796fd46fb4515af0d01c7"
ASSIGNMENTS = "ab8cdc17312233e30d974c4b5dac0fadad43ceeff175d23a2664a9382eb135c5"
VOLUME = Path("/var/lib/docker/volumes/hz-solver2_results/_data")
TERMINAL = ("failed", "cancelled", "completed")
PSQL = ["psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse",
        "-U", "aerodb", "-d", "aerodb"]
SCOPE = f"""j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{OLD}'
    AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION}'"""
INVENTORY = f"""SELECT j.id, j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}',
    j.request_payload->>'syncPromiseId'
    FROM sim_jobs j WHERE {SCOPE} ORDER BY j.id"""
RESET_REASON = "progressive-solver-domain-reset: owner-authorized-clean-solver-reset-20261027"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(value.encode("ascii")).hexdigest()


def roster(text):
    rows = text.strip().splitlines()
    require(len(rows) == COUNT and digest(",".join(rows)) == ASSIGNMENTS, "assignment roster changed")
    ids = [row.split("|")[0] for row in rows]
    require(len(set(ids)) == COUNT and digest(",".join(ids)) == ID_DIGEST and
            all(re.fullmatch(r"[a-f0-9-]{36}", job) for job in ids), "execution roster changed")
    return ids


def ssh(host):
    key = "airfoilsroot_ed25519" if host == "airfoils.pro" else "id_ed25519_hz_solver2"
    return ["ssh", "-T", "-i", str(Path.home() / ".ssh" / key), "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes", "-oForwardAgent=no", "-oClearAllForwardings=yes",
            "-oConnectTimeout=10", host]


def check_db(host, sql):
    container = "app-postgres-1" if host == "airfoils.pro" else "hz-solver2-postgres-1"
    result = subprocess.run(ssh(host) + [shlex.join(["docker", "exec", "-i", container, *PSQL])],
        input="BEGIN READ ONLY; SET LOCAL statement_timeout='55s'; SET LOCAL jit=off;\n" + sql + ";\nROLLBACK;\n",
        capture_output=True, timeout=100, text=True)
    require(result.returncode == 0, "could not check database " + host)
    return result.stdout.strip()


def hub_proof(ids):
    require(digest(",".join(ids)) == ID_DIGEST, "wrong hub proof scope")
    return f"""WITH old AS MATERIALIZED (SELECT unnest(string_to_array('{",".join(ids)}', ',')) AS execution)
    SELECT
        (SELECT count(*) FROM calculation_epochs WHERE current AND id='{CURRENT}' AND reason='{RESET_REASON}')=1,
        EXISTS(SELECT FROM progressive_generations WHERE campaign_id='{CAMPAIGN}' AND epoch_id='{CURRENT}'
                AND NOT benchmark_only),
        NOT EXISTS(SELECT FROM calculation_epochs WHERE id='{OLD}'),
        NOT EXISTS(SELECT FROM progressive_generations WHERE id='{GENERATION}' OR epoch_id='{OLD}'),
        NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses WHERE source_generation_id='{GENERATION}'),
        NOT EXISTS(SELECT FROM sim_jobs WHERE id IN (SELECT execution::uuid FROM old)
            OR engine_job_id IN (SELECT execution FROM old) OR parent_job_id IN (SELECT execution::uuid FROM old)
            OR request_payload#>>'{{engineRequest,continue_from,engine_job_id}}' IN (SELECT execution FROM old)
            OR request_payload#>>'{{progressive,generationId}}'='{GENERATION}'
            OR request_payload#>>'{{progressive,epochId}}'='{OLD}'),
        NOT EXISTS(SELECT FROM progressive_remote_dispatches WHERE sim_job_id IN (SELECT execution::uuid FROM old)),
        NOT EXISTS(SELECT FROM sync_sweep_promises WHERE request_payload->>'progressiveExecutionId'
            IN (SELECT execution FROM old)),
        NOT EXISTS(SELECT FROM result_attempts WHERE engine_job_id IN (SELECT execution FROM old)
            OR sim_job_id IN (SELECT execution::uuid FROM old)),
        NOT EXISTS(SELECT FROM results WHERE engine_job_id IN (SELECT execution FROM old)
            OR sim_job_id IN (SELECT execution::uuid FROM old))"""


def controller():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discard", help="exact preview digest of this immutable obsolete generation")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=COUNT)
    args = parser.parse_args()
    require(0 <= args.offset < COUNT and 1 <= args.limit <= COUNT, "outside inventory")
    ids = roster(check_db("hz-solver2", INVENTORY))
    checked = check_db("airfoils.pro", hub_proof(ids))
    require(checked == "|".join(["t"] * 10), "hub reset or reference check failed: " + checked[:40])
    plan = digest("obsolete-hz-scratch-v1|" + ASSIGNMENTS + "|" + CURRENT + "|" + RESET_REASON)
    require(args.discard is None or args.discard == plan, "review the preview of this exact generation")
    # Send the reviewed reader directly. No code, plan or archive file is installed on HZ.
    source = Path(__file__).read_text().split("# operator entry point\n") [0]
    call = f"remote({args.offset}, {args.limit}, {args.discard is not None!r})\n"
    print(json.dumps({"plan": plan, "mode": "discard" if args.discard else "preview",
                      "jobs": len(ids), "offset": args.offset, "limit": args.limit}), flush=True)
    command = ssh("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
    process = subprocess.run(command, input=source + call, text=True, timeout=1800)
    require(not process.returncode, "HZ stopped before completing the scoped operation")


def worker_access(ids):
    require(digest(",".join(ids)) == ID_DIGEST, "worker roster mismatch")
    return f"""WITH old AS MATERIALIZED (SELECT unnest(string_to_array('{",".join(ids)}', ',')::uuid[]) AS id)
    SELECT
        EXISTS(SELECT FROM sync_api_settings WHERE id=1 AND remote_solver_enabled
          AND NOT remote_solver_transfer_paused AND remote_solver_registered_id='{SOLVER}'),
        NOT EXISTS(SELECT FROM sim_jobs c WHERE c.id NOT IN (SELECT id FROM old)
          AND (c.parent_job_id IN (SELECT id FROM old) OR c.engine_job_id IN (SELECT id::text FROM old)
            OR c.request_payload#>>'{{engineRequest,continue_from,engine_job_id}}' IN (SELECT id::text FROM old))),
        NOT EXISTS(SELECT FROM result_attempts a WHERE a.engine_job_id IN (SELECT id::text FROM old)
          AND (a.sim_job_id IS NULL OR a.sim_job_id NOT IN (SELECT id FROM old))),
        NOT EXISTS(SELECT FROM progressive_worker_reports w JOIN old o ON w.sim_job_id=o.id
          WHERE w.acknowledged_at IS NULL),
        NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses WHERE source_generation_id='{GENERATION}'),
        NOT EXISTS(SELECT FROM sim_urans_requests r JOIN results s ON r.continue_from_result_id=s.id
          WHERE s.sim_job_id IN (SELECT id FROM old) AND r.state IN ('pending','submitted','running','ingesting')),
        NOT EXISTS(SELECT FROM result_media_repairs m JOIN result_attempts a ON m.result_attempt_id=a.id
          JOIN old o ON a.sim_job_id=o.id WHERE m.state='running'),
        NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c JOIN old o ON c.sim_job_id=o.id
          WHERE c.claim_expires_at IS NULL OR c.claim_expires_at>now()),
        NOT EXISTS(SELECT FROM sync_remote_result_deliveries d JOIN old o ON d.sim_job_id=o.id
          WHERE d.state NOT IN ('delivered','superseded','conflict','blocked'))"""


def lock_sql(ids):
    require(0 < len(ids) <= 24 and all(re.fullmatch(r"[a-f0-9-]{36}", x) for x in ids), "batch identity")
    return f"""SELECT j.id, j.engine_state, j.engine_job_id FROM sim_jobs j
        JOIN sync_sweep_promises p ON p.id=(j.request_payload->>'syncPromiseId')::uuid
        JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
        WHERE {SCOPE} AND j.id=ANY(string_to_array('{",".join(ids)}', ',')::uuid[])
        AND j.status IN ('cancelled','done','failed') AND j."ingestedAt" IS NOT NULL
        AND j."createdAt" < '2026-10-27 00:56:43+00' AND j.engine_job_id=j.id::text
        AND j.engine_state IN ('completed','cancelled','failed')
        AND (j.ingest_lease_token IS NULL OR j.ingest_lease_expires_at<=clock_timestamp())
        AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
        AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=i.assignment_signature
        AND p.registered_solver_id='{SOLVER}' AND p.status IN ('cancelled','expired')
        AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries d
          WHERE d.sim_job_id=j.id AND d.claim_expires_at>now())
        AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims a
          WHERE a.sim_job_id=j.id AND a.claim_expires_at>now())
        ORDER BY j.id FOR UPDATE OF j SKIP LOCKED"""


def in_use(root):
    # A stale cancelled status can report held tokens long after its PID exited.
    # Check actual live process references as well as the engine and submit locks.
    live = set()
    for pid in Path("/proc").glob("[0-9]*"):
        paths = [pid / "cwd"]
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            paths.extend((pid / "fd").iterdir())
        for path in paths:
            try:
                link = os.readlink(path)
            except (FileNotFoundError, ProcessLookupError):
                continue
            for stem in (str(root), "/data/airfoilfoam"):
                if link.startswith(stem + "/jobs/"):
                    live.add(link[len(stem + "/jobs/"):].split("/", 1)[0])
    return live


def stable_read(path, job):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_size <= 2 * 1024**2, "unexpected owner file")
        data = json.loads(stream.read(st.st_size + 1))
        require(os.path.samestat(path.lstat(), st) and isinstance(data, dict), "changed owner file")
        require(data.get("job_id", data.get("execution_id")) == job, "unrelated execution")
        return data


@contextlib.contextmanager
def locked(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(handle.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and
                os.path.samestat(path.lstat(), st), "lock changed")
        yield


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def detach(root, target):
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    if rename(-100, os.fsencode(root), -100, os.fsencode(target), 1):
        raise OSError(ctypes.get_errno(), "atomic detach refused")
    sync_directory(target.parent)
    sync_directory(root.parent)


def retire(volume, job, engine, apply, live, lease):
    require(re.fullmatch(r"[a-f0-9-]{36}", job) and engine in TERMINAL and job not in live,
            "active or unknown owner")
    jobs = volume / "jobs"
    sub = volume / "submissions" / job
    root = jobs / job
    stage = sub / (".retiring-" + OLD)
    require(sub.resolve(strict=True) == sub and jobs.resolve(strict=True) == jobs and
            sub.stat().st_dev == jobs.stat().st_dev, "unexpected parent")
    with contextlib.ExitStack() as locks:
        locks.enter_context(locked(sub / ".submission.lock"))
        require(stable_read(sub / ".submission-accepted.json", job).get("state") == "accepted",
                "missing assignment fence")
        if os.path.lexists(root):
            require(not os.path.lexists(stage) and root.resolve(strict=True) == root and root.is_dir()
                    and root.stat().st_dev == jobs.stat().st_dev, "unsafe job directory")
            key = root.lstat()
            locks.enter_context(locked(root / ".execute.lock"))
            if os.path.lexists(root / ".publication.lock"):
                locks.enter_context(locked(root / ".publication.lock"))
            state = stable_read(root / "status.json", job)
            require(state.get("state") == engine and state.get("active_pids") == [], "nonterminal engine")
            require(stable_read(root / "request.json", job).get("execution_id") == job,
                    "engine request identity")
            require(os.path.samestat(root.lstat(), key) and lease(), "lost exclusive ownership")
            if not apply:
                return "planned"
            detach(root, stage)
            require(os.path.samestat(stage.lstat(), key), "detached job replaced")
        elif not os.path.lexists(stage):
            return "absent"
        # This exact private path can only be retired while holding the same
        # anti-replay lock, after another fresh hub and worker proof.
        require(stage.resolve(strict=True) == stage and stage.is_dir() and
                stage.stat().st_dev == jobs.stat().st_dev and not os.path.lexists(root)
                and shutil.rmtree.avoids_symlink_attacks, "unverified staged directory")
        if not apply:
            return "interrupted"
        require(lease(), "lost database lease")
        shutil.rmtree(stage)
        sync_directory(sub)
        require(not os.path.lexists(root) and not os.path.lexists(stage), "old job directory remains")
        return "removed"


def remote(offset, limit, apply):
    mount = subprocess.check_output(["docker", "volume", "inspect", "hz-solver2_results",
        "--format", "{{.Driver}} {{.Mountpoint}}"], text=True).strip()
    require(mount == "local " + str(VOLUME) and VOLUME.resolve(strict=True) == VOLUME,
            "unexpected volume")
    require(not any(line.split()[4].startswith(str(VOLUME) + "/jobs/") or
                    line.split()[4].startswith(str(VOLUME) + "/submissions/")
                    for line in Path("/proc/self/mountinfo").read_text().splitlines()),
            "unexpected nested mount")
    cmd = ["docker", "exec", "-i", "hz-solver2-postgres-1", *PSQL]
    summary = {}
    held = []
    initial = os.statvfs(VOLUME)
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, bufsize=1) as db:
        def query(sql):
            db.stdin.write(sql + ";\n\\echo END-CHECK\n")
            db.stdin.flush()
            lines = []
            while True:
                row = db.stdout.readline()
                require(row, "lost worker database session")
                if row == "END-CHECK\n":
                    return lines
                lines.append(row.rstrip("\n"))

        def lease():
            return query("SELECT txid_current_if_assigned()::text") == [transaction]

        def record(job, result):
            summary[result] = summary.get(result, 0) + 1
            if result.startswith("held"):
                held.append([job, result])

        query("SET statement_timeout='55s'; SET lock_timeout='1s'; SET jit=off; SET idle_in_transaction_session_timeout='60s'")
        ids = roster("\n".join(query(INVENTORY)))
        require(query(worker_access(ids)) == ["|".join(["t"] * 9)], "worker reference changed")
        subset = ids[offset:offset+limit]
        for n in range(0, len(subset), 24):
            if n % 240 == 0:
                live = in_use(VOLUME)
            batch = subset[n:n+24]
            query("BEGIN")
            transaction, = query("SELECT txid_current()::text")
            eligible = {}
            for line in query(lock_sql(batch)):
                job, state, owner = line.split("|")
                require(job == owner and job in batch and job not in eligible, "ambiguous job ownership")
                eligible[job] = state
            for job in batch:
                if job not in eligible:
                    present = any(os.path.lexists(p) for p in (VOLUME / "jobs" / job,
                                  VOLUME / "submissions" / job / (".retiring-" + OLD)))
                    record(job, "held-owner" if present else "absent")
                    continue
                try:
                    record(job, retire(VOLUME, job, eligible[job], apply, live, lease))
                except BlockingIOError:
                    record(job, "held-lock")
                except (ValueError, KeyError, OSError) as exc:
                    msg = str(exc) if type(exc) is ValueError else type(exc).__name__
                    record(job, "held-" + msg[:64])
            query("COMMIT")
            if n % 240 == 0:
                print(json.dumps({"through": n+len(batch), "counts": summary}), flush=True)
        db.stdin.close()
        require(db.wait(timeout=10) == 0, "worker session failed")
    final = os.statvfs(VOLUME)
    require(sum(summary.values()) == len(subset), "missing execution disposition")
    print(json.dumps({"counts": summary, "held": held[:40], "free": final.f_bavail * final.f_frsize,
                      "delta": (final.f_bavail-initial.f_bavail) * final.f_frsize}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
