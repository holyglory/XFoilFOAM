#!/usr/bin/env python3
"""Discard explicitly cancelled, zero-output HZ workspaces. Never delete a database row.

Pass a JSON array of [execution UUID, assignment SHA-256] pairs on stdin.
Preview first. Recheck both installations on apply, with the original plan digest.
Scheduler cancellation alone does not imply a discarded calculation. A separate
path handles terminal work with results, even if its scheduling lease was cancelled.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

HELPER = "retire-obsolete-hz-generation.py"
HELPER_SHA = "d9c2bbc3f4a9b0620a736e30e26cb9b466a187506d68e902064f6d34d2966bf7"
ZERO_OUTPUT_SHA = "a573915e9581f3dc2f8401165c899ecb186a734dc9b53c157b2315647b2b8b77"
GENERATION_ID = "3c2d2e3e-3926-464e-b91f-ac14d638da5a"
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\Z")
STAGE = ".retiring-explicit-cancellation-v1"
SCOPE = "discard-unfinished-hz-compute-v2"


def helper_source():
    raw = Path(__file__).with_name(HELPER).read_bytes()
    if hashlib.sha256(raw).hexdigest() != HELPER_SHA:
        raise ValueError("review the shared HZ ownership and lock helpers")
    return raw.decode("utf-8").split("# operator entry point\n")[0]


def common():
    ns = {"__name__": "hz_native_locks"}
    exec(compile(helper_source(), HELPER, "exec"), ns)
    return ns


N = common()
require = N["require"]
VOLUME = N["VOLUME"]


def zero_output_source():
    raw = (Path(__file__).resolve().parents[2] / "src/airfoilfoam/cancelled_zero_output.py").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == ZERO_OUTPUT_SHA, "review the zero-output preservation guard")
    return raw.decode("utf-8")


def zero_output_common():
    namespace = {"__name__": "hz_zero_output_guard"}
    exec(compile(zero_output_source(), "cancelled_zero_output.py", "exec"), namespace)
    return namespace


Z = zero_output_common()


def roster(pairs):
    require(isinstance(pairs, list) and 1 <= len(pairs) <= 256, "batch size")
    for item in pairs:
        require(type(item) is list and len(item) == 2 and all(type(x) is str for x in item)
                and UUID.fullmatch(item[0]) and re.fullmatch("[a-f0-9]{64}", item[1]), "assignment")
    require(len(set(x[0] for x in pairs)) == len(pairs), "duplicate execution")
    return sorted(pairs)


def binding(pairs):
    return N["digest"](json.dumps([SCOPE, HELPER_SHA, ZERO_OUTPUT_SHA, N["CURRENT"], GENERATION_ID,
                                  N["CAMPAIGN"], N["SOLVER"], roster(pairs)], separators=(",", ":")))


def proof_sql(pairs, hub):
    rows = ",".join(f"('{j}'::uuid,'{s}')" for j, s in roster(pairs))
    ref = "o.request_payload#>>'{engineRequest,continue_from,engine_job_id}'"
    links = f"""NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions x WHERE x.source_engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts x WHERE x.sim_job_id=j.id AND x.outcome='running')
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE o.parent_job_id=j.id)
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE o.id<>j.id AND o.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE
         CASE WHEN octet_length({ref})<=36 THEN {ref} ELSE NULL::text END =j.id::text)"""
    for table in ("result_attempts", "results"):
        links += f"""
        AND NOT EXISTS (SELECT FROM {table} a WHERE a.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM {table} a WHERE a.engine_job_id=j.id::text)"""
    if hub:
        join = """JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=d.promise_id"""
        role = f"""d.content_signature=c.signature AND d.solver_id='{N["SOLVER"]}'
            AND j.campaign_id='{N["CAMPAIGN"]}'
            AND EXISTS (SELECT FROM calculation_epochs WHERE current AND id='{N["CURRENT"]}')
            AND EXISTS (SELECT FROM progressive_generations WHERE id='{GENERATION_ID}'
                        AND campaign_id=j.campaign_id AND epoch_id='{N["CURRENT"]}' AND NOT benchmark_only)
            AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts e WHERE e.sim_job_id=j.id)
            AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text)"""
    else:
        join = """JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=(j.request_payload->>'syncPromiseId')::uuid"""
        role = f"""i.assignment_signature=c.signature
            AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{N["CURRENT"]}'
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION_ID}'
            AND (SELECT count(*) FROM progressive_worker_reports r WHERE r.sim_job_id=j.id
                 AND r.stopped_engine_job_id=j.id::text AND r.assignment_signature=c.signature)=1
            AND NOT EXISTS (SELECT FROM progressive_worker_reports r WHERE r.sim_job_id=j.id
                            AND r.acknowledged_at IS NULL)
            AND NOT EXISTS (SELECT FROM progressive_worker_hub_receipts r WHERE r.sim_job_id=j.id)
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_receipts r WHERE r.sim_job_id=j.id)
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries r WHERE r.sim_job_id=j.id)
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims r WHERE r.sim_job_id=j.id)"""
    return f"""WITH chosen(id,signature) AS (VALUES {rows})
        SELECT j.id FROM chosen c JOIN sim_jobs j ON j.id=c.id {join}
        WHERE j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id=j.id::text
        AND j.completed_cases=0 AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
        AND j.ingest_lease_token IS NULL AND p.registered_solver_id='{N["SOLVER"]}'
        AND p.status IN ('cancelled','expired') AND {role} AND {links}
        ORDER BY j.id FOR UPDATE OF j NOWAIT"""


@contextlib.contextmanager
def locked_rows(pairs, hub):
    docker = ["docker", "exec", "-i", "app-postgres-1" if hub else "hz-solver2-postgres-1", *N["PSQL"]]
    cmd = N["ssh"]("airfoils.pro") + [" ".join(docker)] if hub else docker
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, bufsize=1) as db:
        def query(sql):
            db.stdin.write(sql + ";\n\\echo END-CHECK\n")
            db.stdin.flush()
            rows = []
            while True:
                row = db.stdout.readline()
                require(row, "database check interrupted")
                if row == "END-CHECK\n":
                    return rows
                rows.append(row.rstrip("\n"))

        try:
            query("BEGIN; SET LOCAL statement_timeout='45s'; SET LOCAL lock_timeout='2s'; "
                  "SET LOCAL jit=off; SET LOCAL idle_in_transaction_session_timeout='180s'")
            transaction, = query("SELECT txid_current()::text")
            actual = query(proof_sql(pairs, hub))
            pending = sorted(set(j for j, _ in pairs) - set(actual))
            require(actual == [j for j, _ in roster(pairs)],
                    ("hub" if hub else "worker") + " refused execution(s) " + str(pending[:8]))
            yield lambda: query("SELECT txid_current_if_assigned()::text") == [transaction]
            query("ROLLBACK")
        finally:
            db.stdin.close()
            db.wait(timeout=12)


def zero_output_contents(directory, job):
    read = N["stable_read"]
    require(not set(os.listdir(directory)) - {
        ".execute.lock", ".execution-owner.json", ".publication.lock", ".stripped.json", "cancelled",
        "cases", "meshes", "request.json", "result.json", "runtime.json", "status.json",
    }, "unexpected retained workspace")
    status = read(directory / "status.json", job)
    require(status.get("state") == "cancelled" and status.get("active_pids") == []
            and status.get("completed_cases") == 0, "unfinished or productive engine")
    require(read(directory / "request.json", job).get("execution_id") == job, "wrong assignment")
    if os.path.lexists(directory / "result.json"):
        result = read(directory / "result.json", job)
        require(result.get("state") == "cancelled" and result.get("polars") == []
                and not result.get("points") and not result.get("attempts"), "has results")
    Z["workspace"](directory, job)


def retire(volume, job, apply, live, lease):
    require(UUID.fullmatch(job) and job not in live, "active execution")
    jobs = volume / "jobs"
    sub = volume / "submissions" / job
    root, stage = jobs / job, sub / STAGE
    require(sub.resolve(strict=True) == sub and jobs.resolve(strict=True) == jobs and
            sub.stat().st_dev == jobs.stat().st_dev, "unexpected parent")
    with contextlib.ExitStack() as locks:
        locks.enter_context(N["locked"](sub / ".submission.lock"))
        read = N["stable_read"]
        for state in ("accepted", "cancelled"):
            require(read(sub / f".submission-{state}.json", job).get("state") == state, "missing fence")
        fresh = os.path.lexists(root)
        if fresh:
            require(root.resolve(strict=True) == root and root.is_dir()
                    and root.stat().st_dev == jobs.stat().st_dev and not os.path.lexists(stage),
                    "unsafe execution root")
            owner = root.lstat()
            locks.enter_context(N["locked"](root / ".execute.lock"))
            # Some executions were cancelled before their first publication.
            # Preview must not create that file. Apply must own all three locks.
            publication = root / ".publication.lock"
            if apply and not os.path.lexists(publication):
                os.close(os.open(publication, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600))
            if apply or os.path.lexists(publication):
                locks.enter_context(N["locked"](publication))
            zero_output_contents(root, job)
            require(os.path.samestat(owner, root.lstat()) and lease(), "lost ownership")
            if not apply:
                return "planned"
            N["detach"](root, stage)
            require(os.path.samestat(owner, stage.lstat()), "detached root changed")
        elif not os.path.lexists(stage):
            return "absent"
        require(stage.resolve(strict=True) == stage and stage.is_dir() and
                stage.stat().st_dev == jobs.stat().st_dev and not os.path.lexists(root) and
                shutil.rmtree.avoids_symlink_attacks, "unverified staged directory")
        if not fresh:
            locks.enter_context(N["locked"](stage / ".execute.lock"))
            if apply and not os.path.lexists(stage / ".publication.lock"):
                os.close(os.open(stage / ".publication.lock", os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600))
            if os.path.lexists(stage / ".publication.lock"):
                locks.enter_context(N["locked"](stage / ".publication.lock"))
        staged_owner = stage.lstat()
        zero_output_contents(stage, job)
        if not apply:
            return "interrupted"
        require(lease() and not os.path.lexists(root) and os.path.samestat(staged_owner, stage.lstat()),
                "lost database transaction")
        shutil.rmtree(stage)
        N["sync_directory"](sub)
        require(not os.path.lexists(stage) and not os.path.lexists(root), "job still present")
        return "removed"


def remote(pairs, apply):
    mount = subprocess.check_output(["docker", "volume", "inspect", "hz-solver2_results",
        "--format", "{{.Driver}} {{.Mountpoint}}"], text=True).strip()
    require(mount == "local " + str(VOLUME) and VOLUME.resolve(strict=True) == VOLUME,
            "unexpected volume")
    require(not any(line.split()[4].startswith(str(VOLUME) + "/jobs/") or
                    line.split()[4].startswith(str(VOLUME) + "/submissions/")
                    for line in Path("/proc/self/mountinfo").read_text().splitlines()),
            "unexpected nested mount")
    counts, held = {}, []
    initial = os.statvfs(VOLUME)
    with locked_rows(pairs, False) as lease:
        live = N["in_use"](VOLUME)
        for job, _ in pairs:
            try:
                status = retire(VOLUME, job, apply, live, lease)
            except (ValueError, KeyError, OSError) as exc:
                status = "held"
                held.append([job, str(exc)[:65] if type(exc) is ValueError else type(exc).__name__])
            counts[status] = counts.get(status, 0) + 1
        require(lease(), "worker disconnected")
    final = os.statvfs(VOLUME)
    print(json.dumps({"counts": counts, "held": held, "free": final.f_bavail * final.f_frsize,
                      "delta": (final.f_bavail-initial.f_bavail) * final.f_frsize}), flush=True)


def controller():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discard", help="exact preview digest of cancelled assignments")
    args = parser.parse_args()
    pairs = roster(json.load(sys.stdin))
    plan = binding(pairs)
    require(args.discard is None or args.discard == plan, "review exact preview")
    apply = args.discard is not None
    print(json.dumps({"plan": plan, "mode": "discard" if apply else "preview",
                      "jobs": len(pairs)}), flush=True)
    source = Path(__file__).read_text().split("# operator entry point\n")[0]
    source = source.replace("N = common()\n", "N = {'__name__': 'hz_native_locks'}\n"
                            + "exec(" + repr(helper_source()) + ", N)\n", 1)
    source = source.replace("Z = zero_output_common()\n", "Z = {'__name__': 'hz_zero_output_guard'}\n"
                            + "exec(" + repr(zero_output_source()) + ", Z)\n", 1)
    command = N["ssh"]("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
    # Hold the main-server rows until the entire bounded HZ group is finished.
    for offset in range(0, len(pairs), 24):
        group = pairs[offset:offset+24]
        with locked_rows(group, True) as lease:
            require(lease(), "hub disconnected")
            proc = subprocess.run(command, input=source + f"\nremote({group!r}, {apply!r})\n",
                                  text=True, stdout=subprocess.PIPE, timeout=155, check=True)
            out = json.loads(proc.stdout)
            require(lease() and sum(out["counts"].values()) == len(group), "unconfirmed disposition")
            print(json.dumps({"offset": offset, **out}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
