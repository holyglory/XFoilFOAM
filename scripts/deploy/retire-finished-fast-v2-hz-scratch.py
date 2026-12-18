#!/usr/bin/env python3
"""Retire only the local HZ scratch for one finished Fast-v2 benchmark.

The benchmark's scheduling ownership and scientific graph are already retained
by the Hub.  This operator removes the matching terminal worker directories
only after the retained proof, the local database scope, and every native
directory owner agree.  It never uploads, edits, or deletes database rows.

The default operation is a read-only preview.  Apply requires the exact plan
hash emitted by that preview.  A durable per-job tombstone makes a completed
retirement non-replayable and lets an interrupted apply resume only inside the
same authenticated scope.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import stat
import subprocess
import sys


BENCHMARK_ID = "low-mach-fast-v2-20261031-a"
CAMPAIGN = "745a31d2-ea7c-4784-84d5-c1a06613fbbf"
SOURCE_CAMPAIGN = "c24047fa-743f-4ae5-bcd6-f3071ff79fb4"
PROOF_HASH = "75218f23ac2f9f6ad8b1404d43b9a739a1a16d712f9a7f69e8dc4e199c444ef7"
GENERATIONS = (
    "4c47a630-4ce1-4182-974f-2b48566a5f17",
    "83510071-40bc-4b54-8dbe-ed51e45e4d0d",
)
EXPECTED_JOBS = 61
EXPECTED_HUB_JOBS = 62
EXPECTED_ATTEMPTS = 54
EXPECTED_RESULTS = 12
EXPECTED_ARTIFACTS = 3523

VOLUME_NAME = "hz-solver2_results"
VOLUME = Path("/var/lib/docker/volumes/hz-solver2_results/_data")
POSTGRES_CONTAINER = "hz-solver2-postgres-1"
PSQL = [
    "psql", "-X", "-qAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse",
    "-U", "aerodb", "-d", "aerodb",
]
TERMINAL = ("failed", "cancelled", "completed")
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\Z")
SHA = re.compile(r"[a-f0-9]{64}\Z")

HELPER_PATH = Path(__file__).with_name("retire-obsolete-hz-generation.py")
HELPER_SHA256 = "d9c2bbc3f4a9b0620a736e30e26cb9b466a187506d68e902064f6d34d2966bf7"

# These names are deliberately narrower than a generic worker cleanup.  A
# forensic, quarantine, or retained-core marker means bytes may still be
# needed by an independent reader, so the whole operation refuses to proceed.
RETAIN_MARKERS = {
    ".forensic-hold",
    ".retain-solver-core-dumps",
    ".retention-hold",
    "incomplete_evidence_quarantine",
    "orphan_quarantine",
}

CHECK_NAMES = (
    "retained-proof",
    "proof-identity",
    "proof-graph-counts",
    "proof-scope-subset",
    "terminal-jobs",
    "exact-progressive-scope",
    "retained-plans",
    "retained-generations",
    "no-open-work",
    "no-foreign-jobs",
    "no-open-deliveries",
    "no-other-campaign-references",
    "no-retained-byte-dependencies",
    "no-evidence-reuse",
)


def require(value, message):
    if not value:
        raise ValueError(message)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("ascii")).hexdigest()


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _helper():
    raw = HELPER_PATH.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == HELPER_SHA256,
            "shared HZ retirement helper changed; review its lock rules")
    namespace = runpy.run_path(str(HELPER_PATH))
    for name in ("locked", "stable_read", "detach", "sync_directory", "in_use"):
        require(name in namespace, "shared HZ retirement helper is incomplete: " + name)
    return namespace


SHARED = _helper()


def _generations_sql() -> str:
    return ",".join(f"'{value}'::uuid" for value in GENERATIONS)


def _ids_sql(ids: list[str] | tuple[str, ...]) -> str:
    require(0 < len(ids) <= EXPECTED_JOBS and all(UUID.fullmatch(value) for value in ids),
            "unsafe benchmark job identity")
    return ",".join(f"'{value}'::uuid" for value in ids)


SCOPE = f"j.request_payload#>>'{{progressive,generationId}}' IN ({_generations_sql()})"

# This is intentionally a complete scope query, rather than a query of rows
# whose status merely looks terminal.  The proof pass below rejects every
# unresolved owner and every foreign reference before filesystem work begins.
INVENTORY = f"""SELECT j.id,
    coalesce(j.engine_state,''), coalesce(j.status,''), coalesce(p.status,''),
    (j.\"ingestedAt\" IS NOT NULL)::text,
    coalesce(j.request_payload#>>'{{progressive,executionId}}',''),
    coalesce(j.request_payload#>>'{{engineRequest,execution_id}}',''),
    (d.sim_job_id IS NOT NULL)::text
    FROM sim_jobs j
    LEFT JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
    LEFT JOIN sync_sweep_promises p ON p.id=d.promise_id
    WHERE {SCOPE}
    ORDER BY j.id"""


def roster(text: str) -> tuple[list[str], dict[str, str]]:
    rows = [line.split("|") for line in text.strip().splitlines() if line.strip()]
    require(len(rows) == EXPECTED_JOBS, "Fast-v2 HZ job roster count changed")
    ids: list[str] = []
    engines: dict[str, str] = {}
    for row in rows:
        require(len(row) == 8, "Fast-v2 HZ job roster shape changed")
        job, engine, status, promise, ingested, execution, engine_execution, dispatch = row
        require(UUID.fullmatch(job) and job not in engines, "Fast-v2 HZ job roster identity changed")
        require(engine in TERMINAL and status in ("failed", "cancelled", "done"),
                "Fast-v2 HZ roster contains a nonterminal job")
        require(promise in ("cancelled", "expired") and ingested == "t" and dispatch == "t",
                "Fast-v2 HZ roster has live or unauthenticated ownership")
        require(execution == job and engine_execution == job,
                "Fast-v2 HZ execution identity changed")
        ids.append(job)
        engines[job] = engine
    return ids, engines


def _proof_checks(ids: list[str]) -> str:
    old = _ids_sql(ids)
    # Keep every proof identity in the SQL.  This makes the local worker
    # refuse a different retained row even if a human supplies the same count.
    return f"""WITH old AS MATERIALIZED (SELECT unnest(ARRAY[{old}]::uuid[]) AS id),
retained AS MATERIALIZED (
  SELECT r.*, encode(sha256(convert_to(r.proof::text,'UTF8')),'hex') AS actual_hash
  FROM retained_fast_v2_benchmarks r
  WHERE r.original_campaign_id='{CAMPAIGN}'::uuid
    AND r.benchmark_id='{BENCHMARK_ID}'
), proof_jobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,jobs}}') value
), proof_generations AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,generations}}') value
), proof_plans AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,plans}}') value
), selected AS MATERIALIZED (
  SELECT j.*, d.promise_id, d.solver_id, p.status AS promise_status,
      p.registered_solver_id
  FROM sim_jobs j JOIN old o ON o.id=j.id
  LEFT JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
  LEFT JOIN sync_sweep_promises p ON p.id=d.promise_id
), checks AS (SELECT
  EXISTS(SELECT FROM retained) AS retained_proof,
  coalesce((SELECT r.proof_hash='{PROOF_HASH}' AND r.actual_hash='{PROOF_HASH}'
    FROM retained r),false) AS proof_identity,
  coalesce((SELECT jsonb_array_length(r.proof#>'{{ids,generations}}')={len(GENERATIONS)}
      AND jsonb_array_length(r.proof#>'{{ids,jobs}}')={EXPECTED_HUB_JOBS}
      AND jsonb_array_length(r.proof#>'{{ids,resultAttempts}}')={EXPECTED_ATTEMPTS}
      AND jsonb_array_length(r.proof#>'{{ids,results}}')={EXPECTED_RESULTS}
      AND NOT EXISTS(SELECT FROM proof_generations g
        WHERE g.id<>ALL(ARRAY[{_generations_sql()}]::uuid[]))
      AND NOT EXISTS(SELECT FROM (SELECT unnest(ARRAY[{_generations_sql()}]::uuid[]) AS id) expected
        WHERE NOT EXISTS(SELECT FROM proof_generations g WHERE g.id=expected.id))
      AND coalesce((SELECT max((item.value->>'count')::bigint)
        FROM jsonb_each(r.proof->'retained') item
        WHERE item.key LIKE 'solver_evidence_artifacts.%'),-1)={EXPECTED_ARTIFACTS}
    FROM retained r),false) AS proof_graph_counts,
  NOT EXISTS(SELECT FROM old o WHERE NOT EXISTS(SELECT FROM proof_jobs p WHERE p.id=o.id))
    AND coalesce((SELECT r.proof->>'sourceCampaignId'='{SOURCE_CAMPAIGN}'
      AND r.proof->>'benchmarkId'='{BENCHMARK_ID}' FROM retained r),false) AS proof_scope_subset,
  NOT EXISTS(SELECT FROM selected s WHERE s.status NOT IN ('done','failed','cancelled')
      OR s.engine_state NOT IN ('completed','failed','cancelled')
      OR s.\"ingestedAt\" IS NULL
      OR s.engine_job_id IS DISTINCT FROM s.id::text
      OR s.ingest_lease_token IS NOT NULL AND
         (s.ingest_lease_expires_at IS NULL OR s.ingest_lease_expires_at>clock_timestamp())
      OR s.promise_id IS NULL OR s.promise_status NOT IN ('cancelled','expired')
      OR s.registered_solver_id IS DISTINCT FROM s.solver_id) AS terminal_jobs,
  NOT EXISTS(SELECT FROM selected s WHERE
      s.request_payload#>>'{{progressive,executionContract}}' IS DISTINCT FROM 'progressive-cfd-v1'
      OR s.request_payload#>>'{{progressive,stage}}' IS DISTINCT FROM '2'
      OR s.request_payload#>>'{{progressive,executionId}}' IS DISTINCT FROM s.id::text
      OR s.request_payload#>>'{{engineRequest,execution_id}}' IS DISTINCT FROM s.id::text
      OR NOT coalesce((s.request_payload#>>'{{progressive,generationId}}')::uuid=ANY(ARRAY[{_generations_sql()}]),false))
    AS exact_progressive_scope,
  NOT EXISTS(SELECT FROM sim_campaign_plan_revisions p JOIN proof_plans x ON x.id=p.id
      WHERE p.campaign_id IS NOT NULL OR p.retained_benchmark_campaign_id IS DISTINCT FROM '{CAMPAIGN}'::uuid)
    AND NOT EXISTS(SELECT FROM sim_campaigns c JOIN proof_plans x ON x.id=c.current_plan_revision_id)
    AS retained_plans,
  NOT EXISTS(SELECT FROM progressive_generations g JOIN proof_generations x ON x.id=g.id
      WHERE g.campaign_id IS NOT NULL OR g.retained_benchmark_campaign_id IS DISTINCT FROM '{CAMPAIGN}'::uuid
        OR NOT g.benchmark_only OR g.stage<>2 OR g.status NOT IN ('attention','complete'))
    AS retained_generations,
  NOT EXISTS(SELECT FROM progressive_work w JOIN proof_generations x ON x.id=w.generation_id
      WHERE w.stage<>2 OR w.state NOT IN ('complete','gap'))
    AND NOT EXISTS(SELECT FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      JOIN proof_generations x ON x.id=w.generation_id
      WHERE u.state IN ('pending','leased') OR u.lease_token IS NOT NULL
        OR u.lease_owner IS NOT NULL OR u.lease_until IS NOT NULL)
    AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_work w ON w.id=u.work_id JOIN proof_generations x ON x.id=w.generation_id
      WHERE a.outcome='running' OR a.finished_at IS NULL) AS no_open_work,
  NOT EXISTS(SELECT FROM sim_jobs child JOIN old parent ON parent.id=child.parent_job_id
      WHERE NOT EXISTS(SELECT FROM old own WHERE own.id=child.id))
    AND NOT EXISTS(SELECT FROM selected s WHERE s.parent_job_id IS NOT NULL
      AND NOT EXISTS(SELECT FROM old parent WHERE parent.id=s.parent_job_id)) AS no_foreign_jobs,
  NOT EXISTS(SELECT FROM progressive_worker_reports r JOIN old o ON o.id=r.sim_job_id
      WHERE r.acknowledged_at IS NULL)
    AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries d JOIN old o ON o.id=d.sim_job_id
      WHERE d.state NOT IN ('delivered','superseded','conflict','blocked') OR d.claim_expires_at>now())
    AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims r JOIN old o ON o.id=r.sim_job_id
      WHERE r.claim_expires_at>now())
    AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c JOIN old o ON o.id=c.sim_job_id
      WHERE c.claim_expires_at IS NULL OR c.claim_expires_at>now())
    AND NOT EXISTS(SELECT FROM sync_remote_result_deliveries d JOIN old o ON o.id=d.sim_job_id
      WHERE d.state NOT IN ('delivered','superseded','conflict','blocked') OR d.claim_expires_at>now())
    AND NOT EXISTS(SELECT FROM result_media_repairs m JOIN result_attempts a ON a.id=m.result_attempt_id
      JOIN old o ON o.id=a.sim_job_id
      WHERE m.state<>'done' OR m.downstream_finalized_at IS NULL) AS no_open_deliveries,
  NOT EXISTS(SELECT FROM result_attempts a
      WHERE a.result_id IN (SELECT value::uuid FROM retained r,
        jsonb_array_elements_text(r.proof#>'{{ids,results}}') value)
        AND NOT EXISTS(SELECT FROM old o WHERE o.id=a.sim_job_id))
    AND NOT EXISTS(SELECT FROM sim_campaign_points p
      WHERE p.result_id IN (SELECT value::uuid FROM retained r,
        jsonb_array_elements_text(r.proof#>'{{ids,results}}') value))
    AND NOT EXISTS(SELECT FROM sim_campaign_lane_steps p
      WHERE p.solved_result_id IN (SELECT value::uuid FROM retained r,
        jsonb_array_elements_text(r.proof#>'{{ids,results}}') value))
    AND NOT EXISTS(SELECT FROM sim_urans_requests r
      WHERE r.continue_from_result_id IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,results}}') value))
    AND NOT EXISTS(SELECT FROM sim_urans_verify_queue r
      WHERE r.verify_result_id IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,results}}') value))
    AND NOT EXISTS(SELECT FROM sim_precalc_obligations r
      WHERE r.source_result_id IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,results}}') value))
    AND NOT EXISTS(SELECT FROM solver_cutover_continuation_checks r
      WHERE r.evidence_result_id IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,results}}') value)) AS no_other_campaign_references,
  NOT EXISTS(SELECT FROM progressive_worker_staging_copies c JOIN old o ON o.id=c.sim_job_id)
    AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives a JOIN old o ON o.id=a.sim_job_id)
    AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q
      WHERE q.engine_job_id IN (SELECT id::text FROM old))
    AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q
      WHERE q.engine_job_id IN (SELECT id::text FROM old)) AS no_retained_byte_dependencies,
  NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses r JOIN proof_generations g
      ON g.id=r.source_generation_id)
    AND NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses r JOIN old o
      ON r.source_attempt_token IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,tokens}}') value)
      WHERE r.successor_unit_id NOT IN (SELECT value::uuid FROM retained p,
        jsonb_array_elements_text(p.proof#>'{{ids,units}}') value)) AS no_evidence_reuse)
SELECT concat_ws('|',
  retained_proof::text, proof_identity::text, proof_graph_counts::text, proof_scope_subset::text,
  terminal_jobs::text, exact_progressive_scope::text, retained_plans::text, retained_generations::text,
  no_open_work::text, no_foreign_jobs::text, no_open_deliveries::text,
  no_other_campaign_references::text, no_retained_byte_dependencies::text, no_evidence_reuse::text)
FROM checks"""


def lock_sql(ids: list[str]) -> str:
    old = _ids_sql(ids)
    return f"""WITH old AS (SELECT unnest(ARRAY[{old}]::uuid[]) AS id)
SELECT j.id FROM sim_jobs j JOIN old o ON o.id=j.id
JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
JOIN sync_sweep_promises p ON p.id=d.promise_id
WHERE j.status IN ('done','failed','cancelled')
  AND j.engine_state IN ('completed','failed','cancelled')
  AND p.status IN ('cancelled','expired')
ORDER BY j.id FOR UPDATE OF j,p"""


def check_results(value: str):
    parts = value.strip().split("|")
    require(len(parts) == len(CHECK_NAMES), "Fast-v2 proof check returned an incomplete result")
    failed = [name for name, result in zip(CHECK_NAMES, parts) if result != "t"]
    require(not failed, "Fast-v2 HZ proof refused: " + ", ".join(failed))


def _identity(path: Path) -> dict[str, int]:
    st = path.lstat()
    return {
        "dev": st.st_dev,
        "ino": st.st_ino,
        "mode": st.st_mode,
        "nlink": st.st_nlink,
        "size": st.st_size,
        "allocated": st.st_blocks * 512,
        "mtimeNs": st.st_mtime_ns,
        "ctimeNs": st.st_ctime_ns,
    }


def _read_tombstone(path: Path, job: str) -> dict:
    value = SHARED["stable_read"](path, job)
    require(value.get("version") == 1 and value.get("kind") == "fast-v2-hz-retirement"
            and value.get("jobId") == job and value.get("campaignId") == CAMPAIGN
            and value.get("benchmarkId") == BENCHMARK_ID and value.get("proofHash") == PROOF_HASH
            and isinstance(value.get("plan"), str) and SHA.fullmatch(value["plan"])
            and isinstance(value.get("source"), dict), "invalid Fast-v2 retirement tombstone")
    return value


def _job_snapshot(volume: Path, job: str) -> dict:
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    root = jobs / job
    stage = submissions / job / (".retiring-fast-v2-" + PROOF_HASH)
    tombstone = submissions / job / (".retired-fast-v2-" + PROOF_HASH)
    state = {"job": job}
    if os.path.lexists(root):
        state["root"] = _identity(root)
    else:
        state["root"] = None
    if os.path.lexists(stage):
        state["stage"] = _identity(stage)
    else:
        state["stage"] = None
    if os.path.lexists(tombstone):
        marker = _read_tombstone(tombstone, job)
        state["tombstone"] = marker["source"]
    else:
        state["tombstone"] = None
    require(not (state["root"] is not None and state["tombstone"] is not None),
            "Fast-v2 root and completed tombstone both exist")
    return state


def filesystem_plan(volume: Path, ids: list[str]) -> tuple[str, dict[str, dict]]:
    require(volume.is_absolute() and volume.resolve(strict=True) == volume,
            "unexpected HZ results volume")
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    require(jobs.is_dir() and submissions.is_dir(), "HZ results volume is incomplete")
    snapshots = {job: _job_snapshot(volume, job) for job in ids}
    present = sum(value["root"] is not None for value in snapshots.values())
    require(present == 47, "Fast-v2 HZ directory count changed")
    payload = {
        "version": 1,
        "benchmarkId": BENCHMARK_ID,
        "campaignId": CAMPAIGN,
        "sourceCampaignId": SOURCE_CAMPAIGN,
        "proofHash": PROOF_HASH,
        "generations": list(GENERATIONS),
        "helperSha256": HELPER_SHA256,
        "jobs": ids,
        "snapshots": snapshots,
    }
    return digest("fast-v2-hz-scratch-v1|" + canonical(payload)), snapshots


def _publish_tombstone(path: Path, payload: dict):
    raw = (canonical(payload) + "\n").encode("utf-8")
    path.parent.mkdir(mode=0o700, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        written = 0
        while written < len(raw):
            written += os.write(fd, raw[written:])
        os.fsync(fd)
    finally:
        os.close(fd)
    SHARED["sync_directory"](path.parent)


def _reject_retained_markers(root: Path):
    for parent, directories, files in os.walk(root, followlinks=False):
        names = set(directories) | set(files)
        for marker in RETAIN_MARKERS:
            if marker in names or any(name.startswith(marker + ".") for name in names):
                raise ValueError("retained or forensic HZ bytes require an independent reader: " +
                                 str(Path(parent) / marker))


def retire(
    volume: Path,
    job: str,
    engine: str,
    apply: bool,
    live: set[str],
    lease,
    *,
    expected_root: dict[str, int] | None = None,
    plan: str | None = None,
) -> str:
    """Retire one exact job with the shared native lock and detach checks."""
    require(UUID.fullmatch(job) and engine in TERMINAL and job not in live,
            "active or unknown Fast-v2 owner")
    require(SHA.fullmatch(plan or "") if apply else True, "missing Fast-v2 apply plan")
    jobs = volume / "jobs"
    submissions = volume / "submissions" / job
    root = jobs / job
    stage = submissions / (".retiring-fast-v2-" + PROOF_HASH)
    tombstone = submissions / (".retired-fast-v2-" + PROOF_HASH)
    require(submissions.resolve(strict=True) == submissions and jobs.resolve(strict=True) == jobs
            and submissions.stat().st_dev == jobs.stat().st_dev, "unexpected HZ job parent")
    with ExitStack() as locks:
        source_key = None
        locks.enter_context(SHARED["locked"](submissions / ".submission.lock"))
        accepted = SHARED["stable_read"](submissions / ".submission-accepted.json", job)
        require(accepted.get("state") == "accepted", "missing Fast-v2 assignment fence")
        if os.path.lexists(tombstone):
            marker = _read_tombstone(tombstone, job)
            require(not os.path.lexists(root), "Fast-v2 tombstone conflicts with a live directory")
            require(not os.path.lexists(stage), "Fast-v2 tombstone conflicts with a staged directory")
            require(not apply or marker["plan"] == plan, "Fast-v2 tombstone belongs to another plan")
            return "already-retired"
        if os.path.lexists(root):
            require(not os.path.lexists(stage) and root.resolve(strict=True) == root and root.is_dir()
                    and root.stat().st_dev == jobs.stat().st_dev, "unsafe Fast-v2 job directory")
            root_key = _identity(root)
            source_key = root_key
            require(expected_root is None or root_key == expected_root,
                    "Fast-v2 job directory changed after preview")
            locks.enter_context(SHARED["locked"](root / ".execute.lock"))
            if os.path.lexists(root / ".publication.lock"):
                locks.enter_context(SHARED["locked"](root / ".publication.lock"))
            state = SHARED["stable_read"](root / "status.json", job)
            require(state.get("state") == engine and state.get("active_pids") == [],
                    "nonterminal Fast-v2 native engine")
            require(SHARED["stable_read"](root / "request.json", job).get("execution_id") == job,
                    "Fast-v2 engine request identity")
            if os.path.lexists(root / "runtime.json"):
                runtime = SHARED["stable_read"](root / "runtime.json", job)
                require(runtime.get("processes", []) == [] and runtime.get("active_pids", []) == [],
                        "Fast-v2 native runtime still has processes")
            _reject_retained_markers(root)
            require(_identity(root) == root_key and lease(), "lost Fast-v2 exclusive ownership")
            if not apply:
                return "planned"
            SHARED["detach"](root, stage)
            detached_key = _identity(stage)
            require((detached_key["dev"], detached_key["ino"]) ==
                    (root_key["dev"], root_key["ino"]),
                    "Fast-v2 detached directory was replaced")
        elif not os.path.lexists(stage):
            return "absent"
        require(stage.resolve(strict=True) == stage and stage.is_dir()
                and stage.stat().st_dev == jobs.stat().st_dev and not os.path.lexists(root)
                and getattr(shutil.rmtree, "avoids_symlink_attacks", False),
                "unverified Fast-v2 staged directory")
        if not apply:
            return "interrupted"
        marker = {
            "version": 1,
            "kind": "fast-v2-hz-retirement",
            "job_id": job,
            "jobId": job,
            "campaignId": CAMPAIGN,
            "benchmarkId": BENCHMARK_ID,
            "proofHash": PROOF_HASH,
            "plan": plan,
            "source": source_key or _identity(stage),
        }
        _publish_tombstone(tombstone, marker)
        require(lease(), "lost Fast-v2 database lease")
        shutil.rmtree(stage)
        SHARED["sync_directory"](submissions)
        require(not os.path.lexists(root) and not os.path.lexists(stage),
                "Fast-v2 old job directory remains")
        return "removed"


def _volume_mount():
    mount = subprocess.check_output(
        ["docker", "volume", "inspect", VOLUME_NAME, "--format", "{{.Driver}} {{.Mountpoint}}"],
        text=True,
    ).strip()
    require(mount == "local " + str(VOLUME) and VOLUME.resolve(strict=True) == VOLUME,
            "unexpected HZ results volume mount")
    require(not any(
        len(line.split()) > 4 and
        (line.split()[4].startswith(str(VOLUME) + "/jobs/") or
         line.split()[4].startswith(str(VOLUME) + "/submissions/"))
        for line in Path("/proc/self/mountinfo").read_text().splitlines()
    ), "unexpected nested HZ job mount")


def run_local(expected_plan: str | None, apply: bool, volume: Path = VOLUME) -> dict:
    require(not apply or SHA.fullmatch(expected_plan or ""),
            "apply requires the exact dry-run plan hash")
    if volume == VOLUME:
        _volume_mount()
    command = ["docker", "exec", "-i", POSTGRES_CONTAINER, *PSQL]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, bufsize=1) as db:
        def query(sql: str) -> list[str]:
            require(db.stdin is not None and db.stdout is not None, "lost HZ database session")
            db.stdin.write(sql + ";\n\\echo END-CHECK\n")
            db.stdin.flush()
            lines = []
            while True:
                row = db.stdout.readline()
                require(row, "lost HZ database session")
                if row == "END-CHECK\n":
                    return lines
                lines.append(row.rstrip("\n"))

        query("SET statement_timeout='55s'; SET lock_timeout='1s'; SET jit=off; SET idle_in_transaction_session_timeout='60s'")
        query("BEGIN")
        transaction = query("SELECT txid_current()::text")[0]
        try:
            ids, engines = roster("\n".join(query(INVENTORY)))
            check_results("\n".join(query(_proof_checks(ids))))
            locked = [row for row in query(lock_sql(ids)) if row]
            require(locked == sorted(ids), "Fast-v2 database ownership changed while locking")
            check_results("\n".join(query(_proof_checks(ids))))
            plan, snapshots = filesystem_plan(volume, ids)
            require(not apply or plan == expected_plan,
                    "Fast-v2 dry-run plan changed; review a new preview before apply")
            result = {
                "mode": "apply" if apply else "preview",
                "plan": plan,
                "proofHash": PROOF_HASH,
                "benchmarkId": BENCHMARK_ID,
                "campaignId": CAMPAIGN,
                "sourceCampaignId": SOURCE_CAMPAIGN,
                "generations": list(GENERATIONS),
                "jobs": len(ids),
                "directories": sum(snapshot["root"] is not None for snapshot in snapshots.values()),
                "tombstones": sum(snapshot["tombstone"] is not None for snapshot in snapshots.values()),
                "statusCounts": {},
            }
            live = set(SHARED["in_use"](volume))

            def lease():
                return query("SELECT txid_current_if_assigned()::text") == [transaction]

            for job in ids:
                state = snapshots[job]
                disposition = retire(
                    volume, job, engines[job], apply, live, lease,
                    expected_root=state["root"], plan=plan,
                )
                result["statusCounts"][disposition] = result["statusCounts"].get(disposition, 0) + 1
            if apply:
                result["directories"] = 0
                result["tombstones"] = len(ids)
            query("COMMIT")
            db.stdin.close()
            require(db.wait(timeout=10) == 0, "HZ database session failed")
            return result
        except BaseException:
            try:
                query("ROLLBACK")
            finally:
                db.stdin.close()
                db.wait(timeout=10)
            raise


def controller(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="remove the exact reviewed local scratch")
    parser.add_argument("--plan-sha256", help="exact plan hash emitted by a dry-run")
    parser.add_argument("--volume", type=Path, default=VOLUME, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    require(not args.plan_sha256 or args.apply, "a plan hash is valid only with --apply")
    result = run_local(args.plan_sha256, args.apply, args.volume)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    controller()
