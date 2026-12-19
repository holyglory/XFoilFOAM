#!/usr/bin/env python3
"""Retire only the local HZ scratch for one finished Fast-v2 benchmark.

The benchmark's scheduling ownership and scientific graph are already retained
by the Hub.  This operator removes the matching terminal worker directories
only after the retained proof, the local database scope, and every native
directory owner agree.  It never uploads, edits, or deletes database rows.

The default operation is a read-only preview.  Apply requires the exact plan
hash emitted by that preview.  A durable per-job tombstone makes a completed
retirement non-replayable and lets an interrupted apply resume only inside the
same authenticated scope. The controller holds the retained proof and real
result graph on the hub; HZ owns only the matching signed assignments and
terminal scratch. No database rows or retained evidence are deleted.
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile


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
HUB_ONLY_JOB = "b3564c01-67c6-4f42-b801-6ccc8c4b8b5b"
HELD_JOB = "e508e695-8ae9-4885-9b5e-2c980a1aea78"
MAX_INPUT_BYTES = 64 * 1024
MAX_RESPONSE_BYTES = 1024 * 1024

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
SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

# These names are deliberately narrower than a generic worker cleanup.  A
# forensic, quarantine, or retained-core marker means bytes may still be
# needed by an independent reader, so the affected job stays held.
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

# Row locks protect existing owners. These short, non-waiting table locks also
# stop a new text-keyed continuation/reference from appearing during unlink.
# Acquire them only after cloud readback, in a new transaction/snapshot.
REFERENCE_TABLES = (
    "progressive_cfd_attempts", "progressive_cfd_budget_extensions", "progressive_cfd_evidence_reuses",
    "progressive_cfd_units", "progressive_generations", "progressive_historical_raw_archives",
    "progressive_remote_dispatches", "progressive_work", "progressive_worker_archive_deliveries",
    "progressive_worker_archive_receipts", "progressive_worker_archive_reclaims",
    "progressive_worker_evidence_delivery_claims", "progressive_worker_reports",
    "progressive_worker_staging_copies", "progressive_worker_submission_intents", "result_attempts",
    "result_media", "result_media_repairs", "results", "retained_fast_v2_benchmarks",
    "sim_campaign_lane_steps", "sim_campaign_plan_revisions", "sim_campaign_points", "sim_campaigns",
    "sim_jobs", "sim_precalc_obligations", "sim_urans_requests", "sim_urans_verify_queue",
    "solver_cutover_continuation_checks", "solver_evidence_archives", "solver_evidence_artifacts",
    "solver_evidence_blobs", "solver_evidence_incomplete_quarantines", "solver_evidence_orphan_quarantines",
    "sync_remote_result_deliveries", "sync_sweep_promises",
)


def _lock_references(query):
    query("LOCK TABLE " + ",".join(REFERENCE_TABLES) + " IN SHARE MODE NOWAIT")


def require(value, message):
    if not value:
        raise ValueError(message)


def digest(value) -> str:
    raw = value if isinstance(value, str) else canonical(value)
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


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


def _proof_checks(ids: list[str]) -> str:
    old = _ids_sql(ids)
    # These retained identities exist only on the hub. Equal counts cannot
    # authorize a different benchmark or a different result graph.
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
), locked_plans AS MATERIALIZED (
  SELECT p.id FROM sim_campaign_plan_revisions p JOIN proof_plans x ON x.id=p.id
  ORDER BY p.id FOR UPDATE OF p
), locked_generations AS MATERIALIZED (
  SELECT g.id FROM progressive_generations g JOIN proof_generations x ON x.id=g.id
  ORDER BY g.id FOR UPDATE OF g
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
    AND (SELECT count(*) FROM locked_plans)>0
    AND (SELECT count(*) FROM locked_plans)=(SELECT count(*) FROM proof_plans)
    AND NOT EXISTS(SELECT FROM sim_campaigns c JOIN proof_plans x ON x.id=c.current_plan_revision_id)
    AS retained_plans,
  NOT EXISTS(SELECT FROM progressive_generations g JOIN proof_generations x ON x.id=g.id
      WHERE g.campaign_id IS NOT NULL OR g.retained_benchmark_campaign_id IS DISTINCT FROM '{CAMPAIGN}'::uuid
        OR NOT g.benchmark_only OR g.stage<>2 OR g.status NOT IN ('attention','complete'))
    AND (SELECT count(*) FROM locked_generations)={len(GENERATIONS)}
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
      WHERE d.claim_token IS NOT NULL OR d.claim_expires_at>now()
        OR NOT EXISTS(SELECT FROM progressive_worker_archive_receipts receipt
          WHERE receipt.sim_job_id=d.sim_job_id
            AND receipt.point_content_signature=d.point_content_signature))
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


def check_results(value: str):
    parts = value.strip().split("|")
    require(len(parts) == len(CHECK_NAMES), "Fast-v2 proof check returned an incomplete result")
    failed = [name for name, result in zip(CHECK_NAMES, parts) if result not in ("t", "true")]
    require(not failed, "Fast-v2 Hub proof refused: " + ", ".join(failed))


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
            and type(value.get("source")) is dict
            and set(value["source"]) == {"dev", "ino", "mode", "nlink", "size", "allocated", "mtimeNs", "ctimeNs"}
            and all(type(item) is int and item >= 0 for item in value["source"].values())
            and value["source"]["ino"] > 0 and stat.S_ISDIR(value["source"]["mode"]),
            "invalid Fast-v2 retirement tombstone")
    return value


def _job_snapshot(volume: Path, job: str) -> dict:
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    root = jobs / job
    stage = submissions / job / (".retiring-fast-v2-" + PROOF_HASH)
    intent = stage.with_name(stage.name + ".json")
    tombstone = submissions / job / (".retired-fast-v2-" + PROOF_HASH)
    source = _identity(root) if os.path.lexists(root) else None
    pending = _read_tombstone(intent, job) if os.path.lexists(intent) else None
    if os.path.lexists(tombstone):
        marker = _read_tombstone(tombstone, job)
        require(source is None and not os.path.lexists(stage),
                "Fast-v2 root or stage and completed tombstone both exist")
        require(pending is None or pending == marker, "conflicting Fast-v2 retirement intent")
        source = marker["source"]
    elif pending is not None:
        require(source is None or source == pending["source"], "Fast-v2 pending source changed")
        source = pending["source"]
    if os.path.lexists(stage):
        require(pending is not None and not os.path.lexists(root), "unowned Fast-v2 retirement stage")
        actual = _identity(stage)
        require((actual["dev"], actual["ino"]) == (source["dev"], source["ino"]),
                "Fast-v2 staged directory was replaced")
    # Hash the original owner through detach, interruption and completion.
    # A resumed apply must use the same reviewed plan, never a new census.
    return {"job": job, "root": source}


def filesystem_plan(volume: Path, ids: list[str]) -> tuple[str, dict[str, dict]]:
    _ids_sql(ids)
    require(len(ids) == len(set(ids)), "duplicate filesystem owner")
    require(volume.is_absolute() and volume.resolve(strict=True) == volume,
            "unexpected HZ results volume")
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    require(jobs.is_dir() and submissions.is_dir(), "HZ results volume is incomplete")
    snapshots = {job: _job_snapshot(volume, job) for job in ids}
    payload = {
        "version": 1,
        "benchmarkId": BENCHMARK_ID,
        "campaignId": CAMPAIGN,
        "sourceCampaignId": SOURCE_CAMPAIGN,
        "proofHash": PROOF_HASH,
        "generations": list(GENERATIONS),
        "helperSha256": HELPER_SHA256,
        "operatorSha256": SOURCE_SHA256,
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
    def unreadable(error):
        raise error

    seen = 0
    for parent, directories, files in os.walk(root, followlinks=False, onerror=unreadable):
        seen += len(directories) + len(files)
        require(seen <= 1_000_000 and len(Path(parent).relative_to(root).parts) <= 64,
                "Fast-v2 marker census exceeds limit")
        names = set(directories) | set(files)
        for marker in RETAIN_MARKERS:
            if any(name.startswith(marker) for name in names):
                raise ValueError("retained or forensic HZ bytes require an independent reader: " +
                                 str(Path(parent) / marker))


def _stage_in_use(stage: Path, job: str):
    stems = (str(stage), "/data/airfoilfoam/submissions/" + job + "/" + stage.name)
    for pid in Path("/proc").glob("[0-9]*"):
        if pid.name == str(os.getpid()):
            continue
        try:
            paths = [pid / "cwd", *(pid / "fd").iterdir()]
        except (FileNotFoundError, ProcessLookupError):
            continue
        for path in paths:
            try:
                target = os.readlink(path)
            except (FileNotFoundError, ProcessLookupError):
                continue
            require(not any(target == stem or target.startswith(stem + "/") for stem in stems),
                    "Fast-v2 staged bytes have a live reader")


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
    expected_completed_cases: int | None = None,
) -> str:
    """Retire one exact job with the shared native lock and detach checks."""
    require(job not in (HUB_ONLY_JOB, HELD_JOB),
            "unsigned Hub-only and unmatched completed jobs are held")
    require(UUID.fullmatch(job) and engine in TERMINAL and job not in live,
            "active or unknown Fast-v2 owner")
    require(SHA.fullmatch(plan or "") if apply else True, "missing Fast-v2 apply plan")
    jobs = volume / "jobs"
    submissions = volume / "submissions" / job
    root = jobs / job
    stage = submissions / (".retiring-fast-v2-" + PROOF_HASH)
    intent = stage.with_name(stage.name + ".json")
    tombstone = submissions / (".retired-fast-v2-" + PROOF_HASH)
    require(submissions.resolve(strict=True) == submissions and jobs.resolve(strict=True) == jobs
            and submissions.stat().st_dev == jobs.stat().st_dev, "unexpected HZ job parent")
    with ExitStack() as locks:
        locks.enter_context(SHARED["locked"](submissions / ".submission.lock"))
        accepted = SHARED["stable_read"](submissions / ".submission-accepted.json", job)
        require(accepted.get("state") == "accepted", "missing Fast-v2 assignment fence")
        _reject_retained_markers(submissions)
        resumed = not os.path.lexists(root) and os.path.lexists(stage)
        marker = _read_tombstone(intent, job) if os.path.lexists(intent) else None
        if marker is not None:
            require((marker["plan"] == plan or plan is None and not apply) and marker["source"] == expected_root,
                    "Fast-v2 pending retirement belongs to another plan")
        if os.path.lexists(tombstone):
            complete = _read_tombstone(tombstone, job)
            require(not os.path.lexists(root), "Fast-v2 tombstone conflicts with a live directory")
            require(not os.path.lexists(stage), "Fast-v2 tombstone conflicts with a staged directory")
            require((complete["plan"] == plan or plan is None and not apply) and complete["source"] == expected_root and
                    (marker is None or complete == marker), "Fast-v2 tombstone belongs to another plan")
            if apply and marker is not None:
                intent.unlink()
                SHARED["sync_directory"](submissions)
            return "already-retired"
        if os.path.lexists(root):
            require(not os.path.lexists(stage) and root.resolve(strict=True) == root and root.is_dir()
                    and root.stat().st_dev == jobs.stat().st_dev, "unsafe Fast-v2 job directory")
            root_key = _identity(root)
            require(root_key == expected_root,
                    "Fast-v2 job directory changed after preview")
            locks.enter_context(SHARED["locked"](root / ".execute.lock"))
            if os.path.lexists(root / ".publication.lock"):
                locks.enter_context(SHARED["locked"](root / ".publication.lock"))
            state = SHARED["stable_read"](root / "status.json", job)
            require(state.get("state") == engine and state.get("active_pids") == [],
                    "nonterminal Fast-v2 native engine")
            if expected_completed_cases is not None:
                require(state.get("completed_cases") == expected_completed_cases,
                        "Fast-v2 native completed-case count changed")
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
            if marker is None:
                marker = {"version": 1, "kind": "fast-v2-hz-retirement", "job_id": job,
                          "jobId": job, "campaignId": CAMPAIGN, "benchmarkId": BENCHMARK_ID,
                          "proofHash": PROOF_HASH, "plan": plan, "source": root_key}
                _publish_tombstone(intent, marker)
            SHARED["detach"](root, stage)
            detached_key = _identity(stage)
            require((detached_key["dev"], detached_key["ino"]) ==
                    (root_key["dev"], root_key["ino"]),
                    "Fast-v2 detached directory was replaced")
        elif not os.path.lexists(stage) and marker is None:
            require(expected_root is None, "Fast-v2 directory disappeared after preview")
            return "absent"
        require(marker is not None, "unowned Fast-v2 retirement stage")
        if os.path.lexists(stage):
            require(stage.resolve(strict=True) == stage and stage.is_dir()
                    and stage.stat().st_dev == jobs.stat().st_dev and not os.path.lexists(root)
                    and getattr(shutil.rmtree, "avoids_symlink_attacks", False),
                    "unverified Fast-v2 staged directory")
            actual = _identity(stage)
            require((actual["dev"], actual["ino"]) ==
                    (marker["source"]["dev"], marker["source"]["ino"]),
                    "Fast-v2 staged directory was replaced")
            # A resumed stage may have acquired a forensic hold since detach.
            # Submission ownership remains locked even after partial unlink
            # has removed the native lock files.
            _reject_retained_markers(stage)
            if resumed:
                for name in (".execute.lock", ".publication.lock"):
                    if os.path.lexists(stage / name):
                        locks.enter_context(SHARED["locked"](stage / name))
                _stage_in_use(stage, job)
        if not apply:
            return "interrupted"
        require(lease(), "lost Fast-v2 database lease")
        if os.path.lexists(stage):
            shutil.rmtree(stage)
        _publish_tombstone(tombstone, marker)
        intent.unlink()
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


# The transport and separate database sessions follow the reviewed operator
# scripts/deploy/retire-cancelled-delivered-hz.py at a11381525dda37530f042be95a2799dbdaf9cbbe.
# Its campaign/epoch and failed-point rules belong to a different operation;
# this command uses the exact retained benchmark graph instead.
RELEASE = "finished-fast-v2-hz-scratch-v3"
HUB_HOST = "airfoils.pro"
HZ_HOST = "hz-solver2"
HUB_CONTAINER = "app-postgres-1"
EXPECTED_COMPLETED_CASES = 55
EXPECTED_UNMATCHED_CASES = 1


def _pair_roster(values) -> list[list[str]]:
    require(type(values) is list and 1 <= len(values) <= EXPECTED_JOBS, "batch limit")
    for pair in values:
        require(type(pair) is list and len(pair) == 2 and
                all(type(value) is str for value in pair) and UUID.fullmatch(pair[0]) and
                SHA.fullmatch(pair[1]), "invalid Hub execution signature")
    require(len({pair[0] for pair in values}) == len(values), "duplicate execution id")
    return sorted(values)


def hub_roster(values) -> list[list[str]]:
    pairs = _pair_roster(values)
    require(len(pairs) == EXPECTED_JOBS and HUB_ONLY_JOB not in dict(pairs) and
            HELD_JOB in dict(pairs), "exact 61 signed pairs are required; the Hub-only job is unsigned")
    return pairs


def selection(pairs) -> str:
    return "(VALUES " + ",".join(
        f"('{job}'::uuid,'{signature}')" for job, signature in _pair_roster(pairs)
    ) + ")"


@contextmanager
def database(hub):
    docker = ["docker", "exec", "-i", HUB_CONTAINER if hub else POSTGRES_CONTAINER, *PSQL]
    command = SHARED["ssh"](HUB_HOST) + [" ".join(docker)] if hub else docker
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, bufsize=1) as db:
        def query(sql):
            require(db.stdin is not None and db.stdout is not None, "database session unavailable")
            db.stdin.write(sql + ";\n\\echo END-CHECK\n")
            db.stdin.flush()
            rows = []
            size = 0
            while True:
                row = db.stdout.readline(MAX_RESPONSE_BYTES + 1)
                require(row, "database check interrupted")
                size += len(row.encode("utf-8"))
                require(size <= MAX_RESPONSE_BYTES, "database response exceeds limit")
                if row == "END-CHECK\n":
                    return rows
                rows.append(row.rstrip("\n"))

        try:
            query("SET statement_timeout='55s'; SET lock_timeout='2s'; SET jit=off; "
                  "SET idle_in_transaction_session_timeout='180s'")
            yield query
        finally:
            if db.stdin is not None:
                db.stdin.close()
            db.wait(timeout=12)


def hub_scope_sql(pairs) -> str:
    chosen = selection(hub_roster(pairs))
    generations = _generations_sql()
    return f"""WITH chosen(id,signature) AS {chosen},
owner AS MATERIALIZED (
  SELECT b.*, encode(sha256(convert_to(b.proof::text,'UTF8')),'hex') AS actual_hash
  FROM retained_fast_v2_benchmarks b
  WHERE b.original_campaign_id='{CAMPAIGN}'::uuid AND b.benchmark_id='{BENCHMARK_ID}'
  FOR UPDATE
), proof_jobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,jobs}}') value
), proof_attempts AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,resultAttempts}}') value
), proof_results AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,results}}') value
), proof_generations AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,generations}}') value
), proof_archives AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,evidenceArchives}}') value
), proof_blobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM owner, jsonb_array_elements_text(owner.proof#>'{{ids,evidenceBlobs}}') value
), locked_jobs AS MATERIALIZED (
  SELECT j.id,j.status,j.engine_state,j.completed_cases,j."finishedAt",j."ingestedAt",
    j.engine_job_id,c.signature,p.status AS promise_status,d.promise_id,d.solver_id,
    d.envelope#>>'{{scope,generationId}}' AS generation_id,
    d.envelope#>>'{{scope,epochId}}' AS epoch_id,
    encode(sha256(convert_to(jsonb_build_array(j,d,p)::text,'UTF8')),'hex') AS identity
  FROM chosen c JOIN proof_jobs proof ON proof.id=c.id
  JOIN sim_jobs j ON j.id=c.id
  JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.content_signature=c.signature
  JOIN sync_sweep_promises p ON p.id=d.promise_id
  WHERE j.campaign_id IS NULL
    AND j.status IN ('done','failed','cancelled')
    AND (j.engine_state IS NULL OR j.engine_state IN ('completed','failed','cancelled'))
    AND (j.engine_job_id IS NULL OR j.engine_job_id=j.id::text)
    AND d.envelope#>>'{{scope,executionId}}'=j.id::text
    AND d.envelope->>'contentSignature'=c.signature
    AND d.envelope->>'promiseId'=p.id::text AND d.envelope->>'solverId'=d.solver_id::text
    AND (d.envelope#>>'{{scope,generationId}}')::uuid=ANY(ARRAY[{generations}]::uuid[])
    AND j.request_payload#>>'{{progressive,executionId}}'=j.id::text
    AND j.request_payload#>>'{{progressive,generationId}}'=d.envelope#>>'{{scope,generationId}}'
    AND j.request_payload#>>'{{progressive,epochId}}'=d.envelope#>>'{{scope,epochId}}'
    AND p.registered_solver_id=d.solver_id
    AND j.ingest_lease_token IS NULL
  ORDER BY j.id FOR UPDATE OF j,d,p
), hub_only AS MATERIALIZED (
  SELECT j.id,j.status,j.engine_state,j.engine_job_id,j.completed_cases,
    j."ingestedAt" IS NOT NULL AS ingested,j."finishedAt" IS NOT NULL AS finished,
    (SELECT count(*) FROM progressive_remote_dispatches d WHERE d.sim_job_id=j.id) AS dispatches,
    (SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
      AS canonical_attempts
  FROM sim_jobs j JOIN proof_jobs proof ON proof.id=j.id
  WHERE j.id='{HUB_ONLY_JOB}'::uuid AND j.campaign_id IS NULL
    AND j.status='cancelled' AND j.engine_state='cancelled' AND j.engine_job_id=j.id::text
    AND j.completed_cases=0 AND j."ingestedAt" IS NOT NULL AND j."finishedAt" IS NOT NULL
    AND j.ingest_lease_token IS NULL
    AND NOT EXISTS(SELECT FROM progressive_remote_dispatches d WHERE d.sim_job_id=j.id)
    AND NOT EXISTS(SELECT FROM sync_sweep_promises p
      WHERE p.request_payload->>'progressiveExecutionId'=j.id::text)
    AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
    AND NOT EXISTS(SELECT FROM results r WHERE r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
    AND NOT EXISTS(SELECT FROM solver_evidence_artifacts a
      WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
  FOR UPDATE OF j
), locked_attempts AS MATERIALIZED (
  SELECT a.* FROM result_attempts a
  JOIN proof_attempts proof ON proof.id=a.id JOIN locked_jobs j ON j.id=a.sim_job_id
  WHERE a.engine_job_id=j.id::text
  ORDER BY a.id FOR UPDATE OF a
), locked_results AS MATERIALIZED (
  SELECT r.* FROM results r JOIN proof_results proof ON proof.id=r.id
  WHERE EXISTS (SELECT FROM locked_attempts a WHERE a.result_id=r.id)
  ORDER BY r.id FOR UPDATE OF r
), locked_archives AS MATERIALIZED (
  SELECT archive.* FROM solver_evidence_archives archive
  WHERE archive.result_attempt_id IN (SELECT id FROM locked_attempts)
  ORDER BY archive.id FOR UPDATE OF archive
), locked_blobs AS MATERIALIZED (
  SELECT b.* FROM solver_evidence_blobs b
  WHERE b.id IN (SELECT blob_id FROM locked_archives)
  ORDER BY b.id FOR UPDATE OF b
), locked_artifacts AS MATERIALIZED (
  SELECT a.* FROM solver_evidence_artifacts a
  WHERE a.result_attempt_id IN (SELECT id FROM locked_attempts)
    OR a.result_id IN (SELECT id FROM locked_results)
    OR a.sim_job_id IN (SELECT id FROM locked_jobs)
  ORDER BY a.id FOR UPDATE OF a
), scope AS MATERIALIZED (
  SELECT j.id,j.signature,j.status,j.engine_state,j.completed_cases,j.promise_id,j.solver_id,
    j.generation_id,j.epoch_id,(j."ingestedAt" IS NOT NULL) AS ingested,
    (j."finishedAt" IS NOT NULL) AS finished,j.engine_job_id,j.promise_status,
    j.identity,
    (SELECT count(*) FROM locked_attempts a WHERE a.sim_job_id=j.id) AS canonical_attempts,
    (SELECT coalesce(jsonb_agg(a.id ORDER BY a.id),'[]'::jsonb)
       FROM locked_attempts a WHERE a.sim_job_id=j.id) AS canonical_attempt_ids,
    NOT EXISTS(SELECT FROM locked_attempts a WHERE a.sim_job_id=j.id AND NOT EXISTS(
      SELECT FROM locked_archives archive JOIN locked_blobs b ON b.id=archive.blob_id
      JOIN solver_evidence_artifacts artifact ON artifact.id=archive.source_artifact_id
      WHERE archive.result_attempt_id=a.id AND archive.result_id=a.result_id AND archive.state='current'
        AND artifact.result_attempt_id=a.id AND artifact.result_id=a.result_id
        AND artifact.sha256=b.sha256 AND artifact.byte_size=b.byte_size
        AND artifact.sim_job_id=j.id AND artifact.engine_job_id=j.id::text)) AS custody_complete,
    coalesce((SELECT jsonb_agg(jsonb_build_object(
      'id',b.id,'backend',b.backend,'bucket',b.bucket,'object_key',b.object_key,'generation',b.generation,
      'sha256',b.sha256,'byte_size',b.byte_size,'crc32c',b.crc32c,'compression',b.compression,
      'uncompressed_tar_sha256',b.uncompressed_tar_sha256,
      'uncompressed_tar_byte_size',b.uncompressed_tar_byte_size,'verified_at',b."verifiedAt") ORDER BY b.id)
      FROM locked_blobs b WHERE b.id IN (SELECT archive.blob_id FROM locked_archives archive
        JOIN locked_attempts a ON a.id=archive.result_attempt_id
        WHERE a.sim_job_id=j.id AND archive.state='current')),'[]'::jsonb) AS custody
  FROM locked_jobs j
), proof_meta AS (
  SELECT
    (SELECT count(*) FROM retained_fast_v2_benchmarks
      WHERE original_campaign_id='{CAMPAIGN}'::uuid OR benchmark_id='{BENCHMARK_ID}')=1
    AND coalesce((SELECT o.proof_hash='{PROOF_HASH}' AND o.actual_hash='{PROOF_HASH}'
      AND o.source_campaign_id='{SOURCE_CAMPAIGN}'::uuid
      AND o.proof->>'sourceCampaignId'='{SOURCE_CAMPAIGN}'
      AND o.proof->>'benchmarkId'='{BENCHMARK_ID}' FROM owner o),false)
    AND coalesce((SELECT jsonb_array_length(o.proof#>'{{ids,generations}}')={len(GENERATIONS)}
      AND jsonb_array_length(o.proof#>'{{ids,jobs}}')={EXPECTED_HUB_JOBS}
      AND jsonb_array_length(o.proof#>'{{ids,resultAttempts}}')={EXPECTED_ATTEMPTS}
      AND jsonb_array_length(o.proof#>'{{ids,results}}')={EXPECTED_RESULTS}
      AND NOT EXISTS(SELECT FROM proof_generations g WHERE g.id<>ALL(ARRAY[{generations}]::uuid[]))
      AND NOT EXISTS(SELECT FROM (SELECT unnest(ARRAY[{generations}]::uuid[]) AS id) expected
        WHERE NOT EXISTS(SELECT FROM proof_generations g WHERE g.id=expected.id))
      AND coalesce((SELECT max((item.value->>'count')::bigint)
        FROM jsonb_each(o.proof->'retained') item
        WHERE item.key LIKE 'solver_evidence_artifacts.%'),-1)={EXPECTED_ARTIFACTS}
      FROM owner o),false)
    AND (SELECT count(*) FROM locked_attempts)={EXPECTED_ATTEMPTS}
    AND (SELECT count(*) FROM locked_results)={EXPECTED_RESULTS}
    AND (SELECT count(*) FROM locked_artifacts)={EXPECTED_ARTIFACTS}
    AND (SELECT count(*) FROM locked_archives)=(SELECT count(*) FROM proof_archives)
    AND (SELECT count(*) FROM locked_blobs)=(SELECT count(*) FROM proof_blobs)
    AND NOT EXISTS(SELECT FROM proof_archives p WHERE NOT EXISTS(SELECT FROM locked_archives a WHERE a.id=p.id))
    AND NOT EXISTS(SELECT FROM proof_blobs p WHERE NOT EXISTS(SELECT FROM locked_blobs a WHERE a.id=p.id))
    AND NOT EXISTS(SELECT FROM proof_results p WHERE NOT EXISTS(SELECT FROM locked_results a WHERE a.id=p.id))
    AND NOT EXISTS(SELECT FROM proof_attempts p WHERE NOT EXISTS(SELECT FROM locked_attempts a WHERE a.id=p.id))
    AND NOT EXISTS(SELECT FROM chosen c WHERE NOT EXISTS(SELECT FROM proof_jobs p WHERE p.id=c.id))
    AND NOT EXISTS(SELECT FROM proof_jobs p WHERE p.id<>'{HUB_ONLY_JOB}'::uuid
      AND NOT EXISTS(SELECT FROM chosen c WHERE c.id=p.id))
    AND (SELECT count(*) FROM locked_jobs)={EXPECTED_JOBS}
    AND (SELECT count(*) FROM hub_only)=1
    AS proof_ok,
    (SELECT count(*) FROM proof_jobs) AS proof_jobs,
    (SELECT count(*) FROM proof_attempts) AS proof_attempts,
    (SELECT count(*) FROM proof_results) AS proof_results,
    (SELECT count(*) FROM locked_artifacts) AS locked_artifacts,
    (SELECT count(*) FROM locked_results) AS locked_results
)
SELECT json_build_object(
  'proofOk',proof_ok,'proofJobs',proof_jobs,'proofAttempts',proof_attempts,
  'proofResults',proof_results,'lockedArtifacts',locked_artifacts,'lockedResults',locked_results,
  'hubOnly',(SELECT to_jsonb(h) FROM hub_only h),
  'graphSignature',encode(sha256(convert_to(jsonb_build_array(
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_attempts a),
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM locked_results r),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_artifacts a),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_archives a),
    (SELECT jsonb_agg(to_jsonb(b) ORDER BY b.id) FROM locked_blobs b))::text,'UTF8')),'hex'),
  'scope',coalesce((SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM scope s),'[]'::jsonb)
)::text FROM proof_meta"""


def _scope_rows(raw: str, pairs: list[list[str]]) -> list[dict]:
    require(len(raw.encode("utf-8")) <= MAX_RESPONSE_BYTES, "Hub response exceeds limit")
    value = json.loads(raw)
    require(type(value) is dict and value.get("proofOk") is True and value.get("proofJobs") == EXPECTED_HUB_JOBS
            and value.get("proofAttempts") == EXPECTED_ATTEMPTS
            and value.get("proofResults") == EXPECTED_RESULTS
            and value.get("lockedArtifacts") == EXPECTED_ARTIFACTS
            and value.get("lockedResults") == EXPECTED_RESULTS,
            "Hub retained benchmark proof or scope changed")
    require(value.get("hubOnly") == {
        "id": HUB_ONLY_JOB, "status": "cancelled", "engine_state": "cancelled",
        "engine_job_id": HUB_ONLY_JOB, "completed_cases": 0, "ingested": True,
        "finished": True, "dispatches": 0, "canonical_attempts": 0,
    }, "unsigned Hub-only job changed")
    require(type(value.get("graphSignature")) is str and SHA.fullmatch(value["graphSignature"]),
            "Hub graph fingerprint missing")
    rows = value.get("scope")
    require(type(rows) is list and len(rows) == len(pairs), "Hub dispatch scope is incomplete")
    expected = dict(hub_roster(pairs))
    require(all(type(row) is dict for row in rows) and
            {row.get("id") for row in rows} == set(expected), "Hub execution ids changed")
    attempt_ids = []
    for row in rows:
        require(row.get("signature") == expected[row["id"]] and row.get("engine_job_id") in (None, row["id"]),
                "Hub execution signature changed")
        require(all(type(row.get(key)) is str and UUID.fullmatch(row[key])
                    for key in ("generation_id", "epoch_id", "promise_id", "solver_id")) and
                row["generation_id"] in GENERATIONS, "Hub dispatch identity changed")
        require(type(row.get("completed_cases")) is int and row["completed_cases"] >= 0 and
                type(row.get("canonical_attempts")) is int and row["canonical_attempts"] >= 0 and
                type(row.get("canonical_attempt_ids")) is list and
                len(row["canonical_attempt_ids"]) == row["canonical_attempts"] and
                all(type(item) is str and UUID.fullmatch(item) for item in row["canonical_attempt_ids"]),
                "Hub completed-case/attempt join changed")
        attempt_ids.extend(row["canonical_attempt_ids"])
        require(type(row.get("identity")) is str and SHA.fullmatch(row["identity"]),
                "Hub owner fingerprint missing")
        row["graph_signature"] = value["graphSignature"]
        row["hold_reason"] = None
        if row["id"] == HELD_JOB:
            require(row["status"] == "cancelled" and row["engine_state"] == "completed" and
                    row["engine_job_id"] == row["id"] and row["ingested"] is False and
                    row["finished"] is True and row["promise_status"] == "expired" and
                    row["completed_cases"] == 1 and row["canonical_attempts"] == 0,
                    "unmatched Hub completion changed; review its retained result")
            row["hold_reason"] = "unmatched-completed-case"
        else:
            require(row["status"] in ("done", "failed", "cancelled") and row["engine_state"] in TERMINAL and
                    row["engine_job_id"] == row["id"] and row["ingested"] is True and
                    row["finished"] is True and row["promise_status"] == "cancelled" and
                    row["completed_cases"] == row["canonical_attempts"],
                    "Hub ingested benchmark scope changed")
        require(type(row.get("custody")) is list and len(row["custody"]) <= EXPECTED_ATTEMPTS,
                "unbounded Hub custody")
    require(sum(row["completed_cases"] for row in rows) == EXPECTED_COMPLETED_CASES and
            sum(row["canonical_attempts"] for row in rows) == EXPECTED_ATTEMPTS and
            EXPECTED_COMPLETED_CASES - EXPECTED_ATTEMPTS == EXPECTED_UNMATCHED_CASES,
            "Hub completed-case/attempt census changed")
    require(len(set(attempt_ids)) == EXPECTED_ATTEMPTS, "Hub attempts are not independent")
    return sorted(rows, key=lambda row: row["id"])


def _gcs_identity(blob):
    require(type(blob) is dict and blob.get("backend") == "gcs" and
            type(blob.get("id")) is str and UUID.fullmatch(blob["id"]) and
            type(blob.get("bucket")) is str and re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,221}[a-z0-9]", blob["bucket"]) and
            type(blob.get("object_key")) is str and 0 < len(blob["object_key"].encode("utf-8")) <= 1024 and
            not blob["object_key"].startswith("/") and "\\" not in blob["object_key"] and
            not any(part in ("", ".", "..") for part in blob["object_key"].split("/")) and
            type(blob.get("generation")) is str and re.fullmatch(r"[1-9][0-9]{0,19}", blob["generation"]) and
            int(blob["generation"]) <= 2**64 - 1 and
            all(type(blob.get(key)) is str and SHA.fullmatch(blob[key])
                for key in ("sha256", "uncompressed_tar_sha256")) and
            all(type(blob.get(key)) is int and 0 < blob[key] <= 2**63 - 1
                for key in ("byte_size", "uncompressed_tar_byte_size")) and
            type(blob.get("crc32c")) is str and re.fullmatch(r"[A-Za-z0-9+/]{6}==", blob["crc32c"]) and
            base64.b64encode(base64.b64decode(blob["crc32c"], validate=True)).decode() == blob["crc32c"] and
            blob.get("compression") in ("gzip", "zstd") and
            type(blob.get("verified_at")) is str and bool(blob["verified_at"]),
            "retained archive lacks strict GCS custody")


def verify_gcs_blob(blob):
    """Fresh generation-pinned readback; never upload, delete, or use local bytes."""
    _gcs_identity(blob)
    from google.cloud import storage
    import google_crc32c

    checksum = hashlib.sha256()
    crc = google_crc32c.Checksum()
    count = 0

    class Sink:
        def write(self, data):
            nonlocal count
            count += len(data)
            require(count <= blob["byte_size"], "GCS readback exceeds retained size")
            checksum.update(data)
            crc.update(data)
            return len(data)

    client = storage.Client()
    try:
        remote_blob = client.bucket(blob["bucket"]).blob(blob["object_key"], generation=int(blob["generation"]))
        remote_blob.chunk_size = 1024**2
        remote_blob.download_to_file(Sink(), if_generation_match=int(blob["generation"]),
                                     raw_download=True, checksum="crc32c", timeout=55, retry=None)
        require(count == blob["byte_size"] and checksum.hexdigest() == blob["sha256"] and
                base64.b64encode(crc.digest()).decode() == blob["crc32c"],
                "GCS generation readback differs from retained evidence")
    finally:
        client.close()


def worker_locked_sql(scope: list[dict]) -> str:
    require(type(scope) is list and len(scope) == EXPECTED_JOBS, "HZ scope must contain 61 jobs")
    _pair_roster([[row["id"], row["signature"]] for row in scope])
    for row in scope:
        require(all(type(row.get(key)) is str and UUID.fullmatch(row[key])
                    for key in ("generation_id", "epoch_id", "promise_id", "solver_id")) and
                row["generation_id"] in GENERATIONS and
                type(row["completed_cases"]) is int and row["completed_cases"] >= 0,
                "invalid HZ dispatch scope")
    chosen = "(VALUES " + ",".join(
        f"('{r['id']}'::uuid,'{r['signature']}',{r['completed_cases']},'{r['generation_id']}'::uuid,"
        f"'{r['epoch_id']}'::uuid,'{r['promise_id']}'::uuid,'{r['solver_id']}'::uuid)"
        for r in scope
    ) + ")"
    return f"""WITH chosen(id,signature,completed_cases,generation_id,epoch_id,promise_id,solver_id) AS {chosen},
locked_attempts AS MATERIALIZED (
  SELECT a.* FROM result_attempts a WHERE a.sim_job_id IN (SELECT id FROM chosen)
    OR a.engine_job_id IN (SELECT id::text FROM chosen)
  ORDER BY a.id FOR UPDATE OF a NOWAIT
)
SELECT j.id,j.engine_state,j.completed_cases,p.id,
  encode(sha256(convert_to(jsonb_build_object('job',to_jsonb(j),'intent',to_jsonb(i),'promise',to_jsonb(p),
    'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_attempts a
      WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text))::text,'UTF8')),'hex'),
  (SELECT count(*) FROM locked_attempts a WHERE a.sim_job_id=j.id AND a.engine_job_id=j.id::text),
  j.status,p.status,
  (j.completed_cases=c.completed_cases
  AND j.parent_job_id IS NULL
  AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.parent_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_jobs child WHERE child.id<>j.id AND
    (child.engine_job_id=j.id::text OR child.request_payload#>>'{{engineRequest,continue_from,engine_job_id}}'=j.id::text))
  AND NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions x WHERE x.source_engine_job_id=j.id::text)
  AND NOT EXISTS (SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id
                  AND (a.outcome='running' OR a.finished_at IS NULL))
  AND NOT EXISTS (SELECT FROM progressive_worker_staging_copies x WHERE x.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines x WHERE x.engine_job_id=j.id::text)
  AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines x WHERE x.engine_job_id=j.id::text)
  AND NOT EXISTS (SELECT FROM progressive_worker_reports x WHERE x.sim_job_id=j.id
                  AND (x.acknowledged_at IS NULL OR x.assignment_signature IS DISTINCT FROM c.signature))
  AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries x WHERE x.sim_job_id=j.id
                  AND (x.claim_token IS NOT NULL OR x.claim_expires_at>now()
                       OR NOT EXISTS (SELECT FROM progressive_worker_archive_receipts receipt
                                      WHERE receipt.sim_job_id=x.sim_job_id
                                        AND receipt.point_content_signature=x.point_content_signature)))
  AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims x WHERE x.sim_job_id=j.id
                  AND (x.claim_token IS NOT NULL OR x.claim_expires_at>now() OR x.completed_at IS NULL))
  AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims x WHERE x.sim_job_id=j.id
                  AND (x.claim_expires_at IS NULL OR x.claim_expires_at>now()))
  AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries x WHERE x.sim_job_id=j.id
                  AND (x.claim_expires_at>now() OR x.state NOT IN ('delivered','superseded','conflict','blocked')))
  AND NOT EXISTS (SELECT FROM locked_attempts a WHERE
    (a.engine_job_id=j.id::text OR a.sim_job_id=j.id)
      AND (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text))
  AND NOT EXISTS (SELECT FROM results r WHERE (r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
                  AND NOT EXISTS(SELECT FROM locked_attempts a WHERE a.sim_job_id=j.id AND a.result_id=r.id))
  AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id IS DISTINCT FROM j.id
                  AND a.result_id IN (SELECT result_id FROM locked_attempts WHERE sim_job_id=j.id))
  AND NOT EXISTS (SELECT FROM solver_evidence_blobs b WHERE b.backend='volume' AND
                  (b.object_key LIKE 'jobs/'||j.id::text||'/%'
                    OR b.object_key LIKE '{VOLUME}/jobs/'||j.id::text||'/%'
                    OR b.object_key LIKE '/data/airfoilfoam/jobs/'||j.id::text||'/%'))
  AND NOT EXISTS (SELECT FROM solver_evidence_artifacts a WHERE
                  (a.storage_key LIKE 'jobs/'||j.id::text||'/%'
                    OR a.storage_key LIKE '{VOLUME}/jobs/'||j.id::text||'/%'
                    OR a.storage_key LIKE '/data/airfoilfoam/jobs/'||j.id::text||'/%')
                  AND a.sim_job_id IS DISTINCT FROM j.id)
  AND NOT EXISTS (SELECT FROM result_media m LEFT JOIN locked_attempts a ON a.id=m.result_attempt_id
                  WHERE a.sim_job_id=j.id OR m.result_id IN
                    (SELECT result_id FROM locked_attempts WHERE sim_job_id=j.id))
  AND NOT EXISTS (SELECT FROM result_media_repairs m JOIN locked_attempts a ON a.id=m.result_attempt_id
                  WHERE a.sim_job_id=j.id AND (m.state<>'done' OR m.downstream_finalized_at IS NULL))
  AND NOT EXISTS (SELECT FROM sim_urans_requests r JOIN locked_attempts a ON a.result_id=r.continue_from_result_id
                  WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_urans_verify_queue r JOIN locked_attempts a ON a.result_id=r.verify_result_id
                  WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_precalc_obligations r JOIN locked_attempts a ON a.result_id=r.source_result_id
                  WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses r
                  WHERE r.source_generation_id=c.generation_id)) AS safe
FROM chosen c JOIN sim_jobs j ON j.id=c.id
JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id AND i.assignment_signature=c.signature
JOIN sync_sweep_promises p ON p.id=c.promise_id AND p.id=(j.request_payload->>'syncPromiseId')::uuid
WHERE j.campaign_id IS NULL
  AND j.status='cancelled' AND j.engine_state IN ('completed','failed','cancelled')
  AND j.engine_job_id=j.id::text AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
  AND j.ingest_lease_token IS NULL AND p.status IN ('cancelled','expired')
  AND p.registered_solver_id=c.solver_id
  AND i."authorization"->>'kind'='authorized' AND i."authorization"->>'executionId'=j.id::text
  AND i."authorization"->>'contentSignature'=c.signature
  AND j.request_payload->>'remoteSolver'='true'
  AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'=c.generation_id::text
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'=c.epoch_id::text
ORDER BY j.id FOR UPDATE OF j,i,p NOWAIT"""


def _embedded_source() -> str:
    raw, helper_raw = Path(__file__).read_bytes(), HELPER_PATH.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == SOURCE_SHA256 and
            hashlib.sha256(helper_raw).hexdigest() == HELPER_SHA256, "operator source changed after loading")
    source = raw.decode().split("# operator entry point\n", 1)[0]
    helper = helper_raw.decode().split("# operator entry point\n", 1)[0]
    source = source.replace("SHARED = _helper()", "SHARED = {}\nexec(" + repr(helper) + ", SHARED)", 1)
    return source.replace("SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()",
                          "SOURCE_SHA256 = " + repr(SOURCE_SHA256), 1)


def remote(scope, plans=None, *, volume=None):
    if volume is None:
        _volume_mount()
        volume = VOLUME
    apply = plans is not None
    with database(False) as query:
        query("BEGIN ISOLATION LEVEL SERIALIZABLE")
        _lock_references(query)
        transaction, = query("SELECT txid_current()::text")
        try:
            absent, = query(f"SELECT count(*) FROM sim_jobs WHERE id='{HUB_ONLY_JOB}'::uuid "
                            f"OR engine_job_id='{HUB_ONLY_JOB}'")
            require(absent == "0", "unsigned Hub-only job unexpectedly exists on HZ")
            rows = {}
            for line in query(worker_locked_sql(scope)):
                job, engine, completed, promise, receipt, attempts, status, promise_status, safe = line.split("|")
                require(job not in rows and SHA.fullmatch(receipt), "duplicate or invalid HZ receipt")
                rows[job] = {"engine": engine, "completed": int(completed),
                             "promise": promise, "receipt": receipt, "attempts": int(attempts),
                             "status": status, "promise_status": promise_status, "safe": safe == "t"}
            ids = sorted(row["id"] for row in scope)
            require(sorted(rows) == ids, "HZ dispatch or closed-owner scope changed")
            require(sum(row["completed"] for row in rows.values()) == EXPECTED_COMPLETED_CASES,
                    "HZ completed-case census changed")
            require(sum(row["attempts"] for row in rows.values()) == EXPECTED_COMPLETED_CASES and
                    Counter((row["engine"], row["promise_status"]) for row in rows.values()) == {
                        ("completed", "expired"): 26, ("failed", "expired"): 12,
                        ("failed", "cancelled"): 8, ("cancelled", "expired"): 4,
                        ("cancelled", "cancelled"): 11,
                    }, "HZ terminal case/attempt/promise census changed")
            held = {row["id"]: row["hold_reason"] for row in scope if row.get("hold_reason")}
            for row in scope:
                local = rows[row["id"]]
                if not local["safe"] or local["attempts"] != row["canonical_attempts"]:
                    held.setdefault(row["id"], "worker-dependency-or-attempt-mismatch")
            require(rows[HELD_JOB]["engine"] == "completed" and rows[HELD_JOB]["completed"] == 1 and
                    rows[HELD_JOB]["attempts"] == 1 and rows[HELD_JOB]["promise_status"] == "expired",
                    "unmatched HZ completion changed; review its retained result")
            local_plan, snapshots = filesystem_plan(volume, ids)
            live = set(SHARED["in_use"](volume))

            def lease():
                return query("SELECT txid_current_if_assigned()::text") == [transaction]

            def retire_one(job, mutate, plan):
                return retire(volume, job, rows[job]["engine"], mutate, live, lease,
                              expected_root=snapshots[job]["root"], plan=plan,
                              expected_completed_cases=rows[job]["completed"])

            # Check every native owner before the first deletion. Each apply
            # takes and rechecks the same submission/execution locks again.
            status = {}
            for job in ids:
                if job in held:
                    continue
                try:
                    status[job] = retire_one(job, False, None)
                except (OSError, ValueError):
                    held[job] = "native-owner-or-retained-marker"
            plan = digest({"release": RELEASE, "proofHash": PROOF_HASH, "scope": scope,
                           "worker": rows, "filesystem": local_plan, "held": held})
            if apply:
                require(type(plans) is dict and set(plans) == set(ids) and
                        all(plans[job] == plan for job in ids), "HZ apply plan changed")
            result = {job: {"plan": plan, "status": value} for job, value in status.items()}
            for job in result:
                retire_one(job, False, plan)
            if apply:
                for job in result:
                    result[job]["status"] = retire_one(job, True, plan)
            require(lease(), "lost HZ database transaction")
            query("COMMIT" if apply else "ROLLBACK")
            return {"ok": result, "held": held, "plan": plan}
        except BaseException:
            try:
                query("ROLLBACK")
            except (OSError, ValueError):
                # Preserve the initiating failure if psql already exited.
                pass
            raise


def worker_call(scope, plans):
    args = {"scope": scope, "plans": plans}
    command = SHARED["ssh"](HZ_HOST) + ["ionice -c3 nice -n19 python3 -IB -"]
    with tempfile.TemporaryFile() as output:
        subprocess.run(command, input=_embedded_source() +
                       "\nprint(canonical(remote(**json.loads(" + repr(canonical(args)) + "))), flush=True)\n",
                       text=True, stdout=output, stderr=subprocess.DEVNULL, timeout=145, check=True,
                       preexec_fn=lambda: resource.setrlimit(
                           resource.RLIMIT_FSIZE, (MAX_RESPONSE_BYTES + 1, MAX_RESPONSE_BYTES + 1)))
        output.seek(0)
        raw = output.read(MAX_RESPONSE_BYTES + 1)
        require(len(raw) <= MAX_RESPONSE_BYTES, "HZ response exceeds limit")
        return json.loads(raw)


def inspect_all(query, pairs, plans):
    query("BEGIN ISOLATION LEVEL SERIALIZABLE")
    try:
        transaction, = query("SELECT txid_current()::text")
        hub_rows = query(hub_scope_sql(pairs))
        require(len(hub_rows) == 1, "Hub proof query returned no unique scope")
        scope = _scope_rows(hub_rows[0], pairs)
        # These checks belong on the hub, which owns the retained plans,
        # generations and canonical result graph. HZ has none of that proof.
        check_results("\n".join(query(_proof_checks([row["id"] for row in scope if row["id"] != HELD_JOB]))))
        observed = canonical(scope)
        verified = set()
        for row in scope:
            if row["hold_reason"]:
                continue
            try:
                require(row.get("custody_complete") is True and
                        (bool(row["custody"]) or row["canonical_attempts"] == 0),
                        "missing retained archive binding")
                for blob in row["custody"]:
                    _gcs_identity(blob)
                    if blob["id"] not in verified:
                        require(query("SELECT txid_current_if_assigned()::text") == [transaction],
                                "lost Hub ownership")
                        verify_gcs_blob(blob)
                        verified.add(blob["id"])
            except Exception:
                row["hold_reason"] = "retained-gcs-custody-or-readback"
        # Cloud reads do not hold the dependency tables against ordinary work.
        # Reopen with locks and a fresh snapshot, then reprove the entire graph
        # and references before the first worker-side deletion.
        require(query("SELECT txid_current_if_assigned()::text") == [transaction], "lost Hub ownership")
        query("ROLLBACK")
        query("BEGIN ISOLATION LEVEL SERIALIZABLE")
        _lock_references(query)
        transaction, = query("SELECT txid_current()::text")
        refreshed, = query(hub_scope_sql(pairs))
        require(canonical(_scope_rows(refreshed, pairs)) == observed, "Hub scope changed during GCS readback")
        check_results("\n".join(query(_proof_checks([row["id"] for row in scope if row["id"] != HELD_JOB]))))
        output = worker_call(scope, plans)
        require(query("SELECT txid_current_if_assigned()::text") == [transaction], "lost Hub ownership")
        require(type(output) is dict and type(output.get("ok")) is dict and
                type(output.get("held")) is dict and
                not set(output["ok"]) & set(output["held"]) and
                set(output["ok"]) | set(output["held"]) == {row["id"] for row in scope} and
                all(output["held"].get(row["id"]) == row["hold_reason"]
                    for row in scope if row["hold_reason"]),
                "HZ did not confirm the exact Hub scope")
        plan = output.get("plan")
        require(type(plan) is str and SHA.fullmatch(plan) and
                (plans is None or all(value == plan for value in plans.values())) and
                all(item.get("plan") == plan and item.get("status") in
                    (("removed", "already-retired", "absent") if plans is not None else
                     ("planned", "already-retired", "interrupted", "absent"))
                    for item in output["ok"].values()), "invalid HZ retirement confirmation")
        return output
    finally:
        query("ROLLBACK")


def controller(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discard", help="digest of the reviewed 61 signed [job,signature,plan] entries")
    args = parser.parse_args(argv)
    raw = sys.stdin.read(MAX_INPUT_BYTES + 1)
    require(len(raw.encode("utf-8")) <= MAX_INPUT_BYTES, "input exceeds limit")
    values = json.loads(raw)
    require(type(values) is list and len(values) == EXPECTED_JOBS, "exact 61 signed pairs required")
    if args.discard is None:
        pairs = hub_roster(values)
        plans = None
    else:
        require(all(type(row) is list and len(row) == 3 and type(row[2]) is str and
                    SHA.fullmatch(row[2]) for row in values) and digest(sorted(values)) == args.discard,
                "exact reviewed plan required")
        pairs = hub_roster([row[:2] for row in values])
        plans = {row[0]: row[2] for row in values}
        require(len(set(plans.values())) == 1, "exact reviewed plan required")
    with database(True) as query:
        result = inspect_all(query, pairs, plans)
    # The unsigned Hub-only job is proved separately, never given a signature.
    # Keep the held signed job in the reviewed roster so apply cannot widen it.
    reviewed = [[job, signature, result["plan"]] for job, signature in pairs]
    print(canonical({"mode": "apply" if plans is not None else "preview",
                     "sha": digest(reviewed), "reviewed": reviewed,
                     "hubJobs": EXPECTED_HUB_JOBS, "workerJobs": len(pairs),
                     "hubOnlyJob": HUB_ONLY_JOB, "eligibleJobs": len(result["ok"]),
                     "held": result["held"], "jobs": result["ok"],
                     "plan": result["plan"], "proofHash": PROOF_HASH,
                     "completedCases": EXPECTED_COMPLETED_CASES,
                     "unmatchedCompletedCases": EXPECTED_UNMATCHED_CASES,
                     "retainedAttempts": EXPECTED_ATTEMPTS}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
