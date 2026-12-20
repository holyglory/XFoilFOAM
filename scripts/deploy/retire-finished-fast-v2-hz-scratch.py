#!/usr/bin/env python3
"""Retire disposable HZ scratch for one immutable, finished Fast-v2 benchmark.

The benchmark's scheduling ownership and scientific graph are already retained
by the Hub. This operator checks matching terminal worker directories against
the retained proof, the local database scope, and every native directory owner.
Preview uses consistent READ ONLY snapshots. Discard adopts a durable fence on
each host in short transactions, then removes only reviewed native owners.
No Hub transaction or scheduler lock spans SSH or file removal. The immutable
Hub benchmark and scientific rows are preserved. No backup or cloud readback
is required for this expressly disposable scratch; live/shared/unknown data is
reported as held. Migration 0264 is required on both databases before discard.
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
PROOF_HASH = "75218f23ac2f9d6ad8b1404d43b9a739a1a16d712f9a7f69e8dc4e199c444ef7"
GENERATIONS = (
    "4c47a630-4ce1-4182-974f-2b48566a5f17",
    "83510071-40bc-4b54-8dbe-ed51e45e4d0d",
)
EXPECTED_JOBS = 61
EXPECTED_HUB_JOBS = 62
EXPECTED_ATTEMPTS = 54
EXPECTED_RESULTS = 51
EXPECTED_ARCHIVES = 51
EXPECTED_BLOBS = 51
EXPECTED_JOB_OWNED_RESULTS = 12
EXPECTED_CURRENT_ATTEMPT_RESULTS = 12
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

ROOT_NAMES = set('''request.json status.json result.json runtime.json .execute.lock .publication.lock
.execution-owner.json .execution-not-started.json cancelled .stripped.json cases meshes continuation-metadata
closed_progressive_duplicate_files.intent.json closed_progressive_duplicate_files.complete.json'''.split())
SOLVER_NAMES = set('''T U U.applied U.auxiliary U.freestream U.potential aerodynamicReference.json airfoil-external.fms
alphat blockMeshDict boundary boundaryProcAddressing cellProcAddressing coefficient.dat controlDict
cumulativeContErr decomposeParDict faceProcAddressing faces functionObjectProperties fvSchemes fvSolution
highAspectRatioCells k log.blockMesh log.cartesian2DMesh log.checkMesh log.potentialFoam log.reconstructPar
log.simpleFoam.init manifest.json manifest.sha256 march_budget.json march_stopped.json mesh-qa-verified.json
meshDict meshMetaDict neighbour numericalExecution.json nut omega owner p pXfoilfoamInitial phi
pointProcAddressing points pressure-initialization.json rho thermophysicalProperties time transient_start.json
transportProperties turbulenceProperties yPlus forceCoeffs.dat forces.dat residuals.dat yPlus.dat
cellZones faceZones pointZones level0Edge cellLevel pointLevel refinementHistory
urans_early_stop.json urans_impulse_recovery.json acoustic-startup.json material-domain-diagnostic.json
evidence_manifest.json engine_evidence.tar.zst engine_evidence.tar.gz openfoam_evidence.tar.gz
engine_evidence.remote.json storage_migration.json storage_migration.database.json brokered_local_reclaim.json'''.split())
MAX_TREE_ENTRIES = 1_000_000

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

READ_ONLY_BEGIN = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
APPLY_REFUSAL = "Fast-v2 apply refused: exact reviewed plan and active per-host disposal fences are required"


def _require_preview(plans):
    # Kept for callers that require a strictly read-only observation.
    require(plans is None, APPLY_REFUSAL)


def _snapshot_token(query):
    token, = query("SELECT concat_ws('|',current_setting('transaction_read_only'),"
                   "current_setting('transaction_isolation'),pg_backend_pid()::text,"
                   "transaction_timestamp()::text,pg_current_snapshot()::text)")
    require(token.startswith("on|repeatable read|") and len(token.split("|")) == 5,
            "lost consistent READ ONLY snapshot")
    return token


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
), proof_attempts AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,resultAttempts}}') value
), proof_results AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,results}}') value
), proof_generations AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,generations}}') value
), proof_plans AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,plans}}') value
), proof_work AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,work}}') value
), proof_units AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,units}}') value
), proof_tokens AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,tokens}}') value
), proof_archives AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,evidenceArchives}}') value
), proof_blobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM retained r,
    jsonb_array_elements_text(r.proof#>'{{ids,evidenceBlobs}}') value
), target_work AS MATERIALIZED (
  SELECT row.*
  FROM proof_work target
  CROSS JOIN LATERAL (
    SELECT w.* FROM progressive_work w WHERE w.id=target.id
  ) row
), target_units AS MATERIALIZED (
  SELECT row.*
  FROM proof_units target
  CROSS JOIN LATERAL (
    SELECT u.* FROM progressive_cfd_units u WHERE u.id=target.id
  ) row
), target_cfd_attempts AS MATERIALIZED (
  SELECT row.*
  FROM proof_tokens target
  CROSS JOIN LATERAL (
    SELECT a.* FROM progressive_cfd_attempts a WHERE a.token=target.id
  ) row
), target_result_attempts AS MATERIALIZED (
  SELECT row.*
  FROM proof_attempts target
  CROSS JOIN LATERAL (
    SELECT a.* FROM result_attempts a WHERE a.id=target.id
  ) row
), target_media_repair_ids AS MATERIALIZED (
  SELECT repair.id
  FROM proof_results target
  CROSS JOIN LATERAL (
    SELECT m.id FROM result_media_repairs m WHERE m.result_id=target.id
  ) repair
  UNION
  SELECT repair.id
  FROM proof_attempts target
  CROSS JOIN LATERAL (
    SELECT m.id FROM result_media_repairs m WHERE m.result_attempt_id=target.id
  ) repair
), target_media_repairs AS MATERIALIZED (
  SELECT row.*
  FROM target_media_repair_ids target
  CROSS JOIN LATERAL (
    SELECT m.* FROM result_media_repairs m WHERE m.id=target.id
  ) row
), target_media AS MATERIALIZED (
  SELECT DISTINCT media.id
  FROM proof_results target
  CROSS JOIN LATERAL (
    SELECT m.id FROM result_media m WHERE m.result_id=target.id
  ) media
), target_artifacts AS MATERIALIZED (
  SELECT DISTINCT artifact.id
  FROM proof_results target
  CROSS JOIN LATERAL (
    SELECT a.id FROM solver_evidence_artifacts a WHERE a.result_id=target.id
  ) artifact
), target_archives_by_blob AS MATERIALIZED (
  SELECT archive.id
  FROM proof_blobs target
  CROSS JOIN LATERAL (
    SELECT a.id FROM solver_evidence_archives a WHERE a.blob_id=target.id
  ) archive
), generation_work AS MATERIALIZED (
  SELECT row.*
  FROM proof_generations target
  CROSS JOIN LATERAL (
    SELECT w.* FROM progressive_work w WHERE w.generation_id=target.id
  ) row
), generation_units AS MATERIALIZED (
  SELECT row.*
  FROM generation_work target
  CROSS JOIN LATERAL (
    SELECT u.* FROM progressive_cfd_units u WHERE u.work_id=target.id
  ) row
), generation_cfd_attempts AS MATERIALIZED (
  SELECT row.*
  FROM generation_units target
  CROSS JOIN LATERAL (
    SELECT a.* FROM progressive_cfd_attempts a WHERE a.unit_id=target.id
  ) row
), result_attempts_for_results AS MATERIALIZED (
  SELECT row.*
  FROM proof_results target
  CROSS JOIN LATERAL (
    SELECT a.* FROM result_attempts a WHERE a.result_id=target.id
  ) row
), locked_plans AS MATERIALIZED (
  SELECT p.id FROM sim_campaign_plan_revisions p JOIN proof_plans x ON x.id=p.id
  ORDER BY p.id
), locked_generations AS MATERIALIZED (
  SELECT g.id FROM progressive_generations g JOIN proof_generations x ON x.id=g.id
  ORDER BY g.id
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
      AND jsonb_array_length(r.proof#>'{{ids,evidenceArchives}}')={EXPECTED_ARCHIVES}
      AND jsonb_array_length(r.proof#>'{{ids,evidenceBlobs}}')={EXPECTED_BLOBS}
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
      OR s.ingest_lease_token IS NOT NULL OR s.ingest_lease_expires_at IS NOT NULL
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
  NOT EXISTS(SELECT FROM generation_work w
      WHERE NOT ((w.stage=1 AND w.state='complete') OR (w.stage=2 AND w.state IN ('complete','gap')))
        OR w.lease_token IS NOT NULL OR w.lease_owner IS NOT NULL OR w.lease_until IS NOT NULL
        OR NOT EXISTS(SELECT FROM proof_work declared WHERE declared.id=w.id))
    AND NOT EXISTS(SELECT FROM proof_work declared
      WHERE NOT EXISTS(SELECT FROM target_work w JOIN proof_generations g ON g.id=w.generation_id
        WHERE w.id=declared.id))
    AND NOT EXISTS(SELECT FROM progressive_work_attempts a JOIN generation_work w ON w.id=a.work_id
      WHERE a.outcome='running' OR a.finished_at IS NULL)
    AND NOT EXISTS(SELECT FROM generation_units u
      WHERE u.state NOT IN ('complete','gap') OR u.lease_token IS NOT NULL
        OR u.lease_owner IS NOT NULL OR u.lease_until IS NOT NULL
        OR NOT EXISTS(SELECT FROM proof_units declared WHERE declared.id=u.id))
    AND NOT EXISTS(SELECT FROM proof_units declared
      WHERE NOT EXISTS(SELECT FROM target_units u JOIN generation_work w ON w.id=u.work_id
        WHERE u.id=declared.id))
    AND NOT EXISTS(SELECT FROM generation_cfd_attempts a
      WHERE a.outcome='running' OR a.finished_at IS NULL
        OR NOT EXISTS(SELECT FROM proof_tokens declared WHERE declared.id=a.token))
    AND NOT EXISTS(SELECT FROM proof_tokens declared
      WHERE NOT EXISTS(SELECT FROM target_cfd_attempts a JOIN target_units u ON u.id=a.unit_id
        WHERE a.token=declared.id)) AS no_open_work,
  NOT EXISTS(SELECT FROM old parent
      CROSS JOIN LATERAL (SELECT child.id FROM sim_jobs child
        WHERE child.parent_job_id=parent.id) child
      WHERE NOT EXISTS(SELECT FROM old own WHERE own.id=child.id))
    AND NOT EXISTS(SELECT FROM selected s WHERE s.parent_job_id IS NOT NULL
      AND NOT EXISTS(SELECT FROM old parent WHERE parent.id=s.parent_job_id))
    AND NOT EXISTS(SELECT FROM old parent
      CROSS JOIN LATERAL (SELECT child.id FROM sim_jobs child
        WHERE child.engine_job_id=parent.id::text) child
      WHERE NOT EXISTS(SELECT FROM old own WHERE own.id=child.id))
    AND NOT EXISTS(SELECT FROM old parent
      CROSS JOIN LATERAL (SELECT child.id FROM sim_jobs child
        WHERE child.request_payload#>>'{{engineRequest,continue_from,engine_job_id}}'=parent.id::text) child
      WHERE NOT EXISTS(SELECT FROM old own WHERE own.id=child.id))
    AND NOT EXISTS(SELECT FROM old parent
      CROSS JOIN LATERAL (SELECT child.id FROM sim_jobs child
        WHERE child.request_payload#>>'{{remoteProgressiveExecution,request,continue_from,engine_job_id}}'=parent.id::text) child
      WHERE NOT EXISTS(SELECT FROM old own WHERE own.id=child.id)) AS no_foreign_jobs,
  NOT EXISTS(SELECT FROM progressive_worker_reports r JOIN old o ON o.id=r.sim_job_id
      WHERE r.acknowledged_at IS NULL)
    AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries d JOIN old o ON o.id=d.sim_job_id
      WHERE d.claim_token IS NOT NULL OR d.claim_expires_at IS NOT NULL
        OR NOT EXISTS(SELECT FROM progressive_worker_archive_receipts receipt
          WHERE receipt.sim_job_id=d.sim_job_id
            AND receipt.point_content_signature=d.point_content_signature))
    AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims r JOIN old o ON o.id=r.sim_job_id
      WHERE r.claim_token IS NOT NULL OR r.claim_expires_at IS NOT NULL OR r.completed_at IS NULL)
    AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims c JOIN old o ON o.id=c.sim_job_id
      WHERE c.claim_expires_at IS NULL OR c.claim_expires_at>now())
    AND NOT EXISTS(SELECT FROM sync_remote_result_deliveries d JOIN old o ON o.id=d.sim_job_id
      WHERE d.state NOT IN ('delivered','superseded','conflict','blocked')
        OR d.claim_token IS NOT NULL OR d.claim_expires_at IS NOT NULL)
    AND NOT EXISTS(SELECT FROM target_media_repairs m
      WHERE NOT coalesce(m.claim_token IS NULL AND m.claim_expires_at IS NULL
        AND m.selected_recovery_receipt_id IS NULL
        AND EXISTS(SELECT FROM target_result_attempts a JOIN proof_results result ON result.id=a.result_id
          WHERE a.id=m.result_attempt_id AND a.result_id=m.result_id)
        AND ((m.state='done' AND m.downstream_finalized_at IS NOT NULL)
          OR (m.state='blocked' AND m.downstream_finalized_at IS NULL
            AND m.attempt_count=3 AND m.max_attempts=3
            AND m.last_error='media-repair result '||m.result_id::text||' has no valid reference chord')),false))
    AND NOT EXISTS(SELECT FROM target_media media
      JOIN result_media_storage_bindings binding ON binding.result_media_id=media.id
      WHERE binding.state<>'reclaimed' OR binding.claim_token IS NOT NULL OR binding.claim_expires_at IS NOT NULL)
    AND NOT EXISTS(SELECT FROM target_media media
      JOIN result_media_storage_uploads upload ON upload.result_media_id=media.id
      WHERE upload.state<>'bound' OR upload.claim_token IS NOT NULL OR upload.claim_expires_at IS NOT NULL) AS no_open_deliveries,
  NOT EXISTS(SELECT FROM result_attempts_for_results a
      WHERE NOT EXISTS(SELECT FROM proof_attempts attempt WHERE attempt.id=a.id))
    AND NOT EXISTS(SELECT FROM proof_results result JOIN sim_campaign_points p ON p.result_id=result.id)
    AND NOT EXISTS(SELECT FROM proof_results result JOIN sim_campaign_lane_steps p ON p.solved_result_id=result.id)
    AND NOT EXISTS(SELECT FROM proof_results result JOIN sim_urans_requests r ON r.continue_from_result_id=result.id)
    AND NOT EXISTS(SELECT FROM proof_results result JOIN sim_urans_verify_queue r ON r.verify_result_id=result.id)
    AND NOT EXISTS(SELECT FROM proof_results result JOIN sim_precalc_obligations r ON r.source_result_id=result.id)
    AND NOT EXISTS(SELECT FROM proof_results result JOIN solver_cutover_continuation_checks r ON r.evidence_result_id=result.id)
    AND NOT EXISTS(SELECT FROM target_archives_by_blob archive
      WHERE NOT EXISTS(SELECT FROM proof_archives declared WHERE declared.id=archive.id))
    AND NOT EXISTS(SELECT FROM target_artifacts artifact
      CROSS JOIN LATERAL (SELECT archive.id FROM solver_evidence_archives archive
        WHERE archive.source_artifact_id=artifact.id) archive
      WHERE NOT EXISTS(SELECT FROM proof_archives declared WHERE declared.id=archive.id))
    AND NOT EXISTS(SELECT FROM target_artifacts artifact
      CROSS JOIN LATERAL (SELECT member.archive_id FROM solver_evidence_artifact_members member
        WHERE member.artifact_id=artifact.id) member
      WHERE NOT EXISTS(SELECT FROM proof_archives declared WHERE declared.id=member.archive_id)) AS no_other_campaign_references,
  NOT EXISTS(SELECT FROM progressive_worker_staging_copies c JOIN old o ON o.id=c.sim_job_id)
    AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives a JOIN old o ON o.id=a.sim_job_id)
    AND NOT EXISTS(SELECT FROM old o JOIN solver_evidence_incomplete_quarantines q
      ON q.engine_job_id=o.id::text)
    AND NOT EXISTS(SELECT FROM old o JOIN solver_evidence_orphan_quarantines q
      ON q.engine_job_id=o.id::text) AS no_retained_byte_dependencies,
  NOT EXISTS(SELECT FROM progressive_cfd_evidence_reuses r JOIN proof_generations g
      ON g.id=r.source_generation_id)
    AND NOT EXISTS(SELECT FROM proof_tokens token
      CROSS JOIN LATERAL (SELECT r.successor_unit_id FROM progressive_cfd_evidence_reuses r
        WHERE r.source_attempt_token=token.id) reuse
      WHERE NOT EXISTS(SELECT FROM proof_units unit WHERE unit.id=reuse.successor_unit_id)) AS no_evidence_reuse)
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
    if 'tree' in value:
        require(type(value['tree']) is dict and set(value['tree']) == {'sha256', 'entries'}
                and type(value['tree']['entries']) is int and 0 <= value['tree']['entries'] <= MAX_TREE_ENTRIES
                and type(value['tree']['sha256']) is str and SHA.fullmatch(value['tree']['sha256']),
                'invalid Fast-v2 retirement inventory binding')
    return value


def _tree_inventory(root: Path, *, detached=False):
    """Classify files and seal inode identities, without reading solver fields.

    Manifest member names and stored result paths classify outputs only; they
    are not custody proofs. Unknown files, shared links and mounts stay held.
    """
    # st_dev alone cannot detect a same-filesystem bind mount into a live job.
    with Path('/proc/self/mountinfo').open('rb') as stream:
        mounts = stream.read(1024**2 + 1)
    require(len(mounts) <= 1024**2, 'native mount catalogue exceeds limit')
    for line in mounts.decode('utf-8').splitlines():
        fields = line.split()
        require(len(fields) >= 6, 'unreadable native mount catalogue')
        name = re.sub(r'\\([0-7]{3})', lambda match: chr(int(match[1], 8)), fields[4])
        require(not Path(name).is_relative_to(root), 'mount inside native tree')
    _reject_retained_markers(root)
    require(set(os.listdir(root)) <= ROOT_NAMES, 'unknown native root files')
    allowed = set()
    if not detached:
        for parent, directories, files in os.walk(root, followlinks=False):
            if 'evidence_manifest.json' not in files:
                continue
            manifest = Path(parent) / 'evidence_manifest.json'
            with os.fdopen(os.open(manifest, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
                st = os.fstat(stream.fileno())
                require(stat.S_ISREG(st.st_mode) and st.st_size <= 16 * 1024**2, 'unknown manifest file')
                value = json.loads(stream.read(st.st_size + 1))
                require(os.path.samestat(manifest.lstat(), st) and _identity(manifest)['ctimeNs'] == st.st_ctime_ns,
                        'manifest changed during classification')
            require(type(value) is dict and value.get('schemaVersion') in (1, 2)
                    and type(value.get('files')) is list and len(value['files']) <= MAX_TREE_ENTRIES,
                    'unknown native manifest schema')
            for entry in value['files']:
                name = entry.get('path') if type(entry) is dict else None
                require(type(name) is str and name and not name.startswith('/')
                        and all(part not in ('', '.', '..') for part in name.split('/')), 'unsafe native manifest path')
                allowed.add((Path(parent).relative_to(root) / name).as_posix())
        # Media paths in a terminal native result are also explicit outputs.
        result = root / 'result.json'
        if result.exists():
            with os.fdopen(os.open(result, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
                st = os.fstat(stream.fileno())
                require(stat.S_ISREG(st.st_mode) and st.st_size <= 128 * 1024**2, 'unknown native result file')
                document = json.loads(stream.read(st.st_size + 1))
                require(os.path.samestat(result.lstat(), st) and _identity(result)['ctimeNs'] == st.st_ctime_ns,
                        'native result changed during classification')
            pending = [document]
            visited = 0
            while pending:
                value = pending.pop()
                visited += 1
                require(visited <= MAX_TREE_ENTRIES, 'native result exceeds classification limit')
                if type(value) is dict:
                    pending.extend(value.values())
                elif type(value) is list:
                    pending.extend(value)
                elif type(value) is str:
                    for prefix in (str(root) + '/', '/data/airfoilfoam/jobs/' + root.name + '/'):
                        if value.startswith(prefix):
                            value = value[len(prefix):]
                            break
                    if value.startswith('cases/') and all(part not in ('', '.', '..') for part in value.split('/')):
                        allowed.add(value)
    entries = set()
    device = root.lstat().st_dev
    stack = [(root, '')]
    while stack:
        directory, prefix = stack.pop()
        require(len(Path(prefix).parts) <= 64, 'native tree exceeds depth limit')
        with os.scandir(directory) as children:
            for child in children:
                path = prefix + child.name
                st = child.stat(follow_symlinks=False)
                require(st.st_dev == device, 'foreign mount in native tree')
                key = [path, st.st_dev, st.st_ino, st.st_mode]
                if stat.S_ISDIR(st.st_mode):
                    stack.append((Path(child.path), path + '/'))
                else:
                    require(st.st_nlink == 1, 'shared native file')
                    if stat.S_ISLNK(st.st_mode):
                        require(child.name in ('polyMesh', 'uniform'), 'unknown native symlink')
                        if not detached:
                            target = Path(child.path).resolve(strict=True)
                            require(target.is_relative_to(root) and target.is_dir(), 'external native symlink')
                        key.append(os.readlink(child.path))
                    else:
                        require(stat.S_ISREG(st.st_mode), 'special native file')
                        if not detached and prefix:
                            require(path in allowed or child.name in SOLVER_NAMES
                                    or re.fullmatch(r'log\.(a[0-9]+|simpleFoam|rhoSimpleFoam|pimpleFoam|rhoPimpleFoam|decomposePar|foamToVTK)', child.name)
                                    or re.fullmatch(r'continuation-metadata/[a-f0-9]{64}\.json', path),
                                    'unknown native file: ' + path)
                    key.extend([st.st_size, st.st_mtime_ns, st.st_ctime_ns])
                require(len(entries) < MAX_TREE_ENTRIES, 'native tree exceeds entry limit')
                entries.add(hashlib.sha256(canonical(key).encode('ascii')).digest())
    packed = b''.join(sorted(entries))
    return {'sha256': hashlib.sha256(packed).hexdigest(), 'entries': len(entries)}, packed


def _publish_once(path: Path, data: bytes):
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
            st = os.fstat(stream.fileno())
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size == len(data)
                    and stream.read(len(data) + 1) == data and os.path.samestat(path.lstat(), st),
                    'retirement journal changed')
        return
    with os.fdopen(fd, 'wb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    SHARED['sync_directory'](path.parent)


def _read_inventory(path: Path, tree):
    require(type(tree) is dict, 'historical retirement has no sealed file inventory')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size == tree['entries'] * 32
                and st.st_size <= MAX_TREE_ENTRIES * 32, 'unsafe retirement inventory')
        packed = stream.read(st.st_size + 1)
        require(os.path.samestat(path.lstat(), st) and hashlib.sha256(packed).hexdigest() == tree['sha256'],
                'retirement inventory changed')
    return {packed[index:index+32] for index in range(0, len(packed), 32)}


def _job_snapshot(volume: Path, job: str) -> dict:
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    root = jobs / job
    stage = submissions / job / (".retiring-fast-v2-" + PROOF_HASH)
    intent = stage.with_name(stage.name + ".json")
    tombstone = submissions / job / (".retired-fast-v2-" + PROOF_HASH)
    source = _identity(root) if os.path.lexists(root) else None
    require((submissions / job).resolve(strict=True) == submissions / job, 'unsafe native submission owner')
    require(source is None or (stat.S_ISDIR(source['mode']) and root.resolve(strict=True) == root
                              and source['dev'] == jobs.stat().st_dev), 'unsafe native directory owner')
    tree = _tree_inventory(root)[0] if source is not None else None
    pending = _read_tombstone(intent, job) if os.path.lexists(intent) else None
    if os.path.lexists(tombstone):
        marker = _read_tombstone(tombstone, job)
        require(source is None and not os.path.lexists(stage),
                "Fast-v2 root or stage and completed tombstone both exist")
        require(pending is None or pending == marker, "conflicting Fast-v2 retirement intent")
        source = marker["source"]
        tree = marker.get('tree')
    elif pending is not None:
        require(source is None or source == pending["source"], "Fast-v2 pending source changed")
        source = pending["source"]
        tree = pending.get('tree', tree)
    if os.path.lexists(stage):
        require(pending is not None and not os.path.lexists(root), "unowned Fast-v2 retirement stage")
        actual = _identity(stage)
        require((actual["dev"], actual["ino"]) == (source["dev"], source["ino"]),
                "Fast-v2 staged directory was replaced")
    # Hash the original owner through detach, interruption and completion.
    # A resumed apply must use the same reviewed plan, never a new census.
    return {"job": job, "root": source, "tree": tree}


def filesystem_plan(volume: Path, ids: list[str]) -> tuple[str, dict[str, dict]]:
    _ids_sql(ids)
    require(len(ids) == len(set(ids)), "duplicate filesystem owner")
    require(volume.is_absolute() and volume.resolve(strict=True) == volume,
            "unexpected HZ results volume")
    jobs = volume / "jobs"
    submissions = volume / "submissions"
    require(jobs.is_dir() and submissions.is_dir() and jobs.resolve(strict=True) == jobs
            and submissions.resolve(strict=True) == submissions, "HZ results volume is incomplete or redirected")
    snapshots = {}
    for job in ids:
        try:
            snapshots[job] = _job_snapshot(volume, job)
        except (OSError, ValueError):
            try:
                root = _identity(jobs / job) if os.path.lexists(jobs / job) else None
            except OSError:
                root = None
            snapshots[job] = {'job': job, 'root': root, 'tree': None, 'error': 'unknown-or-unsafe-native-files'}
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
    expected_tree: dict | None = None,
    plan: str | None = None,
    expected_completed_cases: int | None = None,
    fenced: bool = False,
) -> str:
    """Remove one sealed native owner while its external replay lock survives."""
    require(job not in (HUB_ONLY_JOB, HELD_JOB),
            "unsigned Hub-only and unmatched completed jobs are held")
    require(not apply or (fenced and plan is not None and SHA.fullmatch(plan)), APPLY_REFUSAL)
    require(UUID.fullmatch(job) and engine in TERMINAL and job not in live,
            "active or unknown Fast-v2 owner")
    jobs = volume / "jobs"
    submissions = volume / "submissions" / job
    root = jobs / job
    stage = submissions / (".retiring-fast-v2-" + PROOF_HASH)
    intent = stage.with_name(stage.name + ".json")
    inventory = stage.with_name(stage.name + '.inventory')
    tombstone = submissions / (".retired-fast-v2-" + PROOF_HASH)
    require(submissions.resolve(strict=True) == submissions and jobs.resolve(strict=True) == jobs
            and submissions.stat().st_dev == jobs.stat().st_dev, "unexpected HZ job parent")
    with ExitStack() as locks:
        locks.enter_context(SHARED["locked"](submissions / ".submission.lock"))
        accepted = SHARED["stable_read"](submissions / ".submission-accepted.json", job)
        require(accepted.get("state") == "accepted", "missing Fast-v2 assignment fence")
        _reject_retained_markers(submissions)
        require(set(os.listdir(submissions)) <= {'.submission.lock', '.submission-accepted.json',
                '.submission-dispatching.json', stage.name, intent.name, inventory.name, tombstone.name},
                'unknown native submission files')
        resumed = not os.path.lexists(root) and os.path.lexists(stage)
        marker = _read_tombstone(intent, job) if os.path.lexists(intent) else None
        if marker is not None:
            require((marker["plan"] == plan or plan is None) and marker["source"] == expected_root,
                    "Fast-v2 pending retirement belongs to another plan")
        if os.path.lexists(tombstone):
            complete = _read_tombstone(tombstone, job)
            require(not os.path.lexists(root), "Fast-v2 tombstone conflicts with a live directory")
            require(not os.path.lexists(stage), "Fast-v2 tombstone conflicts with a staged directory")
            require((complete["plan"] == plan or plan is None) and complete["source"] == expected_root and
                    (marker is None or complete == marker), "Fast-v2 tombstone belongs to another plan")
            if apply and inventory.exists():
                _read_inventory(inventory, complete.get('tree'))
                inventory.unlink()
                SHARED['sync_directory'](submissions)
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
            tree, packed = _tree_inventory(root)
            require(expected_tree is None or tree == expected_tree, 'native file inventory changed after preview')
            require(_identity(root) == root_key and lease(), "lost Fast-v2 exclusive ownership")
            if not apply:
                return "planned"
            require(expected_tree == tree and getattr(shutil.rmtree, 'avoids_symlink_attacks', False),
                    'sealed native file inventory is required')
            if marker is None:
                marker = dict(version=1, kind='fast-v2-hz-retirement', job_id=job, jobId=job,
                              campaignId=CAMPAIGN, benchmarkId=BENCHMARK_ID, proofHash=PROOF_HASH,
                              plan=plan, source=expected_root, tree=tree)
            require(marker.get('tree') == tree, 'retirement intent inventory changed')
            _publish_once(inventory, packed)
            _publish_once(intent, canonical(marker).encode('ascii'))
            require(lease(), 'lost Fast-v2 disposal fence before detach')
            SHARED['detach'](root, stage)
            require((stage.stat().st_dev, stage.stat().st_ino) == (root_key['dev'], root_key['ino']),
                    'detached native directory was replaced')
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
        require(lease(), "lost Fast-v2 database snapshot")
        if not apply:
            return "interrupted"
        require(marker.get('tree') == expected_tree, 'retirement intent inventory changed')
        sealed = _read_inventory(inventory, expected_tree)
        if os.path.lexists(stage):
            _, remaining = _tree_inventory(stage, detached=True)
            require({remaining[index:index+32] for index in range(0, len(remaining), 32)} <= sealed,
                    'staged native files changed after detach')
            _stage_in_use(stage, job)
            require(lease(), 'lost Fast-v2 disposal fence before unlink')
            shutil.rmtree(stage)
            SHARED['sync_directory'](submissions)
        require(not os.path.lexists(root) and not os.path.lexists(stage), 'native scratch remains after discard')
        _publish_once(tombstone, canonical(marker).encode('ascii'))
        inventory.unlink()
        SHARED['sync_directory'](submissions)
        return 'retired'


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
RELEASE = "finished-fast-v2-hz-scratch-v5"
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


def _sanitized_database_error(db, prefix: str, cache: list[str | None]) -> ValueError:
    detail = cache[0]
    if detail is None:
        detail = ""
        stream = getattr(db, "stderr", None)
        if stream is not None:
            try:
                raw = stream.read(MAX_RESPONSE_BYTES + 1)
            except (OSError, ValueError):
                raw = ""
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", "replace")
            if raw:
                detail = " ".join(raw.split())
                detail = re.sub(
                    r"(?i)(password|secret|token|credential|authorization)\s*[:=]\s*\S+",
                    r"\1=<redacted>", detail,
                )
                detail = re.sub(r"(?i)(postgres(?:ql)?://)\S+", r"\1<redacted>", detail)
                detail = re.sub(r"/[^\s'\";,)]*", "<path>", detail)
                detail = detail[:512]
        cache[0] = detail
    return ValueError(prefix + ((": " + detail) if detail else ""))


def _sanitized_worker_error(stream, phase: str, returncode: int) -> ValueError:
    try:
        stream.seek(0)
        raw = stream.read(MAX_RESPONSE_BYTES + 1)
    except (OSError, ValueError):
        raw = b""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "replace")
    detail = " ".join(raw.split())
    detail = re.sub(
        r"(?i)(password|secret|token|credential|authorization|bearer)\s*[:=]?\s*\S+",
        r"\1=<redacted>", detail,
    )
    detail = re.sub(r"(?i)(postgres(?:ql)?://)\S+", r"\1<redacted>", detail)
    detail = re.sub(r"/[^\x00-\u0020'\";,)]*", "<path>", detail)
    detail = detail[-512:]
    if len(raw.encode("utf-8", "replace")) > MAX_RESPONSE_BYTES:
        detail = "diagnostic exceeds limit"
    return ValueError(
        f"HZ worker_call {phase} failed (exit {returncode})" +
        ((": " + detail) if detail else "")
    )


@contextmanager
def database(hub):
    docker = ["docker", "exec", "-i", HUB_CONTAINER if hub else POSTGRES_CONTAINER, *PSQL]
    command = SHARED["ssh"](HUB_HOST) + [" ".join(docker)] if hub else docker
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, bufsize=1) as db:
        stderr_cache: list[str | None] = [None]
        failed = False

        def query(sql):
            require(db.stdin is not None and db.stdout is not None, "database session unavailable")
            try:
                db.stdin.write(sql + ";\n\\echo END-CHECK\n")
                db.stdin.flush()
            except BrokenPipeError as error:
                raise _sanitized_database_error(db, "database check pipe closed", stderr_cache) from error
            rows = []
            size = 0
            while True:
                row = db.stdout.readline(MAX_RESPONSE_BYTES + 1)
                if not row:
                    raise _sanitized_database_error(db, "database check interrupted", stderr_cache)
                size += len(row.encode("utf-8"))
                require(size <= MAX_RESPONSE_BYTES, "database response exceeds limit")
                if row == "END-CHECK\n":
                    return rows
                rows.append(row.rstrip("\n"))

        try:
            query("SET statement_timeout='55s'; SET lock_timeout='2s'; SET jit=off; "
                  "SET idle_in_transaction_session_timeout='180s'")
            yield query
        except BaseException:
            failed = True
            raise
        finally:
            close_error = None
            try:
                if db.stdin is not None:
                    db.stdin.close()
            except BrokenPipeError as error:
                close_error = error
            try:
                returncode = db.wait(timeout=12)
            except subprocess.TimeoutExpired as error:
                db.kill()
                db.wait(timeout=5)
                if not failed:
                    raise _sanitized_database_error(db, "database session close timed out", stderr_cache) from error
                returncode = None
            if not failed and (close_error is not None or returncode not in (0, None)):
                raise _sanitized_database_error(db, "database session failed", stderr_cache)


def hub_scope_sql(pairs) -> str:
    chosen = selection(hub_roster(pairs))
    generations = _generations_sql()
    return f"""WITH chosen(id,signature) AS {chosen},
owner AS MATERIALIZED (
  SELECT b.*, encode(sha256(convert_to(b.proof::text,'UTF8')),'hex') AS actual_hash
  FROM retained_fast_v2_benchmarks b
  WHERE b.original_campaign_id='{CAMPAIGN}'::uuid AND b.benchmark_id='{BENCHMARK_ID}'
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
  SELECT j.id,j.status,j.engine_state,j.completed_cases,j."finishedAt",j."ingestedAt",j.campaign_id,
    j.ingest_lease_token,j.ingest_lease_expires_at,
    j.engine_job_id,c.signature,p.status AS promise_status,d.promise_id,d.solver_id,
    d.envelope#>>'{{scope,generationId}}' AS generation_id,
    d.envelope#>>'{{scope,epochId}}' AS epoch_id,
    encode(sha256(convert_to(jsonb_build_array(j,d,p)::text,'UTF8')),'hex') AS identity
  FROM chosen c JOIN proof_jobs proof ON proof.id=c.id
  JOIN sim_jobs j ON j.id=c.id
  JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.content_signature=c.signature
  JOIN sync_sweep_promises p ON p.id=d.promise_id
  WHERE (j.engine_job_id IS NULL OR j.engine_job_id=j.id::text)
    AND d.envelope#>>'{{scope,executionId}}'=j.id::text
    AND d.envelope->>'contentSignature'=c.signature
    AND d.envelope->>'promiseId'=p.id::text AND d.envelope->>'solverId'=d.solver_id::text
    AND (d.envelope#>>'{{scope,generationId}}')::uuid=ANY(ARRAY[{generations}]::uuid[])
    AND j.request_payload#>>'{{progressive,executionId}}'=j.id::text
    AND j.request_payload#>>'{{progressive,generationId}}'=d.envelope#>>'{{scope,generationId}}'
    AND j.request_payload#>>'{{progressive,epochId}}'=d.envelope#>>'{{scope,epochId}}'
    AND p.registered_solver_id=d.solver_id
  ORDER BY j.id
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
), locked_attempts AS MATERIALIZED (
  SELECT a.* FROM result_attempts a
  JOIN proof_attempts proof ON proof.id=a.id JOIN locked_jobs j ON j.id=a.sim_job_id
  WHERE a.engine_job_id=j.id::text
  ORDER BY a.id
), attempt_result_ids AS MATERIALIZED (
  SELECT DISTINCT result_id AS id FROM locked_attempts WHERE result_id IS NOT NULL
), locked_results AS MATERIALIZED (
  SELECT r.* FROM attempt_result_ids target JOIN results r ON r.id=target.id
  ORDER BY r.id
), archive_ids AS MATERIALIZED (
  SELECT a.id FROM locked_attempts owner JOIN solver_evidence_archives a ON a.result_attempt_id=owner.id
  UNION
  SELECT a.id FROM locked_results owner JOIN solver_evidence_archives a ON a.result_id=owner.id
), locked_archives AS MATERIALIZED (
  SELECT archive.* FROM archive_ids selected JOIN solver_evidence_archives archive ON archive.id=selected.id
  ORDER BY archive.id
), locked_blobs AS MATERIALIZED (
  SELECT b.* FROM solver_evidence_blobs b
  WHERE b.id IN (SELECT blob_id FROM locked_archives)
  ORDER BY b.id
), artifact_ids AS MATERIALIZED (
  SELECT a.id FROM locked_attempts owner JOIN solver_evidence_artifacts a ON a.result_attempt_id=owner.id
  UNION
  SELECT a.id FROM locked_results owner JOIN solver_evidence_artifacts a ON a.result_id=owner.id
  UNION
  SELECT a.id FROM locked_jobs owner JOIN solver_evidence_artifacts a ON a.sim_job_id=owner.id
), locked_artifacts AS MATERIALIZED (
  SELECT a.* FROM artifact_ids selected JOIN solver_evidence_artifacts a ON a.id=selected.id
  ORDER BY a.id
), scope AS MATERIALIZED (
  SELECT j.id,j.signature,j.status,j.engine_state,j.completed_cases,j.promise_id,j.solver_id,
    j.generation_id,j.epoch_id,(j."ingestedAt" IS NOT NULL) AS ingested,
    (j."finishedAt" IS NOT NULL) AS finished,j.engine_job_id,j.promise_status,
    j.identity,
    j.campaign_id IS NULL AS retired_owner,
    j.ingest_lease_token IS NULL AND j.ingest_lease_expires_at IS NULL AS unclaimed,
    NOT EXISTS(SELECT FROM result_attempts extra
      WHERE (extra.sim_job_id=j.id OR extra.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM proof_attempts p WHERE p.id=extra.id))
    AND NOT EXISTS(SELECT FROM results extra
      WHERE (extra.sim_job_id=j.id OR extra.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM proof_results p WHERE p.id=extra.id)) AS scratch_exclusive,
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
      AND jsonb_array_length(o.proof#>'{{ids,evidenceArchives}}')={EXPECTED_ARCHIVES}
      AND jsonb_array_length(o.proof#>'{{ids,evidenceBlobs}}')={EXPECTED_BLOBS}
      AND NOT EXISTS(SELECT FROM proof_generations g WHERE g.id<>ALL(ARRAY[{generations}]::uuid[]))
      AND NOT EXISTS(SELECT FROM (SELECT unnest(ARRAY[{generations}]::uuid[]) AS id) expected
        WHERE NOT EXISTS(SELECT FROM proof_generations g WHERE g.id=expected.id))
      AND coalesce((SELECT max((item.value->>'count')::bigint)
        FROM jsonb_each(o.proof->'retained') item
        WHERE item.key LIKE 'solver_evidence_artifacts.%'),-1)={EXPECTED_ARTIFACTS}
      FROM owner o),false)
    AND (SELECT count(*) FROM locked_attempts)={EXPECTED_ATTEMPTS}
    AND (SELECT count(*) FROM locked_results)={EXPECTED_RESULTS}
    AND NOT EXISTS(SELECT FROM locked_attempts WHERE result_id IS NULL)
    AND NOT EXISTS(SELECT FROM attempt_result_ids actual WHERE NOT EXISTS(SELECT FROM proof_results p WHERE p.id=actual.id))
    AND (SELECT count(*) FROM locked_results r WHERE r.sim_job_id IN (SELECT id FROM proof_jobs))={EXPECTED_JOB_OWNED_RESULTS}
    AND (SELECT count(*) FROM locked_results r WHERE r.current_result_attempt_id IN (SELECT id FROM proof_attempts))={EXPECTED_CURRENT_ATTEMPT_RESULTS}
    AND (SELECT count(*) FROM locked_artifacts)={EXPECTED_ARTIFACTS}
    AND (SELECT count(*) FROM locked_archives)=(SELECT count(*) FROM proof_archives)
    AND (SELECT count(*) FROM locked_blobs)=(SELECT count(*) FROM proof_blobs)
    AND (SELECT count(*) FROM proof_archives)={EXPECTED_ARCHIVES}
    AND (SELECT count(*) FROM proof_blobs)={EXPECTED_BLOBS}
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
    (SELECT count(*) FROM locked_results) AS locked_results,
    (SELECT count(*) FROM locked_jobs) AS locked_jobs,
    (SELECT count(*) FROM locked_attempts) AS locked_attempts,
    (SELECT count(*) FROM proof_archives) AS proof_archives,
    (SELECT count(*) FROM locked_archives) AS locked_archives,
    (SELECT count(*) FROM proof_blobs) AS proof_blobs,
    (SELECT count(*) FROM locked_blobs) AS locked_blobs,
    (SELECT count(*) FROM locked_results r WHERE r.sim_job_id IN (SELECT id FROM proof_jobs)) AS job_owned_results,
    (SELECT count(*) FROM locked_results r WHERE r.current_result_attempt_id IN (SELECT id FROM proof_attempts)) AS current_attempt_results
)
SELECT json_build_object(
  'proofOk',proof_ok,'proofJobs',proof_jobs,'proofAttempts',proof_attempts,
  'proofResults',proof_results,'lockedArtifacts',locked_artifacts,'lockedResults',locked_results,
  'lockedJobs',locked_jobs,'lockedAttempts',locked_attempts,
  'proofArchives',proof_archives,'lockedArchives',locked_archives,
  'proofBlobs',proof_blobs,'lockedBlobs',locked_blobs,
  'jobOwnedResults',job_owned_results,'currentAttemptResults',current_attempt_results,
  'hubOnly',(SELECT to_jsonb(h) FROM hub_only h),
  'graphSignature',encode(sha256(convert_to(jsonb_build_array(
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_attempts a),
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM locked_results r),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_artifacts a),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_archives a),
    (SELECT jsonb_agg(to_jsonb(b) ORDER BY b.id) FROM locked_blobs b),
    (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM result_media_repairs m
      WHERE m.result_id IN (SELECT id FROM proof_results) OR m.result_attempt_id IN (SELECT id FROM proof_attempts)),
    (SELECT jsonb_agg(to_jsonb(w) ORDER BY w.id) FROM progressive_work w JOIN proof_generations g ON g.id=w.generation_id),
    (SELECT jsonb_agg(to_jsonb(u) ORDER BY u.id) FROM progressive_cfd_units u JOIN progressive_work w ON w.id=u.work_id
      JOIN proof_generations g ON g.id=w.generation_id),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.token) FROM progressive_cfd_attempts a JOIN progressive_cfd_units u ON u.id=a.unit_id
      JOIN progressive_work w ON w.id=u.work_id JOIN proof_generations g ON g.id=w.generation_id))::text,'UTF8')),'hex'),
  'scope',coalesce((SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM scope s),'[]'::jsonb)
)::text FROM proof_meta"""


def _scope_rows(raw: str, pairs: list[list[str]]) -> list[dict]:
    require(len(raw.encode("utf-8")) <= MAX_RESPONSE_BYTES, "Hub response exceeds limit")
    value = json.loads(raw)
    require(type(value) is dict, "Hub retained benchmark proof response is invalid")
    expected = {
        "proofJobs": EXPECTED_HUB_JOBS, "lockedJobs": EXPECTED_JOBS,
        "proofAttempts": EXPECTED_ATTEMPTS, "lockedAttempts": EXPECTED_ATTEMPTS,
        "proofResults": EXPECTED_RESULTS, "lockedResults": EXPECTED_RESULTS,
        "lockedArtifacts": EXPECTED_ARTIFACTS,
        "proofArchives": EXPECTED_ARCHIVES, "lockedArchives": EXPECTED_ARCHIVES,
        "proofBlobs": EXPECTED_BLOBS, "lockedBlobs": EXPECTED_BLOBS,
        "jobOwnedResults": EXPECTED_JOB_OWNED_RESULTS,
        "currentAttemptResults": EXPECTED_CURRENT_ATTEMPT_RESULTS,
    }
    census = {key: value.get(key) if type(value.get(key)) is int else None for key in expected}
    require(value.get("proofOk") is True and census == expected,
            "Hub retained benchmark proof or scope changed: " + canonical(census))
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
            closed = (row["status"] in ("done", "failed", "cancelled") and row["engine_state"] in TERMINAL and
                    row["engine_job_id"] == row["id"] and row["ingested"] is True and
                    row["finished"] is True and row["promise_status"] == "cancelled" and
                    row["completed_cases"] == row["canonical_attempts"] and row.get("unclaimed") is True
                    and row.get('retired_owner') is True)
            if not closed:
                row["hold_reason"] = "hub-live-or-ambiguous-owner"
            elif row.get("scratch_exclusive") is not True:
                row["hold_reason"] = "hub-extra-result-or-attempt"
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


def _worker_path_job_sql(column: str) -> str:
    require(re.fullmatch(r"[a-z_]+(?:\.[a-z_]+)?", column), "unsafe HZ path column")
    volume_prefix = str(VOLUME) + "/jobs/"
    data_prefix = "/data/airfoilfoam/jobs/"
    return f"""CASE
    WHEN starts_with({column},'jobs/')
      AND position('/' IN substring({column} FROM 6)) > 0 THEN split_part({column},'/',2)
    WHEN starts_with({column},'{volume_prefix}')
      AND position('/' IN substring({column} FROM {len(volume_prefix) + 1})) > 0 THEN
      split_part(substring({column} FROM {len(volume_prefix) + 1}), '/', 1)
    WHEN starts_with({column},'{data_prefix}')
      AND position('/' IN substring({column} FROM {len(data_prefix) + 1})) > 0 THEN
      split_part(substring({column} FROM {len(data_prefix) + 1}), '/', 1)
  END"""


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
    blob_path_job = _worker_path_job_sql("b.object_key")
    binding_path_job = _worker_path_job_sql("binding.local_storage_key")
    return f"""WITH chosen(id,signature,completed_cases,generation_id,epoch_id,promise_id,solver_id) AS {chosen},
locked_attempt_ids AS MATERIALIZED (
  SELECT attempt.id FROM chosen c CROSS JOIN LATERAL (
    SELECT a.id FROM result_attempts a WHERE a.sim_job_id=c.id
  ) attempt
  UNION
  SELECT attempt.id FROM chosen c CROSS JOIN LATERAL (
    SELECT a.id FROM result_attempts a WHERE a.engine_job_id=c.id::text
  ) attempt
), locked_attempts AS MATERIALIZED (
  SELECT a.* FROM locked_attempt_ids target JOIN result_attempts a ON a.id=target.id
  ORDER BY a.id
), locked_result_ids AS MATERIALIZED (
  SELECT DISTINCT a.result_id AS id FROM locked_attempts a WHERE a.result_id IS NOT NULL
), job_result_ids AS MATERIALIZED (
  SELECT result.id FROM chosen c CROSS JOIN LATERAL (
    SELECT r.id FROM results r WHERE r.sim_job_id=c.id
  ) result
  UNION
  SELECT result.id FROM chosen c CROSS JOIN LATERAL (
    SELECT r.id FROM results r WHERE r.engine_job_id=c.id::text
  ) result
), job_results AS MATERIALIZED (
  SELECT r.* FROM job_result_ids target JOIN results r ON r.id=target.id
), attempts_for_locked_results AS MATERIALIZED (
  SELECT attempt.* FROM locked_result_ids target CROSS JOIN LATERAL (
    SELECT a.* FROM result_attempts a WHERE a.result_id=target.id
  ) attempt
), locked_media_ids AS MATERIALIZED (
  SELECT media.id FROM locked_attempts attempt CROSS JOIN LATERAL (
    SELECT m.id FROM result_media m WHERE m.result_attempt_id=attempt.id
  ) media
  UNION
  SELECT media.id FROM locked_result_ids result CROSS JOIN LATERAL (
    SELECT m.id FROM result_media m WHERE m.result_id=result.id
  ) media
), locked_media AS MATERIALIZED (
  SELECT m.* FROM locked_media_ids target JOIN result_media m ON m.id=target.id
), locked_media_repair_ids AS MATERIALIZED (
  SELECT repair.id FROM locked_attempts attempt CROSS JOIN LATERAL (
    SELECT m.id FROM result_media_repairs m WHERE m.result_attempt_id=attempt.id
  ) repair
), locked_media_repairs AS MATERIALIZED (
  SELECT m.* FROM locked_media_repair_ids target JOIN result_media_repairs m ON m.id=target.id
), job_child_refs AS MATERIALIZED (
  SELECT c.id AS job_id, child.id AS child_id, true AS parent_ref
  FROM chosen c CROSS JOIN LATERAL (
    SELECT child.id FROM sim_jobs child WHERE child.parent_job_id=c.id
  ) child
  UNION ALL
  SELECT c.id, child.id, false FROM chosen c CROSS JOIN LATERAL (
    SELECT child.id FROM sim_jobs child WHERE child.engine_job_id=c.id::text
  ) child
  UNION ALL
  SELECT c.id, child.id, false FROM chosen c CROSS JOIN LATERAL (
    SELECT child.id FROM sim_jobs child
    WHERE child.request_payload#>>'{{engineRequest,continue_from,engine_job_id}}'=c.id::text
  ) child
  UNION ALL
  SELECT c.id, child.id, false FROM chosen c CROSS JOIN LATERAL (
    SELECT child.id FROM sim_jobs child
    WHERE child.request_payload#>>'{{remoteProgressiveExecution,request,continue_from,engine_job_id}}'=c.id::text
  ) child
), prestart_reports AS MATERIALIZED (
  SELECT c.id AS job_id, report.assignment_signature, report.acknowledged_at,
    report.stopped_engine_job_id, report.report
  FROM chosen c CROSS JOIN LATERAL (
    SELECT r.assignment_signature,r.acknowledged_at,r.stopped_engine_job_id,r.report
    FROM progressive_worker_reports r WHERE r.sim_job_id=c.id
  ) report
), artifact_path_refs AS MATERIALIZED (
  SELECT path.id, path.sim_job_id, c.id AS job_id
  FROM chosen c CROSS JOIN LATERAL (
    -- Matching engine owners are outside the partial path index predicate;
    -- use the existing engine-owner index for this bounded path arm.
    SELECT a.id, a.sim_job_id
    FROM solver_evidence_artifacts a
    WHERE a.engine_job_id=c.id::text
      AND starts_with(a.storage_key,'jobs/')
      AND split_part(a.storage_key,'/',2)=c.id::text
      AND a.sim_job_id IS DISTINCT FROM c.id
    UNION ALL
    -- Keep this predicate text aligned with solver_evidence_artifacts_path_job_idx.
    SELECT a.id, a.sim_job_id
    FROM solver_evidence_artifacts a
    WHERE starts_with(a.storage_key,'jobs/')
      AND split_part(a.storage_key,'/',2)=c.id::text
      AND a.engine_job_id IS DISTINCT FROM split_part(a.storage_key,'/',2)
      AND a.sim_job_id IS DISTINCT FROM c.id
  ) path
), blob_path_refs AS MATERIALIZED (
  SELECT b.id, c.id AS job_id
  FROM solver_evidence_blobs b JOIN chosen c ON c.id::text={blob_path_job}
  WHERE b.backend='volume'
), media_path_refs AS MATERIALIZED (
  SELECT path.id, c.id AS job_id
  FROM chosen c CROSS JOIN LATERAL (
    SELECT m.id
    FROM result_media m
    WHERE starts_with(m.storage_key,'jobs/')
      AND split_part(m.storage_key,'/',2)=c.id::text
  ) path
), binding_path_refs AS MATERIALIZED (
  SELECT binding.result_media_id, c.id AS job_id
  FROM result_media_storage_bindings binding JOIN chosen c ON c.id::text={binding_path_job}
)
SELECT j.id,j.engine_state,j.completed_cases,p.id,
  encode(sha256(convert_to(jsonb_build_object('job',to_jsonb(j),'intent',to_jsonb(i),'promise',to_jsonb(p),
    'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id) FROM locked_attempts a
      WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text))::text,'UTF8')),'hex'),
  (SELECT count(*) FROM locked_attempts a WHERE a.sim_job_id=j.id AND a.engine_job_id=j.id::text),
  j.status,p.status,
  (j.completed_cases=c.completed_cases
  AND j.campaign_id IS NULL
  AND j.status='cancelled' AND j.engine_state IN ('completed','failed','cancelled')
  AND j.ingest_lease_token IS NULL AND j.ingest_lease_expires_at IS NULL
  AND p.status IN ('cancelled','expired')
  AND j.parent_job_id IS NULL
  AND NOT EXISTS (SELECT FROM job_child_refs child WHERE child.job_id=j.id
                  AND (child.parent_ref OR child.child_id<>j.id))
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
                  AND (x.claim_token IS NOT NULL OR x.claim_expires_at IS NOT NULL
                       OR NOT EXISTS (SELECT FROM progressive_worker_archive_receipts receipt
                                      WHERE receipt.sim_job_id=x.sim_job_id
                                        AND receipt.point_content_signature=x.point_content_signature)))
  AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims x WHERE x.sim_job_id=j.id
                  AND (x.claim_token IS NOT NULL OR x.claim_expires_at IS NOT NULL OR x.completed_at IS NULL))
  AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims x WHERE x.sim_job_id=j.id
                  AND (x.claim_expires_at IS NULL OR x.claim_expires_at>now()))
  AND NOT EXISTS (SELECT FROM sync_remote_result_deliveries x WHERE x.sim_job_id=j.id
                  AND (x.claim_token IS NOT NULL OR x.claim_expires_at IS NOT NULL
                    OR x.state NOT IN ('delivered','superseded','conflict','blocked')))
  AND NOT EXISTS (SELECT FROM locked_attempts a WHERE
    (a.engine_job_id=j.id::text OR a.sim_job_id=j.id)
      AND (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text))
  AND NOT EXISTS (SELECT FROM job_results r
                  WHERE (r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
                    AND NOT EXISTS(SELECT FROM locked_attempts a WHERE a.sim_job_id=j.id AND a.result_id=r.id))
  AND NOT EXISTS (SELECT FROM attempts_for_locked_results a WHERE a.sim_job_id IS DISTINCT FROM j.id
                  AND a.result_id IN (SELECT result_id FROM locked_attempts WHERE sim_job_id=j.id))
  AND NOT EXISTS (SELECT FROM blob_path_refs path WHERE path.job_id=j.id)
  AND NOT EXISTS (SELECT FROM artifact_path_refs path
                  WHERE path.job_id=j.id AND path.sim_job_id IS DISTINCT FROM j.id)
  AND NOT EXISTS (SELECT FROM locked_media m LEFT JOIN locked_attempts a ON a.id=m.result_attempt_id
                  WHERE a.sim_job_id=j.id OR m.result_id IN
                    (SELECT result_id FROM locked_attempts WHERE sim_job_id=j.id))
  AND NOT EXISTS (SELECT FROM media_path_refs path WHERE path.job_id=j.id)
  AND NOT EXISTS (SELECT FROM binding_path_refs path WHERE path.job_id=j.id)
  AND NOT EXISTS (SELECT FROM locked_media_repairs m JOIN locked_attempts a ON a.id=m.result_attempt_id
                  WHERE a.sim_job_id=j.id AND NOT coalesce(m.result_id=a.result_id
                    AND m.claim_token IS NULL AND m.claim_expires_at IS NULL AND m.selected_recovery_receipt_id IS NULL
                    AND ((m.state='done' AND m.downstream_finalized_at IS NOT NULL)
                      OR (m.state='blocked' AND m.downstream_finalized_at IS NULL AND m.attempt_count=3 AND m.max_attempts=3
                        AND m.last_error='media-repair result '||m.result_id::text||' has no valid reference chord')),false))
  AND NOT EXISTS (SELECT FROM sim_campaign_points x JOIN locked_attempts a ON a.result_id=x.result_id WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_campaign_lane_steps x JOIN locked_attempts a ON a.result_id=x.solved_result_id WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_urans_requests r JOIN locked_attempts a ON a.result_id=r.continue_from_result_id
                  WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_urans_verify_queue r JOIN locked_attempts a ON a.result_id=r.verify_result_id
                  WHERE a.sim_job_id=j.id)
  AND NOT EXISTS (SELECT FROM sim_precalc_obligations r JOIN locked_attempts a ON a.result_id=r.source_result_id
                  WHERE a.sim_job_id=j.id)
  AND (
    j.engine_job_id IS NOT NULL
    OR (
      j.engine_job_id IS NULL
      AND j.total_cases=0
      AND j.stripped_at IS NULL
      AND NOT EXISTS (SELECT FROM locked_attempts a
                      WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
      AND NOT EXISTS (SELECT FROM progressive_worker_submission_intents intent
                      WHERE intent.sim_job_id=j.id)
      AND (SELECT count(*) FROM prestart_reports report WHERE report.job_id=j.id)=1
      AND EXISTS (SELECT FROM prestart_reports report
                  WHERE report.job_id=j.id
                    AND report.assignment_signature=c.signature
                    AND report.acknowledged_at IS NOT NULL
                    AND report.stopped_engine_job_id=j.id::text
                    AND report.report->>'version'='1'
                    AND report.report->>'executionId'=j.id::text
                    AND report.report->'result'='null'::jsonb
                    AND report.report#>>'{{status,state}}'='cancelled'
                    AND report.report#>>'{{status,total_cases}}'='0'
                    AND report.report#>>'{{status,completed_cases}}'='0'
                    AND report.report#>>'{{stopProof,ownership_basis}}'='never_started_cancellation_fence'
                    AND report.report#>>'{{stopProof,fence}}'='cancel_marker'
                    AND report.report#>>'{{stopProof,job_id}}'=j.id::text
                    AND report.report#>>'{{stopProof,execution_stopped}}'='true'
                    AND report.report#>>'{{stopProof,producer_stopped}}'='true'
                    AND report.report#>>'{{stopProof,namespace_verified}}'='true'
                    AND report.report#>>'{{stopProof,remaining}}'='[]'
                    AND report.report#>'{{stopProof,error}}'='null'::jsonb)
    )
  )
  AND NOT EXISTS (SELECT FROM progressive_cfd_evidence_reuses r
                  WHERE r.source_generation_id=c.generation_id)) AS safe
  ,(j.engine_job_id IS NULL) AS prestart
FROM chosen c JOIN sim_jobs j ON j.id=c.id
LEFT JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
JOIN sync_sweep_promises p ON p.id=c.promise_id AND p.id=(j.request_payload->>'syncPromiseId')::uuid
WHERE j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL
  AND p.registered_solver_id=c.solver_id
  AND (
    (j.engine_job_id=j.id::text
      AND i.sim_job_id=j.id
      AND i.assignment_signature=c.signature
      AND i."authorization"->>'kind'='authorized'
      AND i."authorization"->>'executionId'=j.id::text
      AND i."authorization"->>'contentSignature'=c.signature)
    OR (j.engine_job_id IS NULL AND j.status='cancelled' AND j.engine_state='cancelled'
      AND j.stripped_at IS NULL AND i.sim_job_id IS NULL)
  )
  AND j.request_payload->>'remoteSolver'='true'
  AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'=c.generation_id::text
  AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'=c.epoch_id::text
ORDER BY j.id"""


def _fence_scope(query, role, jobs):
    old = _ids_sql(sorted(jobs))
    if role == "hub":
        rows = query(f"""SELECT jsonb_build_object(
          'plans',proof#>'{{ids,plans}}','generations',proof#>'{{ids,generations}}',
          'work',proof#>'{{ids,work}}','units',proof#>'{{ids,units}}','tokens',proof#>'{{ids,tokens}}',
          'jobs',proof#>'{{ids,jobs}}','resultAttempts',proof#>'{{ids,resultAttempts}}',
          'results',proof#>'{{ids,results}}','evidenceArchives',proof#>'{{ids,evidenceArchives}}',
          'evidenceBlobs',proof#>'{{ids,evidenceBlobs}}','promises',coalesce(proof#>'{{ids,promises}}','[]'::jsonb),
          'evidenceArtifacts',(SELECT coalesce(jsonb_agg(a.id ORDER BY a.id),'[]'::jsonb)
            FROM solver_evidence_artifacts a WHERE a.result_id IN
              (SELECT value::uuid FROM jsonb_array_elements_text(proof#>'{{ids,results}}'))
              OR a.sim_job_id IN (SELECT value::uuid FROM jsonb_array_elements_text(proof#>'{{ids,jobs}}'))
              OR a.result_attempt_id IN (SELECT value::uuid FROM jsonb_array_elements_text(proof#>'{{ids,resultAttempts}}'))),
          'media',(SELECT coalesce(jsonb_agg(m.id ORDER BY m.id),'[]'::jsonb) FROM result_media m
            WHERE m.result_id IN (SELECT value::uuid FROM jsonb_array_elements_text(proof#>'{{ids,results}}'))))::text
          FROM retained_fast_v2_benchmarks WHERE original_campaign_id='{CAMPAIGN}'::uuid
            AND proof_hash='{PROOF_HASH}' AND benchmark_id='{BENCHMARK_ID}'""")
    else:
        require(role == "hz" and HELD_JOB not in jobs and HUB_ONLY_JOB not in jobs, "invalid HZ fence scope")
        rows = query(f"""WITH chosen AS (SELECT unnest(ARRAY[{old}]::uuid[]) AS id),
          attempts AS (SELECT a.* FROM result_attempts a JOIN chosen j ON j.id=a.sim_job_id),
          cells AS (SELECT DISTINCT result_id AS id FROM attempts WHERE result_id IS NOT NULL)
          SELECT jsonb_build_object(
            'jobs',(SELECT jsonb_agg(id ORDER BY id) FROM chosen),
            'resultAttempts',(SELECT coalesce(jsonb_agg(id ORDER BY id),'[]'::jsonb) FROM attempts),
            'results',(SELECT coalesce(jsonb_agg(id ORDER BY id),'[]'::jsonb) FROM cells),
            'promises',(SELECT coalesce(jsonb_agg(id ORDER BY id),'[]'::jsonb) FROM sync_sweep_promises
              WHERE id IN (SELECT (j.request_payload->>'syncPromiseId')::uuid FROM sim_jobs j JOIN chosen c ON c.id=j.id)),
            'evidenceArtifacts',(SELECT coalesce(jsonb_agg(id ORDER BY id),'[]'::jsonb) FROM solver_evidence_artifacts
              WHERE sim_job_id IN (SELECT id FROM chosen) OR result_attempt_id IN (SELECT id FROM attempts)),
            'media',(SELECT coalesce(jsonb_agg(id ORDER BY id),'[]'::jsonb) FROM result_media
              WHERE result_id IN (SELECT id FROM cells)))::text""")
    require(len(rows) == 1, "missing unique disposal scope")
    value = json.loads(rows[0])
    require(type(value) is dict and value and all(type(ids) is list and len(ids) <= 100_000
            and len(ids) == len(set(ids)) and all(type(id_) is str and UUID.fullmatch(id_) for id_ in ids)
            for ids in value.values()), "invalid disposal identity scope")
    return {key: sorted(ids) for key, ids in sorted(value.items())}


def _fence_receipt(query, role, plan, ids):
    document = canonical(ids)
    rows = query(f"""SELECT (proof_hash='{PROOF_HASH}' AND role='{role}' AND plan='{plan}'
      AND source_hash='{SOURCE_SHA256}' AND scope='{document}'::jsonb)::text,
      (visible_after IS NOT NULL)::text,(active_at IS NOT NULL)::text
      FROM retired_fast_v2_scratch_fence WHERE campaign_id='{CAMPAIGN}'::uuid""")
    if not rows:
        return None
    require(len(rows) == 1 and rows[0].split('|')[0] == 'true', "disposal fence belongs to another reviewed plan")
    return rows[0].split('|')[1:]


def _prepare_fence(query, role, plan, ids):
    require(role in ("hub", "hz") and type(plan) is str and SHA.fullmatch(plan), "invalid disposal fence")
    document = canonical(ids)
    query("BEGIN ISOLATION LEVEL READ COMMITTED")
    try:
        # This private key never participates in scheduler or telemetry locks.
        query(f"SELECT pg_advisory_xact_lock(hashtextextended('retired-fast-v2-scratch:{CAMPAIGN}',0))")
        query("SELECT check_retired_fast_v2_scratch_guards()")
        receipt = _fence_receipt(query, role, plan, ids)
        if receipt is None:
            query(f"""INSERT INTO retired_fast_v2_scratch_keys(kind,id)
              SELECT kind,id FROM jsonb_each('{document}'::jsonb) s(kind,ids),jsonb_array_elements_text(ids) id;
              INSERT INTO retired_fast_v2_scratch_fence(campaign_id,proof_hash,role,plan,source_hash,scope)
              VALUES('{CAMPAIGN}','{PROOF_HASH}','{role}','{plan}','{SOURCE_SHA256}','{document}'::jsonb)""")
        query("COMMIT")
    except BaseException:
        query("ROLLBACK")
        raise
    # This second committed statement is deliberately after key publication.
    # It conservatively includes transactions whose old snapshot could not see
    # those keys. No shared lock is held while waiting for them to finish.
    query(f"UPDATE retired_fast_v2_scratch_fence SET visible_after=clock_timestamp(), "
          "publication_xid=(pg_snapshot_xmax(pg_current_snapshot())::text::numeric % 4294967296)::text::xid "
          f"WHERE campaign_id='{CAMPAIGN}'::uuid AND visible_after IS NULL")
    require(_fence_receipt(query, role, plan, ids) is not None, "disposal preparation disappeared")


@contextmanager
def _adopt_fence(query, role, plan, ids):
    query("BEGIN ISOLATION LEVEL READ COMMITTED")
    try:
        query(f"SELECT campaign_id FROM retired_fast_v2_scratch_fence WHERE campaign_id='{CAMPAIGN}'::uuid FOR UPDATE")
        query("SELECT check_retired_fast_v2_scratch_guards()")
        receipt = _fence_receipt(query, role, plan, ids)
        require(receipt is not None and receipt[0] == 'true', "disposal fence is not prepared")
        if receipt[1] != 'true':
            ready, = query("""SELECT (EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND
                (rolsuper OR pg_has_role(current_user,'pg_read_all_stats','MEMBER')))
              AND EXISTS(SELECT FROM retired_fast_v2_scratch_fence f WHERE age(f.publication_xid) BETWEEN 0 AND 1000000000)
              AND NOT EXISTS(SELECT FROM pg_stat_activity a,retired_fast_v2_scratch_fence f
                WHERE a.datname=current_database() AND a.pid<>pg_backend_pid()
                  AND (a.backend_xid IS NOT NULL OR (a.backend_xmin IS NOT NULL
                    AND age(a.backend_xmin)>=age(f.publication_xid))))
              AND NOT EXISTS(SELECT FROM pg_prepared_xacts a WHERE a.database=current_database()))::text""")
            require(ready == 'true', "disposal adoption held: transactions predating preparation or unfinished writers remain, or visibility is incomplete")
        yield
        query(f"UPDATE retired_fast_v2_scratch_fence SET active_at=clock_timestamp() "
              f"WHERE campaign_id='{CAMPAIGN}'::uuid AND active_at IS NULL")
        query("COMMIT")
    except BaseException:
        query("ROLLBACK")
        raise


def _active_fence(query, role, plan, ids):
    query("SELECT check_retired_fast_v2_scratch_guards()")
    return _fence_receipt(query, role, plan, ids) == ['true', 'true']


def _owned_reference_holds(query, ids, reference_holds):
    """Keep only reference holds with a row outside the retained ownership graph.

    Migration 0264 deliberately reports counts, so it cannot tell an existing
    retained-to-retained edge from a new consumer of a retained identity.  The
    four relationships below are the only reviewed false-positive shapes for
    this benchmark.  Every source and target is checked against the exact
    proof scope; brokered uploads additionally have to preserve their result,
    attempt, promise and solver ownership.  The database guard function and
    its installed trigger coverage remain independent prerequisites.
    """
    known = {
        'progressive_generations.plan_revision_id',
        'results.current_result_attempt_id',
        'solver_evidence_archives.blob_id',
        'sync_brokered_evidence_uploads.canonical_artifact_id',
    }
    if not reference_holds:
        return {}
    if not set(reference_holds).issubset(known):
        # A newly introduced consumer has no reviewed ownership rule.
        return reference_holds
    document = canonical(ids).replace("'", "''")
    holds = canonical(reference_holds).replace("'", "''")
    raw, = query(f"""WITH
plans AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'plans') value
), generations AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'generations') value
), jobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'jobs') value
), attempts AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'resultAttempts') value
), retained_results AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'results') value
), archives AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'evidenceArchives') value
), blobs AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'evidenceBlobs') value
), artifacts AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'evidenceArtifacts') value
), promises AS MATERIALIZED (
  SELECT value::uuid AS id FROM jsonb_array_elements_text('{document}'::jsonb->'promises') value
), edges(hold_key,source_id,target_id,safe,details) AS MATERIALIZED (
  SELECT 'progressive_generations.plan_revision_id', source.id::text, target.id::text,
    (retained_source.id IS NOT NULL
      AND source.campaign_id IS NULL
      AND source.retained_benchmark_campaign_id='{CAMPAIGN}'::uuid
      AND source.benchmark_only AND source.stage=2
      AND source.status IN ('attention','complete')),
    jsonb_build_object('sourceInRetained',retained_source.id IS NOT NULL,
      'targetInRetained',true,'campaignId',source.campaign_id,
      'retainedBenchmarkCampaignId',source.retained_benchmark_campaign_id,
      'stage',source.stage,'status',source.status)
  FROM plans target
  CROSS JOIN LATERAL (
    SELECT g.* FROM progressive_generations g WHERE g.plan_revision_id=target.id
  ) source
  LEFT JOIN generations retained_source ON retained_source.id=source.id
  UNION ALL
  SELECT 'results.current_result_attempt_id', source.id::text, target.id::text,
    (retained_source.id IS NOT NULL AND owner.result_id=source.id),
    jsonb_build_object('sourceInRetained',retained_source.id IS NOT NULL,
      'targetInRetained',true,'resultSimJobId',source.sim_job_id,
      'attemptSimJobId',owner.sim_job_id,'currentAttemptId',target.id)
  FROM attempts target
  CROSS JOIN LATERAL (
    SELECT r.* FROM results r WHERE r.current_result_attempt_id=target.id
  ) source
  LEFT JOIN retained_results retained_source ON retained_source.id=source.id
  LEFT JOIN result_attempts owner ON owner.id=target.id
  UNION ALL
  SELECT 'solver_evidence_archives.blob_id', source.id::text, target.id::text,
    (retained_source.id IS NOT NULL AND retained_result.id IS NOT NULL
      AND retained_attempt.id IS NOT NULL AND retained_artifact.id IS NOT NULL
      AND source.state='current' AND owner_attempt.result_id=source.result_id
      AND owner_artifact.result_id=source.result_id
      AND owner_artifact.result_attempt_id=source.result_attempt_id),
    jsonb_build_object('sourceInRetained',retained_source.id IS NOT NULL,
      'targetInRetained',true,'resultId',source.result_id,
      'resultAttemptId',source.result_attempt_id,'state',source.state)
  FROM blobs target
  CROSS JOIN LATERAL (
    SELECT a.* FROM solver_evidence_archives a WHERE a.blob_id=target.id
  ) source
  LEFT JOIN archives retained_source ON retained_source.id=source.id
  LEFT JOIN retained_results retained_result ON retained_result.id=source.result_id
  LEFT JOIN attempts retained_attempt ON retained_attempt.id=source.result_attempt_id
  LEFT JOIN artifacts retained_artifact ON retained_artifact.id=source.source_artifact_id
  LEFT JOIN result_attempts owner_attempt ON owner_attempt.id=source.result_attempt_id
  LEFT JOIN solver_evidence_artifacts owner_artifact ON owner_artifact.id=source.source_artifact_id
  UNION ALL
  SELECT 'sync_brokered_evidence_uploads.canonical_artifact_id', source.id::text, target.id::text,
    (source.state='bound' AND source.bound_at IS NOT NULL AND source.revoked_at IS NULL
      AND retained_result.id IS NOT NULL AND retained_attempt.id IS NOT NULL
      AND retained_job.id IS NOT NULL AND retained_promise.id IS NOT NULL
      AND artifact_row.result_id=source.canonical_result_id
      AND artifact_row.result_attempt_id=source.canonical_result_attempt_id
      AND owner_attempt.result_id=source.canonical_result_id
      AND promise_row.registered_solver_id=source.solver_id),
    jsonb_build_object('sourceInRetained',false,'targetInRetained',true,
      'state',source.state,'canonicalResultId',source.canonical_result_id,
      'canonicalAttemptId',source.canonical_result_attempt_id,
      'artifactResultId',artifact_row.result_id,
      'artifactAttemptId',artifact_row.result_attempt_id,
      'engineJobId',source.engine_job_id,'promiseId',source.promise_id,
      'sameSolver',promise_row.registered_solver_id=source.solver_id)
  FROM artifacts target
  CROSS JOIN LATERAL (
    SELECT u.* FROM sync_brokered_evidence_uploads u
    WHERE u.canonical_artifact_id=target.id
  ) source
  LEFT JOIN solver_evidence_artifacts artifact_row ON artifact_row.id=target.id
  LEFT JOIN retained_results retained_result ON retained_result.id=source.canonical_result_id
  LEFT JOIN attempts retained_attempt ON retained_attempt.id=source.canonical_result_attempt_id
  LEFT JOIN jobs retained_job ON retained_job.id::text=source.engine_job_id
  LEFT JOIN promises retained_promise ON retained_promise.id=source.promise_id
  LEFT JOIN sync_sweep_promises promise_row ON promise_row.id=source.promise_id
  LEFT JOIN result_attempts owner_attempt ON owner_attempt.id=source.canonical_result_attempt_id
), requested AS MATERIALIZED (
  SELECT jsonb_object_keys('{holds}'::jsonb) AS hold_key
), unresolved AS (
  SELECT requested.hold_key,
    CASE WHEN NOT EXISTS (
      SELECT FROM edges e WHERE e.hold_key=requested.hold_key
    ) THEN jsonb_build_array(jsonb_build_object('reason','reference-hold-not-classified'))
    ELSE jsonb_build_array(jsonb_build_object(
      'reason','ownership-or-reference-mismatch',
      'edge',(SELECT jsonb_build_object('sourceId',e.source_id,'targetId',e.target_id,
        'details',e.details) FROM edges e
        WHERE e.hold_key=requested.hold_key AND e.safe IS NOT TRUE
        ORDER BY e.source_id,e.target_id LIMIT 1))) END AS edges
  FROM requested
  WHERE NOT EXISTS (SELECT FROM edges e WHERE e.hold_key=requested.hold_key)
     OR EXISTS (SELECT FROM edges e
       WHERE e.hold_key=requested.hold_key AND e.safe IS NOT TRUE)
)
SELECT coalesce(jsonb_object_agg(hold_key,edges),'{{}}'::jsonb)::text FROM unresolved""")
    unresolved = json.loads(raw)
    require(type(unresolved) is dict and set(unresolved).issubset(set(reference_holds)),
            "invalid retained reference classification")
    return {key: reference_holds[key] for key in unresolved}


def _guards_ready(query):
    exists, = query("SELECT (to_regprocedure('retired_fast_v2_scratch_guards_ready(text)') IS NOT NULL)::text")
    return exists == 'true' and query("SELECT retired_fast_v2_scratch_guards_ready()::text") == ['true']


def _install_fence_guards(query):
    # Called only from an autocommit session, outside all snapshot/adoption
    # contexts. Each function call touches one relation and commits before
    # moving on. Busy relations refuse quickly and remain an explicit hold.
    relations = query("SELECT relation_::oid::text FROM retired_fast_v2_scratch_rules()")
    require(len(relations) <= 1000 and all(re.fullmatch(r'[0-9]+', value) for value in relations),
            'invalid scratch guard catalogue')
    installed, held = [], []
    query("SET lock_timeout='100ms'")
    try:
        for relation in relations:
            # A savepoint/outer transaction would accumulate table locks. A
            # failed psql statement ends this attempt; rerunning is idempotent.
            state, = query(f"SELECT install_retired_fast_v2_scratch_guard('{relation}'::oid::regclass)")
            require(state in ('installed','current','held-busy'), 'invalid scratch guard installation receipt')
            (held if state == 'held-busy' else installed).append(relation)
    finally:
        query("SET lock_timeout='2s'")
    ready = _guards_ready(query)
    require(ready or held, 'scratch guard installation is incomplete')
    return {'ready': ready, 'relations': len(installed), 'held': held}


def _embedded_source() -> str:
    raw, helper_raw = Path(__file__).read_bytes(), HELPER_PATH.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == SOURCE_SHA256 and
            hashlib.sha256(helper_raw).hexdigest() == HELPER_SHA256, "operator source changed after loading")
    source = raw.decode().split("# operator entry point\n", 1)[0]
    helper = helper_raw.decode().split("# operator entry point\n", 1)[0]
    source = source.replace("SHARED = _helper()", "SHARED = {}\nexec(" + repr(helper) + ", SHARED)", 1)
    return source.replace("SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()",
                          "SOURCE_SHA256 = " + repr(SOURCE_SHA256), 1)


def _validate_plans(plans, ids):
    if plans is not None:
        require(type(plans) is dict and set(plans) == set(ids) and len(set(plans.values())) == 1
                and all(type(value) is str and SHA.fullmatch(value) for value in plans.values()),
                'exact reviewed plan required before disposal adoption')


def remote(scope, plans=None, *, volume=None, install_guards=False):
    _validate_plans(plans, [row['id'] for row in scope])
    require(type(install_guards) is bool and not (install_guards and plans is not None), 'invalid guard installation action')
    if volume is None:
        _volume_mount()
        volume = VOLUME
    with database(False) as query:
        query(READ_ONLY_BEGIN)
        transaction = _snapshot_token(query)
        try:
            absent, = query(f"SELECT count(*) FROM sim_jobs WHERE id='{HUB_ONLY_JOB}'::uuid "
                            f"OR engine_job_id='{HUB_ONLY_JOB}'")
            require(absent == "0", "unsigned Hub-only job unexpectedly exists on HZ")
            rows = {}
            source_rows = query(worker_locked_sql(scope))
            for line in source_rows:
                job, engine, completed, promise, receipt, attempts, status, promise_status, safe, prestart = line.split("|")
                require(job not in rows and SHA.fullmatch(receipt), "duplicate or invalid HZ receipt")
                rows[job] = {"engine": engine, "completed": int(completed),
                             "promise": promise, "receipt": receipt, "attempts": int(attempts),
                             "status": status, "promise_status": promise_status, "safe": safe == "t",
                             "prestart": prestart == "t"}
            ids = sorted(row["id"] for row in scope)
            if sorted(rows) != ids:
                missing = sorted(set(ids) - set(rows))
                unexpected = sorted(set(rows) - set(ids))
                detail = []
                if missing:
                    detail.append("missing=" + str(len(missing)) + ":" + ",".join(missing[:4]))
                if unexpected:
                    detail.append("unexpected=" + str(len(unexpected)) + ":" + ",".join(unexpected[:4]))
                raise ValueError("HZ dispatch or closed-owner scope changed" +
                                 ((" (" + "; ".join(detail) + ")") if detail else ""))
            census_ok = Counter((row["engine"], row["promise_status"]) for row in rows.values()) == {
                        ("completed", "expired"): 26, ("failed", "expired"): 12,
                        ("failed", "cancelled"): 8, ("cancelled", "expired"): 4,
                        ("cancelled", "cancelled"): 11,
                    }
            held = {row["id"]: row["hold_reason"] for row in scope if row.get("hold_reason")}
            for row in scope:
                local = rows[row["id"]]
                if local["prestart"]:
                    held.setdefault(row["id"], "never-started-cancellation-no-release"
                                    if local["safe"] else "never-started-cancellation-ledger-changed")
                elif not local["safe"] or local["attempts"] != row["canonical_attempts"]:
                    held.setdefault(row["id"], "worker-dependency-or-attempt-mismatch")
                if not census_ok:
                    held.setdefault(row['id'], 'worker-terminal-census-changed')
            if install_guards:
                query('ROLLBACK')
                return _install_fence_guards(query)
            guards_ready = _guards_ready(query)
            local_plan, snapshots = filesystem_plan(volume, ids)
            for job, snapshot in snapshots.items():
                if snapshot.get('error'):
                    held.setdefault(job, snapshot['error'])
            live = set(SHARED["in_use"](volume))

            def lease():
                return _snapshot_token(query) == transaction

            fenced = False
            fence_ids = None

            def retire_one(job, mutate, plan):
                return retire(volume, job, rows[job]["engine"], mutate, live, lease,
                              expected_root=snapshots[job]["root"], plan=plan,
                              expected_tree=snapshots[job]['tree'],
                              expected_completed_cases=rows[job]["completed"], fenced=fenced)

            # Inspect each native owner without changing its bytes or markers.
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
            result = {job: {"plan": plan, "status": value} for job, value in status.items()}
            for job in result:
                retire_one(job, False, plan)
            require(lease(), "lost HZ database transaction")
            query("ROLLBACK")
            if plans is not None:
                require(set(plans.values()) == {plan}, 'exact reviewed plan changed on HZ')
                require(guards_ready, 'Migration 0264 and per-table guards are required on HZ before discard')
                if result:
                    fence_ids = _fence_scope(query, 'hz', sorted(result))
                    _prepare_fence(query, 'hz', plan, fence_ids)
                    with _adopt_fence(query, 'hz', plan, fence_ids):
                        require(query(worker_locked_sql(scope)) == source_rows and
                                _fence_scope(query, 'hz', sorted(result)) == fence_ids,
                                'HZ scope changed before disposal adoption')
                    fenced = _active_fence(query, 'hz', plan, fence_ids)
                    require(fenced, 'HZ disposal fence is not active')

                    def lease():
                        return _active_fence(query, 'hz', plan, fence_ids)

                    for job in list(result):
                        try:
                            result[job]['status'] = retire_one(job, True, plan)
                        except (OSError, ValueError):
                            del result[job]
                            held[job] = 'native-owner-changed-or-interrupted-discard'
            return {"ok": result, "held": held, "plan": plan, 'fenceAvailable': guards_ready}
        except BaseException:
            try:
                query("ROLLBACK")
            except (OSError, ValueError):
                # Preserve the initiating failure if psql already exited.
                pass
            raise


def worker_call(scope, plans, *, install_guards=False):
    _validate_plans(plans, [row['id'] for row in scope])
    args = {"scope": scope, "plans": plans, 'install_guards': install_guards}
    command = SHARED["ssh"](HZ_HOST) + ["ionice -c3 nice -n19 python3 -IB -"]
    phase = "guard-installation" if install_guards else ("discard" if plans is not None else "preview")
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as diagnostic:
        try:
            result = subprocess.run(command, input=_embedded_source() +
                                    "\nprint(canonical(remote(**json.loads(" + repr(canonical(args)) + "))), flush=True)\n",
                                    text=True, stdout=output, stderr=diagnostic,
                                    timeout=3600 if plans is not None else (300 if install_guards else 900), check=False,
                                    preexec_fn=lambda: resource.setrlimit(
                                        resource.RLIMIT_FSIZE, (MAX_RESPONSE_BYTES + 1, MAX_RESPONSE_BYTES + 1)))
        except subprocess.TimeoutExpired:
            raise ValueError(f"HZ worker_call {phase} timed out") from None
        except OSError as error:
            raise ValueError(f"HZ worker_call {phase} could not start ({type(error).__name__})") from None
        if result.returncode != 0:
            raise _sanitized_worker_error(diagnostic, phase, result.returncode)
        output.seek(0)
        raw = output.read(MAX_RESPONSE_BYTES + 1)
        require(len(raw) <= MAX_RESPONSE_BYTES, "HZ response exceeds limit")
        return json.loads(raw)


def _hub_read(query, pairs):
    hub_rows = query(hub_scope_sql(pairs))
    require(len(hub_rows) == 1, "Hub proof query returned no unique scope")
    scope = _scope_rows(hub_rows[0], pairs)
    checks = "\n".join(query(_proof_checks([row["id"] for row in scope if row["id"] != HELD_JOB])))
    parts = checks.strip().split('|')
    require(len(parts) == len(CHECK_NAMES), "incomplete Hub safety checks")
    failed = [name for name, result in zip(CHECK_NAMES, parts) if result not in ('t', 'true')]
    critical = set(CHECK_NAMES[:4]) | {'exact-progressive-scope', 'retained-plans', 'retained-generations'}
    require(not critical.intersection(failed), "Fast-v2 Hub proof refused: " + ', '.join(failed))
    available, = query("SELECT (to_regprocedure('retired_fast_v2_scratch_guards_ready(text)') IS NOT NULL)::text")
    guards_ready = available == 'true' and _guards_ready(query)
    reference_holds = {}
    if available == 'true':
        ids = canonical(_fence_scope(query, "hub", [row['id'] for row in scope]))
        raw, = query(f"""SELECT retired_fast_v2_scratch_reference_holds('{ids}'::jsonb,proof->'retained')::text
          FROM retained_fast_v2_benchmarks WHERE original_campaign_id='{CAMPAIGN}'::uuid""")
        reference_holds = json.loads(raw)
        if reference_holds and guards_ready:
            reference_holds = _owned_reference_holds(query, json.loads(ids), reference_holds)
    if failed or reference_holds or any(row['hold_reason'] and row['id'] != HELD_JOB for row in scope):
        reason = 'hub-safety-hold:' + ','.join(failed or sorted(reference_holds) or ['changed-owner-or-extra-results'])
        for row in scope:
            row['hold_reason'] = row['hold_reason'] or reason
    for row in scope:
        row['fence_available'] = guards_ready
    return scope


def _hub_snapshot(query, pairs):
    query(READ_ONLY_BEGIN)
    try:
        transaction = _snapshot_token(query)
        scope = _hub_read(query, pairs)
        require(_snapshot_token(query) == transaction, "lost Hub snapshot")
        return scope
    finally:
        query("ROLLBACK")


def inspect_all(query, pairs, plans):
    _validate_plans(plans, [row[0] for row in pairs])
    scope = _hub_snapshot(query, pairs)
    observed = canonical(scope)
    # The user has declared these exact obsolete calculations disposable.
    # Neither a cloud credential nor a backup is part of that authority.
    output = worker_call(scope, None)
    require(canonical(_hub_snapshot(query, pairs)) == observed, "Hub scope changed during HZ preview")
    _confirm_worker(output, scope, applying=False)
    if plans is not None:
        require(type(plans) is dict and set(plans) == {row['id'] for row in scope}
                and set(plans.values()) == {output['plan']}, "exact reviewed plan changed")
        if not output['ok']:
            output['applyBlocked'] = 'Every selected job is held; no fence or deletion was performed'
            return output
        require(all(row['fence_available'] for row in scope) and output.get('fenceAvailable') is True,
                'Migration 0264 and per-table guards are required on both hosts before discard')
        ids = _fence_scope(query, 'hub', [row['id'] for row in scope])
        _prepare_fence(query, 'hub', output['plan'], ids)
        with _adopt_fence(query, 'hub', output['plan'], ids):
            require(canonical(_hub_read(query, pairs)) == observed and
                    _fence_scope(query, 'hub', [row['id'] for row in scope]) == ids,
                    'Hub scope changed before disposal adoption')
        require(_active_fence(query, 'hub', output['plan'], ids), 'Hub disposal fence is not active')
        output = worker_call(scope, plans)
        require(canonical(_hub_snapshot(query, pairs)) == observed, 'Hub scope changed during HZ discard')
        _confirm_worker(output, scope, applying=True)
    output['applyBlocked'] = None if all(row['fence_available'] for row in scope) and output.get('fenceAvailable') is True else 'Migration 0264 and per-table guards are required on both hosts before discard'
    return output


def _confirm_worker(output, scope, *, applying):
    require(type(output) is dict and type(output.get("ok")) is dict and
            type(output.get("held")) is dict and
            not set(output["ok"]) & set(output["held"]) and
            set(output["ok"]) | set(output["held"]) == {row["id"] for row in scope} and
            all(output["held"].get(row["id"]) == row["hold_reason"]
                for row in scope if row["hold_reason"]),
            "HZ did not confirm the exact Hub scope")
    plan = output.get("plan")
    allowed = ('retired', 'already-retired', 'absent') if applying else ('planned', 'already-retired', 'interrupted', 'absent')
    require(type(plan) is str and SHA.fullmatch(plan) and
            all(item.get("plan") == plan and item.get("status") in
                allowed
                for item in output["ok"].values()), "invalid HZ retirement confirmation")


def controller(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discard", help="discard the exact reviewed disposable scratch after durable per-host adoption")
    parser.add_argument('--install-fence-guards', action='store_true',
                        help='install passive database guards, one table per short transaction; never deletes scratch')
    args = parser.parse_args(argv)
    require(not (args.discard and args.install_fence_guards), 'choose guard installation or reviewed discard')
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
        if args.install_fence_guards:
            scope = _hub_snapshot(query, pairs)
            hub = _install_fence_guards(query)
            hz = worker_call(scope, None, install_guards=True)
            ready = hub['ready'] and hz.get('ready') is True and _guards_ready(query)
            print(canonical({'mode': 'install-fence-guards', 'status': 'ready' if ready else 'held',
                             'hub': hub, 'hz': hz, 'proofHash': PROOF_HASH}), flush=True)
            return
        result = inspect_all(query, pairs, plans)
    # The unsigned Hub-only job is proved separately, never given a signature.
    # Keep the held signed job in the reviewed roster so apply cannot widen it.
    reviewed = [[job, signature, result["plan"]] for job, signature in pairs]
    print(canonical({"mode": "apply" if plans is not None else "preview",
                     "sha": digest(reviewed), "reviewed": reviewed,
                     "hubJobs": EXPECTED_HUB_JOBS, "workerJobs": len(pairs),
                     "hubOnlyJob": HUB_ONLY_JOB, "eligibleJobs": len(result["ok"]),
                     "held": result["held"], "jobs": result["ok"],
                     "applyBlocked": result.get('applyBlocked'), "backupRequired": False,
                     "plan": result["plan"], "proofHash": PROOF_HASH,
                     "completedCases": EXPECTED_COMPLETED_CASES,
                     "unmatchedCompletedCases": EXPECTED_UNMATCHED_CASES,
                     "retainedAttempts": EXPECTED_ATTEMPTS, "retainedResults": EXPECTED_RESULTS,
                     "retainedArchives": EXPECTED_ARCHIVES, "retainedBlobs": EXPECTED_BLOBS,
                     "jobOwnedResults": EXPECTED_JOB_OWNED_RESULTS,
                     "currentAttemptResults": EXPECTED_CURRENT_ATTEMPT_RESULTS}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
