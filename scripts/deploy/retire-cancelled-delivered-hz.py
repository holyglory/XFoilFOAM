#!/usr/bin/env python3
"""Retire HZ compute left by cancelled leases after failed attempts reached the hub.

An operator must supply exact [job, assignment signature] pairs and review the
preview. Only the local execution workspace is discarded. Every reported angle
must already have a durable brokered archive and completed native reclaim.
Neither GCS nor the evidence records can be removed or edited by this command.
With --historical-working-files, original history and bindings remain local;
only authenticated duplicate positive-time fields can be retired.
With --include-historical-aliases, exact historical/registered aliases may also
protect fully authenticated local raw bundles. This is a separate manual mode.
"""
import argparse
import collections
import contextlib
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import selectors
import threading
import shlex
import signal
import subprocess
import sys
import time

SHARED = "retire-obsolete-hz-generation.py"
PIN = "d9c2bbc3f4a9b0620a736e30e26cb9b466a187506d68e902064f6d34d2966bf7"
GENERATION = "3c2d2e3e-3926-464e-b91f-ac14d638da5a"
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\Z")
SHA = re.compile(r"[a-f0-9]{64}\Z")
RELEASE = "cancelled-compute-cloud-custody-v1"
RELEASED_CELL_MARKER = "released-cell failure quarantined"
DIAGNOSTIC_MAX_ANGLES = 16
DIAGNOSTIC_MAX_COPIES = 128
DIAGNOSTIC_MAX_FIELDS = 64
STAGE = ".retiring-" + RELEASE
JOURNAL = STAGE + ".json"
TERMINAL_HISTORY_MAX_SAMPLES = 2000
TERMINAL_HISTORY_SOURCE_SAMPLE_CAP = 1_000_000
TERMINAL_EMPTY_MEDIA_SHA256 = "09d66b249b30a78740904f87a29f1087be2d7649b01bca4fec798c37fc4616a0"
MISSING_FRAME_TRACK = {"missing": True, "stationary": False, "periods_retained": None,
                       "reason": "engine shipped no frame_track for a shedding URANS point"}
COMPACT_TERMINAL_HEADER_KEYS = frozenset((
    "archivedReport", "assignmentSignature", "executionId", "promiseId", "result", "sequence",
    "solverId", "status", "stopProof", "version"))
COMPACT_TERMINAL_STATUS_KEYS = frozenset(("job_id", "state", "total_cases", "completed_cases",
                                          "updated_at", "message"))
CLOSED_TERMINAL_STATUS_KEYS = frozenset("""phase state engine job_id task_id queued_at started_at updated_at
    active_pids total_cases active_solver active_aoa_deg execution_pool completed_cases cpu_tokens_held
    active_case_slug last_progress_at phase_started_at requested_engine cpu_tokens_waiting failure_disposition
    solver_budget_error mesh_recovery_version requested_execution_pool continuation_failure_kind""".split())
TERMINAL_FORCE_HISTORY_KEYS = frozenset((
    "t", "cl", "cd", "cm", "shedding_freq_hz", "samples", "period_s", "retained_cycles",
    "window_start", "window_end", "source_start_time"))
DIAGNOSTIC_POINT_FIELDS = frozenset("""solver_budget solver_active_seconds case_slug continuation_transient_subdir
    aoa_deg cl cd cm cl_cd cl_std cd_std cm_std unsteady converged final_residual iterations y_plus_avg y_plus_max
    n_cells first_order_fallback images strouhal video mean_images force_history frame_track urans_cycle_certificate
    aperiodic_mean_certificate no_shedding_certificate rans_hold_certificate fidelity steady_history quality_warnings
    evidence_artifacts engine method_key failure_disposition error""".split())


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def source_bytes(name):
    transferred = globals().get("_INTERRUPTED_SOURCES")
    if transferred is not None:
        require(name in transferred and type(transferred[name]) is str, "missing transferred source")
        return transferred[name].encode()
    if name == "progressive-checkpoint-authority.ts":
        return (Path(__file__).resolve().parents[2] / "packages/db/src" / name).read_bytes()
    return Path(__file__).with_name(name).read_bytes()


def shared_code():
    source = source_bytes(SHARED)
    require(hashlib.sha256(source).hexdigest() == PIN, "helper changed")
    return source.decode().split("# operator entry point\n")[0]


N = {"__name__": "hz_native_locks"}
exec(shared_code(), N)
VOLUME = N["VOLUME"]


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def roster(items):
    require(type(items) is list and 1 <= len(items) <= 128, "batch limit")
    for pair in items:
        require(type(pair) is list and len(pair) == 2 and all(type(x) is str for x in pair)
                and UUID.fullmatch(pair[0]) and SHA.fullmatch(pair[1]), "invalid assignment")
    require(len({x[0] for x in items}) == len(items), "duplicate assignment")
    return sorted(items)


def selection(pairs):
    return "(VALUES " + ",".join(f"('{j}'::uuid,'{s}')" for j, s in roster(pairs)) + ")"


# The FAST wake owner check in 3961f65f leaves unspentCheckpointHoldSql unchanged.
POLICY_SHA = "ec7084916388e6f43e933770db8723c0a5541bfbe2b159399c7a974daed9a082"


def checkpoint_hold():
    # Keep one authority for unspent allocations, including recoverable
    # zero-runtime continuation failures on a different worker.
    data = source_bytes("progressive-checkpoint-authority.ts")
    require(hashlib.sha256(data).hexdigest() == POLICY_SHA, "checkpoint policy changed")
    body = data.decode().split("function unspentCheckpointHoldSql(): SQL {", 1)[1]
    sql = body.split("return sql" + chr(96), 1)[1].split(chr(96) + ";", 1)[0]
    require(sql.startswith("(checkpoint.state") and "$" not in sql, "unexpected policy")
    return sql


def retained_checkpoint_sql():
    return f"""NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions checkpoint
        LEFT JOIN progressive_cfd_evidence source_receipt ON source_receipt.attempt_token=checkpoint.source_attempt_token
        LEFT JOIN result_attempts source_result ON source_result.id=source_receipt.result_attempt_id
        WHERE (checkpoint.source_engine_job_id=j.id::text OR source_result.sim_job_id=j.id)
        AND (checkpoint.state IS NULL OR checkpoint.state NOT IN ('consumed','exhausted') OR {checkpoint_hold()}))"""


def released_child_sql(ref):
    # A mere historical parent link must not keep scratch forever. Match
    # both the parent and the engine checkpoint edge. Unsettled children,
    # including a terminal child still waiting for ingestion, remain owners.
    settled = """o.status IN ('cancelled','failed','done') AND o."ingestedAt" IS NOT NULL
            AND o."finishedAt" IS NOT NULL AND o.ingest_lease_token IS NULL
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts child
                            WHERE child.sim_job_id=o.id AND child.outcome='running')"""
    return f"""NOT EXISTS (SELECT FROM sim_jobs o WHERE o.parent_job_id=j.id AND ({settled}) IS NOT TRUE)
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE
             CASE WHEN octet_length({ref})<=36 THEN {ref} ELSE NULL::text END =j.id::text
             AND ({settled}) IS NOT TRUE)"""


def forensic_codec():
    path = "hz_cancelled_forensic.py"
    source = source_bytes(path)
    require(hashlib.sha256(source).hexdigest() == FORENSIC_SHA, "forensic codec changed")
    namespace = {"__name__": "hz_native_forensic", "__file__": str(path)}
    exec(compile(source, str(path), "exec"), namespace)
    return namespace


FORENSIC_SHA = "7eb7914cd8a8c46cdfc8ee85c7abc364ce7d8d474d69ab8df5da6da68e468323"


def interrupted_binding(pairs, package):
    pairs = roster(pairs)
    require(len(pairs) == 1, "interrupted retirement requires one exact assignment")
    job, signature = pairs[0]
    binding = forensic_codec()["retirement_binding"](package, job=job, signature=signature, solver=N["SOLVER"])
    r = binding["registration"]
    require(r["dispatchEpochId"] == N["CURRENT"] and r["dispatchGenerationId"] == GENERATION,
            "interrupted assignment epoch/generation differs")
    return binding


def interrupted_plan(binding):
    r = binding["registration"]
    return {"acknowledgementId": binding["acknowledgementId"],
            "acknowledgementSha256": binding["acknowledgementSha256"], "scope": r["scope"],
            "proofSha256": r["proofSha256"], "proofObject": r["proofObject"], "object": r["object"],
            "originalTmpPath": binding["originalTmpPath"]}


def diagnostic_attempt_sql(a, hub=False, failure="'material_domain'"):
    """The v1 exception owns metadata-only material failures, never raw evidence.

    Only the hub may retain terminal billing provenance. It must name this
    exact failed job/attempt and agree on its measured runtime. The worker
    still requires no progressive accounting at all.
    """
    accounting = (f"""NOT EXISTS (SELECT FROM progressive_cfd_evidence x
        LEFT JOIN progressive_cfd_attempts billed ON billed.token=x.attempt_token
        WHERE x.result_attempt_id={a}.id AND (
            billed.sim_job_id={a}.sim_job_id AND billed.outcome='failed' AND billed.finished_at IS NOT NULL
            AND billed.active_seconds=x.solver_active_seconds
            AND x.solver_active_seconds>=0 AND x.solver_active_seconds<'Infinity'::double precision
            AND x.evidence_signature ~ '^[a-f0-9]{{64}}$' AND x.budget_guard_exhausted IS FALSE
            AND x.created_at IS NOT NULL) IS NOT TRUE)""" if hub else
        f"NOT EXISTS (SELECT FROM progressive_cfd_evidence x WHERE x.result_attempt_id={a}.id)")
    return f"""{a}.status='failed' AND {a}.valid_for_polar IS FALSE AND {a}.converged IS FALSE
        AND {a}.regime='rans' AND {a}.unsteady IS FALSE AND {a}.evidence_archive_id IS NULL
        AND {a}.evidence_storage_event_id IS NULL
        AND {a}.cl IS NULL AND {a}.cd IS NULL AND {a}.cm IS NULL AND {a}.cl_cd IS NULL
        AND {a}.cl_std IS NULL AND {a}.cd_std IS NULL AND {a}.cm_std IS NULL
        AND {a}.strouhal IS NULL
        AND {a}.evidence_payload->>'failure_disposition'={failure}
        AND {a}.evidence_payload->>'error' IS NOT NULL
        AND EXISTS (SELECT FROM sim_jobs owner WHERE owner.id={a}.sim_job_id AND owner.airfoil_id={a}.airfoil_id
            AND owner.simulation_preset_revision_id IS NOT DISTINCT FROM {a}.simulation_preset_revision_id)
        AND NOT EXISTS (SELECT FROM solver_evidence_artifacts x WHERE x.result_attempt_id={a}.id)
        AND NOT EXISTS (SELECT FROM solver_evidence_archives x WHERE x.result_attempt_id={a}.id)
        AND NOT EXISTS (SELECT FROM attempt_evidence_archives x WHERE x.result_attempt_id={a}.id)
        AND NOT EXISTS (SELECT FROM force_history x WHERE x.result_attempt_id={a}.id)
        AND {accounting}
        AND NOT EXISTS (SELECT FROM result_media x WHERE x.result_attempt_id={a}.id)"""


def diagnostic_attempt_json(a):
    # These are the persisted fields of projectSignedProgressivePoint / ingest's
    # attempt projection. The original signed point is NOT the stored payload:
    # ingestion adds fidelity, warning defaults and mesh recovery provenance.
    fields = {"aoaDeg": "aoa_deg", "status": "status", "source": "source", "regime": "regime",
              "cl": "cl", "cd": "cd", "cm": "cm", "clCd": "cl_cd", "clStd": "cl_std",
              "cdStd": "cd_std", "cmStd": "cm_std", "stalled": "stalled", "unsteady": "unsteady",
              "converged": "converged", "finalResidual": "final_residual", "iterations": "iterations",
              "yPlusAvg": "y_plus_avg", "yPlusMax": "y_plus_max", "nCells": "n_cells",
              "firstOrderFallback": "first_order_fallback", "strouhal": "strouhal", "error": "error",
              "methodKey": "method_key", "engineJobId": "engine_job_id", "engineCaseSlug": "engine_case_slug",
              "evidencePayload": "evidence_payload"}
    return (f"jsonb_build_object('id',{a}.id,'projection',jsonb_build_object(" +
            ",".join(f"'{key}',{a}.{column}" for key, column in fields.items()) + ") || " +
            f"jsonb_build_object('qualityWarnings',to_jsonb({a}.quality_warnings)))")


def terminal_attempt_json(a, read_only=False):
    # Keep the original compact body and expand the established short-facts
    # protocol through its installed PostgreSQL reader, never a Python codec.
    return diagnostic_attempt_json(a) + f""" || CASE WHEN {a}.evidence_archive_id IS NULL THEN '{{}}'::jsonb
        ELSE jsonb_build_object('evidenceArchiveId',{a}.evidence_archive_id,
          'evidenceStorageEventId',{a}.evidence_storage_event_id,'historyStorage',(
          SELECT jsonb_build_object('compactText',{a}.evidence_payload::text,
            'archive',jsonb_build_object('id',ar.id,'attempt',ar.result_attempt_id,'result',ar.result_id,
              'job',ar.sim_job_id,'sourceSha256',ar.source_sha256,'sourceByteSize',ar.source_byte_size,
              'bucket',ar.bucket,'key',ar.object_key,'generation',ar.generation,'crc',ar.crc32c,
              'sha',ar.stored_sha256,'size',ar.stored_byte_size),
            'projection',attempt_evidence_expand_projection(hp.projection,
              jsonb_populate_record(NULL::public.attempt_evidence_archives,to_jsonb(ar))),
            'event',jsonb_build_object('id',ev.id,'archive',ev.archive_id,'attempt',ev.result_attempt_id,
              'action',ev.action,'completed',ev.completed))
          FROM attempt_evidence_archives ar JOIN attempt_evidence_history_projections hp
            ON hp.archive_id=ar.id AND hp.result_attempt_id=ar.result_attempt_id
          JOIN attempt_evidence_storage_events ev ON ev.id={a}.evidence_storage_event_id
            AND ev.archive_id=ar.id AND ev.result_attempt_id=ar.result_attempt_id
          WHERE ar.id={a}.evidence_archive_id AND ar.result_attempt_id={a}.id
            AND ar.result_id IS NOT DISTINCT FROM {a}.result_id AND ar.sim_job_id={a}.sim_job_id
            AND ar.verified_at IS NOT NULL AND ev.completed AND ev.action='shorten'
          {"" if read_only else "FOR SHARE OF ar,hp,ev NOWAIT"})) END"""


def released_cell_quarantine_sql(a):
    # A released-cell warning is valid only when the exact failed attempt was
    # retained as noncurrent history after the canonical cell stayed with a
    # different owner (or was released). The warning text must agree with the
    # persisted canonical row; a prefix match would strip unrelated metadata.
    return f"""EXISTS (SELECT FROM results retained
        WHERE retained.id={a}.result_id
          AND retained.current_result_attempt_id IS DISTINCT FROM {a}.id
          AND retained.sim_job_id IS DISTINCT FROM {a}.sim_job_id
          AND EXISTS (SELECT FROM unnest(COALESCE({a}.quality_warnings, ARRAY[]::text[])) warning
              WHERE warning = '{RELEASED_CELL_MARKER}: cell was ' || retained.status ||
                  CASE WHEN retained.sim_job_id IS NOT NULL THEN ' under another job'
                       ELSE ' (released)' END || ' at ingest; canonical row not changed'))"""


def released_cell_quarantine_json(a):
    return f"""CASE WHEN ({released_cell_quarantine_sql(a)}) THEN
        (SELECT jsonb_build_object('status',retained.status,
                'underAnotherJob',retained.sim_job_id IS NOT NULL)
         FROM results retained WHERE retained.id={a}.result_id)
        ELSE NULL::jsonb END"""


def v1_overlap_sql():
    # A separate, all-v1 bijection. Do not subtract min(counts), deduplicate by
    # sequence, or relax the ordinary archive path for a mixed/partial overlap.
    match = """s.sim_job_id=d.sim_job_id AND s.sequence=d.sequence
        AND s.point_content_signature=d.point_content_signature
        AND a.engine_case_slug=s.case_slug AND a.aoa_deg=s.aoa_deg"""
    return f"""j.completed_cases=(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)
        AND j.completed_cases=(SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts e WHERE e.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND ({diagnostic_attempt_sql('a', hub=True)}) IS NOT TRUE)
        AND NOT EXISTS (SELECT FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id AND (
            d.receipt->'version' IS DISTINCT FROM '1'::jsonb
            OR (SELECT count(*) FROM progressive_remote_report_sources s JOIN result_attempts a
                ON a.sim_job_id=j.id AND a.engine_job_id=j.id::text WHERE {match})<>1))
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND
            (SELECT count(*) FROM progressive_remote_diagnostic_receipts d
             JOIN progressive_remote_report_sources s ON s.sim_job_id=d.sim_job_id AND s.sequence=d.sequence
                AND s.point_content_signature=d.point_content_signature
             WHERE d.sim_job_id=j.id AND a.engine_case_slug=s.case_slug AND a.aoa_deg=s.aoa_deg)<>1)"""


def disjoint_diagnostics_sql(*, hard_solver_only=False):
    # This is not an overlap exception. No Hub calculation or CFD custody may
    # exist, and every completed case must have its own exact diagnostic source.
    # Jobs with even one Hub attempt retain the original all-v1 overlap rules.
    allowed = """d.receipt->'version'='1'::jsonb OR
             (d.receipt->'version'='2'::jsonb AND d.receipt->>'failureKind'='infrastructure')"""
    if hard_solver_only:
        allowed = "d.receipt->'version'='2'::jsonb AND d.receipt->>'failureKind'='hard_solver'"
    return f"""j.completed_cases>0
        AND j.completed_cases=(SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM results r WHERE r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM solver_evidence_artifacts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM attempt_evidence_archives a WHERE a.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts e WHERE e.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text)
        AND NOT EXISTS (SELECT FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id AND (
            ({allowed}) IS NOT TRUE
            OR (SELECT count(*) FROM progressive_remote_report_sources s WHERE s.sim_job_id=d.sim_job_id
                AND s.sequence=d.sequence AND s.point_content_signature=d.point_content_signature)<>1))"""


def terminal_failed_attempt_guard():
    """The explicit terminal-failure mode owns exactly one extra failed point.

    The normal retirement query deliberately keeps the exact completed-case
    equality below. This guard is only used by the named opt-in mode and does
    not change a job counter or admit any successful, valid, media-bearing, or
    duplicate attempt. JSON null is absence only in this predicate; the full
    signed and persisted projections still compare their original values.
    """
    return """j.total_cases>j.completed_cases
        AND (SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)=j.completed_cases+1
        AND NOT EXISTS (SELECT FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND (
            a.status IS DISTINCT FROM 'failed' OR a.valid_for_polar IS NOT FALSE
            OR a.converged IS NOT FALSE OR a.engine_job_id IS DISTINCT FROM j.id::text
            OR a.evidence_payload->>'error' IS NULL
            OR a.evidence_payload->>'steady_history' IS NOT NULL
            OR (NULLIF(a.evidence_payload->'frame_track','null'::jsonb) IS NOT NULL
                AND a.evidence_payload->'frame_track' IS DISTINCT FROM
                  '{"missing":true,"stationary":false,"periods_retained":null,"reason":"engine shipped no frame_track for a shedding URANS point"}'::jsonb)
            OR EXISTS (SELECT FROM result_media m WHERE m.result_attempt_id=a.id)
            OR EXISTS (SELECT FROM result_media_repairs t WHERE t.result_attempt_id=a.id)))"""


def terminal_report_sql(pairs, hub, *, read_only=False):
    """Read the exact immutable latest report for terminal-failed-point mode."""
    prefix = f"WITH chosen(id,signature) AS {selection(pairs)} "
    archive = """jsonb_build_object('bucket',b.bucket,'objectKey',b.object_key,'generation',b.generation,
            'mimeType',b.mime_type,'compression',b.compression,'archiveFormat',b.archive_format,
            'storedSha256',b.stored_sha256,'storedByteSize',b.stored_byte_size,'crc32c',b.crc32c,
            'memberCount',b.member_count,'firstSequence',b.first_sequence,'lastSequence',b.last_sequence,
            'sourceKind',b.source_kind,'memberKind','report','executionId',j.id::text,
            'sequence',latest.sequence,'signature',latest.content_signature,
            'reportSha256',m.report_sha256,'reportByteSize',m.report_byte_size)"""
    if hub:
        return prefix + f"""
        SELECT j.id,jsonb_build_object(
            'sequence',latest.sequence,'contentSignature',latest.content_signature,
            'member',m.report_sha256,'memberSize',m.report_byte_size,'acknowledged',true,
            'sourceKind','remote','solverId',p.registered_solver_id::text,'promiseId',p.id::text,
            'assignmentSignature',c.signature,'envelope',d.envelope,'archiveIdentity',{archive},
            'jobTotalCases',j.total_cases,
            'dbStatus',jsonb_build_object('jobId',j.id::text,'status',j.status,'engineState',j.engine_state,
                'completedCases',j.completed_cases,'totalCases',j.total_cases),
            'report',resolve_progressive_report(to_jsonb(latest)))
        FROM chosen c JOIN sim_jobs j ON j.id=c.id
        JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id AND d.content_signature=c.signature
        JOIN sync_sweep_promises p ON p.id=d.promise_id
        JOIN LATERAL (SELECT r.* FROM progressive_remote_reports r
            WHERE r.sim_job_id=j.id ORDER BY r.sequence DESC LIMIT 1) latest ON true
        JOIN progressive_report_archive_bundles b ON b.id=latest.archive_bundle_id
            AND b.sim_job_id=j.id AND b.source_kind='remote' AND b.verified_at IS NOT NULL
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.source_kind='remote'
            AND m.sim_job_id=j.id AND m.member_kind='report' AND m.sequence=latest.sequence
            AND m.content_signature=latest.content_signature
        WHERE latest.archived_at IS NOT NULL
          AND latest.report->>'executionId'=j.id::text
          AND latest.report->>'assignmentSignature'=c.signature
          AND b.compression='gzip' AND b.archive_format='jsonl'
        ORDER BY j.id {"" if read_only else "FOR SHARE OF j,latest,b,m NOWAIT"}"""
    return prefix + f"""
        SELECT j.id,jsonb_build_object(
            'sequence',latest.sequence,'contentSignature',latest.content_signature,
            'member',m.report_sha256,'memberSize',m.report_byte_size,
            'acknowledged',latest.acknowledged_at IS NOT NULL,'sourceKind','worker',
            'solverId',p.registered_solver_id::text,'promiseId',p.id::text,
            'assignmentSignature',c.signature,'envelope',j.request_payload->'remoteProgressiveExecution',
            'archiveIdentity',{archive},'jobTotalCases',j.total_cases,
            'dbStatus',jsonb_build_object('jobId',j.id::text,'status',j.status,'engineState',j.engine_state,
                'completedCases',j.completed_cases,'totalCases',j.total_cases),
            'report',resolve_progressive_report(to_jsonb(latest)))
        FROM chosen c JOIN sim_jobs j ON j.id=c.id
        JOIN sync_sweep_promises p ON p.id=(j.request_payload->>'syncPromiseId')::uuid
        JOIN LATERAL (SELECT w.* FROM progressive_worker_reports w
            WHERE w.sim_job_id=j.id ORDER BY w.sequence DESC LIMIT 1) latest ON true
        JOIN progressive_report_archive_bundles b ON b.id=latest.archive_bundle_id
            AND b.sim_job_id=j.id AND b.source_kind='worker' AND b.verified_at IS NOT NULL
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.source_kind='worker'
            AND m.sim_job_id=j.id AND m.member_kind='report' AND m.sequence=latest.sequence
            AND m.content_signature=latest.content_signature
        WHERE latest.acknowledged_at IS NOT NULL
          AND latest.assignment_signature=c.signature
          AND latest.report->>'executionId'=j.id::text
          AND b.compression='gzip' AND b.archive_format='jsonl'
        ORDER BY j.id {"" if read_only else "FOR SHARE OF j,latest,b,m NOWAIT"}"""


def terminal_failed_report_summary(proof):
    require(type(proof) is dict and type(proof.get("archiveIdentity")) is dict,
            "terminal report proof")
    archive = proof["archiveIdentity"]
    return {"sequence": proof.get("sequence"), "contentSignature": proof.get("contentSignature"),
            "member": proof.get("member"), "memberSize": proof.get("memberSize"),
            "sourceKind": proof.get("sourceKind"), "archiveSha256": archive.get("storedSha256"),
            "archiveByteSize": archive.get("storedByteSize"),
            "reportSha256": archive.get("reportSha256"), "reportByteSize": archive.get("reportByteSize")}


def _finite_terminal_number(value):
    return type(value) in (int, float) and not isinstance(value, bool) and math.isfinite(value)


def _validate_terminal_force_history(history):
    require(type(history) is dict and set(history) <= TERMINAL_FORCE_HISTORY_KEYS,
            "terminal force history keys")
    for key in ("t", "cl", "cd", "cm"):
        require(type(history.get(key)) is list and 0 < len(history[key]) <= TERMINAL_HISTORY_MAX_SAMPLES
                and all(_finite_terminal_number(value) for value in history[key]),
                "terminal force history samples")
    length = len(history["t"])
    require(all(len(history[key]) == length for key in ("cl", "cd", "cm"))
            and all(history["t"][index + 1] > history["t"][index] for index in range(length - 1)),
            "terminal force history alignment")
    for key, value in history.items():
        if key in ("t", "cl", "cd", "cm"):
            continue
        if key == "samples":
            require(type(value) is int and 0 < value <= TERMINAL_HISTORY_SOURCE_SAMPLE_CAP
                    and value >= length, "terminal force history sample count")
        elif value is not None:
            require(_finite_terminal_number(value) and value >= 0, "terminal force history scalar")


def _validate_terminal_point_shape(attempt):
    require(type(attempt) is dict, "terminal failed point")
    for key in ("solver_active_seconds", "cl", "cd", "cm", "cl_cd", "cl_std", "cd_std", "cm_std",
                "strouhal", "final_residual", "y_plus_avg", "y_plus_max", "n_cells"):
        if attempt.get(key) is not None:
            require(_finite_terminal_number(attempt[key]), "terminal failed point numeric field")
    history = attempt.get("force_history")
    if history is not None:
        _validate_terminal_force_history(history)
    frame = attempt.get("frame_track")
    require(frame is None or (type(frame) is dict and frame == MISSING_FRAME_TRACK),
            "terminal frame marker")
    require(not attempt.get("images") and not attempt.get("mean_images") and not attempt.get("video"),
            "terminal point has output or media")


def _terminal_redundant_points(polar):
    require(type(polar) is dict and type(polar.get("points")) is list
            and type(polar.get("attempts")) is list, "terminal report point shape")
    seen = set()
    for point in polar["points"]:
        require(type(point) is dict and point.get("converged") is False
                and type(point.get("error")) is str and point["error"], "terminal redundant point is productive")
        _validate_terminal_point_shape(point)
        body = encode(point)
        matches = [index for index, attempt in enumerate(polar["attempts"]) if encode(attempt) == body]
        require(len(matches) == 1 and matches[0] not in seen, "terminal redundant point differs from failed attempt")
        seen.add(matches[0])


def _compare_terminal_db_projection(attempt, point):
    stored = point.get("attempt", {}).get("projection") if type(point.get("attempt")) is dict else None
    if stored is None:
        return
    require(type(stored) is dict and type(stored.get("evidencePayload")) is dict,
            "terminal attempt projection missing")
    fields = {"aoa_deg": "aoaDeg", "status": "status", "source": "source", "regime": "regime",
              "cl": "cl", "cd": "cd", "cm": "cm", "cl_cd": "clCd", "cl_std": "clStd",
              "cd_std": "cdStd", "cm_std": "cmStd", "stalled": "stalled", "unsteady": "unsteady",
              "converged": "converged", "final_residual": "finalResidual", "iterations": "iterations",
              "y_plus_avg": "yPlusAvg", "y_plus_max": "yPlusMax", "n_cells": "nCells",
              "first_order_fallback": "firstOrderFallback", "strouhal": "strouhal",
              "method_key": "methodKey", "engine_case_slug": "engineCaseSlug"}
    for source_key, stored_key in fields.items():
        if source_key in attempt:
            require(same_json(attempt[source_key], stored.get(stored_key)),
                    "terminal original projection differs")
    payload = stored["evidencePayload"]
    if "force_history" in attempt:
        require(same_json(attempt["force_history"], payload.get("force_history")),
                "terminal force history projection differs")
    if "frame_track" in attempt:
        # frameTrackForPoint turns a shedding point's absent/null track into
        # this exact missing marker. Keep the signed point unchanged and still
        # require the production JS projection to match both complete DB rows.
        frame = attempt["frame_track"]
        if frame is None and attempt.get("unsteady") is True:
            frame = MISSING_FRAME_TRACK
        require(same_json(frame, payload.get("frame_track")),
                "terminal frame projection differs")
    for key in ("failure_disposition", "error", "fidelity", "continuation_transient_subdir"):
        if key in attempt and key in payload:
            require(same_json(attempt[key], payload[key]), "terminal payload projection differs")


def _validate_terminal_report_receipt(job, proof, completed, total):
    require(type(proof) is dict and proof.get("acknowledged") is True
            and type(proof.get("sequence")) is int and proof["sequence"] > 0
            and SHA.fullmatch(proof.get("contentSignature", ""))
            and SHA.fullmatch(proof.get("member", "")) and type(proof.get("memberSize")) is int
            and proof["memberSize"] > 0 and type(proof.get("jobTotalCases")) is int
            and proof["jobTotalCases"] == total and total > completed, "terminal report receipt")
    archive = proof.get("archiveIdentity")
    require(type(archive) is dict and archive.get("executionId") == job
            and archive.get("sequence") == proof["sequence"]
            and archive.get("signature") == proof["contentSignature"]
            and archive.get("sourceKind") == proof.get("sourceKind")
            and archive.get("memberKind") == "report"
            and SHA.fullmatch(archive.get("storedSha256", ""))
            and type(archive.get("storedByteSize")) is int and archive["storedByteSize"] > 0
            and SHA.fullmatch(archive.get("reportSha256", ""))
            and type(archive.get("reportByteSize")) is int and archive["reportByteSize"] > 0,
            "terminal report archive identity")


def _validate_closed_terminal_status(status):
    require(set(status) in (CLOSED_TERMINAL_STATUS_KEYS, CLOSED_TERMINAL_STATUS_KEYS | {"message"}),
            "terminal closed snapshot fields")
    require(status["phase"] == "cancelled" and type(status["active_pids"]) is list
            and status["active_pids"] == [] and type(status["cpu_tokens_waiting"]) is int
            and status["cpu_tokens_waiting"] == 0 and type(status["cpu_tokens_held"]) is int
            and status["cpu_tokens_held"] in (2, 4) and status["active_solver"] in (None, "rhoPimpleFoam"),
            "terminal closed snapshot activity")
    for key in ("task_id", "queued_at", "started_at", "updated_at", "phase_started_at", "last_progress_at",
                "active_case_slug", "message"):
        value = status.get(key)
        require(value is None or type(value) is str, "terminal closed snapshot text")
    require(status["active_aoa_deg"] is None or _finite_terminal_number(status["active_aoa_deg"]),
            "terminal closed snapshot angle")
    require(type(status["mesh_recovery_version"]) is int and status["mesh_recovery_version"] >= 0
            and all(status[key] is None for key in (
                "failure_disposition", "continuation_failure_kind", "solver_budget_error")),
            "terminal closed snapshot disposition")
    engine, requested = status["engine"], status["requested_engine"]
    identity = {"family", "distribution", "version", "numerics_revision", "adapter_contract_version"}
    require(type(engine) is dict and type(requested) is dict and set(requested) == identity
            and identity <= set(engine) and same_json({key: engine[key] for key in identity}, requested)
            and type(status["execution_pool"]) is str and bool(status["execution_pool"])
            and status["execution_pool"] == status["requested_execution_pool"],
            "terminal closed snapshot engine")


def validate_terminal_failed_header(job, proof, completed, total):
    """Bind only the exact compact archived header and current DB status."""
    _validate_terminal_report_receipt(job, proof, completed, total)
    header = proof.get("report")
    require(type(header) is dict and set(header) == COMPACT_TERMINAL_HEADER_KEYS,
            "terminal compact header")
    require(header["archivedReport"] is True and header["version"] == 1
            and header["executionId"] == job and header["sequence"] == proof["sequence"]
            and header["assignmentSignature"] == proof.get("assignmentSignature")
            and header["solverId"] == proof.get("solverId")
            and header["promiseId"] == proof.get("promiseId")
            and header["result"] == {"state": "cancelled"}, "terminal compact header identity")
    status = header["status"]
    require(type(status) is dict and {"job_id", "state", "total_cases", "completed_cases"} <= set(status)
            and status["job_id"] == job and status["state"] == "cancelled"
            and type(status["total_cases"]) is int and status["total_cases"] == total
            and type(status["completed_cases"]) is int and status["completed_cases"] == completed,
            "terminal compact header status")
    if not set(status) <= COMPACT_TERMINAL_STATUS_KEYS:
        _validate_closed_terminal_status(status)
    stop = header["stopProof"]
    require(type(stop) is dict and stop.get("job_id") == job, "terminal compact stop proof")
    if not set(status) <= COMPACT_TERMINAL_STATUS_KEYS:
        require(type(stop.get("version")) is int and stop["version"] == 1
                and all(stop.get(key) is True for key in (
                    "execution_stopped", "producer_stopped", "namespace_verified"))
                and stop.get("remaining") == [] and stop.get("error") is None
                and stop.get("fence") in ("cancel_marker", "terminal_result")
                and stop.get("ownership_basis") in (None, "recorded_execution_namespace")
                and type(stop.get("observed_at")) is str and bool(stop["observed_at"]),
                "terminal closed snapshot stop proof")
    db_status = proof.get("dbStatus")
    require(type(db_status) is dict and set(db_status) == {
        "jobId", "status", "engineState", "completedCases", "totalCases"
    } and db_status["jobId"] == job and db_status["status"] == "cancelled"
            and db_status["engineState"] == "cancelled"
            and db_status["completedCases"] == completed and db_status["totalCases"] == total,
            "terminal DB status")
    return terminal_failed_report_summary(proof)


def validate_terminal_failed_report(job, points, proof, completed, total, *, full_report=None):
    """Bind the complete authenticated report before local retirement.

    A compact DB header may bind identity and status, but it can never satisfy
    this function without the full report read from the immutable archive.
    """
    if full_report is None:
        _validate_terminal_report_receipt(job, proof, completed, total)
        report = proof.get("report") if type(proof) is dict else None
        require(type(report) is dict and report.get("archivedReport") is not True
                and type(report.get("result")) is dict
                and type(report["result"].get("polars")) is list,
                "terminal full report missing")
    else:
        validate_terminal_failed_header(job, proof, completed, total)
        report = full_report
        require(type(report) is dict and report.get("archivedReport") is not True
                and report.get("sequence") == proof["sequence"]
                and report.get("executionId") == job
                and report.get("assignmentSignature") == proof.get("assignmentSignature")
                and report.get("solverId") == proof.get("solverId")
                and report.get("promiseId") == proof.get("promiseId"),
                "terminal full report identity")
        # Current compaction retains the entire status except these two large
        # blocks. Compare every retained value, including message and stale CPU
        # metadata; the signed stop proof and live runtime checks own liveness.
        signed_status = report.get("status")
        require(type(signed_status) is dict and same_json(
            proof["report"]["status"], {key: value for key, value in signed_status.items()
                                      if key not in ("solver_budget_progress", "scheduling")}),
            "terminal compact status differs from signed report")
        require(same_json(proof["report"]["stopProof"], report.get("stopProof")),
                "terminal compact stop differs from signed report")
    require(type(report) is dict and report.get("executionId") == job, "terminal report identity")
    status = report.get("status")
    require(type(status) is dict and status.get("job_id") == job and status.get("state") == "cancelled"
            and type(status.get("total_cases")) is int and status["total_cases"] == total
            and type(status.get("completed_cases")) is int and status["completed_cases"] == completed,
            "terminal report counters")
    result = report.get("result")
    require(type(result) is dict and result.get("job_id") == job and result.get("state") == "cancelled",
            "terminal report result")
    polars = result.get("polars")
    require(type(polars) is list and polars, "terminal report polars")
    attempts = []
    for polar in polars:
        _terminal_redundant_points(polar)
        attempts.extend(polar["attempts"])
    point_values = list(points.values()) if type(points) is dict else points
    expected = {(p["case"], p["alpha"]): p for p in point_values}
    require(len(attempts) == len(point_values) == completed + 1, "terminal report point count")
    seen = set()
    for attempt in attempts:
        require(type(attempt) is dict and type(attempt.get("case_slug")) is str
                and "aoa_deg" in attempt and attempt.get("method_key") is not None
                and attempt.get("converged") is False and type(attempt.get("error")) is str
                and attempt["error"], "terminal failed point")
        key = (attempt["case_slug"], attempt["aoa_deg"])
        require(key in expected and key not in seen and attempt["method_key"] == expected[key]["method"],
                "terminal report point identity")
        seen.add(key)
        _validate_terminal_point_shape(attempt)
        _compare_terminal_db_projection(attempt, expected[key])
    require(seen == set(expected), "terminal report point membership")
    return terminal_failed_report_summary(proof)


def terminal_rehydrated_rows(job, hub, worker, cloud, query):
    """Restore only four proved force arrays into copies; retain both stored bodies."""
    rows = json.loads(encode([hub, worker]))
    entries = cloud.get("projections")
    require(type(entries) is list and len(entries) == 2
            and [entry.get("sourceKind") for entry in entries] == ["remote", "worker"],
            "terminal normalized projections missing")
    reports = cloud.get("reports")
    require(type(reports) is list and len(reports) == 2 and same_json(reports[0], reports[1]),
            "terminal full reports differ between hosts")
    for row, entry in zip(rows, entries):
        reported = {(p["case"], p["alpha"]): p for p in entry["points"]}
        require(len(reported) == len(entry["points"]) == len(row[3])
                and set(reported) == {(p["case"], p["alpha"]) for p in row[3]},
                "terminal normalized projection membership")
        for point in row[3]:
            item = reported[(point["case"], point["alpha"])]
            stored = point["attempt"]["projection"]
            candidate = item["projection"]
            if same_json(stored["evidencePayload"], candidate["evidencePayload"]):
                continue
            _validate_terminal_point_shape(item["point"])
            original = stored["evidencePayload"]
            full = candidate["evidencePayload"]
            history = full.get("force_history")
            require(type(original.get("force_history")) is dict and type(history) is dict
                    and all(key not in original["force_history"] for key in ("t", "cl", "cd", "cm")),
                    "terminal compact force arrays differ")
            _validate_terminal_force_history(history)
            restored = json.loads(encode(original))
            restored["force_history"].update({key: history[key] for key in ("t", "cl", "cd", "cm")})
            require(same_json(restored, full), "terminal compact force metadata differs")
            storage = point["attempt"].get("historyStorage")
            require(type(storage) is dict and type(storage.get("archive")) is dict
                    and type(storage.get("projection")) is dict and type(storage.get("event")) is dict,
                    "terminal force history storage proof missing")
            ar, projection, event = storage["archive"], storage["projection"], storage["event"]
            require(all(type(ar.get(key)) is str and UUID.fullmatch(ar[key]) for key in ("id", "attempt"))
                    and type(ar.get("sourceSha256")) is str and SHA.fullmatch(ar["sourceSha256"])
                    and type(ar.get("sourceByteSize")) is int and 0 < ar["sourceByteSize"] <= 33554432,
                    "terminal force history archive identity")
            require(ar["attempt"] == event["attempt"] == projection["attemptId"] == point["attempt"]["id"]
                    and ar["id"] == event["archive"] == projection["archiveId"] == point["attempt"]["evidenceArchiveId"]
                    and event["id"] == point["attempt"]["evidenceStorageEventId"]
                    and event["action"] == "shorten" and event["completed"] is True and ar["job"] == job
                    and ar["result"] == point.get("result", point["rid"])
                    and type(projection["version"]) is int and projection["version"] == 1
                    and projection["sourceSha256"] == ar["sourceSha256"]
                    and projection["sourceByteSize"] == ar["sourceByteSize"]
                    and projection["removedPaths"] == [["force_history", key] for key in ("t", "cl", "cd", "cm")]
                    and type(storage["compactText"]) is str and same_json(json.loads(storage["compactText"]), original)
                    and hashlib.sha256(storage["compactText"].encode()).hexdigest() == projection["compactSha256"],
                    "terminal force history storage identity differs")
            require(query is not None, "terminal force history roundtrip unavailable")
            # Reconstruct the exact archived PostgreSQL body, not merely its
            # four leaves. make_projection authenticates every original fact.
            sql = f"""WITH full_body AS (SELECT {diagnostic_json_literal(restored)} AS body)
                SELECT coalesce(attempt_evidence_compact(body)={diagnostic_json_literal(original)}
                  AND attempt_evidence_compact(body)::text={diagnostic_json_literal(storage['compactText'])}#>>'{{}}'
                  AND encode(sha256(convert_to(body::text,'UTF8')),'hex')='{ar['sourceSha256']}'
                  AND octet_length(body::text)={int(ar['sourceByteSize'])}
                  AND attempt_evidence_make_projection(body,'{ar['attempt']}'::uuid,'{ar['id']}'::uuid)
                    ={diagnostic_json_literal(projection)},false)::text FROM full_body"""
            require(query(sql) == ["true"], "terminal force history exact roundtrip differs")
            point["attempt"]["storedProjection"] = json.loads(encode(stored))
            stored["evidencePayload"] = restored
    compare_terminal_failed_projections(job, rows[0], rows[1], cloud)
    return rows


def compare_terminal_failed_projections(job, hub, worker, cloud):
    entries = cloud.get("projections") if type(cloud) is dict else None
    require(type(entries) is list and len(entries) == 2
            and {entry.get("sourceKind") for entry in entries} == {"remote", "worker"},
            "terminal normalized projections missing")
    reports = cloud.get("reports") if type(cloud) is dict else None
    require(type(reports) is list and len(reports) == 2 and same_json(reports[0], reports[1]),
            "terminal full reports differ between hosts")
    db_points = {"remote": {(p["case"], p["alpha"]): p for p in hub[3]},
                 "worker": {(p["case"], p["alpha"]): p for p in worker[3]}}
    normalized = []
    for entry in sorted(entries, key=lambda value: value["sourceKind"]):
        expected = db_points[entry["sourceKind"]]
        reported = {(p["case"], p["alpha"]): p for p in entry.get("points", [])}
        require(set(reported) == set(expected), "terminal normalized projection membership")
        for key, item in reported.items():
            projection = item.get("projection")
            stored = expected[key].get("attempt", {}).get("projection")
            require(type(projection) is dict and type(stored) is dict
                    and set(stored) <= set(projection)
                    and all(same_json(stored[name], projection[name]) for name in stored),
                    "terminal normalized projection differs")
            require(projection.get("engineJobId") == job and projection.get("engineCaseSlug") == key[0]
                    and projection.get("aoaDeg") == key[1], "terminal normalized projection identity")
        normalized.append(entry["points"])
    require(same_json(normalized[0], normalized[1]), "terminal normalized host projections differ")


def compare_terminal_failed(job, hub, worker, cloud=None):
    """Require both hosts to expose the same latest cancelled report identity."""
    require(len(hub) > 5 and len(worker) > 5 and hub[5] and worker[5],
            "terminal report missing")
    left, right = hub[5], worker[5]
    require(left["sequence"] == right["sequence"]
            and left["contentSignature"] == right["contentSignature"]
            and left["member"] == right["member"] and left["memberSize"] == right["memberSize"]
            and same_json(left["report"], right["report"]), "terminal report differs between hosts")
    require(left["sourceKind"] == "remote" and right["sourceKind"] == "worker",
            "terminal report source differs")
    if cloud is not None:
        compare_terminal_failed_projections(job, hub, worker, cloud)
    summary = terminal_failed_report_summary(left)
    return {"hub": summary, "worker": terminal_failed_report_summary(right),
            "sequence": left["sequence"], "contentSignature": left["contentSignature"],
            "reportSha256": summary["reportSha256"], "reportByteSize": summary["reportByteSize"]}


def locked_sql(pairs, hub, *, interrupted_package=None, retirement_plan=None, terminal_failed=False, read_only=False):
    # Terminal jobs are allowed to keep their already delivered attempts.
    # An expired/cancelled promise alone is never permission to discard work.
    require(not (terminal_failed and (interrupted_package is not None or retirement_plan is not None)),
            "terminal failed mode cannot replay another retirement mode")
    require(not read_only or terminal_failed, "read-only discovery requires terminal failed mode")
    interrupted = interrupted_binding(pairs, interrupted_package) if interrupted_package is not None else None
    require(retirement_plan is None or (not hub and interrupted is not None and type(retirement_plan) is str
            and SHA.fullmatch(retirement_plan)), "invalid interrupted replay")
    retired_key = "'workerRetirement'," if retirement_plan is None else ""
    if hub:
        joins = """JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=d.promise_id"""
        status = ("j.status='cancelled' AND j.engine_state='cancelled'" if terminal_failed else
                  "((j.status='cancelled' AND j.engine_state='cancelled') OR (j.status='failed' AND j.engine_state='failed'))")
        role = f"""j.campaign_id='{N["CAMPAIGN"]}' AND d.solver_id='{N["SOLVER"]}'
            AND d.content_signature=c.signature AND d.envelope#>>'{{scope,executionId}}'=j.id::text
            AND d.envelope#>>'{{scope,generationId}}'='{GENERATION}'
            AND d.envelope#>>'{{scope,epochId}}'='{N["CURRENT"]}'
            AND EXISTS (SELECT FROM calculation_epochs WHERE current AND id='{N["CURRENT"]}')
            AND EXISTS (SELECT FROM progressive_generations WHERE id='{GENERATION}'
                AND epoch_id='{N["CURRENT"]}' AND campaign_id=j.campaign_id AND status='active' AND NOT benchmark_only)
            AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text AND
                (u.claim_expires_at>now() OR u.state<>'bound' OR u.revoked_at IS NOT NULL))"""
    else:
        joins = """JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
            JOIN sync_sweep_promises p ON p.id=(j.request_payload->>'syncPromiseId')::uuid"""
        status = ("j.status='cancelled' AND j.engine_state='cancelled'" if terminal_failed else
                  "j.status='cancelled' AND j.engine_state IN ('cancelled','failed')")
        role = f"""i.assignment_signature=c.signature AND j.request_payload->>'remoteSolver'='true'
            AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION}'
            AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{N["CURRENT"]}'
            AND NOT COALESCE(j.strip_report ?| ARRAY[{retired_key}'historicalRawFiles','terminalRanks',
                    'postCloseRanks','closedProcessorFileRead'],false)
            AND (NOT COALESCE(j.strip_report?'closedProgressiveSiblingFiles',false) OR
                 (j.engine_state='cancelled' AND j.strip_report#>>'{{closedProgressiveSiblingFiles,complete}}'='true'
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,outcome}}'='signed-sibling-working-files'
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,preservedSolver,linkedContinuation}}' IS NULL
                  AND j.strip_report#>>'{{closedProgressiveSiblingFiles,verifiedArchives}}'=j.completed_cases::text))
            AND (SELECT count(*) FROM progressive_worker_reports t WHERE t.sim_job_id=j.id
                AND t.stopped_engine_job_id=j.id::text AND t.assignment_signature=c.signature)=1
            AND NOT EXISTS (SELECT FROM progressive_worker_reports t WHERE t.sim_job_id=j.id AND
                (t.acknowledged_at IS NULL OR t.assignment_signature IS DISTINCT FROM c.signature))
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_deliveries t WHERE t.sim_job_id=j.id
                AND t.claim_expires_at>now())
            AND NOT EXISTS (SELECT FROM progressive_worker_archive_reclaims t WHERE t.sim_job_id=j.id AND
                (t.completed_at IS NULL OR t.claim_expires_at>now()))"""
    if retirement_plan is not None:
        role += f""" AND (NOT COALESCE(j.strip_report?'workerRetirement',false) OR
            (j.strip_report#>>'{{workerRetirement,plan}}'='{retirement_plan}'
             AND j.strip_report#>>'{{workerRetirement,job}}'=j.id::text
             AND j.strip_report#>>'{{workerRetirement,basis}}'='{RELEASE}'
             AND j.strip_report#>>'{{workerRetirement,status}}'='removed'
             AND j.strip_report#>>'{{workerRetirement,state}}'='removed'))"""
    if not terminal_failed:
        terminal_strip = "true"
    elif hub:
        # The closed-progressive receipt belongs to the HZ owner. Hub has no
        # copy of it; admit only the unstripped Hub row with no alternate
        # retention receipt that could authorize a different mode.
        terminal_strip = """NOT COALESCE(j.strip_report ?| ARRAY[
            'closedProgressiveFiles','closedProgressiveSiblingFiles','closedWorkingFileRead',
            'historicalRawFiles','terminalRanks','postCloseRanks','closedProcessorFileRead',
            'closedProgressiveScan','workerRetirement'],false)"""
    else:
        terminal_strip = f"""j.strip_report#>>'{{closedProgressiveFiles,complete}}'='true' AND
            (j.strip_report#>>'{{closedProgressiveFiles,mediaSha256}}' IS NULL OR
             j.strip_report#>>'{{closedProgressiveFiles,mediaSha256}}'='{TERMINAL_EMPTY_MEDIA_SHA256}')"""
    ref = "o.request_payload#>>'{engineRequest,continue_from,engine_job_id}'"
    count_guard = terminal_failed_attempt_guard() if terminal_failed else "j.completed_cases>0"
    if interrupted is not None:
        r = interrupted["registration"]
        # Every ordinary live/checkpoint/result/media guard below still applies.
        # Zero is admitted only for this exact acknowledged unpublished package.
        count_guard = (f"j.completed_cases={r['deliveredCaseCount']} AND j.id='{r['simJobId']}' "
                       f"AND c.signature='{r['dispatchSignature']}' AND p.id='{r['promiseId']}' "
                       "AND p.status='cancelled' AND j.engine_state='failed' "
                       + ("AND j.status='failed'" if hub else "AND j.status='cancelled'"))
    return f"""WITH chosen(id,signature) AS {selection(pairs)}
        SELECT j.id,j.engine_state,j.completed_cases,p.id,
            COALESCE(j.strip_report->'closedProgressiveSiblingFiles', 'null'::jsonb) FROM chosen c JOIN sim_jobs j ON j.id=c.id {joins}
        WHERE {status} AND {role} AND j.engine_job_id=j.id::text AND {count_guard}
        AND j."finishedAt" IS NOT NULL AND j."ingestedAt" IS NOT NULL AND j.ingest_lease_token IS NULL
        AND p.registered_solver_id='{N["SOLVER"]}' AND p.status IN ('cancelled','expired')
        AND NOT EXISTS (SELECT FROM sim_jobs o WHERE o.id<>j.id AND o.engine_job_id=j.id::text)
        AND {released_child_sql(ref)}
        AND {released_child_sql("o.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'")}
        AND {retained_checkpoint_sql() if hub else "NOT EXISTS (SELECT FROM progressive_cfd_budget_extensions x WHERE x.source_engine_job_id=j.id::text)"}
        AND NOT EXISTS (SELECT FROM progressive_historical_raw_archives x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts x WHERE x.sim_job_id=j.id AND x.outcome='running')
        AND NOT EXISTS (SELECT FROM solver_evidence_incomplete_quarantines x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM solver_evidence_orphan_quarantines x WHERE x.sim_job_id=j.id)
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.engine_job_id=j.id::text AND a.sim_job_id IS DISTINCT FROM j.id)
        AND ({terminal_strip})
        AND NOT EXISTS (SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND (
             a.engine_job_id IS DISTINCT FROM j.id::text OR a.status IS DISTINCT FROM 'failed'
             OR a.valid_for_polar IS NOT FALSE OR EXISTS (SELECT FROM result_media m WHERE m.result_attempt_id=a.id)
             OR EXISTS (SELECT FROM result_media_repairs t WHERE t.result_attempt_id=a.id AND t.completed_at IS NULL)))
        AND ((j.completed_cases=(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)
            {"+ (SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=j.id) OR (" + v1_overlap_sql() + ")" if hub else ""})
            {"OR ((SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)=j.completed_cases+1)" if terminal_failed else ""})
        ORDER BY j.id {"" if read_only else "FOR UPDATE OF j SKIP LOCKED"}"""


def points_sql(pairs, hub, terminal_failed=False, *, read_only=False, historical_aliases=False):
    require(not (historical_aliases and terminal_failed), "historical alias and failed point modes conflict")
    require(not read_only or terminal_failed, "read-only discovery requires terminal failed mode")
    prefix = f"WITH chosen(id,signature) AS {selection(pairs)} "
    attempt_projection = ", 'attempt',(" + terminal_attempt_json("a", read_only) + ")" if terminal_failed else ""
    if hub:
        inline_history = ("a.evidence_payload->>'steady_history' IS NULL" if terminal_failed else
            "COALESCE(a.evidence_payload->>'force_history',a.evidence_payload->>'steady_history') IS NULL")
        return prefix + f"""
        SELECT a.sim_job_id,jsonb_build_object(
            'id',a.id,'remote',r.remote_result_attempt_id,'rid',r.remote_result_id,'seq',r.sequence,
            'point',r.point_content_signature,'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
            'upload',u.id,'archive',s.id,'artifact',s.source_artifact_id,'result',a.result_id,
            'bucket',u.bucket,'key',u.object_key,'generation',u.generation,'crc',u.crc32c,
            'size',u.stored_byte_size,'sha',u.stored_sha256,'tarSize',u.tar_byte_size,'tarSha',u.tar_sha256,
            'manifest',u.manifest_sha256,'manifestSize',u.manifest_byte_size,'members',u.bundled_file_count,
            'history',CASE WHEN h.id IS NULL THEN NULL ELSE jsonb_build_object(
                'bucket',h.bucket,'key',h.object_key,'generation',h.generation,'crc',h.crc32c,
                'size',h.stored_byte_size,'sha',h.stored_sha256) END{attempt_projection})
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_remote_evidence_receipts r ON r.sim_job_id=c.id AND r.result_attempt_id=a.id
        JOIN progressive_remote_dispatches d ON d.sim_job_id=c.id
        JOIN sync_brokered_evidence_uploads u ON u.engine_job_id=c.id::text AND u.canonical_result_attempt_id=a.id
            AND u.promise_id=d.promise_id AND u.solver_id=d.solver_id AND u.engine_case_slug=a.engine_case_slug
            AND u.remote_result_attempt_id::text=r.remote_result_attempt_id::text AND u.aoa_deg=a.aoa_deg
            AND u.remote_result_id::text=r.remote_result_id::text AND u.canonical_result_id=a.result_id
        JOIN solver_evidence_archives s ON s.result_attempt_id=a.id AND s.source_artifact_id=u.canonical_artifact_id
            AND s.state='current' AND s.superseded_by_archive_id IS NULL
        JOIN solver_evidence_blobs b ON b.id=s.blob_id AND b.bucket=u.bucket AND b.object_key=u.object_key
            AND b.generation=u.generation AND b.crc32c=u.crc32c AND b.sha256=u.stored_sha256
            AND b.byte_size=u.stored_byte_size AND b.backend='gcs' AND b.compression='zstd'
            AND b.uncompressed_tar_sha256=u.tar_sha256 AND b.uncompressed_tar_byte_size=u.tar_byte_size
        LEFT JOIN attempt_evidence_archives h ON h.result_attempt_id=a.id AND h.id=a.evidence_archive_id
        WHERE u.state='bound' AND u.bound_at IS NOT NULL AND u.verified_at IS NOT NULL
            AND u.revoked_at IS NULL AND b."verifiedAt" IS NOT NULL AND a.evidence_payload IS NOT NULL
            AND ((h.verified_at IS NOT NULL AND h.sim_job_id=a.sim_job_id) OR
                 (a.evidence_archive_id IS NULL AND {inline_history} AND (a.evidence_payload->>'frame_track' IS NULL
                     OR a.evidence_payload#>>'{{frame_track,missing}}'='true')))
        ORDER BY a.sim_job_id,a.id {"" if read_only else "FOR SHARE OF a,u,s,b NOWAIT"}"""
    # Only the historical alias verifier may consider an unfinished reclaim.
    # Preserve the ordinary and terminal-failure signed projections exactly.
    alias_projection = """,
            'refs',COALESCE((SELECT jsonb_agg(jsonb_build_object(
                'id',ref.id,'localKind',ref.local_kind,'localRowId',ref.local_row_id,
                'localStorageKey',ref.local_storage_key,'resultId',ref.result_id,
                'resultAttemptId',ref.result_attempt_id,'sourceInstanceId',ref.source_instance_id,
                'remoteResultId',ref.remote_result_id,'remoteArtifactId',ref.remote_artifact_id,
                'remoteDownloadUrl',ref.remote_download_url,'remoteRenderUrl',ref.remote_render_url,
                'sha256',ref.sha256,'byteSize',ref.byte_size,'mimeType',ref.mime_type,
                'availability',ref.availability,'cachedStorageKey',ref.cached_storage_key,
                'metadata',ref.metadata) ORDER BY ref.id)
              FROM remote_asset_references ref
              WHERE ref.result_attempt_id=a.id AND ref.result_id=a.result_id), '[]'::jsonb),
            'bundles',COALESCE((SELECT jsonb_agg(jsonb_build_object(
                'id',bundle.id,'kind',bundle.kind,'storageKey',bundle.storage_key,
                'mimeType',bundle.mime_type,'sha256',bundle.sha256,'byteSize',bundle.byte_size)
                ORDER BY bundle.id)
              FROM solver_evidence_artifacts bundle
              WHERE bundle.result_attempt_id=a.id AND bundle.result_id=a.result_id
                AND bundle.kind='engine_bundle'), '[]'::jsonb),
            'reclaim',jsonb_build_object('completedAt',t.completed_at,
                'claimToken',t.claim_token,'claimExpiresAt',t.claim_expires_at,
                'reclaimedBytes',t.reclaimed_bytes)""" if historical_aliases else ""
    reclaim_guard = ("(t.claim_token IS NULL OR t.claim_expires_at<=clock_timestamp())"
                     if historical_aliases else "t.completed_at IS NOT NULL")
    return prefix + f"""
        SELECT a.sim_job_id,jsonb_build_object('remote',a.id,'rid',a.result_id,'seq',h.sequence,
            'point',h.point_content_signature,'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
            'id',h.receipt->>'resultAttemptId','upload',l.brokered_upload_id,
            'receipt',l.receipt->'receipt','hmac',l.receipt->>'receiptHmac'{attempt_projection}{alias_projection})
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_worker_hub_receipts h ON h.sim_job_id=c.id AND h.result_attempt_id=a.id
        JOIN progressive_worker_archive_receipts l ON l.sim_job_id=c.id AND l.point_content_signature=h.point_content_signature
        JOIN progressive_worker_archive_reclaims t ON t.sim_job_id=c.id AND t.point_content_signature=h.point_content_signature
        JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence=h.sequence
        WHERE {reclaim_guard} AND h.delivered_at IS NOT NULL AND l.received_at IS NOT NULL
            AND w.acknowledged_at IS NOT NULL AND w.assignment_signature=c.signature
            AND w.content_signature=l.receipt#>>'{{receipt,source,progressiveEvidence,reportContentSignature}}'
        ORDER BY a.sim_job_id,a.id {"" if read_only else "FOR SHARE OF a,h,l,t NOWAIT"}"""


@contextlib.contextmanager
def database(hub):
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
            query("SET statement_timeout='45s'; SET lock_timeout='2s'; SET jit=off; "
                  "SET idle_in_transaction_session_timeout='180s'")
            yield query
        finally:
            db.stdin.close()
            db.wait(timeout=12)



def unstaged_diagnostic_copy_sql():
    # Discovery only: the complete JSON must still match the Hub's authenticated
    # original at this exact sequence. Never infer or create an association.
    return """SELECT reported.sequence seq,reported.content_signature report,NULL::text staged,
            NULL::text member,NULL::bigint "memberSize",reported.report "reportBody",true "rawUnstaged",
            false "archivedUnlinked"
        FROM progressive_worker_reports reported
        WHERE reported.sim_job_id=c.id AND (h.receipt->'version'='1'::jsonb OR
            (h.receipt->'version'='2'::jsonb AND h.receipt->>'failureKind'='hard_solver'))
            AND reported.result_payload_hash IS NULL AND reported.archive_bundle_id IS NULL
            AND reported.archived_at IS NULL AND NOT (reported.report ? 'archivedReport')
            AND reported.acknowledged_at IS NOT NULL AND reported.assignment_signature=c.signature
            AND NOT EXISTS (SELECT FROM progressive_worker_evidence_receipts staged
                WHERE staged.sim_job_id=reported.sim_job_id AND staged.sequence=reported.sequence)
            AND NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts link
                WHERE link.sim_job_id=reported.sim_job_id AND link.sequence=reported.sequence
                    AND (link.result_attempt_id=a.id OR link.point_content_signature=h.point_content_signature))
            AND EXISTS (SELECT FROM jsonb_array_elements(reported.report#>'{result,polars}') polar,
                LATERAL jsonb_array_elements(COALESCE(polar->'points','[]'::jsonb) ||
                    COALESCE(polar->'attempts','[]'::jsonb)) point
                WHERE point->>'case_slug'=a.engine_case_slug AND point->'aoa_deg'=to_jsonb(a.aoa_deg))
        FOR SHARE OF reported NOWAIT"""


def archived_unlinked_diagnostic_copy_sql():
    # Only the explicit all-v2 hard-solver path may discover compacted copies
    # without an attempt link. Discovery is not proof of point membership:
    # compare must match every candidate to its exact authenticated original.
    return """SELECT reported.sequence seq,reported.content_signature report,staged.content_signature staged,
            member.report_sha256 member,member.report_byte_size "memberSize",
            reported.report "reportBody",false "rawUnstaged",true "archivedUnlinked"
        FROM progressive_worker_reports reported
        JOIN progressive_report_archive_bundles bundle ON bundle.id=reported.archive_bundle_id
            AND bundle.sim_job_id=reported.sim_job_id AND bundle.source_kind='worker'
            AND bundle.verified_at IS NOT NULL AND bundle.compression='gzip' AND bundle.archive_format='jsonl'
        JOIN progressive_report_archive_members member ON member.bundle_id=bundle.id
            AND member.sim_job_id=reported.sim_job_id AND member.sequence=reported.sequence
            AND member.content_signature=reported.content_signature
            AND member.source_kind='worker' AND member.member_kind='report'
        LEFT JOIN progressive_worker_evidence_receipts staged
            ON staged.sim_job_id=reported.sim_job_id AND staged.sequence=reported.sequence
        WHERE reported.sim_job_id=c.id AND h.receipt->'version'='2'::jsonb
            AND h.receipt->>'failureKind'='hard_solver'
            AND EXISTS (SELECT FROM authenticated_copies original
                WHERE original.job=reported.sim_job_id AND original.point=h.point_content_signature
                    AND original.seq=reported.sequence AND original.report=reported.content_signature)
            AND reported.archived_at IS NOT NULL AND reported.result_payload_hash IS NULL
            AND reported.report->'archivedReport'='true'::jsonb
            AND reported.acknowledged_at IS NOT NULL AND reported.assignment_signature=c.signature
            AND (staged.sequence IS NULL OR staged.content_signature=reported.content_signature)
            AND NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts link
                WHERE link.sim_job_id=reported.sim_job_id AND link.sequence=reported.sequence
                    AND (link.result_attempt_id=a.id OR link.point_content_signature=h.point_content_signature))
        FOR SHARE OF reported,bundle,member NOWAIT"""


def diagnostics_sql(pairs, hub, *, allow_unstaged_diagnostics=False, authenticated_diagnostics=None):
    """Terminal failures without coefficients get signed report receipts instead of CFD archives."""
    prefix = f"WITH chosen(id,signature) AS {selection(pairs)} "
    if allow_unstaged_diagnostics and not hub:
        originals = []
        for job, _ in pairs:
            for point in (authenticated_diagnostics or {}).get(job, [None, None, None, []])[3]:
                if point.get("unstagedHardSolver") is not True:
                    continue
                copies = diagnostic_copy_map(point.get("verified", {}).get("copies"))
                require(UUID.fullmatch(job) and SHA.fullmatch(point["point"]) and copies
                        and len(copies) <= DIAGNOSTIC_MAX_COPIES, "unproved diagnostic copy inventory")
                originals.extend({"job": job, "point": point["point"], "seq": seq, "report": copy["report"]}
                                 for seq, copy in copies.items())
        prefix = prefix.rstrip() + ", authenticated_copies AS (SELECT * FROM jsonb_to_recordset(" \
            + diagnostic_json_literal(originals) + ") AS original(job uuid,point text,seq bigint,report text)) "
    if hub:
        disjoint, hard_fields, hard_guard = disjoint_diagnostics_sql(), "", ""
        if allow_unstaged_diagnostics:
            failed_pair = """j.status='failed' AND j.engine_state='failed' AND j.completed_cases=2
                AND EXISTS (SELECT FROM progressive_remote_reports final WHERE final.sim_job_id=j.id
                    AND final.sequence=(SELECT max(latest.sequence) FROM progressive_remote_reports latest
                        WHERE latest.sim_job_id=j.id)
                    AND final.report#>>'{status,state}'='failed' AND final.report#>>'{result,state}'='failed')"""
            hard_scope = f"""((j.status='cancelled' AND j.engine_state='cancelled') OR ({failed_pair}))
                AND ({disjoint_diagnostics_sql(hard_solver_only=True)})"""
            disjoint = f"(({disjoint}) OR ({hard_scope}))"
            hard_fields = f",'unstagedHardSolver',({hard_scope})"
            hard_guard = f" AND (NOT (d.receipt->'version'='2'::jsonb AND d.receipt->>'failureKind'='hard_solver') OR ({hard_scope}))"
        return prefix + f"""
        SELECT d.sim_job_id,jsonb_build_object(
            'diagnostic',d.receipt,'point',d.point_content_signature,'seq',d.sequence,
            'report',r.content_signature,'bucket',b.bucket,'key',b.object_key,'generation',b.generation,
            'crc',b.crc32c,'size',b.stored_byte_size,'sha',b.stored_sha256,
            'member',m.report_sha256,'memberSize',m.report_byte_size,'history',NULL,
            'sourceCase',s.case_slug,'sourceAlpha',s.aoa_deg,'method',a.method_key,'envelope',dispatch.envelope,
            'archiveIdentity',jsonb_build_object('bucket',b.bucket,'objectKey',b.object_key,'generation',b.generation,
                'mimeType',b.mime_type,'compression',b.compression,'archiveFormat',b.archive_format,
                'storedSha256',b.stored_sha256,'storedByteSize',b.stored_byte_size,'crc32c',b.crc32c,
                'memberCount',b.member_count,'firstSequence',b.first_sequence,'lastSequence',b.last_sequence,
                'sourceKind','remote','memberKind','report','executionId',d.sim_job_id,'sequence',d.sequence,
                'signature',r.content_signature,'reportSha256',m.report_sha256,'reportByteSize',m.report_byte_size),
            'diagnosticOnly',({disjoint}){hard_fields},
            'copies',copies.items,
            'attempt',CASE WHEN a.id IS NOT NULL AND d.receipt->'version'='1'::jsonb THEN {diagnostic_attempt_json('a')} END)
        FROM chosen c JOIN progressive_remote_diagnostic_receipts d ON d.sim_job_id=c.id
        JOIN sim_jobs j ON j.id=c.id
        JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=c.id AND dispatch.content_signature=c.signature
        JOIN progressive_remote_report_sources s ON (s.sim_job_id,s.sequence,s.point_content_signature)=
            (d.sim_job_id,d.sequence,d.point_content_signature)
        JOIN progressive_remote_reports r ON (r.sim_job_id,r.sequence)=(c.id,d.sequence)
        LEFT JOIN LATERAL (SELECT a.* FROM result_attempts a
            WHERE d.receipt->'version'='1'::jsonb AND a.sim_job_id=c.id AND a.engine_job_id=c.id::text
              AND a.engine_case_slug=s.case_slug AND a.aoa_deg=s.aoa_deg FOR SHARE OF a NOWAIT) a ON true
        JOIN progressive_report_archive_bundles b ON b.id=r.archive_bundle_id AND b.sim_job_id=c.id
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=c.id
            AND m.sequence=r.sequence AND m.content_signature=r.content_signature
        LEFT JOIN LATERAL (SELECT count(*) n,coalesce(jsonb_agg(jsonb_build_object(
                'seq',reported.sequence,'report',reported.content_signature,
                'member',copy_member.report_sha256,'memberSize',copy_member.report_byte_size,
                'archiveIdentity',jsonb_build_object('bucket',copy_bundle.bucket,'objectKey',copy_bundle.object_key,
                    'generation',copy_bundle.generation,'mimeType',copy_bundle.mime_type,
                    'compression',copy_bundle.compression,'archiveFormat',copy_bundle.archive_format,
                    'storedSha256',copy_bundle.stored_sha256,'storedByteSize',copy_bundle.stored_byte_size,
                    'crc32c',copy_bundle.crc32c,'memberCount',copy_bundle.member_count,
                    'firstSequence',copy_bundle.first_sequence,'lastSequence',copy_bundle.last_sequence),
                'reportBody',resolve_progressive_report(to_jsonb(reported))
            ) ORDER BY reported.sequence),'[]'::jsonb) items
            FROM progressive_remote_report_sources source
            JOIN progressive_remote_reports reported ON (reported.sim_job_id,reported.sequence)=
                (source.sim_job_id,source.sequence)
            JOIN progressive_report_archive_bundles copy_bundle ON copy_bundle.id=reported.archive_bundle_id
                AND copy_bundle.sim_job_id=reported.sim_job_id
            JOIN progressive_report_archive_members copy_member ON copy_member.bundle_id=copy_bundle.id
                AND copy_member.source_kind='remote' AND copy_member.sim_job_id=reported.sim_job_id
                AND copy_member.member_kind='report' AND copy_member.sequence=reported.sequence
                AND copy_member.content_signature=reported.content_signature
            WHERE source.sim_job_id=c.id AND source.point_content_signature=d.point_content_signature
                AND copy_bundle.verified_at IS NOT NULL AND copy_bundle.source_kind='remote'
                AND copy_bundle.compression='gzip' AND copy_bundle.archive_format='jsonl'
                AND reported.archived_at IS NOT NULL
                AND reported.report->>'executionId'=c.id::text
                AND reported.report->>'assignmentSignature'=c.signature) copies ON true
        WHERE b.verified_at IS NOT NULL AND b.source_kind='remote' AND m.source_kind='remote'
          AND b.compression='gzip' AND b.archive_format='jsonl' AND m.member_kind='report'
          AND r.archived_at IS NOT NULL AND r.report->>'executionId'=c.id::text
          AND r.report->>'assignmentSignature'=c.signature
          AND d.receipt->>'kind'='retained-progressive-diagnostic'
          AND d.receipt->>'reportContentSignature'=r.content_signature
          AND d.receipt->>'pointContentSignature'=d.point_content_signature{hard_guard}
          AND (d.receipt->'version'='2'::jsonb OR (d.receipt->'version'='1'::jsonb
              AND (({v1_overlap_sql()}) OR ({disjoint_diagnostics_sql()}))))
          AND NOT EXISTS (SELECT FROM progressive_remote_evidence_receipts e
              WHERE e.sim_job_id=c.id AND e.point_content_signature=d.point_content_signature)
          AND copies.n>0 AND copies.n=(SELECT count(*) FROM progressive_remote_report_sources source
              WHERE source.sim_job_id=c.id AND source.point_content_signature=d.point_content_signature)
        ORDER BY d.sim_job_id,d.sequence,d.point_content_signature FOR SHARE OF d,r,b,m,s,dispatch NOWAIT"""
    # This branch runs against the HZ database. progressive_remote_report_sources
    # is Hub-owned inventory and is deliberately absent for a normal worker
    # execution. The worker's exact copy set is proved by its association,
    # report, and staging rows below, then compared with the Hub's returned set.
    first_association = """EXISTS (SELECT FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=c.id
            AND link.sequence=w.sequence AND link.result_attempt_id=a.id AND link.point_content_signature=h.point_content_signature)"""
    raw_copies, raw_fields, raw_count = "", "", ""
    raw_guard, report_inventory = "", ""
    infrastructure_receipt = "(h.receipt->'version'='2'::jsonb AND h.receipt->>'failureKind'='infrastructure')"
    repeated_version = f"(h.receipt->'version'='1'::jsonb OR {infrastructure_receipt})"
    hard_receipt = "(h.receipt->'version'='2'::jsonb AND h.receipt->>'failureKind'='hard_solver')"
    hard_worker_guard, hard_fields = "", ""
    linked_count = "copies.n"
    result_sequences = """(SELECT coalesce(jsonb_agg(expected.sequence
            ORDER BY expected.sequence),'[]'::jsonb) FROM progressive_worker_reports expected
            WHERE expected.sim_job_id=c.id AND (expected.result_payload_hash IS NOT NULL
                OR expected.report->'result' IS DISTINCT FROM 'null'::jsonb))"""
    infrastructure_inventory = (f" || CASE WHEN {infrastructure_receipt} THEN "
                                f"jsonb_build_object('reportSequences',{result_sequences}) ELSE '{{}}'::jsonb END")
    reported_association = """(h.sequence=w.sequence OR h.sequence=(SELECT max(link.sequence)
            FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=c.id
              AND link.result_attempt_id=a.id AND link.point_content_signature=h.point_content_signature))"""
    # A fully staged infrastructure receipt may name a middle association.
    # Keep a linked, staged, archived terminal anchor here; compare separately
    # proves the entire disjoint job and signed result-bearing report inventory.
    infrastructure_anchor = f"""{infrastructure_receipt} AND h.sequence>w.sequence
        AND EXISTS (SELECT FROM progressive_worker_reports final
            WHERE final.sim_job_id=c.id AND final.sequence>=h.sequence
                AND final.sequence=(SELECT max(latest.sequence) FROM progressive_worker_reports latest
                    WHERE latest.sim_job_id=c.id)
                AND final.stopped_engine_job_id=c.id::text
                AND final.report#>>'{{status,state}}'='failed' AND final.report#>>'{{result,state}}'='failed'
                AND EXISTS (SELECT FROM jsonb_array_elements(copies.items) proof
                    WHERE proof->'seq'=to_jsonb(final.sequence) AND proof->>'staged'=proof->>'report'))"""
    reported_association = f"({reported_association} OR ({infrastructure_anchor}))"
    if allow_unstaged_diagnostics:
        raw_copies = (" UNION ALL SELECT * FROM (" + unstaged_diagnostic_copy_sql() + ") raw"
                      " UNION ALL SELECT * FROM (" + archived_unlinked_diagnostic_copy_sql() + ") archived")
        raw_fields = ',false "rawUnstaged",false "archivedUnlinked"'
        raw_count = ',count(*) FILTER (WHERE proof."rawUnstaged" OR proof."archivedUnlinked") raw_n'
        repeated_version = f"({repeated_version} OR {hard_receipt})"
        hard_fields = f",'unstagedHardSolver',{hard_receipt}"
        linked_count = "(copies.n-copies.raw_n)"
        report_inventory = f",'reportSequences',{result_sequences}"
        infrastructure_inventory = ""
        # The receipt may name a proved middle association. Independently keep
        # the latest report as a terminal, linked, staged and archived copy of
        # this exact diagnostic. Every other link still needs its whole proof.
        raw_anchor = f"""(h.sequence>w.sequence OR ({hard_receipt} AND h.sequence=w.sequence))
            AND EXISTS (SELECT FROM progressive_worker_reports final
                WHERE final.sim_job_id=c.id AND final.sequence>=h.sequence
                    AND final.sequence=(SELECT max(latest.sequence)
                        FROM progressive_worker_reports latest WHERE latest.sim_job_id=c.id)
                    AND final.stopped_engine_job_id=c.id::text
                    AND (NOT {hard_receipt} OR NOT EXISTS (SELECT FROM sim_jobs owner
                            WHERE owner.id=c.id AND owner.engine_state='failed')
                        OR (final.report#>>'{{status,state}}'='failed' AND final.report#>>'{{result,state}}'='failed'))
                    AND EXISTS (SELECT FROM jsonb_array_elements(copies.items) proof
                        WHERE proof->'seq'=to_jsonb(final.sequence)
                            AND proof->'rawUnstaged'='false'::jsonb
                            AND proof->'archivedUnlinked'='false'::jsonb))"""
        raw_guard = f" AND ((copies.raw_n=0 AND NOT {hard_receipt}) OR ({raw_anchor}))"
        reported_association = f"""({reported_association} OR
            (({repeated_version}) AND (copies.raw_n>0 OR {hard_receipt}) AND ({raw_anchor})))"""
        first_association = f"""({first_association} OR (({raw_anchor})
            AND EXISTS (SELECT FROM jsonb_array_elements(copies.items) proof
                WHERE proof->'seq'=to_jsonb(w.sequence)
                    AND (proof->'rawUnstaged'='true'::jsonb OR proof->'archivedUnlinked'='true'::jsonb))))"""
    copies_complete = f"""copies.n>0 AND {linked_count}=(SELECT count(*) FROM progressive_worker_evidence_attempts link
            WHERE link.sim_job_id=c.id AND (link.result_attempt_id=a.id
              OR link.point_content_signature=h.point_content_signature))
        AND NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts link
            WHERE link.sim_job_id=c.id AND
              ((link.result_attempt_id=a.id AND link.point_content_signature IS DISTINCT FROM h.point_content_signature)
               OR (link.point_content_signature=h.point_content_signature AND link.result_attempt_id IS DISTINCT FROM a.id)))
        AND h.sequence>=w.sequence
        AND {reported_association}
        AND EXISTS (SELECT FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=c.id
            AND link.sequence=h.sequence AND link.result_attempt_id=a.id AND link.point_content_signature=h.point_content_signature)
        AND {first_association}{raw_guard}"""
    worker_associations_complete = f"""NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts link
            WHERE link.sim_job_id=c.id AND
              ((link.result_attempt_id=a.id AND link.point_content_signature IS DISTINCT FROM h.point_content_signature)
               OR (link.point_content_signature=h.point_content_signature AND link.result_attempt_id IS DISTINCT FROM a.id)))
        AND NOT EXISTS (SELECT FROM progressive_worker_evidence_attempts link
            JOIN progressive_worker_reports expected
              ON expected.sim_job_id=link.sim_job_id AND expected.sequence=link.sequence
            LEFT JOIN progressive_worker_evidence_receipts staged
              ON staged.sim_job_id=link.sim_job_id AND staged.sequence=link.sequence
            WHERE link.sim_job_id=c.id AND link.result_attempt_id=a.id
              AND link.point_content_signature=h.point_content_signature
              AND staged.content_signature IS DISTINCT FROM expected.content_signature)
        AND EXISTS (SELECT FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=c.id
            AND link.sequence=h.sequence AND link.result_attempt_id=a.id AND link.point_content_signature=h.point_content_signature)
        AND {first_association}"""
    v1_candidate = diagnostic_attempt_sql('a', failure="CASE WHEN h.receipt->'version'='1'::jsonb "
                                           "THEN 'material_domain' ELSE h.receipt->>'failureKind' END")
    v1_candidate = f"({v1_candidate}) AND ({worker_associations_complete})"
    metadata_only = f"({v1_candidate}) AND ({copies_complete})"
    if allow_unstaged_diagnostics:
        hard_worker_guard = f""" AND (NOT {hard_receipt} OR (({metadata_only})
            AND EXISTS (SELECT FROM sim_jobs owner WHERE owner.id=c.id AND owner.status='cancelled'
                AND (owner.engine_state='cancelled' OR
                    (owner.engine_state='failed' AND owner.completed_cases=2)))))"""
    return prefix + f"""
        SELECT a.sim_job_id,jsonb_build_object('remote',a.id,'seq',w.sequence,'report',w.content_signature,
            'reportedSeq',h.sequence,'copies',copies.items,'metadataOnly',(({metadata_only}) AND ({copies_complete})),
            'releasedCell',{released_cell_quarantine_json('a')},
            'diagnostic',h.receipt,'point',h.point_content_signature,'case',a.engine_case_slug,
            'alpha',a.aoa_deg,'method',a.method_key,'failure',a.evidence_payload->>'failure_disposition',
            'attempt',{diagnostic_attempt_json('a')},'reportBody',resolve_progressive_report(to_jsonb(w)){report_inventory}{hard_fields}){infrastructure_inventory}
        FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id
        JOIN progressive_worker_hub_receipts h ON h.sim_job_id=c.id AND h.result_attempt_id=a.id
        JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence::text=h.receipt->>'sequence'
            AND w.content_signature=h.receipt->>'reportContentSignature'
        LEFT JOIN LATERAL (SELECT count(*) n{raw_count},jsonb_agg(proof ORDER BY proof.seq) items FROM (
            SELECT * FROM (SELECT reported.sequence seq,reported.content_signature report,staged.content_signature staged,
                copy_member.report_sha256 member,copy_member.report_byte_size "memberSize",
                resolve_progressive_report(to_jsonb(reported)) "reportBody"{raw_fields}
            FROM progressive_worker_evidence_attempts link
            JOIN progressive_worker_reports reported ON (reported.sim_job_id,reported.sequence)=(link.sim_job_id,link.sequence)
            JOIN progressive_worker_evidence_receipts staged ON (staged.sim_job_id,staged.sequence)=(link.sim_job_id,link.sequence)
                AND staged.content_signature=reported.content_signature
            JOIN progressive_report_archive_members copy_member ON copy_member.sim_job_id=reported.sim_job_id
                AND copy_member.sequence=reported.sequence AND copy_member.content_signature=reported.content_signature
                AND copy_member.source_kind='worker' AND copy_member.member_kind='report'
            JOIN progressive_report_archive_bundles copy_bundle ON copy_bundle.id=copy_member.bundle_id
                AND copy_bundle.source_kind='worker' AND copy_bundle.sim_job_id=reported.sim_job_id
                AND copy_bundle.verified_at IS NOT NULL
            WHERE link.sim_job_id=c.id AND link.result_attempt_id=a.id AND link.point_content_signature=h.point_content_signature
                AND reported.acknowledged_at IS NOT NULL AND reported.assignment_signature=c.signature
            ORDER BY reported.sequence FOR SHARE OF link,reported,staged NOWAIT) linked{raw_copies}) proof) copies ON true
        WHERE a.status='failed' AND a.valid_for_polar IS FALSE AND a.converged IS FALSE
          AND a.cl IS NULL AND a.cd IS NULL AND a.cm IS NULL AND a.evidence_archive_id IS NULL
          AND a.evidence_payload IS NOT NULL AND a.evidence_payload->>'error' IS NOT NULL
          AND a.evidence_payload->>'force_history' IS NULL AND a.evidence_payload->>'steady_history' IS NULL
          AND a.evidence_payload->>'frame_track' IS NULL
          AND h.delivered_at IS NOT NULL AND h.receipt->>'kind'='retained-progressive-diagnostic'
          AND h.receipt->>'reportContentSignature'=w.content_signature
          AND h.receipt->>'pointContentSignature'=h.point_content_signature
          AND w.acknowledged_at IS NOT NULL AND w.assignment_signature=c.signature
          -- A v1 diagnostic receipt keeps its immutable report sequence in
          -- receipt.sequence (the joined w row). The local Hub receipt may be
          -- stored on a later repeated association. copies_complete proves
          -- both exact association ends and every intervening copy. A staged
          -- v2 infrastructure replay also needs independent whole-job proof.
          AND (h.sequence=w.sequence OR
               (({repeated_version}) AND ({copies_complete})))
          AND (h.receipt->'version'='2'::jsonb OR (h.receipt->'version'='1'::jsonb
              AND ({v1_candidate}))){hard_worker_guard}
          AND NOT EXISTS (SELECT FROM solver_evidence_artifacts s WHERE s.result_attempt_id=a.id)
          AND NOT EXISTS (SELECT FROM progressive_worker_archive_receipts l WHERE l.sim_job_id=c.id
                          AND l.point_content_signature=h.point_content_signature)
        ORDER BY a.sim_job_id,a.id FOR SHARE OF a,h,w NOWAIT"""


def complete_inventory(points, count, hub, terminal_failed=False):
    ordinary = [p for p in points if "diagnostic" not in p]
    v1 = [p for p in points if p.get("diagnostic", {}).get("version") == 1]
    disjoint = hub and points and all(p.get("diagnosticOnly") is True and "diagnostic" in p
                                     and p.get("attempt") is None for p in points)
    # Worker inventory is only a candidate: compare still requires the Hub's
    # independently proved disjoint authority before a mixed v1/v2 discard.
    worker_diagnostics = not hub and points and all(p.get("metadataOnly") is True
        and p.get("attempt", {}).get("id") == p.get("remote") and "diagnostic" in p
        and (p["diagnostic"]["version"] == 1 or
             (p["diagnostic"]["version"] == 2 and p["diagnostic"]["failureKind"] == "infrastructure")) for p in points)
    # A diagnostic is identified by its signed point and report, never a made-up result UUID.
    return (len(points) == count and len({p["point"] for p in points}) == count
            and (not terminal_failed or (not any("diagnostic" in p for p in points)
                                        and len(ordinary) == count))
            and all(len({p[k] for p in ordinary}) == len(ordinary) for k in ("remote", "id", "upload"))
            and (not v1 or disjoint or worker_diagnostics or (len(v1) == count and all(p.get("attempt") for p in v1)
                           and len({p["attempt"]["id"] for p in v1}) == count))
            and (hub or len({p["remote"] for p in points}) == count))


def snapshot(query, pairs, hub, *, interrupted_package=None, retirement_plan=None, allow_unstaged_diagnostics=False,
             authenticated_diagnostics=None, terminal_failed=False, read_only=False):
    require(not terminal_failed or (not allow_unstaged_diagnostics and authenticated_diagnostics is None),
            "terminal failed mode cannot mix diagnostic policies")
    held = {}
    ready = {}
    interrupted = interrupted_binding(pairs, interrupted_package) if interrupted_package is not None else None
    require(not (terminal_failed and (interrupted_package is not None or retirement_plan is not None)),
            "terminal failed mode cannot replay another retirement mode")
    require(not read_only or terminal_failed, "read-only discovery requires terminal failed mode")
    for line in query(locked_sql(pairs, hub, interrupted_package=interrupted_package,
                                retirement_plan=retirement_plan, terminal_failed=terminal_failed, read_only=read_only)):
        job, engine, count, promise, sibling = line.split("|", 4)
        require(job not in ready and (0 < int(count) <= 64 or
                (terminal_failed and engine == "cancelled" and int(count) == 0) or
                (interrupted is not None and job == interrupted["registration"]["simJobId"]
                 and int(count) == interrupted["registration"]["deliveredCaseCount"] == 0)), "unexpected execution")
        if interrupted is not None:
            r = interrupted["registration"]
            require(engine == "failed" and int(count) == r["deliveredCaseCount"] and promise == r["promiseId"],
                    "interrupted database scope differs")
        ready[job] = [engine, int(count), promise, [], json.loads(sibling), None]
    for j, _ in pairs:
        if j not in ready:
            held[j] = "hub-owner" if hub else "worker-owner"
    selected = [p for p in pairs if p[0] in ready]
    if selected:
        for line in query(points_sql(selected, hub, terminal_failed=terminal_failed, read_only=read_only)):
            job, item = line.split("|", 1)
            ready[job][3].append(json.loads(item))
        expected = lambda job: ready[job][1] + (1 if terminal_failed else 0)
        gaps = [p for p in selected if expected(p[0]) != len(ready[p[0]][3])]
        if gaps and not terminal_failed:
            for line in query(diagnostics_sql(gaps, hub, allow_unstaged_diagnostics=allow_unstaged_diagnostics,
                                              authenticated_diagnostics=authenticated_diagnostics)):
                job, item = line.split("|", 1)
                ready[job][3].append(json.loads(item))
    if terminal_failed and selected:
        for line in query(terminal_report_sql(selected, hub, read_only=read_only)):
            job, item = line.split("|", 1)
            ready[job][5] = json.loads(item)
    for job, (_, count, _, points, _, terminal_report) in list(ready.items()):
        expected = count + (1 if terminal_failed else 0)
        if (terminal_failed and terminal_report is None
                or not complete_inventory(points, expected, hub, terminal_failed=terminal_failed)
                or (terminal_failed and not validate_terminal_failed_header(
                    job, terminal_report, count, terminal_report["jobTotalCases"]))):
            held[job] = "hub-archives" if hub else "worker-archives"
            del ready[job]
        elif not terminal_failed:
            # Keep the original five-field authority and plan hash for ordinary
            # and interrupted jobs. Only terminal replay owns a sixth field.
            ready[job].pop()
    return ready, held


# The deployed API is already the owner of the bucket. No key, token or URL
# is copied to the worker or controller. The archive was fully verified before
# the upload was bound; verify the exact immutable object again before discard.
DIAGNOSTIC_CLOUD = r"""
import {visitVerifiedSignedReportArchive,reportTextIdentity} from "@aerodb/db/progressive-report-archive";
import {validateProgressiveRemoteReport,progressiveReportedPointSources} from "@aerodb/db/progressive-remote-report";
import {progressiveRemotePointProjection} from "@aerodb/db/progressive-remote-point-projection";
import {analysisContentHash} from "@aerodb/db/analysis-target";

const diagnosticPointFields=new Set(__DIAGNOSTIC_POINT_FIELDS__);
export async function verifyDiagnostic(job,x,stream,expectedPoints,expectedDiagnostics=null,openArchive=null) {
  const check=(ok,reason="diagnostic")=>{if(!ok) throw Error(reason);};
  const r=x.diagnostic, envelope=x.envelope;
  const hard=x.unstagedHardSolver===true;
  check([1,2].includes(r?.version) && Object.keys(r).sort().join(",")===
    (r.version===1 ? "executionId,kind,pointContentSignature,receivedAt,reportContentSignature,sequence,version" :
      "executionId,failureKind,kind,pointContentSignature,receivedAt,reportContentSignature,sequence,version") &&
    (r.version===1 || ["infrastructure","hard_solver"].includes(r.failureKind)) &&
    r.kind==="retained-progressive-diagnostic" && r.executionId===job &&
    r.sequence===x.seq && r.pointContentSignature===x.point && r.reportContentSignature===x.report &&
    typeof r.receivedAt==="string" && Number.isFinite(Date.parse(r.receivedAt)) &&
    envelope?.scope.executionId===job);
  const diagnostic=(point,failure)=>Object.keys(point).every(k=>diagnosticPointFields.has(k)) &&
    (!hard || point.method_key==="openfoam.rans") &&
    point.failure_disposition===failure && point.converged===false &&
    ((r.version!==1 && !hard) || point.unsteady===false) && typeof point.error==="string" && point.error.length>0 &&
    ["cl","cd","cm","cl_cd","cl_std","cd_std","cm_std","strouhal","force_history","steady_history","frame_track",
     "urans_cycle_certificate","aperiodic_mean_certificate","no_shedding_certificate","rans_hold_certificate"]
      .every(k=>point[k]==null) &&
    (point.evidence_artifacts==null || (Array.isArray(point.evidence_artifacts) && point.evidence_artifacts.length===0)) &&
    ["images","mean_images","video"].every(k=>point[k]==null ||
      (typeof point[k]==="object" && !Array.isArray(point[k]) && Object.keys(point[k]).length===0));
  const disjoint=x.diagnosticOnly===true;
  if(hard) check(disjoint && r.version===2 && r.failureKind==="hard_solver" &&
    Array.isArray(expectedDiagnostics) && expectedDiagnostics.every(p=>p.unstagedHardSolver===true &&
      p.diagnostic?.version===2 && p.diagnostic.failureKind==="hard_solver"));
  if(disjoint) check(Array.isArray(expectedDiagnostics) && expectedDiagnostics.length===expectedPoints.length &&
    new Set(expectedDiagnostics.map(p=>p.point)).size===expectedPoints.length &&
    expectedDiagnostics.every(p=>p.diagnosticOnly===true && p.attempt===null &&
      (hard ? p.diagnostic?.version===2 && p.diagnostic.failureKind==="hard_solver" :
        p.diagnostic?.version===1 || (p.diagnostic?.version===2 && p.diagnostic.failureKind==="infrastructure"))));
  const blobFields=["bucket","objectKey","generation","mimeType","compression","archiveFormat",
    "storedSha256","storedByteSize","crc32c","memberCount","firstSequence","lastSequence"];
  const blobKey=a=>JSON.stringify([a.bucket,a.objectKey,a.generation]);
  const catalogs=new Map(), expectedCopies=new Map(), seenCopies=new Set();
  const addCatalog=a=>{
    check(a && a.bucket===x.bucket && typeof a.objectKey==="string" && a.objectKey.length>0);
    const key=blobKey(a), prior=catalogs.get(key);
    if(prior) check(blobFields.every(k=>prior[k]===a[k]));
    else catalogs.set(key,a);
  };
  addCatalog(x.archiveIdentity);
  if(x.copies!==undefined) {
    check(Array.isArray(x.copies) && x.copies.length>0 && x.copies.length<=128,"diagnostic-copy-limit");
    for(const copy of x.copies) {
      check(Number.isSafeInteger(copy.seq) && copy.seq>0 && !expectedCopies.has(copy.seq) &&
        /^[a-f0-9]{64}$/.test(copy.report) && /^[a-f0-9]{64}$/.test(copy.member) &&
        Number.isSafeInteger(copy.memberSize) && copy.memberSize>0);
      addCatalog(copy.archiveIdentity);
      expectedCopies.set(copy.seq,copy);
    }
  }
  check(catalogs.size<=128,"diagnostic-catalog-limit");
  check([...catalogs.values()].every(a=>Number.isSafeInteger(a.storedByteSize) && a.storedByteSize>0) &&
    [...catalogs.values()].reduce((n,a)=>n+a.storedByteSize,0)<=32*1024*1024,"diagnostic-byte-limit");
  // The producer's 128-member limit belongs to each catalog, including signed
  // status-only heartbeats. Copies remain limited separately above. Bound the
  // total by the exact declared inventories (at most 128 catalogs * 128), then
  // authenticate each inventory and every member through EOF below.
  check([...catalogs.values()].every(a=>Number.isSafeInteger(a.memberCount) &&
    a.memberCount>0 && a.memberCount<=128),"diagnostic-member-limit");
  const totalMembers=[...catalogs.values()].reduce((n,a)=>n+a.memberCount,0);
  let original=null, decodedMembers=0, decodedBytes=0;
  const copies=new Map();
  for(const [catalogKey,catalog] of catalogs) {
    const sourceStream=catalogKey===blobKey(x.archiveIdentity) ? stream :
      (check(typeof openArchive==="function"),await openArchive(catalog));
    try { await visitVerifiedSignedReportArchive("remote",sourceStream,catalog,{
    executionId:job,solverId:envelope.solverId,promiseId:envelope.promiseId,
    assignmentSignature:envelope.contentSignature,
  },entry=>{
    decodedMembers++;
    decodedBytes+=Buffer.byteLength(entry.reportText,"utf8");
    check(decodedMembers<=totalMembers,"diagnostic-member-limit");
    check(decodedBytes<=64*1024*1024,"diagnostic-byte-limit");
    const report=JSON.parse(entry.reportText);
    const validated=validateProgressiveRemoteReport(report,envelope);
    check(validated.contentSignature===entry.contentSignature);
    const all=report.result ? progressiveReportedPointSources(report.result) : [];
    for(const source of all) {
      check(expectedPoints.includes(source.contentSignature));
      if(disjoint) {
        const proofs=expectedDiagnostics.filter(p=>p.point===source.contentSignature);
        check(proofs.length===1 && source.point.case_slug===proofs[0].sourceCase &&
          source.point.aoa_deg===proofs[0].sourceAlpha &&
          diagnostic(source.point,proofs[0].diagnostic.version===1 ? "material_domain" : proofs[0].diagnostic.failureKind));
      } else check(r.version!==1 || diagnostic(source.point,"material_domain"));
    }
    if(entry.kind==="report" && (r.version===1 || disjoint || x.copies!==undefined) && all.some(s=>s.contentSignature===x.point)) {
      const sources=all.filter(s=>s.point.case_slug===x.sourceCase && s.point.aoa_deg===x.sourceAlpha);
      check(sources.length===1 && sources[0].contentSignature===x.point);
      const member=reportTextIdentity(entry.reportText);
      const expected=expectedCopies.get(entry.sequence);
      if(x.copies!==undefined) {
        check(expected && expected.report===entry.contentSignature && expected.member===member.sha256 &&
          expected.memberSize===member.byteSize);
        if(blobKey(expected.archiveIdentity)===catalogKey) seenCopies.add(entry.sequence);
      }
      const copy={seq:entry.sequence,report:entry.contentSignature,member:member.sha256,
        memberSize:member.byteSize,reportBody:report,
        projection:progressiveRemotePointProjection({...sources[0],envelope,report})};
      const previous=copies.get(entry.sequence);
      if(previous) check(previous.report===copy.report && previous.member===copy.member && previous.memberSize===copy.memberSize);
      else copies.set(entry.sequence,copy);
    }
    if(catalogKey===blobKey(x.archiveIdentity) && entry.kind==="report" && entry.sequence===x.seq && entry.contentSignature===x.report) {
      const member=reportTextIdentity(entry.reportText);
      check(original===null && member.sha256===x.member && member.byteSize===x.memberSize);
      original=report;
    }
  // Divide the existing wire-decompression budget across catalogs, including
  // JSONL wrappers/deltas, rather than multiplying that budget per stream.
  },{maxMembers:128,maxDecodedBytes:Math.floor(64*1024*1024/catalogs.size),maxReportBytes:16*1024*1024});
    } catch(e) {
      // Only fixed codes leave this helper; archive/parser errors can contain
      // report data. The reader still authenticates all bytes and members.
      if(!/^diagnostic(?:-(?:copy-limit|catalog-limit|member-limit|byte-limit))?$/.test(e?.message))
        throw Error("diagnostic-archive");
      throw e;
    } finally { sourceStream.destroy?.(); }
  }
  check(decodedMembers===totalMembers,"diagnostic-member-limit");
  if(x.copies!==undefined) check(seenCopies.size===expectedCopies.size && copies.size===expectedCopies.size);
  // No result leaves the verifier before gzip EOF, CRC, byte size, SHA and
  // every signed member have passed the production archive reader.
  check(original?.result);
  const sources=progressiveReportedPointSources(original.result).filter(s=>
    s.point.case_slug===x.sourceCase && s.point.aoa_deg===x.sourceAlpha);
  check(sources.length===1 && sources[0].contentSignature===x.point &&
    diagnostic(sources[0].point,r.version===1 ? "material_domain" : r.failureKind));
  const source=sources[0];
  const projection=progressiveRemotePointProjection({...source,envelope,report:original});
  if(r.version===1 || hard) check(projection.regime==="rans" && projection.fidelity==="rans" &&
    (disjoint ? x.attempt===null : x.attempt?.id &&
      Object.entries(x.attempt.projection).every(([k,v])=>analysisContentHash(v)===analysisContentHash(projection[k]))));
  // The production projection has an explicit undefined forceHistory when no
  // history exists. Compare that absence as well as every finite JSON field;
  // never turn a missing history into a value or discard a projection field.
  for(const copy of copies.values()) check(Object.keys(copy.projection).sort().join(",")===Object.keys(projection).sort().join(",") &&
    Object.entries(projection).every(([k,v])=>v===undefined ? copy.projection[k]===undefined :
      copy.projection[k]!==undefined && analysisContentHash(v)===analysisContentHash(copy.projection[k])));
  return {report:original,point:source.point,polar:{chord:source.polar.chord,speed:source.polar.speed,
    reynolds:source.polar.reynolds,mach:source.polar.mach??null},
    ...((r.version===1 || disjoint) ? {projection:disjoint ? projection : x.attempt.projection,
      copies:[...copies.values()].sort((a,b)=>a.seq-b.seq).map(({projection,...copy})=>copy)} : {})};
}
export async function verifyV1Diagnostic(job,x,stream,expectedPoints) {
  if(x.diagnostic?.version!==1) throw Error("diagnostic");
  return verifyDiagnostic(job,x,stream,expectedPoints);
}
""".replace("__DIAGNOSTIC_POINT_FIELDS__", encode(sorted(DIAGNOSTIC_POINT_FIELDS)))

CLOUD = DIAGNOSTIC_CLOUD + r"""
import {Storage} from "@google-cloud/storage";
import {createHash} from "node:crypto";
import {readFileSync} from "node:fs";
const groups=JSON.parse(readFileSync(0,"utf8"));
const client=new Storage({retryOptions:{maxRetries:2,totalTimeout:15}});
const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if(!bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE==="remote-solver") process.exit(2);
const queue=[], output={};
for(const [id,points] of Object.entries(groups)) {
  output[id]={checked:0,bytes:0};
  for(const entry of points) {
    queue.push([id,entry,Boolean(entry.diagnostic)]);
    if(entry.history) queue.push([id,entry.history,true]);
  }
}
function check(ok,reason) { if(!ok) throw new Error(reason); }
async function verify([id,x,history]) {
  const count=output[id];
  try {
    check(x.bucket===bucket && /^[1-9]\d+$/.test(x.generation) &&
      /^[a-f0-9]{64}$/.test(x.sha) && x.key && Number.isSafeInteger(x.size) && x.size>0,
      "identity");
    const f=client.bucket(bucket).file(x.key,{generation:String(x.generation)});
    const [m]=await f.getMetadata();
    check(m.bucket===bucket && m.name===x.key && m.generation===String(x.generation) &&
      m.crc32c && m.crc32c===x.crc && m.size===String(x.size) && !m.timeDeleted,"generation");
    if(history) {
      check(x.size<=32*1024*1024,"history-limit");
      if(x.diagnostic) {
        const primary=f.createReadStream({validation:"crc32c",decompress:false});
        let verified;
        try { verified=await verifyDiagnostic(id,x,primary,
          groups[id].map(p=>p.point),groups[id],async a=>{
            check(a.bucket===bucket,"identity");
            const copy=client.bucket(bucket).file(a.objectKey,{generation:String(a.generation)});
            const [meta]=await copy.getMetadata();
            check(meta.bucket===bucket && meta.name===a.objectKey && meta.generation===String(a.generation) &&
              meta.crc32c===a.crc32c && meta.size===String(a.storedByteSize) && !meta.timeDeleted,"generation");
            return copy.createReadStream({validation:"crc32c",decompress:false});
          }); } finally { primary.destroy?.(); }
        (count.diagnostics??={})[x.point]=verified;
      } else {
        const [b]=await f.download({validation:"crc32c",decompress:false});
        check(b.length===x.size && createHash("sha256").update(b).digest("hex")===x.sha,"history");
      }
    } else {
      const expected={"stored-sha256":x.sha,"stored-size":x.size,"tar-sha256":x.tarSha,
       "tar-size":x.tarSize,"manifest-sha256":x.manifest,"manifest-size":x.manifestSize,
       "bundled-file-count":x.members};
      for(const [k,v] of Object.entries(expected)) check(m.metadata?.[k]===String(v),"object-"+k);
    }
    count.checked++;
    count.bytes+=x.size;
  } catch(e) {
    count.error=String(e.message).match(/^(identity|generation|diagnostic(?:-(?:archive|copy-limit|catalog-limit|member-limit|byte-limit))?|history(-limit)?|object-[a-z0-9-]+)$/)?.[0]
      ?? (e.code===404?"missing":"storage");
  }
}
await Promise.all(Array.from({length:6},async()=>{while(queue.length) await verify(queue.shift());}));
console.log(JSON.stringify(output));
"""


TERMINAL_REPORT_CLOUD = r"""
import {visitVerifiedSignedReportArchive,reportTextIdentity,parseReportJson,ReportJsonNumber} from "@aerodb/db/progressive-report-archive";
import {validateProgressiveRemoteReport} from "@aerodb/db/progressive-remote-report";
import {progressiveReportedPointSources} from "@aerodb/db/progressive-remote-report";
import {progressiveRemotePointProjection} from "@aerodb/db/progressive-remote-point-projection";
import {Storage} from "@google-cloud/storage";
import {readFileSync} from "node:fs";
const groups=JSON.parse(readFileSync(0,"utf8"));
const client=new Storage({retryOptions:{maxRetries:2,totalTimeout:15}});
const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if(!bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE==="remote-solver") process.exit(2);
const output={};
function check(ok,reason){if(!ok)throw Error(reason);}
// Retain numeric tokens and member order when comparing redundant bodies.
function exactBody(value) {
  if(value instanceof ReportJsonNumber) return value.text;
  if(Array.isArray(value)) return '['+value.map(exactBody).join(',')+']';
  if(value!==null && typeof value==='object') return '{'+Object.entries(value)
    .map(([k,v])=>JSON.stringify(k)+':'+exactBody(v)).join(',')+'}';
  return JSON.stringify(value);
}
function redundantBodies(text) {
  const report=parseReportJson(text);
  for(const polar of report.result?.polars??[]) {
    check(Array.isArray(polar.points) && Array.isArray(polar.attempts),'redundant-point');
    const seen=new Set();
    for(const point of polar.points) {
      const body=exactBody(point), matches=polar.attempts.map((a,i)=>[exactBody(a),i]).filter(([a])=>a===body);
      check(matches.length===1 && !seen.has(matches[0][1]),'redundant-point');
      seen.add(matches[0][1]);
    }
  }
}
for(const [id,proofs] of Object.entries(groups)) {
  output[id]={checked:0,bytes:0,projections:[],reports:[],receipts:[]};
  for(const x of proofs) {
    try {
      const a=x.archiveIdentity;
      check(x.sourceKind==="remote" || x.sourceKind==="worker","source");
      check(a?.bucket===bucket && /^[1-9]\d+$/.test(a.generation) && /^[a-f0-9]{64}$/.test(a.storedSha256)
        && Number.isSafeInteger(a.storedByteSize) && a.storedByteSize>0,"identity");
      const f=client.bucket(bucket).file(a.objectKey,{generation:String(a.generation)});
      const [meta]=await f.getMetadata();
      check(meta.bucket===bucket && meta.name===a.objectKey && meta.generation===String(a.generation)
        && meta.crc32c===a.crc32c && meta.size===String(a.storedByteSize) && !meta.timeDeleted,"generation");
      let original=null, originalText=null;
      await visitVerifiedSignedReportArchive(x.sourceKind,f.createReadStream({validation:"crc32c",decompress:false}),a,{
        executionId:id,solverId:x.solverId,promiseId:x.promiseId,assignmentSignature:x.assignmentSignature,
      },entry=>{
        if(entry.kind!=="report" || entry.sequence!==x.sequence || entry.contentSignature!==x.contentSignature) return;
        const member=reportTextIdentity(entry.reportText);
        check(member.sha256===x.member && member.byteSize===x.memberSize,"member");
        const report=JSON.parse(entry.reportText);
        const validated=validateProgressiveRemoteReport(report,x.envelope);
        check(validated.contentSignature===x.contentSignature,"report");
        check(original===null,"duplicate");
        redundantBodies(entry.reportText);
        original=report;
        originalText=entry.reportText;
      },{maxMembers:128,maxDecodedBytes:64*1024*1024,maxReportBytes:16*1024*1024});
      check(original!==null && original.archivedReport!==true,"missing");
      const points=progressiveReportedPointSources(original.result);
      check(Array.isArray(original.result?.polars),"report");
      output[id].reports.push(x.preserveOriginalText ? {originalText} : original);
      output[id].receipts.push({sourceKind:x.sourceKind,archiveIdentity:a,
        member:x.member,memberSize:x.memberSize,sequence:x.sequence,contentSignature:x.contentSignature});
      output[id].projections.push({sourceKind:x.sourceKind,points:points.map(source=>({
        case:source.point.case_slug,alpha:source.point.aoa_deg,point:source.point,
        projection:progressiveRemotePointProjection({...source,envelope:x.envelope,report:original}),
      }))});
      output[id].checked++;
      output[id].bytes+=a.storedByteSize;
    } catch(e) {
      output[id].error=String(e.message).match(/^(source|identity|generation|member|report|duplicate|missing|redundant-point)$/)?.[0] ?? "storage";
    }
  }
}
console.log(JSON.stringify(output));
"""


def cloud_check(groups, *, historical_aliases=False):
    import shlex
    code = CLOUD
    if historical_aliases:
        marker = '"bundled-file-count":x.members};'
        require(code.count(marker) == 1, 'historical alias cloud verifier changed')
        code = code.replace(marker,
                            '"bundled-file-count":x.members}; if(x.alias) expected["zstd-level"]=x.alias.zstd_level;')
    command = ["docker", "exec", "-i", "-w", "/app/apps/api", "app-node-api-1",
               "node", "--import", "tsx", "--input-type=module", "-e", code]
    proc = subprocess.run(N["ssh"]("airfoils.pro") + [shlex.join(command)],
                          input=encode({j: x[3] for j, x in groups.items()}), timeout=100,
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    require(proc.returncode == 0, "cloud reader unavailable")
    result = json.loads(proc.stdout)
    require(set(result) == set(groups), "cloud reader incomplete")
    for job, group in groups.items():
        require(type(group) is list and len(group) >= 4, "cloud group shape")
        points = group[3]
        assets = [x for point in points for x in (point, point["history"]) if x]
        if result[job].get("error"):
            continue
        signed_diagnostics = {x["point"] for x in points if "diagnostic" in x}
        diagnostics = result[job].get("diagnostics", {})
        require(set(diagnostics) == signed_diagnostics and {k: v for k, v in result[job].items() if k != "diagnostics"} ==
                {"checked": len(assets), "bytes": sum(x["size"] for x in assets)},
                "cloud receipt differs")
        for point in points:
            if point["point"] in signed_diagnostics:
                point["verified"] = diagnostics[point["point"]]
    return result


def terminal_cloud_check(groups):
    """Stream and authenticate the exact latest report archive members."""
    import shlex
    command = ["docker", "exec", "-i", "-w", "/app/apps/api", "app-node-api-1",
               "node", "--import", "tsx", "--input-type=module", "-e", TERMINAL_REPORT_CLOUD]
    proc = subprocess.run(N["ssh"]("airfoils.pro") + [shlex.join(command)],
                          input=encode(groups), timeout=100, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    require(proc.returncode == 0, "terminal report cloud reader unavailable")
    result = json.loads(proc.stdout)
    require(set(result) == set(groups), "terminal report cloud reader incomplete")
    for job, proofs in groups.items():
        validate_terminal_cloud(proofs, result[job])
    return result


def validate_terminal_cloud(proofs, value):
    """Bind every transported original to its exact source, member and generation."""
    require(type(value) is dict and set(value) == {"checked", "bytes", "reports", "projections", "receipts"}
            and type(value["checked"]) is int and value["checked"] == len(proofs)
            and type(value["bytes"]) is int
            and value["bytes"] == sum(p["archiveIdentity"]["storedByteSize"] for p in proofs)
            and all(type(value[k]) is list and len(value[k]) == len(proofs)
                    for k in ("reports", "projections", "receipts")), "terminal report cloud custody differs")
    expected = [{k: p[k] for k in (
        "sourceKind", "archiveIdentity", "member", "memberSize", "sequence", "contentSignature")} for p in proofs]
    require(same_json(value["receipts"], expected) and all(
        item.get("sourceKind") == proof["sourceKind"]
        for item, proof in zip(value["projections"], proofs)), "terminal report cloud receipts differ")


def same_json(a, b):
    """JSON number equality without Python treating true as the number one."""
    if type(a) in (int, float, Decimal) and type(b) in (int, float, Decimal):
        return a == b
    if type(a) is not type(b):
        return False
    if type(a) is dict:
        return a.keys() == b.keys() and all(same_json(v, b[k]) for k, v in a.items())
    if type(a) is list:
        return len(a) == len(b) and all(same_json(x, y) for x, y in zip(a, b))
    return a == b


def delivered_report_sql(pairs, *, lock=False):
    # Reuse the archived terminal-report owner/manifest joins, without loading
    # opaque report bodies under the short final ownership fence.
    sql = terminal_report_sql(pairs, True, read_only=not lock)
    old = "'report',resolve_progressive_report(to_jsonb(latest))"
    require(sql.count(old) == 1, "delivered report owner query changed")
    return sql.replace(old, "'report',NULL::jsonb")


def delivered_report_pins(query, pairs, *, lock=False):
    pins = {}
    for row in query(delivered_report_sql(pairs, lock=lock)):
        job, value = row.split('|', 1)
        require(job not in pins, "ambiguous delivered terminal report")
        pins[job] = json.loads(value)
        pins[job]["preserveOriginalText"] = True
    return pins


def delivered_preservation(query, pairs, groups):
    """Authenticate full immutable Hub reports before any local source is lost."""
    pins = delivered_report_pins(query, pairs)
    require(set(pins) == set(groups), "delivered terminal report custody missing")
    cloud = terminal_cloud_check({job: [pin] for job, pin in pins.items()})
    require(same_json(delivered_report_pins(query, pairs), pins), "delivered report custody changed")
    return {job: {"pin": pin, "cloud": cloud[job]} for job, pin in pins.items()}


def preserved_delivered_result(job, state, count, preservation):
    require(type(preservation) is dict and set(preservation) == {"pin", "cloud"},
            "delivered terminal report preservation missing")
    pin, cloud = preservation["pin"], preservation["cloud"]
    validate_terminal_cloud([pin], cloud)
    body = cloud["reports"][0]
    require(pin.get("preserveOriginalText") is True and type(body) is dict
            and set(body) == {"originalText"} and type(body['originalText']) is str,
            "delivered original report text missing")
    raw = body['originalText'].encode('utf-8')
    require(len(raw) == pin['memberSize'] and hashlib.sha256(raw).hexdigest() == pin['member'],
            "delivered original report member differs")
    report = preservation_json(body['originalText'])
    require(pin["sourceKind"] == "remote" and report.get("executionId") == job
            and report.get("assignmentSignature") == pin["assignmentSignature"]
            and report.get("sequence") == pin["sequence"]
            and report.get("solverId") == pin["solverId"] and report.get("promiseId") == pin["promiseId"]
            and report.get("status", {}).get("completed_cases") == count
            and report.get("status", {}).get("state") == state
            and type(report.get("result")) is dict and report["result"].get("job_id") == job
            and report["result"].get("state") == state, "delivered terminal report scope differs")
    return report["result"]


def preservation_json(raw):
    # Preserve all numeric semantics, including nested histories and integers
    # above JavaScript's exact range. JSON.parse/stringify is not this proof.
    def unique(items):
        value = {}
        for key, item in items:
            require(key not in value, "duplicate preserved JSON field")
            value[key] = item
        return value
    def invalid(_):
        raise ValueError("non-finite preserved JSON value")
    return json.loads(raw, object_pairs_hook=unique, parse_constant=invalid,
                      parse_float=Decimal, parse_int=Decimal)


OPENFOAM_WORKING_FIELDS = {
    'U': 'volVectorField', 'p': 'volScalarField', 'T': 'volScalarField',
    'rho': 'volScalarField', 'k': 'volScalarField', 'omega': 'volScalarField',
    'nut': 'volScalarField', 'alphat': 'volScalarField', 'yPlus': 'volScalarField',
    'phi': 'surfaceScalarField',
}


def openfoam_time(name):
    if not re.fullmatch(r'(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', name):
        return None
    value = Decimal(name)
    return value if value.is_finite() and value >= 0 else None


def openfoam_working_field(path):
    # Only the reconstructed cache is disposable. Its complete rank-local
    # fields and addressing must already be preserved by this exact point.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), 'rb') as stream:
        before = os.fstat(stream.fileno())
        head = stream.read(16384).split(b'}', 1)[0].decode('utf-8', errors='strict') + '}'
        require(os.path.samestat(before, path.lstat()), "working field changed during header read")
    head = re.sub(r'/\*.*?\*/|//[^\n]*', '', head, flags=re.S)
    header = re.search(r'\bFoamFile\s*\{([^{}]*)\}', head)
    if header is None:
        return False
    block = header[1]
    location = re.findall(r'\blocation\s+"([^"\n]+)"\s*;', block)
    return (re.findall(r'\bobject\s+([^;\s]+)\s*;', block) == [path.name]
            and re.findall(r'\bclass\s+([^;\s]+)\s*;', block) == [OPENFOAM_WORKING_FIELDS[path.name]]
            and re.findall(r'\bformat\s+(ascii|binary)\s*;', block) in (['ascii'], ['binary'])
            and len(location) == 1 and openfoam_time(location[0]) == openfoam_time(path.parent.name))


class WorkspacePreservationError(ValueError):
    def __init__(self, diagnostics):
        self.diagnostics = diagnostics
        super().__init__(f"workspace preservation missing for {diagnostics['unprovedFiles']} files")


GENERATED_ZERO = r'''
import hashlib,json,sys
def require(ok, reason):
    if not ok: raise ValueError(reason)
def render(request, manifest):
    from types import SimpleNamespace
    from airfoilfoam.models import CaseSpec, PolarRequest
    from airfoilfoam.meshing import get_mesher
    from airfoilfoam.openfoam.dialects import OPENCFD_2606
    from airfoilfoam.openfoam.execution import configure_flow_execution
    from airfoilfoam.openfoam.foam_dict import render_field
    from airfoilfoam.pipeline import _case_builder

    require(type(request) is dict, "signed initial-input request missing")
    resolved = PolarRequest.model_validate(request)
    spec = CaseSpec(chord=float(manifest['chordM']), speed=float(manifest['speedMps']),
                    aoa_deg=float(manifest['aoaDeg']))
    require(spec.chord in resolved.chord_lengths and spec.speed in resolved.speeds
            and spec.aoa_deg in resolved.aoa.expand() and resolved.continue_from is None,
            "initial-input scope differs from signed request")
    require(resolved.expected_engine == OPENCFD_2606.identity,
            "initial-input generator engine differs")
    runner = SimpleNamespace(flow_dialect=OPENCFD_2606)
    configure_flow_execution(runner, resolved)
    builder = _case_builder(runner, None, get_mesher(resolved.mesh.mesher).patches(resolved.mesh),
        resolved.mesh, spec, resolved.fluid, resolved.roughness, resolved.solver, dialect=OPENCFD_2606)
    fields = {}
    def capture(name, kind, dims, internal, boundary):
        body = render_field(kind, name, dims, internal, boundary).encode('utf-8')
        fields[name] = (hashlib.sha256(body).hexdigest(), len(body))
    builder._write_field = capture
    builder._write_zero(builder._turbulence())
    return fields
value = json.load(sys.stdin)
print(json.dumps(render(value['request'], value['manifest']), sort_keys=True))
'''


def generated_zero_fields(request, manifest):
    """Hash the installed native generator's initial inputs, entirely in memory.

    No case, runner, solver, mesher or filesystem writer is started. Isolated
    Python disables bytecode writes; stdout contains only field identities.
    """
    command = ['docker', 'exec', '-i', 'hz-solver2-worker-1', 'nice', '-n', '19',
               '/opt/airfoilfoam-venv/bin/python', '-IB', '-c', GENERATED_ZERO]
    value = subprocess.run(command, input=encode(dict(request=request, manifest={
        key: float(manifest[key]) for key in ('chordM', 'speedMps', 'aoaDeg')})),
        text=True, capture_output=True, timeout=30, check=False)
    require(value.returncode == 0 and len(value.stdout) <= 8192, "native initial-input generator unavailable")
    fields = json.loads(value.stdout)
    require(type(fields) is dict and fields and set(fields) <= set(OPENFOAM_WORKING_FIELDS)
            and all(type(row) is list and len(row) == 2 and type(row[0]) is str and SHA.fullmatch(row[0])
                    and type(row[1]) is int and 0 < row[1] <= 1024**2 for row in fields.values()),
            "native initial-input identities differ")
    return {name: tuple(row) for name, row in fields.items()}


def preserved_workspace(root, folders, points, result, *, request=None):
    """Whitelist preserved bytes and explicit controls; never infer custody from a filename."""
    def load(path, limit=192 * 1024**2):
        raw = checked_bytes(path, limit)
        return raw, preservation_json(raw)

    allowed, meshes, recipes, solvers, inputs = {}, {}, set(), {}, {}
    generated, generation_errors = {}, {}
    def add(path, size, sha):
        require(path.is_relative_to(root), "foreign preserved path")
        allowed.setdefault(path, set()).add((sha, size))
    raw, local = load(root / 'result.json')
    require(same_json(local, result), "local result differs from preserved full report")
    add(root / 'result.json', len(raw), hashlib.sha256(raw).hexdigest())
    by_case = {}
    for polar in result['polars']:
        for collection in ('points', 'attempts'):
            for point in polar[collection]:
                case = by_case.setdefault(point['case_slug'], {
                    **{k: polar.get(k) for k in ('speed', 'chord', 'reynolds', 'mach')},
                    'points': [], 'attempts': []})
                require(all(same_json(case[k], polar.get(k)) for k in ('speed', 'chord', 'reynolds', 'mach')),
                        "ambiguous preserved continuation polar")
                case[collection].append(point)
    sidecars = root / 'continuation-metadata'
    if os.path.lexists(sidecars):
        require(sidecars.resolve(strict=True) == sidecars and sidecars.is_dir(), "unsafe continuation metadata")
        for path in sidecars.iterdir():
            raw, value = load(path)
            require(type(value) is dict, "invalid continuation metadata object")
            case = value.get('case_slug')
            require(case in by_case and path.name == hashlib.sha256(case.encode()).hexdigest() + '.json'
                    and same_json(value, dict(schema_version=1, case_slug=case, job_id=root.name,
                        requested_engine=result.get('requested_engine'), engine=result.get('engine'),
                        polars=[by_case[case]])), "unpreserved continuation metadata")
            add(path, len(raw), hashlib.sha256(raw).hexdigest())

    for folder in folders:
        body, manifest = load(folder / 'evidence_manifest.json', 64 * 1024**2)
        add(folder / 'evidence_manifest.json', len(body), hashlib.sha256(body).hexdigest())
        case = folder.parent.parent
        def addressed(value):
            path = Path(value)
            container = Path('/data/airfoilfoam/jobs') / root.name
            if path.is_relative_to(container):
                path = root / path.relative_to(container)
            require('..' not in path.parts and path.is_relative_to(case), "foreign preserved solver path")
            return path
        require(addressed(manifest['casePath']) == case, "preserved case identity differs")
        post = addressed(manifest['postPath'])
        require(post == case or re.fullmatch(r'transient_a[0-9]+', post.name)
                and post.parent == case, "unsupported preserved solver address")
        if request is not None:
            try:
                require(request.get('execution_id') == root.name, "initial-input execution differs")
                fields = generated_zero_fields(request, manifest)
                for origin in {case, post}:
                    for name, identity in fields.items():
                        generated.setdefault(origin / '0' / name, set()).add(identity)
            except (ValueError, KeyError, TypeError, AttributeError, OSError, subprocess.SubprocessError) as error:
                generation_errors[post] = str(error)[:96]
        recipe = None
        mesh_link = case / 'constant/polyMesh'
        if mesh_link.is_symlink():
            target = Path(os.readlink(mesh_link))
            container = Path('/data/airfoilfoam/jobs') / root.name
            if target.is_relative_to(container):
                target = root / target.relative_to(container)
            elif not target.is_absolute():
                target = Path(os.path.normpath(mesh_link.parent / target))
            require(target.is_relative_to(root) and target.resolve(strict=True) == target,
                    "shared mesh has a foreign restart owner")
            relative = target.relative_to(root).as_posix()
            require(re.fullmatch(r'meshes/[^/]+/recipe-[a-f0-9]{64}/constant/polyMesh', relative),
                    "unsupported shared mesh recipe address")
            recipe = target.parent.parent
            recipes.add(recipe)
        context = solvers.setdefault(post, {'fields': set(), 'ranks': {}, 'meshes': {}, 'dictionary': None})
        if post != case:
            inputs.setdefault(case, []).append(context)
        expected = set()
        excluded = [Path(p) for p in (manifest.get('bundleExcludes') or []) + ['frames']]
        for member in manifest['files']:
            rel = Path(member['path'])
            require(not rel.is_absolute() and '..' not in rel.parts and len(rel.parts)>1
                    and str(rel) == member['path'] and rel not in expected, "invalid preserved member path")
            expected.add(rel)
            if any(rel.is_relative_to(prefix) for prefix in excluded):
                continue
            size, sha = member['byteSize'], member['sha256']
            add(folder / rel, size, sha)
            parts = rel.parts
            if parts[0] == 'time_directories':
                add(post / Path(*parts[1:]), size, sha)
                if len(parts) == 3 and parts[2] in OPENFOAM_WORKING_FIELDS:
                    context['fields'].add(parts[2])
            elif parts[:2] == ('openfoam', 'transient'):
                add(post / Path(*parts[2:]), size, sha)
            elif parts[:2] in (('openfoam', 'constant'), ('openfoam', 'system')):
                add(case / Path(*parts[1:]), size, sha)
            elif parts[:2] == ('openfoam', 'postProcessing'):
                add(post / Path(*parts[1:]), size, sha)
            elif parts[:3] == ('openfoam', 'logs', post.name):
                add(post / Path(*parts[3:]), size, sha)
            elif parts[:3] == ('openfoam', 'logs', case.name):
                add(case / Path(*parts[3:]), size, sha)
            elif parts[:2] == ('openfoam', 'mesh_evidence'):
                tail = Path(*parts[2:])
                add(case / 'mesh-evidence' / tail, size, sha)
                add(post / 'mesh-evidence' / tail, size, sha)
                if recipe is not None:
                    add(recipe / 'mesh-evidence' / tail, size, sha)
                    if parts[2:3] == ('logs',) and len(parts) == 4:
                        add(recipe / parts[3], size, sha)
                    elif parts[2:3] in (('system',), ('geometry',)):
                        add(recipe / Path(*parts[2:]) if parts[2] == 'system' else recipe / parts[-1], size, sha)
                    elif parts[2:] == ('mesh-qa-verified.json',):
                        add(recipe / 'mesh-qa-verified.json', size, sha)
            elif parts[:2] == ('openfoam', 'pressure_initialization') and len(parts) >= 4:
                origin = post if parts[2] == post.name else case if parts[2] == case.name else None
                require(origin is not None, "foreign initialization evidence origin")
                add(origin / 'pressure_initialization' / Path(*parts[3:]), size, sha)
                tail = parts[3:]
                if tail and re.fullmatch(r'attempt-[a-f0-9]{32}', tail[0]):
                    if len(tail) == 4 and tail[1:3] == ('original', '0') and tail[3] in OPENFOAM_WORKING_FIELDS:
                        for initial in {case, origin}:
                            add(initial / '0' / tail[3], size, sha)
                    elif len(tail) == 2 and tail[1] in {'U.freestream', 'U.auxiliary', 'U.applied', 'U.potential'}:
                        add(origin / '0/U', size, sha)
                        if tail[1] == 'U.freestream':
                            add(case / '0/U', size, sha)
            elif parts[0] == 'openfoam' and re.fullmatch(r'processor[0-9]+', parts[1]):
                add(case / Path(*parts[1:]), size, sha)
            if parts[:3] == ('openfoam', 'constant', 'polyMesh'):
                meshes.setdefault(parts[3:], set()).add((sha, size))
                if recipe is not None:
                    add(recipe / 'constant/polyMesh' / Path(*parts[3:]), size, sha)
            if parts[:4] == ('openfoam', 'transient', 'system', 'decomposeParDict'):
                context['dictionary'] = (sha, size)
            if len(parts) >= 5 and parts[:2] == ('openfoam', 'transient') and re.fullmatch(r'processor[0-9]+', parts[2]):
                rank, tail = int(parts[2][9:]), parts[3:]
                if tail[:2] == ('constant', 'polyMesh') and len(tail) == 3:
                    context['meshes'].setdefault(rank, set()).add(tail[2])
                elif len(tail) >= 2 and openfoam_time(tail[0]) is not None:
                    context['ranks'].setdefault((openfoam_time(tail[0]), tail[1:]), set()).add(rank)
                    if len(tail) == 2 and tail[1] in OPENFOAM_WORKING_FIELDS:
                        context['fields'].add(tail[1])
                    # A uniform state copied by reconstructPar is still exact
                    # preserved bytes when any addressed rank has that member.
                    if tail[1] == 'uniform':
                        add(post / Path(*tail), size, sha)
        for point in points.values():
            if point.get('case') == case.name:
                # The caller already authenticated the exact archive/manifest and
                # native reclaim receipt. This does not admit any other package.
                if point.get('manifest') == hashlib.sha256(body).hexdigest():
                    add(folder / 'engine_evidence.tar.zst', point['size'], point['sha'])
        for name in ('brokered_hub_binding.database.json', 'brokered_local_reclaim.intent.json',
                     'brokered_local_reclaim.json'):
            path = folder / name
            if os.path.lexists(path):
                body = checked_bytes(path, 65536)
                add(path, len(body), hashlib.sha256(body).hexdigest())

    for post, context in solvers.items():
        context['rankCount'] = None
        dictionary = post / 'system/decomposeParDict'
        if context['dictionary'] is not None and os.path.lexists(dictionary):
            require(streamed_digest(dictionary) == context['dictionary'], "partition dictionary differs from archive")
            text = checked_bytes(dictionary, 1024**2).decode('utf-8')
            text = re.sub(r'/\*.*?\*/|//[^\n]*', '', text, flags=re.S)
            require('#' not in text and '$' not in text, "indirect partition dictionary")
            values = re.findall(r'\bnumberOfSubdomains\s+([1-9][0-9]*)\s*;', text)
            require(len(values) == 1, "partition count is not explicit")
            count = int(values[0])
            required_mesh = {'boundary', 'faces', 'points', 'owner', 'neighbour',
                             'pointProcAddressing', 'faceProcAddressing', 'cellProcAddressing', 'boundaryProcAddressing'}
            if (count == len(context['meshes']) and set(context['meshes']) == set(range(count))
                    and all(required_mesh <= names for names in context['meshes'].values())):
                context['rankCount'] = count

    working_roots = {post: [(context, False)] for post, context in solvers.items()}
    for case, contexts in inputs.items():
        working_roots.setdefault(case, []).extend((context, True) for context in contexts)
    def reconstructed(path):
        time = openfoam_time(path.parent.name)
        if time is None or time == 0:
            return False  # Initial conditions need exact archived or generated bytes.
        for context, initial_only in working_roots.get(path.parent.parent, ()):
            if time is None or (initial_only and time != 0) or path.name not in context['fields']:
                continue
            count = context['rankCount']
            if count is not None and context['ranks'].get((time, (path.name,))) == set(range(count)):
                return True
        return False

    controls = {'request.json', 'status.json', 'runtime.json', '.execution-owner.json', '.stripped.json',
                'closed_progressive_duplicate_files.complete.json', 'closed_progressive_duplicate_files.intent.json',
                'closed_progressive_sibling_files.complete.json', 'closed_progressive_sibling_files.intent.json'}
    sealed, failures = {}, []
    failed_files = failed_bytes = scanned = 0
    reasons = collections.Counter()
    for entries, path in enumerate(root.rglob('*'), 1):
        require(entries <= 100_000, "workspace preservation entry limit")
        st = path.lstat()
        if stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
            continue  # The existing inventory owns mount/link/continuation checks.
        require(stat.S_ISREG(st.st_mode), "special unpreserved workspace entry")
        scanned += 1
        try:
            cache_field = reconstructed(path)
            known_control = path.parent == root and path.name in controls | {'.execute.lock', '.publication.lock', 'cancelled'}
            bootstrap = path.parent.parent in recipes and path.relative_to(path.parent.parent).as_posix() == 'system/controlDict'
            watchdog = path.name == 'march_budget.json' and path.parent in solvers
            old_mesh = re.fullmatch(r'meshes/[^/]+/constant/polyMesh/.+', path.relative_to(root).as_posix())
            require(path in allowed or path in generated or known_control or bootstrap or watchdog or cache_field or old_mesh,
                    "workspace file has no preservation proof")
            actual = streamed_digest(path)
            if path.parent == root and path.name in ('.execute.lock', '.publication.lock'):
                require(actual[1] == 0 and st.st_nlink == 1, "nonempty or linked native control lock")
            elif path.parent == root and path.name == 'cancelled':
                require(checked_bytes(path, 9) == b'cancelled', "invalid cancellation marker")
            elif path.parent == root and path.name in controls:
                _, control = load(path)
                require(type(control) is dict, "invalid disposable workspace control")
            elif path in allowed and actual in allowed[path]:
                pass
            elif path in generated and actual in generated[path]:
                require(st.st_nlink == 1, "linked generated initial input")
            elif path in allowed:
                require(False, "workspace member differs from preserved archive")
            elif path in generated:
                require(False, "initial input differs from exact native generator")
            elif path.parent.parent in recipes and path.relative_to(path.parent.parent).as_posix() == 'system/controlDict':
                # pipeline._write_minimal_controldict: fixed mesh-process bootstrap,
                # not the actual mesher recipe (which must be preserved above).
                require(actual == ('88a68b96c6080efb8cea28d9777585794f2b30f4a633d21a6cee56e9d7e0ab76', 979)
                        and st.st_nlink == 1, "unrecognized mesh bootstrap dictionary")
            elif path.name == 'march_budget.json' and path.parent in solvers:
                _, marker = load(path, 4096)
                require(type(marker) is dict and {'end_t', 'budget_s', 'wall_start'} <= set(marker)
                        <= {'end_t', 'budget_s', 'wall_start', 'write_stop_signal'}
                        and all(type(marker[k]) is Decimal and marker[k].is_finite() and marker[k] > 0
                                for k in ('end_t', 'budget_s', 'wall_start'))
                        and ('write_stop_signal' not in marker or marker['write_stop_signal'] == int(signal.SIGUSR2))
                        and st.st_nlink == 1, "unrecognized stopped march watchdog")
            elif cache_field:
                require(st.st_nlink == 1 and openfoam_working_field(path), "unrecognized reconstructed field cache")
            elif re.fullmatch(r'meshes/[^/]+/constant/polyMesh/.+', path.relative_to(root).as_posix()):
                tail = path.parts[path.parts.index('polyMesh') + 1:]
                require(actual in meshes.get(tail, ()), "mesh has no exact preserved archive member")
            else:
                raise ValueError("workspace file has no preservation proof")
            sealed[path] = actual
        except (ValueError, OSError) as error:
            failed_files += 1
            failed_bytes += st.st_size
            reason = str(error)[:96] if isinstance(error, ValueError) else type(error).__name__
            reasons[reason] += 1
            if len(failures) < 64:
                failures.append(dict(path=path.relative_to(root).as_posix()[:256], byteSize=st.st_size, reason=reason))
    if failed_files:
        raise WorkspacePreservationError(dict(kind='workspace-preservation', scannedFiles=scanned,
            unprovedFiles=failed_files, unprovedBytes=failed_bytes, examples=failures,
            omittedFiles=failed_files-len(failures), reasons=dict(reasons), complete=True,
            generationErrors={post.relative_to(root).as_posix(): error for post, error in generation_errors.items()}))
    return sealed


def same_diagnostic_projection(local, signed, released_cell):
    if same_json(local, signed):
        return True
    if type(local) is not dict or type(signed) is not dict or type(released_cell) is not dict:
        return False
    if local.keys() != signed.keys():
        return False
    if any(key != "qualityWarnings" and not same_json(local[key], signed[key]) for key in local):
        return False
    expected = signed.get("qualityWarnings")
    actual = local.get("qualityWarnings")
    status = released_cell.get("status")
    under_another_job = released_cell.get("underAnotherJob")
    if (type(expected) is not list or type(actual) is not list or type(status) is not str
            or type(under_another_job) is not bool or len(actual) != len(expected) + 1
            or actual[:len(expected)] != expected):
        return False
    suffix = " under another job" if under_another_job else " (released)"
    return actual[-1] == (f"{RELEASED_CELL_MARKER}: cell was {status}{suffix} at ingest; "
                          "canonical row not changed")


def same_disjoint_diagnostic_projection(local, signed, receipt, released_cell):
    # Disjoint custody compares every persisted attempt field; the signed
    # projection also carries physical context not stored on that attempt.
    # Reuse the existing exact, owner-proved warning rule for v1/infrastructure
    # diagnostics only. Hard-solver authority and raw signed warnings stay exact.
    if (type(local) is not dict or type(signed) is not dict or type(receipt) is not dict
            or not local.keys() <= signed.keys()):
        return False
    release_allowed = (type(receipt.get("version")) is int and (receipt["version"] == 1
        or receipt["version"] == 2 and receipt.get("failureKind") == "infrastructure"))
    return same_diagnostic_projection(local, {key: signed[key] for key in local},
                                      released_cell if release_allowed else None)


def diagnostic_json_literal(value):
    return "'" + encode(value).replace("'", "''") + "'::jsonb"


def same_diagnostic_body(original, body, query):
    if same_json(original, body):
        return True
    if query is None or type(body) is not dict:
        return False
    # The only accepted compact representation is the exact PostgreSQL
    # production transform. Do not reproduce the header rules in Python: the
    # installed function is the authority for removed result/status fields and
    # the archivedReport envelope.
    try:
        compacted = query(
            f"SELECT progressive_report_compact_header({diagnostic_json_literal(original)})::text"
        )
        return len(compacted) == 1 and same_json(json.loads(compacted[0]), body)
    except (ValueError, KeyError, TypeError):
        return False


def same_diagnostic_member(actual, expected):
    member, member_size = actual.get("member"), actual.get("memberSize")
    expected_member, expected_size = expected.get("member"), expected.get("memberSize")
    return (type(member) is str and SHA.fullmatch(member) and type(member_size) is int and member_size > 0
            and type(expected_member) is str and SHA.fullmatch(expected_member)
            and type(expected_size) is int and expected_size > 0
            and member == expected_member and member_size == expected_size)


def same_diagnostic_report(job, local, original, query):
    body = local.get("reportBody")
    if not same_diagnostic_body(original, body, query):
        return False
    if same_json(original, body):
        return True
    if query is None or type(body) is not dict or body.get("archivedReport") is not True:
        return False
    require(UUID.fullmatch(job) and SHA.fullmatch(local["report"])
            and type(local["seq"]) is int and local["seq"] > 0, "invalid compacted diagnostic identity")
    # The hub has authenticated the complete original through archive EOF.
    # A worker header is comparable only as the database's exact compaction
    # of that original, with its own immutable verified archive membership.
    # Never substitute a latest report, trust the marker alone, or hand-code
    # a reduced set of header fields. Keep these rows pinned until discard.
    return query(f"""SELECT w.content_signature FROM progressive_worker_reports w
        JOIN progressive_report_archive_bundles b ON b.id=w.archive_bundle_id
            AND b.sim_job_id=w.sim_job_id AND b.source_kind='worker' AND b.verified_at IS NOT NULL
        JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=w.sim_job_id
            AND m.source_kind='worker' AND m.member_kind='report' AND m.sequence=w.sequence
            AND m.content_signature=w.content_signature
        WHERE w.sim_job_id='{job}'::uuid AND w.sequence={local['seq']}
            AND w.content_signature='{local['report']}' AND w.archived_at IS NOT NULL
            AND w.result_payload_hash IS NULL AND w.report->'archivedReport'='true'::jsonb
            AND w.report={diagnostic_json_literal(body)}
            AND w.report=progressive_report_compact_header({diagnostic_json_literal(original)})
        FOR SHARE OF w,b,m NOWAIT""") == [local["report"]]


def diagnostic_copy_map(copies):
    if type(copies) is not list or not copies:
        return False
    result = {}
    for copy in copies:
        if type(copy) is not dict:
            return False
        sequence, report = copy.get("seq"), copy.get("report")
        if (type(sequence) is not int or sequence <= 0 or sequence in result
                or type(report) is not str or not SHA.fullmatch(report)):
            return False
        result[sequence] = copy
    return result


def diagnostic_short(value):
    if type(value) is str and SHA.fullmatch(value):
        return value[:12] + "..." + value[-12:]
    if type(value) is str and UUID.fullmatch(value):
        return value[:8] + "..." + value[-8:]
    if type(value) in (str, int, float, bool) or value is None:
        return value if type(value) is not str or len(value) <= 128 else value[:125] + "..."
    return type(value).__name__


def diagnostic_copy_summary(copies):
    if type(copies) is not list:
        return {"count": 0, "invalid": True, "sequences": [], "members": []}
    members, invalid = [], False
    for copy in copies[:DIAGNOSTIC_MAX_COPIES]:
        if type(copy) is not dict:
            invalid = True
            continue
        sequence = copy.get("seq")
        if type(sequence) is not int or sequence <= 0:
            invalid = True
        members.append({
            "sequence": sequence if type(sequence) is int else None,
            "report": diagnostic_short(copy.get("report")),
            "staged": diagnostic_short(copy.get("staged")),
            "stagedMatchesReport": copy.get("staged") == copy.get("report")
                if "staged" in copy else None,
            "reportBodyPresent": copy.get("reportBody") is not None,
        })
    return {"count": len(copies), "invalid": invalid or len(copies) > DIAGNOSTIC_MAX_COPIES,
            "sequences": [x["sequence"] for x in members], "members": members}


def diagnostic_sequence_set(copies):
    if type(copies) is not list:
        return set()
    return {copy["seq"] for copy in copies if type(copy) is dict
            and type(copy.get("seq")) is int and copy["seq"] > 0}


def diagnostic_field_differences(*values):
    dictionaries = [value for value in values if type(value) is dict]
    if not dictionaries:
        return []
    keys = set().union(*(value.keys() for value in dictionaries))
    return sorted(key for key in keys
                  if any(not same_json(value.get(key), dictionaries[0].get(key)) for value in dictionaries[1:]))[
        :DIAGNOSTIC_MAX_FIELDS]


def diagnostic_point_mismatch(job, hub_point, worker_point, query, *, disjoint_scope=False):
    signed = hub_point
    verified = signed.get("verified") if type(signed.get("verified")) is dict else {}
    signed_point = verified.get("point") if type(verified.get("point")) is dict else {}
    receipt = worker_point.get("diagnostic") if type(worker_point.get("diagnostic")) is dict else {}
    local_projection = worker_point.get("attempt", {}).get("projection") if type(worker_point.get("attempt")) is dict else None
    signed_projection = signed.get("attempt", {}).get("projection") if type(signed.get("attempt")) is dict else None
    verified_projection = verified.get("projection")
    local_method = worker_point.get("method")
    if local_method is None and type(local_projection) is dict:
        local_method = local_projection.get("methodKey")
    hub_method = signed.get("method")
    # Hub's compact diagnostic row may omit its display method column. The
    # persisted projection returned by verifyDiagnostic is a stronger witness:
    # it was checked against the signed point before this comparison. A null
    # display value is valid only when that witness supplies the same method.
    if hub_method is None and type(verified_projection) is dict:
        hub_method = verified_projection.get("methodKey")
    source_fields = {
        "case": (worker_point.get("case"), signed.get("sourceCase"), signed_point.get("case_slug")),
        "alpha": (worker_point.get("alpha"), signed.get("sourceAlpha"), signed_point.get("aoa_deg")),
        "point": (worker_point.get("point"), signed.get("point"), signed.get("point")),
        "method": (local_method, hub_method, signed_point.get("method_key")),
        "failure": (worker_point.get("failure"),
                    "material_domain" if receipt.get("version") == 1 else receipt.get("failureKind"),
                    "material_domain" if receipt.get("version") == 1 else receipt.get("failureKind")),
    }
    source_differences = [name for name, values in source_fields.items()
                          if any(not same_json(values[0], value) for value in values[1:])]
    worker_copies = worker_point.get("copies")
    hub_copies = signed.get("copies")
    signed_copies = verified.get("copies")
    worker_sequences = diagnostic_sequence_set(worker_copies)
    hub_sequences = diagnostic_sequence_set(hub_copies)
    signed_sequences = diagnostic_sequence_set(signed_copies)
    categories = []
    if len(worker_sequences) != len(worker_copies or []) or len(hub_sequences) != len(hub_copies or []) \
            or len(signed_sequences) != len(signed_copies or []):
        categories.append("copy-shape")
    if worker_sequences != hub_sequences or hub_sequences != signed_sequences:
        categories.append("copy-membership")
    signature_differences, staging_differences, member_differences, body_differences, unverified_copies = [], [], [], [], []
    worker_by_sequence = diagnostic_copy_map(worker_copies) or {}
    hub_by_sequence = diagnostic_copy_map(hub_copies) or {}
    signed_by_sequence = diagnostic_copy_map(signed_copies) or {}
    for sequence in sorted(worker_sequences | hub_sequences | signed_sequences)[:DIAGNOSTIC_MAX_COPIES]:
        worker = worker_by_sequence.get(sequence, {})
        hub = hub_by_sequence.get(sequence, {})
        original = signed_by_sequence.get(sequence, {})
        reports = (worker.get("report"), hub.get("report"), original.get("report"))
        if any(report != reports[0] for report in reports[1:]):
            signature_differences.append({"sequence": sequence,
                                          "worker": diagnostic_short(reports[0]),
                                          "hub": diagnostic_short(reports[1]),
                                          "signed": diagnostic_short(reports[2])})
        if worker.get("staged") != worker.get("report"):
            staging_differences.append({"sequence": sequence,
                                        "report": diagnostic_short(worker.get("report")),
                                        "staged": diagnostic_short(worker.get("staged"))})
        if not original:
            unverified_copies.append({"sequence": sequence,
                                      "hub": {"report": diagnostic_short(hub.get("report")),
                                              "member": diagnostic_short(hub.get("member")),
                                              "memberSize": hub.get("memberSize")},
                                      "worker": {"report": diagnostic_short(worker.get("report")),
                                                 "member": diagnostic_short(worker.get("member")),
                                                 "memberSize": worker.get("memberSize")}})
            continue
        try:
            hub_body_matches = same_diagnostic_body(original.get("reportBody"), hub.get("reportBody"), query)
            worker_body_matches = same_diagnostic_report(job, worker, original.get("reportBody"), query)
        except (ValueError, KeyError, TypeError):
            hub_body_matches = False
            worker_body_matches = False
        if not same_diagnostic_member(hub, original) or not same_diagnostic_member(worker, original):
            member_differences.append({"sequence": sequence,
                                       "worker": {"member": diagnostic_short(worker.get("member")),
                                                   "memberSize": worker.get("memberSize")},
                                       "hub": {"member": diagnostic_short(hub.get("member")),
                                               "memberSize": hub.get("memberSize")},
                                       "signed": {"member": diagnostic_short(original.get("member")),
                                                   "memberSize": original.get("memberSize")}})
        if not hub_body_matches or not worker_body_matches:
            body_differences.append({"sequence": sequence, "hubMatchesSigned": hub_body_matches,
                                     "workerMatchesSigned": worker_body_matches})
    if signature_differences:
        categories.append("copy-signature")
    if staging_differences:
        categories.append("staging-signature")
    if member_differences:
        categories.append("member-bytes")
    if unverified_copies:
        categories.append("unverified-copy")
    if body_differences:
        categories.append("report-body")
    if source_differences:
        categories.append("point-source-fields")
    report_sequence = worker_point.get("seq")
    reported_sequence = worker_point.get("reportedSeq")
    repeated_sequence = (type(report_sequence) is int and type(reported_sequence) is int
                         and reported_sequence >= report_sequence
                         and reported_sequence in worker_sequences
                         and reported_sequence in hub_sequences
                         and reported_sequence in signed_sequences)
    if ((report_sequence != reported_sequence and not repeated_sequence)
            or report_sequence != signed.get("seq")):
        categories.append("sequence")
    projection_differences = []
    if type(local_projection) is dict and type(verified_projection) is dict:
        projections = [local_projection]
        signed_differs = False
        if type(signed_projection) is dict:
            projections.append(signed_projection)
            signed_differs = not same_json(signed_projection, verified_projection)
        projections.append(verified_projection)
        # Match compare's existing disjoint rule: HZ stores only the persisted
        # attempt projection, while the signed reader also returns physical
        # context fields. Diagnostics must not mistake those extra signed keys
        # for mismatches, or hide a differing persisted field.
        disjoint_matches = (disjoint_scope and signed.get("diagnosticOnly") is True
                            and signed.get("attempt") is None and same_disjoint_diagnostic_projection(
                                local_projection, verified_projection, receipt, worker_point.get("releasedCell")))
        if not disjoint_matches and (signed_differs or not same_diagnostic_projection(
                local_projection, verified_projection, worker_point.get("releasedCell"))):
            projection_differences = diagnostic_field_differences(*projections)
            if disjoint_scope:
                projection_differences = [field for field in projection_differences if field in local_projection]
    if projection_differences:
        categories.append("projection-fields")
    copy_membership = {
        "signedCount": len(signed_sequences), "hubCount": len(hub_sequences),
        "workerCount": len(worker_sequences),
        "missingOnHub": sorted(signed_sequences - hub_sequences)[:DIAGNOSTIC_MAX_COPIES],
        "missingOnWorker": sorted(signed_sequences - worker_sequences)[:DIAGNOSTIC_MAX_COPIES],
        "extraOnHub": sorted(hub_sequences - signed_sequences)[:DIAGNOSTIC_MAX_COPIES],
        "extraOnWorker": sorted(worker_sequences - signed_sequences)[:DIAGNOSTIC_MAX_COPIES],
    }
    if any(copy_membership[key] for key in ("missingOnHub", "missingOnWorker", "extraOnHub", "extraOnWorker")) \
            and "copy-membership" not in categories:
        categories.append("copy-membership")
    return {
        "point": diagnostic_short(worker_point.get("point")),
        "sourceFields": {name: [diagnostic_short(value) for value in values] for name, values in source_fields.items()},
        "categories": sorted(set(categories)),
        "sequences": {"worker": worker_point.get("seq"), "reported": worker_point.get("reportedSeq"),
                      "hub": signed.get("seq"), "signedCopies": sorted(signed_sequences)[:DIAGNOSTIC_MAX_COPIES]},
        "copies": {"worker": diagnostic_copy_summary(worker_copies),
                   "hub": diagnostic_copy_summary(hub_copies),
                   "signed": diagnostic_copy_summary(signed_copies)},
        "copyMembership": copy_membership,
        "signatureDifferences": signature_differences,
        "stagingDifferences": staging_differences,
        "memberDifferences": member_differences,
        "unverifiedCopies": unverified_copies,
        "bodyDifferences": body_differences,
        "projectionFields": projection_differences,
    }


def compare_diagnostic(job, hub, worker, query):
    signed = {point["point"]: point for point in hub[3] if "diagnostic" in point}
    disjoint_scope = bool(hub[3]) and all(p.get("diagnosticOnly") is True and p.get("attempt") is None for p in hub[3])
    mismatches = []
    for local in worker[3]:
        if "diagnostic" not in local:
            continue
        point = signed.get(local.get("point"))
        if point is None:
            mismatches.append({"point": diagnostic_short(local.get("point")),
                               "categories": ["point-membership"]})
            continue
        detail = diagnostic_point_mismatch(job, point, local, query, disjoint_scope=disjoint_scope)
        if detail["categories"]:
            mismatches.append(detail)
    return {"kind": "diagnostic-compare", "angles": len([p for p in worker[3] if "diagnostic" in p]),
            "mismatchCount": len(mismatches), "mismatches": mismatches[:DIAGNOSTIC_MAX_ANGLES]}


def hub_scope_diagnostic(query, job, signature, *, allow_unstaged_diagnostics=False):
    # Counts and existing authority predicates only. Never return report bodies,
    # payloads, errors, object paths, or credentials in operator diagnostics.
    qualified = diagnostics_sql([[job, signature]], True,
                                allow_unstaged_diagnostics=allow_unstaged_diagnostics)
    sql = f"""WITH chosen(id,signature) AS {selection([[job, signature]])}
        SELECT jsonb_build_object('kind','hub-readback','counts',jsonb_build_object(
          'completedCases',j.completed_cases,
          'resultAttempts',(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=c.id OR a.engine_job_id=c.id::text),
          'results',(SELECT count(*) FROM results r WHERE r.sim_job_id=c.id OR r.engine_job_id=c.id::text),
          'diagnosticReceipts',(SELECT count(*) FROM progressive_remote_diagnostic_receipts d WHERE d.sim_job_id=c.id),
          'evidenceReceipts',(SELECT count(*) FROM progressive_remote_evidence_receipts e WHERE e.sim_job_id=c.id),
          'reports',(SELECT count(*) FROM progressive_remote_reports r WHERE r.sim_job_id=c.id),
          'sourceCopies',(SELECT count(*) FROM progressive_remote_report_sources s WHERE s.sim_job_id=c.id),
          'verifiedCopyMembers',(SELECT count(*) FROM progressive_remote_report_sources s
            JOIN progressive_remote_reports r ON (r.sim_job_id,r.sequence)=(s.sim_job_id,s.sequence)
            JOIN progressive_report_archive_bundles b ON b.id=r.archive_bundle_id AND b.sim_job_id=c.id
              AND b.source_kind='remote' AND b.verified_at IS NOT NULL AND b.compression='gzip' AND b.archive_format='jsonl'
            JOIN progressive_report_archive_members m ON m.bundle_id=b.id AND m.sim_job_id=c.id
              AND m.sequence=r.sequence AND m.content_signature=r.content_signature
              AND m.source_kind='remote' AND m.member_kind='report'
            WHERE s.sim_job_id=c.id AND r.archived_at IS NOT NULL
              AND r.report->>'executionId'=c.id::text AND r.report->>'assignmentSignature'=c.signature)),
          'scope',jsonb_build_object('v1Overlap',({v1_overlap_sql()}) IS TRUE,
                                    'disjoint',({disjoint_diagnostics_sql()}) IS TRUE))::text
        FROM chosen c JOIN sim_jobs j ON j.id=c.id"""
    try:
        rows = query(sql)
        if not rows:
            return {"kind": "hub-readback", "missingJob": True}
        detail = json.loads(rows[0])
        # Reuse the authoritative query instead of maintaining an approximate
        # second definition of an admissible diagnostic copy or receipt.
        detail["counts"]["qualifiedDiagnostics"] = int(query("SELECT count(*) FROM (" + qualified + ") proof")[0])
        return detail
    except (ValueError, KeyError, TypeError, IndexError):
        return {"kind": "hub-readback", "queryError": "bounded-read-failed"}


def worker_scope_diagnostic(query, job, signature, expected=None):
    short = lambda expr: f"CASE WHEN {expr} IS NULL THEN NULL ELSE left({expr},12)||'...'||right({expr},12) END"
    sql = f"""WITH chosen(id,signature) AS {selection([[job, signature]])}
        SELECT jsonb_build_object(
          'kind','worker-readback',
          'counts',jsonb_build_object(
            'completedCases',j.completed_cases,
            'resultAttempts',(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=c.id),
            'hubReceipts',(SELECT count(*) FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=c.id),
            'reports',(SELECT count(*) FROM progressive_worker_reports w WHERE w.sim_job_id=c.id),
            'staged',(SELECT count(*) FROM progressive_worker_evidence_receipts e WHERE e.sim_job_id=c.id),
            'associations',(SELECT count(*) FROM progressive_worker_evidence_attempts link WHERE link.sim_job_id=c.id),
            'remoteSources',(SELECT count(*) FROM progressive_remote_report_sources source WHERE source.sim_job_id=c.id)),
          'angles',coalesce((SELECT jsonb_agg(jsonb_build_object(
            'attempt',left(a.id::text,8),'result',left(a.result_id::text,8),
            'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
            'status',a.status,'source',a.source,'regime',a.regime,'converged',a.converged,
            'validForPolar',a.valid_for_polar,
            'failureDisposition',a.evidence_payload->>'failure_disposition',
            'errorPresent',a.evidence_payload->>'error' IS NOT NULL,
            'point',{short('h.point_content_signature')},'hubSequence',h.sequence,
            'receiptSequence',h.receipt->>'sequence',
            'receiptReport',{short("h.receipt->>'reportContentSignature'")},
            'reportSequence',w.sequence,'report',{short('w.content_signature')},
            'acknowledged',w.acknowledged_at IS NOT NULL,
            'assignmentMatches',w.assignment_signature=c.signature,
            'staged',{short('staged.content_signature')},
            'stagingMatches',staged.content_signature=w.content_signature,
            'associationCount',(SELECT count(*) FROM progressive_worker_evidence_attempts x
              WHERE x.sim_job_id=c.id AND x.result_attempt_id=a.id AND x.point_content_signature=h.point_content_signature),
            'pointAssociationCount',(SELECT count(*) FROM progressive_worker_evidence_attempts x
              WHERE x.sim_job_id=c.id AND x.point_content_signature=h.point_content_signature),
            'associationSequences',(SELECT coalesce(jsonb_agg(jsonb_build_object(
              'sequence',x.sequence,'attempt',left(x.result_attempt_id::text,8),'point',{short('x.point_content_signature')})
              ORDER BY x.sequence),'[]'::jsonb) FROM (
                SELECT x.sequence,x.result_attempt_id,x.point_content_signature
                FROM progressive_worker_evidence_attempts x
                WHERE x.sim_job_id=c.id AND (x.result_attempt_id=a.id OR x.point_content_signature=h.point_content_signature)
                ORDER BY x.sequence LIMIT {DIAGNOSTIC_MAX_COPIES}) x)
          ) ORDER BY a.engine_case_slug,a.aoa_deg)
          FROM result_attempts a
          LEFT JOIN progressive_worker_hub_receipts h ON h.sim_job_id=a.sim_job_id AND h.result_attempt_id=a.id
          LEFT JOIN progressive_worker_reports w ON w.sim_job_id=a.sim_job_id
            AND w.sequence::text=h.receipt->>'sequence' AND w.content_signature=h.receipt->>'reportContentSignature'
          LEFT JOIN progressive_worker_evidence_receipts staged ON staged.sim_job_id=w.sim_job_id
            AND staged.sequence=w.sequence
          WHERE a.sim_job_id=c.id LIMIT {DIAGNOSTIC_MAX_ANGLES}), '[]'::jsonb)
        )::text
        FROM chosen c JOIN sim_jobs j ON j.id=c.id"""
    try:
        rows = query(sql)
        detail = json.loads(rows[0]) if rows else {"kind": "worker-readback", "missingJob": True}
    except (ValueError, KeyError, TypeError):
        return {"kind": "worker-readback", "queryError": "bounded-read-failed"}
    if expected:
        detail["expected"] = expected
    return detail


def infrastructure_middle_copy(point):
    receipt = point.get("diagnostic", {})
    copies = diagnostic_copy_map(point.get("copies"))
    sequence, reported = point.get("seq"), point.get("reportedSeq")
    return (receipt.get("version") == 2 and receipt.get("failureKind") == "infrastructure"
            and bool(copies) and type(sequence) is int and type(reported) is int
            and reported > sequence and reported != max(copies))


def same_diagnostic_copies(job, local, hub, verified, query, *, allow_unstaged_diagnostics=False,
                           staged_infrastructure=False):
    worker_copies = diagnostic_copy_map(local.get("copies"))
    hub_copies = diagnostic_copy_map(hub.get("copies"))
    signed_copies = diagnostic_copy_map(verified.get("copies"))
    reported_sequence = local.get("reportedSeq")
    if not worker_copies or not hub_copies or not signed_copies:
        return False
    terminal_sequence = max(worker_copies)
    hard = (local.get("unstagedHardSolver") is True and hub.get("unstagedHardSolver") is True
            and local["diagnostic"].get("version") == 2 and local["diagnostic"].get("failureKind") == "hard_solver")
    raw_sequences = {sequence for sequence, copy in worker_copies.items()
                     if copy.get("rawUnstaged") is True or copy.get("archivedUnlinked") is True}
    middle_copy = allow_unstaged_diagnostics and (local["diagnostic"]["version"] == 1 or hard) and (bool(raw_sequences) or hard)
    staged_middle = staged_infrastructure and infrastructure_middle_copy(local) and not raw_sequences
    if (set(worker_copies) != set(hub_copies) or set(hub_copies) != set(signed_copies)
            or local["seq"] not in worker_copies or local.get("reportedSeq") not in worker_copies
            or type(local.get("reportedSeq")) is not int or local["reportedSeq"] < local["seq"]
            or (reported_sequence != local["seq"] and reported_sequence != terminal_sequence
                and not (middle_copy or staged_middle))
            or local["metadataOnly"] is not True):
        return False
    if middle_copy or staged_middle:
        inventory = local.get("reportSequences")
        terminal = worker_copies[terminal_sequence]
        body = signed_copies[terminal_sequence].get("reportBody")
        stop = body.get("stopProof") if type(body) is dict else None
        if (type(inventory) is not list or not inventory
                or any(type(sequence) is not int or sequence <= 0 for sequence in inventory)
                or max(inventory) != terminal_sequence
                or terminal.get("rawUnstaged", False if staged_middle else None) is not False
                or terminal.get("archivedUnlinked", False if staged_middle else None) is not False
                or terminal.get("staged") != terminal["report"]
                or worker_copies[reported_sequence].get("rawUnstaged", False if staged_middle else None) is not False
                or worker_copies[reported_sequence].get("archivedUnlinked", False if staged_middle else None) is not False
                or type(body) is not dict or type(body.get("status")) is not dict
                or body["status"].get("state") not in ("completed", "failed", "cancelled")
                or type(stop) is not dict or stop.get("job_id") != job
                or any(stop.get(field) is not True for field in
                       ("execution_stopped", "producer_stopped", "namespace_verified"))):
            return False
    for sequence, signed in signed_copies.items():
        worker, hub_copy = worker_copies[sequence], hub_copies[sequence]
        raw = worker.get("rawUnstaged") is True
        archived = worker.get("archivedUnlinked") is True
        # JSONB retains the full value, not its original serialization. Prove
        # that whole value against the authenticated original; do not invent
        # local member hashes, staging receipts or compact-header authority.
        if raw and not (allow_unstaged_diagnostics and (local["diagnostic"]["version"] == 1 or hard)
                        and sequence < terminal_sequence and (local["seq"] < reported_sequence or hard)
                        and worker.get("staged") is None and worker.get("member") is None
                        and worker.get("memberSize") is None
                        and same_json(worker.get("reportBody"), signed.get("reportBody"))):
            return False
        if archived and not (allow_unstaged_diagnostics and hard and not raw
                             and sequence < terminal_sequence
                             and worker.get("staged") in (None, worker["report"])
                             and same_diagnostic_member(worker, signed)):
            return False
        if (worker["report"] != signed["report"] or hub_copy["report"] != signed["report"]
                or (not raw and not archived and worker.get("staged") != worker["report"])
                or (not raw and not same_diagnostic_member(worker, signed))
                or not same_diagnostic_member(hub_copy, signed)
                or not same_diagnostic_body(signed.get("reportBody"), hub_copy.get("reportBody"), query)
                or not same_diagnostic_report(job, worker, signed["reportBody"], query)):
            return False
    return True


def compare(job, hub, worker, query=None, *, allow_unstaged_diagnostics=False):
    require(hub[:3] == worker[:3], "installation identity")
    staged_infrastructure = any(infrastructure_middle_copy(point) for point in worker[3])
    if staged_infrastructure:
        # A middle association is not independent removal authority. This
        # extension owns only an entirely metadata-only infrastructure failure
        # whose Hub has no result attempts. Raw/unlinked modes stay separate.
        require(worker[0] == "failed" and all(point.get("metadataOnly") is True
                and point.get("diagnostic", {}).get("version") == 2
                and point["diagnostic"].get("failureKind") == "infrastructure"
                and all(copy.get("rawUnstaged", False) is False
                        and copy.get("archivedUnlinked", False) is False for copy in point.get("copies", []))
                for point in worker[3])
                and all(point.get("diagnosticOnly") is True and point.get("attempt") is None
                    and point.get("diagnostic", {}).get("version") == 2
                    and point["diagnostic"].get("failureKind") == "infrastructure" for point in hub[3]),
                "unproved staged infrastructure ownership")
    if staged_infrastructure or (allow_unstaged_diagnostics and (any(point.get("unstagedHardSolver") is True for point in worker[3]) or any(
            copy.get("rawUnstaged") is True or copy.get("archivedUnlinked") is True
            for point in worker[3] for copy in point.get("copies", [])))):
        # Per-point discovery must not hide an extra raw report with different
        # case coordinates, an empty polar, or otherwise unavailable sources.
        inventories = [point.get("reportSequences") for point in worker[3]]
        expected = inventories[0]
        covered = {copy["seq"] for point in worker[3] for copy in point.get("copies", [])}
        require(type(expected) is list and 0 < len(expected) <= DIAGNOSTIC_MAX_COPIES
                and all(type(seq) is int and seq > 0 for seq in expected)
                and len(expected) == len(set(expected))
                and all(same_json(expected, inventory) for inventory in inventories)
                and set(expected) == covered, "unproved worker report copy")
        if staged_infrastructure:
            final = max(expected)
            for point in hub[3]:
                copies = diagnostic_copy_map(point.get("verified", {}).get("copies")) or {}
                body = copies.get(final, {}).get("reportBody")
                status = body.get("status") if type(body) is dict else None
                result = body.get("result") if type(body) is dict else None
                stop = body.get("stopProof") if type(body) is dict else None
                require(type(status) is dict and type(result) is dict and type(stop) is dict
                        and status.get("state") == result.get("state") == "failed"
                        and status.get("completed_cases") == status.get("total_cases") == worker[1]
                        and stop.get("job_id") == job and stop.get("version") == 1
                        and stop.get("remaining") == [] and stop.get("error") is None
                        and all(stop.get(field) is True for field in
                            ("execution_stopped", "producer_stopped", "namespace_verified")),
                        "unproved staged infrastructure terminal stop")
    points = {}
    diagnostic = {}
    for p in hub[3]:
        if "diagnostic" in p:
            require(p["point"] not in diagnostic and SHA.fullmatch(p["member"]) and p["memberSize"] > 0,
                    "ambiguous diagnostic report")
            diagnostic[p["point"]] = p
            continue
        key = (p["case"], p["alpha"])
        require(key not in points, "ambiguous angle")
        points[key] = p
    matched = set()
    for local in worker[3]:
        key = (local["case"], local["alpha"])
        require(key not in matched, "duplicate worker angle")
        matched.add(key)
        if "diagnostic" in local:
            signed = diagnostic.pop(local["point"], None)
            receipt = local["diagnostic"]
            require(signed is not None and same_json(signed["diagnostic"], receipt) and key not in points
                    and receipt["kind"] == "retained-progressive-diagnostic" and type(receipt["version"]) is int
                    and receipt["version"] in (1, 2) and receipt["executionId"] == job
                    and (local["failure"] == "material_domain" if receipt["version"] == 1
                         else receipt["failureKind"] == local["failure"])
                    and receipt["sequence"] == signed["seq"] == local["seq"]
                    and receipt["pointContentSignature"] == signed["point"] == local["point"]
                    and receipt["reportContentSignature"] == signed["report"] == local["report"]
                    and SHA.fullmatch(signed["point"]) and SHA.fullmatch(signed["report"]),
                    "diagnostic receipt")
            disjoint = signed.get("diagnosticOnly") is True
            hard = signed.get("unstagedHardSolver") is True
            if hard or (allow_unstaged_diagnostics and receipt["version"] == 2 and receipt["failureKind"] == "hard_solver"):
                require(allow_unstaged_diagnostics and hard and disjoint
                        and local.get("unstagedHardSolver") is True and local.get("metadataOnly") is True
                        and all(p.get("unstagedHardSolver") is True and p.get("diagnosticOnly") is True
                                and p.get("attempt") is None and p["diagnostic"]["version"] == 2
                                and p["diagnostic"]["failureKind"] == "hard_solver" for p in hub[3]),
                        "unproved v2 hard-solver diagnostic ownership")
            if receipt["version"] == 1 or disjoint:
                verified = signed.get("verified")
                projection_matches = verified is not None and (
                    (all(p.get("diagnosticOnly") is True and p.get("attempt") is None for p in hub[3])
                     and same_disjoint_diagnostic_projection(local["attempt"]["projection"], verified["projection"],
                                                            receipt, local.get("releasedCell")))
                    if disjoint else
                    (signed.get("attempt", {}).get("id")
                     and same_json(verified["projection"], signed["attempt"]["projection"])
                     and same_diagnostic_projection(local["attempt"]["projection"], verified["projection"],
                                                    local.get("releasedCell"))))
                require(verified is not None
                        and local.get("attempt", {}).get("id") == local["remote"]
                        and same_diagnostic_report(job, local, verified["report"], query)
                        and same_diagnostic_copies(job, local, signed, verified, query,
                                                   allow_unstaged_diagnostics=allow_unstaged_diagnostics,
                                                   staged_infrastructure=staged_infrastructure)
                        and projection_matches
                        and (verified["point"]["case_slug"], verified["point"]["aoa_deg"]) == key,
                        "v1 diagnostic source or attempt differs")
            points[key] = dict(signed, method=local["method"])
            continue
        p = points[key]
        require("hmac" not in p and all(p[k] == local[k] for k in (
            "upload", "seq", "id", "remote", "rid", "method", "point")), "attempt identity")
        if "attempt" in p or "attempt" in local:
            require(type(p.get("attempt")) is dict and type(local.get("attempt")) is dict
                    and p["attempt"].get("id") == p["id"]
                    and local["attempt"].get("id") == p["remote"]
                    and type(p["attempt"].get("projection")) is dict
                    and same_json(p["attempt"]["projection"], local["attempt"].get("projection")),
                    "terminal attempt projection differs between hosts")
        r = local["receipt"]
        canonical, remote, source = r["canonical"], r["remote"], r["source"]
        require(r["kind"] == "hub-progressive-evidence-custody" and r["brokeredUploadId"] == p["upload"]
                and canonical["resultId"] == p["result"] and canonical["resultAttemptId"] == p["id"]
                and canonical["archiveId"] == p["archive"] and canonical["artifactId"] == p["artifact"]
                and source["engineJobId"] == job and source["engineCaseSlug"] == key[0]
                and source["aoaDeg"] == key[1] and source["remoteResultAttemptId"] == p["remote"]
                and source["remoteResultId"] == p["rid"] and source["promiseId"] == hub[2]
                and source["solverId"] == N["SOLVER"]
                and source["progressiveEvidence"]["pointContentSignature"] == p["point"]
                and source["progressiveEvidence"]["sequence"] == p["seq"], "result receipt")
        require(all(remote[original] == p[field] for original, field in (
            ("generation", "generation"), ("objectKey", "key"), ("bucket", "bucket"), ("crc32c", "crc"),
            ("storedSha256", "sha"), ("storedByteSize", "size"), ("manifestSha256", "manifest"),
            ("manifestByteSize", "manifestSize"), ("bundledFileCount", "members"),
            ("tarSha256", "tarSha"), ("tarByteSize", "tarSize"))), "archive receipt")
        require(isinstance(local["hmac"], str) and len(local["hmac"]) >= 32, "missing authentication")
        p["hmac"] = local["hmac"]
        p["receipt"] = r
    require(not diagnostic and set(points) == matched, "unmatched report")
    return points


def checked_bytes(path, limit):
    require(path.resolve(strict=True) == path, "unsafe file path")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and 0 < st.st_size <= limit, "unexpected file size")
        data = stream.read(st.st_size + 1)
        require(len(data) == st.st_size and os.path.samestat(path.lstat(), st), "changed file")
        return data


def scientific(root, state, points, terminal_failed=False, terminal_report=None, *, result_seal=None,
               raw_validator=None, raw_paths=None):
    def unique_fields(items):
        value = {}
        for key, item in items:
            require(key not in value, "duplicate scientific field")
            value[key] = item
        return value

    raw = checked_bytes(root / "result.json", 192 * 1024**2)
    data = json.loads(raw, object_pairs_hook=unique_fields)
    sealed_result = {'sha256':hashlib.sha256(raw).hexdigest(),'byteSize':len(raw)} if result_seal is not None else None
    del raw  # Do not retain a second aggregate result buffer through archive checks.
    require(data["job_id"] == root.name and data["state"] == state, "terminal result identity")
    if terminal_failed and terminal_report is not None:
        require(same_json(data, terminal_report["result"]), "terminal local result differs from signed report")
    remaining = set(points)
    directories = set()
    for polar in data["polars"]:
        useful, attempts = polar["points"], polar["attempts"]
        # A failed producer can retain every erroneous attempt while publishing
        # no useful points. Only authenticated metadata diagnostics may use this
        # shape; ordinary evidence keeps the exact points == attempts contract.
        require(type(useful) is list and type(attempts) is list and
                (terminal_failed or same_json(useful, attempts) or (not useful and attempts)), "additional point data")
        if terminal_failed:
            _terminal_redundant_points(polar)
            require(not useful or terminal_report is not None, "terminal redundant points lack signed original")
        for a in polar["attempts"]:
            require(type(a) is dict, "malformed scientific attempt")
            case, angle = key = (a["case_slug"], a["aoa_deg"])
            require(key in remaining and re.fullmatch(r"[a-zA-Z0-9._-]+", case)
                    and case not in (".", ".."), "additional scientific attempt")
            remaining.remove(key)
            p = points[key]
            require(useful or not attempts or "diagnostic" in p
                    or terminal_failed or raw_validator is not None, "additional point data")
            require(a.get("method_key") == p["method"] and a.get("converged") is False
                    and not a.get("images") and not a.get("mean_images") and not a.get("video"),
                    "productive or media-bearing angle")
            if "diagnostic" in p:
                version = p["diagnostic"]["version"]
                require(type(version) is int and version in (1, 2), "unsupported diagnostic receipt")
                failure = "material_domain" if version == 1 else p["diagnostic"]["failureKind"]
                require(set(a) <= DIAGNOSTIC_POINT_FIELDS, "unknown diagnostic point fields")
                require(a.get("failure_disposition") == failure and type(a.get("error")) is str and a["error"]
                        and not a.get("evidence_artifacts")
                        and all(a.get(k) is None for k in ("cl", "cd", "cm", "cl_cd", "cl_std", "cd_std", "cm_std", "strouhal",
                            "force_history", "steady_history", "frame_track", "urans_cycle_certificate",
                            "aperiodic_mean_certificate", "no_shedding_certificate", "rans_hold_certificate")),
                        "diagnostic with scientific output")
                verified = p.get("verified")
                require(type(verified) is dict and same_json(a, verified["point"]) and same_json(
                        {k: polar.get(k) for k in ("chord", "speed", "reynolds", "mach")}, verified["polar"])
                        and same_json(data.get("engine"), verified["report"]["result"].get("engine"))
                        and same_json(data.get("mesh_recovery_version"),
                                      verified["report"]["result"].get("mesh_recovery_version")),
                        f"v{version} diagnostic local result differs")
                continue
            if a.get("force_history") or a.get("steady_history"):
                require(p["history"] or (terminal_failed and terminal_report is not None), "history not archived")
            artifacts = a["evidence_artifacts"]
            names = [entry["path"] for entry in artifacts if entry["kind"] == "manifest"]
            require(len(names) == 1 and re.fullmatch(r"a[0-9]+/evidence/evidence_manifest\.json", names[0]),
                    "unsupported source evidence layout")
            folder = root / "cases" / case / Path(names[0]).parent
            require(folder not in directories and folder.resolve(strict=True) == folder,
                    "ambiguous evidence path")
            directories.add(folder)
            raw = raw_validator is not None and os.path.lexists(folder / 'engine_evidence.tar.zst')
            if not raw:
                require(set(os.listdir(folder)) == {"brokered_hub_binding.database.json", "brokered_local_reclaim.json",
                        "brokered_local_reclaim.intent.json", "evidence_manifest.json"}, "local evidence remains")
            manifest = checked_bytes(folder / "evidence_manifest.json", 64 * 1024**2)
            require(len(manifest) == p["manifestSize"] and hashlib.sha256(manifest).hexdigest() == p["manifest"],
                    "manifest does not match cloud")
            m = json.loads(manifest)
            require(m["aoaDeg"] == angle and m["methodKey"] == p["method"]
                    and not any((m.get("media") or {}).get(name) for name in ("instantaneous", "mean", "video")),
                    "unmatched media or solver")
            members = {(x["path"], x["byteSize"], x["sha256"]) for x in m["files"]}
            excluded = set(m.get("bundleExcludes") or []) | {"frames"}
            prefix = Path(names[0]).parent.as_posix() + "/"
            pack = 0
            for entry in artifacts:
                require(entry["path"].startswith(prefix), "foreign evidence")
                name = entry["path"][len(prefix):]
                ident = (name, entry["byte_size"], entry["sha256"])
                if entry["kind"] == "manifest":
                    require(ident == ("evidence_manifest.json", p["manifestSize"], p["manifest"]), "manifest link")
                elif entry["kind"] == "engine_bundle":
                    pack += 1
                    require(ident == ("engine_evidence.tar.zst", p["size"], p["sha"]), "archive link")
                else:
                    require(ident in members and all(name != x and not name.startswith(x + "/") for x in excluded),
                            "unarchived member")
            require(pack == 1, "archive missing")
            if raw:
                raw_paths.update(raw_validator(root, folder, p))
                continue
            ack, intent, done = [json.loads(checked_bytes(folder / name, 65536)) for name in (
                "brokered_hub_binding.database.json", "brokered_local_reclaim.intent.json", "brokered_local_reclaim.json")]
            auth = ack["authorization"]
            require(ack["state"] == "hub_progressive_custody" and auth == intent["authorization"] == done["authorization"]
                    and auth["jobId"] == root.name and auth["caseSlug"] == case and auth["evidenceBase"] == prefix[:-1]
                    and auth["receiptHmac"] == p["hmac"] and auth["receipt"] == p["receipt"]
                    and intent["kind"] == "brokered-local-evidence-reclaim-intent"
                    and done["state"] == "complete" and done["intentSha256"] == digest(intent)
                    and sorted(x["name"] for x in intent["paths"]) == done["deletedPaths"]
                    and sum(x["byteSize"] for x in intent["paths"]) == intent["plannedBytes"] == done["bytesDeleted"],
                    "native custody differs")
    require(not remaining, "unreported angle")
    if result_seal is not None:
        result_seal.update(sealed_result)
    return directories


# Read-only verification in the deployed credentialless worker environment. The
# parser streams to EOF and checks every member, including the manifest itself.
VERIFY_ABORTED = r"""
import sys,json,hashlib,os
from pathlib import Path
src=Path("/app/src")
if hashlib.sha256((src/"airfoilfoam/evidence_store.py").read_bytes()).hexdigest()!="f0faa9c24a0577671ddfed8fd489ac70e6d557abbf1c4418b379611472efd5ab":
 print(json.dumps({"error":"verifier-revision"}));raise SystemExit(2)
sys.path.insert(0,str(src))
from airfoilfoam.evidence_store import verify_local_archive_manifest_members
try:
 d=Path('/data/airfoilfoam/jobs') / sys.argv[1]
 if d.resolve()!=d or not d.is_dir():raise ValueError("archive root")
 manifest=(d/"evidence_manifest.json").read_bytes()
 if hashlib.sha256(manifest).hexdigest()!=sys.argv[2]:raise ValueError("manifest fingerprint")
 archive,n=verify_local_archive_manifest_members(d/"engine_evidence.tar.zst",expected_manifest=manifest)
 print(json.dumps([archive.stored_sha256,archive.stored_size,archive.tar_sha256,archive.tar_size,n]))
except Exception:
 print(json.dumps({"error":"archive-invalid"}));raise SystemExit(3)
"""


def streamed_digest(path):
    with path.open("rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and path.resolve(strict=True) == path and
                os.path.samestat(st, path.lstat()), "invalid interrupted member")
        sha = hashlib.sha256()
        while block := stream.read(1024 * 1024):
            sha.update(block)
        again = path.lstat()
        require(os.path.samestat(st, again) and st.st_size == again.st_size
                and st.st_ctime_ns == again.st_ctime_ns, "interrupted data changed")
        return sha.hexdigest(), st.st_size


def verify_aborted_bundle(root, path, sha):
    require(root.parent == VOLUME / "jobs", "wrong verifier volume")
    cmd = ["docker", "exec", "-i", "hz-solver2-sweeper-1", "nice", "-n", "19",
           "/opt/airfoilfoam-retention/bin/python", "-IB", "-",
           str(path.relative_to(root.parent)), sha]
    try:
        proc = subprocess.run(cmd, input=VERIFY_ABORTED, capture_output=True, timeout=100, check=True, text=True)
        return json.loads(proc.stdout)
    except subprocess.CalledProcessError as err:
        try:
            marker = json.loads(err.stdout).get("error")
        except (TypeError, ValueError, AttributeError):
            marker = None
        if marker == "verifier-revision":
            raise ValueError("interrupted archive verifier revision") from err
        raise ValueError("unverified interrupted archive") from err
    except (subprocess.SubprocessError, ValueError) as err:
        raise ValueError("unverified interrupted archive") from err


def interrupted_angle(root, folders, points, state):
    """Allow only the next unpublished, no-media angle of a cancelled sweep."""
    found = {f.parent for f in root.glob("cases/*/*/evidence/evidence_manifest.json")}
    if found == folders:
        return None
    require(state["state"] == "cancelled" and len(found - folders) == 1 and folders <= found and
            len(folders) == len(points) == state["completed_cases"] and points, "additional evidence directory")
    folder, = found - folders
    case = folder.parent.parent.name
    index = len(points)
    require(re.fullmatch(r"[a-zA-Z0-9._-]+", case) and case not in (".", "..") and
            folder == root / "cases" / case / f"a{index}" / "evidence" and
            folder.resolve(strict=True) == folder and
            set(os.listdir(folder)) == {"engine_evidence.tar.zst", "evidence_manifest.json",
                                        "openfoam", "time_directories"}, "unsupported interrupted workspace")
    request = N["stable_read"](root / "request.json", root.name)
    angles = request["aoa"]["angles"]
    require(type(angles) is list and index < len(angles) == state["total_cases"] and
            len(set(angles)) == len(angles) and {(case, a) for a in angles[:index]} == set(points)
            and all(root / "cases" / case / f"a{i}" / "evidence" in folders for i in range(index)),
            "interrupted sweep differs")
    manifest = checked_bytes(folder / "evidence_manifest.json", 64 * 1024**2)
    m = json.loads(manifest)
    media = m["media"]
    expected = Path("/data/airfoilfoam/jobs") / root.name / "cases" / case
    require(m["casePath"] == str(expected) and m["postPath"] == str(expected / f"transient_a{index}") and
            m["aoaDeg"] == angles[index] and (case, angles[index]) not in points and
            m["methodKey"] == "openfoam.urans" and all(p["method"] == m["methodKey"] for p in points.values()) and
            not any(media[key] for key in ("instantaneous", "mean", "video", "requestedFields")) and
            m.get("bundleExcludes") == ["frames"] and type(m["files"]) is list and m["files"],
            "unmatched interrupted angle")
    bundle = folder / "engine_evidence.tar.zst"
    sha = hashlib.sha256(manifest).hexdigest()
    archive, size, tar, length, count = verify_aborted_bundle(root, folder, sha)
    require(SHA.fullmatch(tar) and length > 0 and count == len(m["files"])
            and (archive, size) == streamed_digest(bundle), "unverified interrupted members")
    expected = set()
    for entry in m["files"]:
        rel = Path(entry["path"])
        require(not rel.is_absolute() and ".." not in rel.parts and len(rel.parts)>1
                and rel.parts[0] in ("openfoam", "time_directories") and str(rel) == entry["path"]
                and rel not in expected, "interrupted member path")
        expected.add(rel)
        member = folder / rel
        require(member.resolve(strict=True) == member and stat.S_ISREG(member.lstat().st_mode)
                and streamed_digest(member) == (entry["sha256"], entry["byteSize"]), "interrupted member bytes")
    actual = set()
    for item in folder.rglob("*"):
        require(not item.is_symlink(), "linked interrupted angle")
        if not item.is_dir() and item not in (bundle, folder / "evidence_manifest.json"):
            actual.add(item.relative_to(folder))
    require(expected == actual, "unlisted interrupted member")
    return {"case": case, "index": index, "angle": angles[index], "manifest": sha,
            "archive": archive, "bytes": size, "tar": tar, "members": count}


def quarantine_namespace(root, mesh, *, allow_missing=False):
    volume, job = Path(mesh["volume"]), mesh["job"]
    require(UUID.fullmatch(job) and type(mesh["lastIndex"]) is int and mesh["lastIndex"] >= 0
            and root in (volume / "jobs" / job, volume / "submissions" / job / STAGE),
            "foreign quarantine mesh namespace")
    # Also reject same-device binds on jobs/submissions and their job ancestor;
    # the codec's unchanged check already rejects mounts at/below the owner.
    escapes = {"040": " ", "011": "\t", "012": "\n", "134": chr(92)}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, separator, _ = line.partition(" - ")
        fields = left.split()
        require(separator and len(fields) >= 6, "unreadable quarantine mount identity")
        mount = Path(re.sub(r"\\(040|011|012|134)", lambda m: escapes[m[1]], fields[4]))
        require(mount.is_absolute() and not (mount.is_relative_to(root) or
                (mount != volume and mount.is_relative_to(volume) and root.is_relative_to(mount))),
                "mounted quarantine path")
    actual = root.parent if allow_missing and not os.path.lexists(root) else root
    with quarantine_directory(actual,Path(),mesh):
        pass


def quarantine_stat(value):
    return [value.st_dev, value.st_ino, value.st_mode, value.st_nlink,
            value.st_size, value.st_mtime_ns, value.st_ctime_ns]


@contextlib.contextmanager
def quarantine_directory(root, relative, mesh):
    """Walk every ancestor with openat/NOFOLLOW, retaining the actual handles."""
    volume = Path(mesh["volume"])
    require(root.is_absolute() and root.is_relative_to(volume) and not relative.is_absolute()
            and not set(relative.parts) & {".", ".."}, "unsafe quarantine mesh path")
    root_parts = root.parts[1:]
    with contextlib.ExitStack() as opened:
        def directory(name, parent=None):
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            opened.callback(os.close, fd)
            return fd
        fd = directory('/')
        entries, identities, volume_mount = [], [], None
        current = Path('/')
        for part in (*root_parts, *relative.parts):
            before = os.stat(part, dir_fd=fd, follow_symlinks=False)
            require(stat.S_ISDIR(before.st_mode), "aliased quarantine mesh ancestor")
            parent, fd = fd, directory(part, fd)
            after = os.fstat(fd)
            require(os.path.samestat(before, after), "quarantine mesh ancestor changed")
            current /= part
            mount = [line.split(':',1)[1].strip() for line in Path(f'/proc/self/fdinfo/{fd}').read_text().splitlines()
                     if line.startswith('mnt_id:')]
            require(len(mount) == 1 and mount[0].isdigit(), "quarantine mesh mount identity unavailable")
            if current == volume:
                volume_mount, device = mount[0], after.st_dev
            if current.is_relative_to(volume):
                require(volume_mount is not None and mount[0] == volume_mount and after.st_dev == device,
                        "mounted quarantine mesh ancestor")
            entries.append((parent,part,after))
            if current.is_relative_to(root):
                # The owner's ctime/mtime legitimately change on publication
                # lock creation and detach. Its device/inode/mode do not.
                identities.append([str(current.relative_to(root)), *(quarantine_stat(after)[:3]
                    if current == root else quarantine_stat(after))])
        yield fd,identities
        for parent,part,before in entries:
            require(os.path.samestat(before, os.stat(part, dir_fd=parent, follow_symlinks=False)),
                    "quarantine mesh ancestor changed")


def quarantine_mesh_link(root, path, before, mesh):
    relative = str(path.relative_to(root))
    match = re.fullmatch(r'cases/c2_u166/(?:transient_a(0|[1-9][0-9]*)/)?constant/polyMesh', relative)
    require(match is not None and (match[1] is None or int(match[1]) <= mesh["lastIndex"])
            and stat.S_ISLNK(before.st_mode) and before.st_nlink == 1, "unapproved quarantine mesh link")
    with quarantine_directory(root, path.relative_to(root).parent, mesh) as (parent, source_dirs):
        # O_PATH reads the link itself even if its absolute container target is
        # dangling on the host or after detach; it never follows that target.
        fd = os.open(path.name, os.O_PATH | os.O_NOFOLLOW, dir_fd=parent)
        try:
            require(quarantine_stat(os.fstat(fd)) == quarantine_stat(before), "quarantine mesh link changed")
            raw = os.readlink('', dir_fd=fd)
            prefix = '/data/airfoilfoam/jobs/'+mesh["job"]+'/meshes/c2/'
            require(re.fullmatch(re.escape(prefix)+r'recipe-[a-f0-9]{64}/constant/polyMesh',raw) is not None,
                    "foreign quarantine mesh target")
            target = Path(raw).relative_to('/data/airfoilfoam/jobs/'+mesh["job"])
            with quarantine_directory(root, target, mesh) as (_, target_dirs):
                require(quarantine_stat(os.stat(path.name,dir_fd=parent,follow_symlinks=False)) == quarantine_stat(before)
                        and quarantine_stat(os.fstat(fd)) == quarantine_stat(before), "quarantine mesh link changed")
                return [relative,raw,quarantine_stat(before),source_dirs,target_dirs]
        finally:
            os.close(fd)


def quarantine_mesh_digest(parent, path, before):
    # The inventory keeps this verified NOFOLLOW ancestor chain open for the
    # whole directory. Reopening it for every sibling repeated every ancestor
    # stat and /proc fdinfo read without improving the leaf's byte proof.
    fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
    with os.fdopen(fd, 'rb') as stream:
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and quarantine_stat(os.fstat(stream.fileno())) == quarantine_stat(before), "quarantine mesh file changed")
        sha, size = hashlib.sha256(), 0
        while block := stream.read(1024 * 1024):
            size += len(block)
            sha.update(block)
        require(size == before.st_size and quarantine_stat(os.fstat(stream.fileno())) == quarantine_stat(before)
                and quarantine_stat(os.stat(path.name,dir_fd=parent,follow_symlinks=False)) == quarantine_stat(before),
                "quarantine mesh bytes changed")
        return [sha.hexdigest(),size]


def quarantine_json_file(root, relative, mesh, limit):
    def unique(items):
        value = {}
        for key,item in items:
            require(key not in value, "duplicate continuation metadata field")
            value[key] = item
        return value
    with quarantine_directory(root,relative.parent,mesh) as (parent,_):
        fd = os.open(relative.name,os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW,dir_fd=parent)
        with os.fdopen(fd,'rb') as stream:
            before = os.fstat(stream.fileno())
            require(stat.S_ISREG(before.st_mode) and before.st_nlink==1 and 0<before.st_size<=limit,
                    "unsafe or oversized continuation metadata")
            raw = stream.read(before.st_size+1)
            require(len(raw)==before.st_size and quarantine_stat(os.fstat(stream.fileno()))==quarantine_stat(before)
                    and quarantine_stat(os.stat(relative.name,dir_fd=parent,follow_symlinks=False))==quarantine_stat(before),
                    "continuation metadata changed while reading")
    value = json.loads(raw,object_pairs_hook=unique,
                       parse_constant=lambda _: require(False,"nonfinite continuation metadata"))
    return value,{'sha256':hashlib.sha256(raw).hexdigest(),'byteSize':len(raw)},quarantine_stat(before)


def interrupted_continuation(root, mesh, result_seal):
    """Only redundant per-case metadata of this acknowledged interrupted job.

    Match storage.JobStore's complete projection, as historical-directory
    retention does. A filename/hash alone is not authority for its contents.
    """
    folder = root/'continuation-metadata'
    if not os.path.lexists(folder):
        return None
    require(result_seal is not None, "continuation metadata lacks authoritative result seal")
    result,actual,_ = quarantine_json_file(root,Path('result.json'),mesh,192*1024**2)
    require(actual==result_seal and result.get('job_id')==mesh['job'] and result.get('state')=='failed',
            "authoritative continuation result changed")
    case = 'c2_u166'
    by_case = None
    for polar in result['polars']:
        physical = {k:polar.get(k) for k in ('speed','chord','reynolds','mach')}
        for collection in ('points','attempts'):
            require(type(polar[collection]) is list, "invalid continuation result collection")
            for point in polar[collection]:
                require(type(point) is dict and point.get('case_slug')==case, "foreign continuation result case")
                if by_case is None:
                    by_case = {**physical,'points':[],'attempts':[]}
                require(all(same_json(by_case[k],value) for k,value in physical.items()), "ambiguous continuation physical setup")
                by_case[collection].append(point)
    require(by_case is not None, "unreported continuation metadata")
    name = hashlib.sha256(case.encode()).hexdigest()+'.json'
    def exact_entry(fd):
        # Stop after a second entry, including a directory/link. This branch
        # permits one file and must not allocate an unbounded directory list.
        # A fresh open file description avoids sharing scandir's directory
        # offset with the previous enumeration of this still-pinned directory.
        scan = os.open('.',os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,dir_fd=fd)
        try:
            require(os.path.samestat(os.fstat(scan),os.fstat(fd)), "continuation metadata directory changed")
            with os.scandir(scan) as entries:
                first = next(entries,None)
                require(first is not None and first.name==name and next(entries,None) is None,
                        "unexpected continuation metadata entries")
        finally:
            os.close(scan)
    with quarantine_directory(root,Path('continuation-metadata'),mesh) as (fd,_):
        before = os.fstat(fd)
        exact_entry(fd)
        value,seal,identity = quarantine_json_file(root,Path('continuation-metadata')/name,mesh,64*1024**2)
        expected = dict(schema_version=1,case_slug=case,job_id=mesh['job'],requested_engine=result.get('requested_engine'),
                        engine=result.get('engine'),polars=[by_case])
        require(same_json(value,expected), "unreported continuation metadata contents")
        require(quarantine_stat(os.fstat(fd))==quarantine_stat(before), "continuation metadata directory changed")
        exact_entry(fd)
    return {'result':actual,'sha256':digest([name,identity,seal,quarantine_stat(before)]),'files':1}


def inventory(root, directories, created_publication=None, interrupted_bundle=None, *, quarantined_paths=None,
              quarantine_mesh=None, continuation_result=None, authenticated_paths=None, preserved_paths=None):
    links = collections.Counter()
    seen = set()
    total = files = 0
    fingerprint = hashlib.sha256()
    mesh_links = []
    def classify(directory):
        nonlocal total, files
        with os.scandir(directory) as stream, contextlib.ExitStack() as held:
            mesh_parent = None
            for entry in sorted(stream, key=lambda x: x.name):
                name = entry.name
                path = Path(entry.path)
                st = entry.stat(follow_symlinks=False)
                if created_publication is not None and directory == root and name == ".publication.lock":
                    require(publication_identity(st) == created_publication, "publication lock changed")
                    continue
                require((authenticated_paths is not None and path in authenticated_paths) or
                        (quarantined_paths is not None and path in quarantined_paths) or path == interrupted_bundle or not re.search(r"(?:\.tar(?:\..*)?$|^core(?:\..*)?$|quarantine|forensic|retention-hold|"
                                      r"\.(?:png|webp|mp4|mov|avi|mkv|vtu|vtk|vti|vtp)$)", name, re.I),
                        "local archive, diagnostic or media")
                if name == "evidence_manifest.json":
                    seen.add(directory)
                fingerprint.update(encode([str(path.relative_to(root)), st.st_dev, st.st_ino,
                                           st.st_size, st.st_mtime_ns, st.st_ctime_ns]).encode())
                require(st.st_dev == root_device, "foreign mount")
                if quarantined_paths is not None:
                    require(not stat.S_ISREG(st.st_mode) or st.st_nlink == 1, "linked or mounted quarantine workspace")
                    if stat.S_ISLNK(st.st_mode):
                        require(quarantine_mesh is not None, "linked or mounted quarantine workspace")
                        mesh_links.append(quarantine_mesh_link(root,path,st,quarantine_mesh))
                        files += 1
                        total += st.st_blocks * 512
                        continue
                if stat.S_ISLNK(st.st_mode):
                    require(name in ("polyMesh", "uniform") and st.st_nlink == 1, "unknown link")
                    raw = Path(os.readlink(path))
                    if raw.is_absolute():
                        container = Path("/data/airfoilfoam/jobs") / root.name
                        require(name == "polyMesh" and raw.is_relative_to(container / "meshes")
                                and ".." not in raw.parts, "foreign absolute link")
                        target = root / raw.relative_to(container)
                    else:
                        target = Path(os.path.normpath(path.parent / raw))
                    require(target.is_relative_to(root) and target.name == name and target.resolve(strict=True) == target
                            and target.is_dir(), "foreign mesh or time")
                    fingerprint.update(os.fsencode(raw))
                    files += 1
                    total += st.st_blocks * 512
                elif stat.S_ISDIR(st.st_mode):
                    total += st.st_blocks * 512
                    classify(path)
                else:
                    require(stat.S_ISREG(st.st_mode), "non-regular workspace entry")
                    if preserved_paths is not None:
                        require(path in preserved_paths and streamed_digest(path) == preserved_paths[path],
                                "workspace file lacks unchanged preservation proof")
                    if quarantine_mesh is not None and path.is_relative_to(root / 'meshes'):
                        if mesh_parent is None:
                            mesh_parent,_ = held.enter_context(quarantine_directory(root,directory.relative_to(root),quarantine_mesh))
                        fingerprint.update(encode(quarantine_mesh_digest(mesh_parent,path,st)).encode())
                    files += 1
                    if st.st_nlink > 1:
                        key = (st.st_dev, st.st_ino, st.st_nlink)
                        links[key] += 1
                        if links[key] > 1:
                            continue
                    total += st.st_blocks * 512
    root_device = root.lstat().st_dev
    if quarantined_paths is not None:
        forensic_codec()["_no_mounts"](root)
    if quarantine_mesh is not None:
        require(quarantined_paths is not None, "mesh exception requires quarantine authority")
        quarantine_namespace(root,quarantine_mesh)
        continuation = interrupted_continuation(root,quarantine_mesh,continuation_result)
    else:
        continuation = None
    classify(root)
    if quarantine_mesh is not None:
        quarantine_namespace(root,quarantine_mesh)
    require(seen == directories, "additional evidence directory")
    require(all(count == key[2] for key, count in links.items()), "shared continuation files")
    result = {"files": files, "allocatedBytes": total + root.lstat().st_blocks * 512,
              "inventory": fingerprint.hexdigest()}
    if mesh_links:
        result['meshLinks'] = {'count':len(mesh_links),'sha256':digest(mesh_links)}
    if continuation is not None:
        result['continuationMetadata'] = continuation
    return result


def position(volume, job):
    sub = volume / "submissions" / job
    root = volume / "jobs" / job
    require(root.parent.resolve(strict=True) == root.parent and sub.resolve(strict=True) == sub and
            root.parent.stat().st_dev == sub.stat().st_dev, "unexpected volume")
    return root, sub


def save_journal(journal, receipt):
    raw = encode(receipt).encode()
    fd = os.open(journal, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as target:
        target.write(raw)
        target.flush()
        os.fsync(target.fileno())
    N["sync_directory"](journal.parent)


def lock_stat(path):
    try:
        value = path.lstat()
    except FileNotFoundError:
        require(False, "lock changed")
    require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1, "lock changed")
    return value


def publication_identity(value):
    require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1 and value.st_size == 0,
            "publication lock changed")
    return [value.st_dev, value.st_ino, value.st_ctime_ns, value.st_mtime_ns]


def retire(volume, job, engine, points, source, live, lease, apply, expected, sibling=None, allow_interrupted=False,
           *, interrupted_package=None, assignment_signature=None, terminal_failed_proof=None,
           terminal_failed_full_report=None, alias_mode=None, final_guard=None, preservation=None):
    """Preview/apply local retirement; caller retains the existing DB/live leases.

    The internal interrupted_package opt-in is the codec's exact acknowledgement
    plus post-ack readback. Supply the immutable assignment_signature separately.
    Preview uses apply=False, expected=None; apply uses apply=True and the exact
    preview["plan"] after a fresh second restore. Do not wrap this call in the
    codec's locked_job: this function owns submission/execute/publication locks.
    No DB or cloud writes, generic hold release, or evidence edits occur here.
    """
    require(UUID.fullmatch(job) and job not in live and engine in ("cancelled", "failed"),
            "invalid or active execution")
    interrupted = None
    terminal_failed = terminal_failed_proof is not None
    codec = None
    mesh_context = None
    if interrupted_package is not None:
        require(not allow_interrupted and sibling is None and not terminal_failed and engine == "failed",
                "interrupted retirement ownership")
        interrupted = interrupted_binding([[job, assignment_signature]], interrupted_package)
        require(len(points) == interrupted["registration"]["deliveredCaseCount"], "interrupted delivered count differs")
        codec = forensic_codec()
        mesh_context = {"volume":str(volume),"job":job,
                        "lastIndex":interrupted["registration"]["scope"]["deliveredAngleCount"]}
    if terminal_failed:
        require(not allow_interrupted and interrupted_package is None and sibling is None and engine == "cancelled",
                "terminal failed retirement ownership")
        if terminal_failed_full_report is None:
            validate_terminal_failed_report(job, points, terminal_failed_proof,
                                            len(points) - 1, terminal_failed_proof["jobTotalCases"])
        else:
            validate_terminal_failed_report(job, points, terminal_failed_proof,
                                            len(points) - 1, terminal_failed_proof["jobTotalCases"],
                                            full_report=terminal_failed_full_report)
    root, sub = position(volume, job)
    stage, journal = sub / STAGE, sub / JOURNAL
    if alias_mode is not None:
        require(engine == 'cancelled' and sibling is None and not allow_interrupted
                and interrupted_package is None and not terminal_failed
                and terminal_failed_full_report is None, 'historical alias mode conflict')
        require(not any(os.path.lexists(p) for p in (stage, journal, root / '.publication.lock')),
                'historical alias pending retirement or publication')
    if interrupted is not None:
        # Check both namespaces before opening any owner lock, journal or raw
        # proof. A same-filesystem bind on jobs/submissions is still an alias.
        quarantine_namespace(root,mesh_context,allow_missing=True)
        quarantine_namespace(stage,mesh_context,allow_missing=True)
    with contextlib.ExitStack() as locks:
        locks.enter_context(N["locked"](sub / ".submission.lock"))
        read = N["stable_read"]
        require(read(sub / ".submission-accepted.json", job)["state"] == "accepted", "acceptance missing")
        if engine == "cancelled":
            require(read(sub / ".submission-cancelled.json", job)["state"] == "cancelled", "cancellation missing")
        current = None
        detached_here = False
        created_publication = None
        if os.path.lexists(journal):
            current = json.loads(checked_bytes(journal, 8192))
            require(("interruptedPackage" in current) == (interrupted is not None), "pending quarantine authority differs")
            if interrupted is not None:
                require(current["interruptedPackage"]["acknowledgementSha256"] == interrupted["acknowledgementSha256"],
                        "pending quarantine acknowledgement differs")
            created_publication = current.pop("createdPublicationLock", None)
            if interrupted is not None:
                require(current["plan"] == digest({k: v for k, v in current.items() if k != "plan"}),
                        "quarantine journal digest differs")
            require(current["job"] == job and current["authority"] == source and current["basis"] == RELEASE,
                    "different pending retirement")
        if os.path.lexists(root):
            if interrupted is not None:
                quarantine_namespace(root,mesh_context)
            owner = root.lstat()
            require(not os.path.lexists(stage) and root.resolve(strict=True) == root and root.is_dir()
                    and owner.st_dev == sub.stat().st_dev, "unsafe owner")
            owned_locks = {}
            def own_lock(name):
                path = root / name
                locks.enter_context(N["locked"](path))
                owned_locks[name] = lock_stat(path)

            own_lock(".execute.lock")
            publication = root / ".publication.lock"
            publication_absent = not os.path.lexists(publication)
            if not publication_absent:
                own_lock(".publication.lock")
                publication_identity(owned_locks[".publication.lock"])
            if created_publication is not None:
                # The exclusively created lock was absent in the original preview. A
                # crash before detach must only replay against that exact empty inode.
                require(not publication_absent and
                        publication_identity(owned_locks[".publication.lock"]) == created_publication,
                        "publication lock changed")
            state = read(root / "status.json", job)
            require(state["state"] == engine and state["active_pids"] == []
                    and type(state["completed_cases"]) is int
                    and ((not terminal_failed and state["completed_cases"] == len(points))
                         or (terminal_failed and state["completed_cases"] + 1 == len(points)
                             and type(state.get("total_cases")) is int
                             and state["total_cases"] == terminal_failed_proof["jobTotalCases"]
                             and state["total_cases"] > state["completed_cases"])),
                    "unsettled engine")
            require(read(root / "request.json", job)["execution_id"] == job, "execution identity")
            extra = set()
            if sibling is not None:
                extra = {"closed_progressive_sibling_files.complete.json", "closed_progressive_sibling_files.intent.json"}
                done = read(root / "closed_progressive_sibling_files.complete.json", job)
                require(done["plan"] == sibling["planSha256"] and done["files"] == sibling["files"]
                        and done["bytes"] == sibling["bytes"] and done["preservedSolver"] == sibling["preservedSolver"]
                        and "linkedContinuation" not in done["preservedSolver"], "changed sibling proof")
            if interrupted is not None:
                extra.add(codec["HOLD"])
            require(set(os.listdir(root)) <= extra | {"cases", "meshes", "cancelled", ".execute.lock", ".execution-owner.json",
                    ".publication.lock", ".stripped.json", "request.json", "runtime.json", "status.json", "result.json",
                    "continuation-metadata", "closed_progressive_duplicate_files.complete.json",
                    "closed_progressive_duplicate_files.intent.json"}, "unknown top-level source")
            # Generic retirement never borrows quarantine authority.
            require(not os.path.lexists(root / "hz_cancelled_forensic.retention-hold.json") or interrupted is not None,
                    "forensic retention hold requires exact interrupted authority")
            if interrupted is not None:
                require(set(os.listdir(root / "cases")) == {"c2_u166"}, "foreign interrupted case")
                require(not extra - {codec["HOLD"]} and not any(os.path.lexists(root / name) for name in (
                        "closed_progressive_duplicate_files.complete.json",
                        "closed_progressive_duplicate_files.intent.json")), "protected interrupted workspace")
            result_seal = {} if interrupted is not None else None
            authenticated_paths = None
            removal = None
            if alias_mode is None:
                folders = scientific(root, engine, points, result_seal=result_seal, terminal_failed=terminal_failed,
                    terminal_report=(terminal_failed_full_report or terminal_failed_proof["report"]) if terminal_failed else None)
            else:
                folders, authenticated_paths = alias_mode['scientific'](globals(), root, engine, points)
                removal = alias_mode['removal_plan'](root)
            preserved_paths = None
            if interrupted is None:
                if terminal_failed:
                    result = preservation_json(encode(
                        (terminal_failed_full_report or terminal_failed_proof['report'])['result']))
                else:
                    result = preserved_delivered_result(job, engine, len(points), preservation)
                original = terminal_failed_proof if terminal_failed else preservation['pin']
                request = (original.get('envelope') or {}).get('request')
                preserved_paths = preserved_workspace(root, folders, points, result, request=request)
            quarantine = None
            quarantine_paths = None
            if interrupted is not None:
                bound = codec["validate_retirement"](root, interrupted_package, job=job,
                        signature=assignment_signature, solver=N["SOLVER"])
                quarantine = interrupted_plan(bound)
                r = bound["registration"]
                request = read(root / "request.json", job)
                angles = request["aoa"]["angles"]
                count = r["deliveredCaseCount"]
                require(set(points) == {("c2_u166", a) for a in angles[:count]}
                        and all(p["method"] == "openfoam.urans" for p in points.values())
                        and folders == {root / f"cases/c2_u166/a{i}/evidence" for i in range(count)},
                        "prior delivered interrupted scope differs")
                folders.add(root / r["scopeCasesPath"])
                quarantine_paths = {root / codec["HOLD"], root / bound["originalTmpPath"]}
            abort = None
            bundle = None
            if allow_interrupted:
                require(engine == "cancelled" and sibling is None, "interrupted sweep ownership")
                abort = interrupted_angle(root, folders, points, state)
                if abort:
                    last = root / "cases" / abort["case"] / ("a" + str(abort["index"])) / "evidence"
                    folders.add(last)
                    bundle = last / "engine_evidence.tar.zst"
            plan = inventory(root, folders, created_publication, bundle, quarantined_paths=quarantine_paths,
                             quarantine_mesh=mesh_context,continuation_result=result_seal,
                             authenticated_paths=authenticated_paths, preserved_paths=preserved_paths)
            if preservation is not None:
                plan['preservedReport'] = terminal_failed_report_summary(preservation['pin'])
            if alias_mode is not None:
                plan['historicalAliases'] = digest([points[k]['alias'] for k in sorted(points)])
            if quarantine is not None:
                plan["interruptedPackage"] = quarantine
            if abort:
                plan["unpublishedCancelledAngle"] = abort
            info = {"version": 1, "basis": RELEASE, "job": job, "authority": source, **plan}
            if terminal_failed:
                info["terminalFailedPoint"] = terminal_failed_report_summary(terminal_failed_proof)
            info["plan"] = digest(info)
            if publication_absent:
                require(not os.path.lexists(publication), "workspace changed")
            require(current is None or current == info, "changed workspace")
            current = info
            def verify_locks(directory):
                for name, before in owned_locks.items():
                    require(os.path.samestat(before, lock_stat(directory / name)), "lock changed")

            verify_locks(root)
            require(os.path.samestat(owner, root.lstat()) and lease(), "lost worker ownership")
            if not apply:
                return current
            require(current["plan"] == expected, "workspace changed since preview")
            if alias_mode is not None:
                require(callable(final_guard), 'historical alias final gate missing')
                alias_deadline = final_guard(current)
                require(type(alias_deadline) is float and time.monotonic() < alias_deadline,
                        'historical alias final gate expired')
                final = inventory(root, folders, authenticated_paths=authenticated_paths)
                require(all(final[k] == current[k] for k in final), 'historical alias files changed before detach')
            if publication_absent:
                fd = os.open(publication, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                try:
                    created_publication = publication_identity(os.fstat(fd))
                    os.fsync(fd)
                finally:
                    os.close(fd)
                own_lock(".publication.lock")
                require(publication_identity(owned_locks[".publication.lock"]) == created_publication,
                        "publication lock changed")
                N["sync_directory"](root)
                verify_locks(root)
                require(os.path.samestat(owner, root.lstat()) and lease(), "lost worker ownership")
            if not os.path.lexists(journal):
                saved = dict(current)
                if created_publication is not None:
                    saved["createdPublicationLock"] = created_publication
                save_journal(journal, saved)
            verify_locks(root)
            if interrupted is not None:
                final = inventory(root, folders, created_publication, bundle, quarantined_paths=quarantine_paths,
                                  quarantine_mesh=mesh_context,continuation_result=result_seal)
                require(all(final[k] == current[k] for k in final)
                        and final.get('continuationMetadata')==current.get('continuationMetadata'),
                        "quarantine workspace changed before detach")
                verify_locks(root)
                require(os.path.samestat(owner, root.lstat()) and lease(), "lost worker ownership before detach")
            N["detach"](root, stage)
            detached_here = True
            require(os.path.samestat(owner, stage.lstat()), "detached owner")
            verify_locks(stage)
        require(current is not None, "absent or previously retired")
        if not apply:
            return current
        require(current["plan"] == expected and not os.path.lexists(root) and lease(), "changed retirement")
        if os.path.lexists(stage):
            # An old aggregate journal does not prove custody of files added to
            # a detached tree. Leave reconciliation to its explicit owner.
            require(interrupted is not None or detached_here,
                    'staged retirement requires preserved-file reconciliation')
            if interrupted is not None:
                # Authenticate even a stage detached by THIS call, before its
                # first unlink. Absolute mesh links retain the original job ID;
                # their targets are mapped into this exact staged owner. Never
                # follow their now-dangling container paths. Partial stages hold.
                quarantine_namespace(stage,mesh_context)
                stage_owner = stage.lstat()
                stage_locks = owned_locks if detached_here else {}
                if not detached_here:
                    for name in (".execute.lock", ".publication.lock"):
                        locks.enter_context(N["locked"](stage / name))
                        stage_locks[name] = lock_stat(stage / name)
                bound = codec["validate_retirement"](stage, interrupted_package, job=job,
                        signature=assignment_signature, solver=N["SOLVER"])
                require(interrupted_plan(bound) == current["interruptedPackage"], "detached quarantine differs")
                folder_set = {p.parent for p in stage.glob("cases/*/*/evidence/evidence_manifest.json")}
                actual = inventory(stage, folder_set, created_publication,
                        quarantined_paths={stage / codec["HOLD"], stage / bound["originalTmpPath"]},
                        quarantine_mesh=mesh_context,continuation_result=current.get('continuationMetadata',{}).get('result'))
                require(all(actual[k] == current[k] for k in actual)
                        and actual.get('continuationMetadata')==current.get('continuationMetadata'), "detached workspace changed")
                require(os.path.samestat(stage_owner, stage.lstat()) and all(
                        os.path.samestat(before, lock_stat(stage / name)) for name, before in stage_locks.items()),
                        "detached quarantine lock/owner changed")
            require(stage.resolve(strict=True) == stage and stage.is_dir() and
                    stage.stat().st_dev == sub.stat().st_dev and shutil.rmtree.avoids_symlink_attacks, "unsafe stage")
            if interrupted is not None:
                require(lease(), "lost worker ownership before quarantine unlink")
            if alias_mode is None:
                shutil.rmtree(stage)
            else:
                alias_mode['remove'](stage, removal, created_publication, alias_deadline)
            N["sync_directory"](sub)
        require(not os.path.lexists(root) and not os.path.lexists(stage), "workspace remains")
        return current


def check_volume():
    mount = subprocess.check_output(["docker", "volume", "inspect", "hz-solver2_results",
        "--format", "{{.Driver}} {{.Mountpoint}}"], text=True).strip()
    require(mount == "local " + str(VOLUME) and VOLUME.resolve(strict=True) == VOLUME,
            "unexpected volume")
    require(not any(line.split()[4].startswith(str(VOLUME) + "/jobs/") or
                    line.split()[4].startswith(str(VOLUME) + "/submissions/")
                    for line in Path("/proc/self/mountinfo").read_text().splitlines()),
            "unexpected nested mount")


def record_sql(job, item):
    require(UUID.fullmatch(job) and item["job"] == job and SHA.fullmatch(item["plan"]) and
            SHA.fullmatch(item["authority"]) and SHA.fullmatch(item["inventory"]) and
            isinstance(item["files"], int) and isinstance(item["allocatedBytes"], int), "invalid receipt")
    value = encode({**item, "state": "removed", "status": "removed"})
    require("'" not in value, "bad receipt")
    return f"""UPDATE sim_jobs SET strip_report=COALESCE(strip_report,'{{}}'::jsonb)
        || jsonb_build_object('workerRetirement','{value}'::jsonb ||
                jsonb_build_object('authorizedAt',now(),'removedAt',clock_timestamp()))
        WHERE id='{job}' AND status='cancelled' AND engine_job_id=id::text AND
        engine_state IN ('cancelled','failed') AND NOT COALESCE(strip_report ? 'workerRetirement',false)
        RETURNING id"""


def confirm_retirement(volume, job, item, *, replay=False):
    root, sub = position(volume, job)
    journal = sub / JOURNAL
    with N["locked"](sub / ".submission.lock"):
        require(not os.path.lexists(root) and not os.path.lexists(sub / STAGE), "retirement still present")
        if replay and not os.path.lexists(journal):
            return
        saved = json.loads(checked_bytes(journal, 8192))
        # A lock created during apply is only used to recover before detach.
        # It is absent from both the reviewed plan and its committed receipt.
        if "createdPublicationLock" in saved:
            identity = saved.pop("createdPublicationLock")
            require(type(identity) is list and len(identity) == 4 and
                    all(type(x) is int and x >= 0 for x in identity), "invalid publication lock")
        require(saved == item and item["job"] == job and item["basis"] == RELEASE and
                item["plan"] == digest({k: v for k, v in item.items() if k != "plan"}),
                "retirement confirmation")
        journal.unlink()
        N["sync_directory"](sub)


def confirm_committed(pairs, plans):
    """Only acknowledge an already-removed tree after an interrupted confirmation."""
    check_volume()
    with database(False) as query:
        query("BEGIN")
        rows = query(f"""WITH chosen(id,signature) AS {selection(pairs)}
            SELECT j.strip_report->'workerRetirement'
            FROM chosen c JOIN sim_jobs j ON j.id=c.id
            WHERE j.status='cancelled' AND j.engine_state IN ('cancelled','failed')
              AND j.engine_job_id=j.id::text AND j."ingestedAt" IS NOT NULL
              AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{GENERATION}'
              AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{N["CURRENT"]}'
              AND j.strip_report#>>'{{workerRetirement,job}}'=j.id::text
              AND j.strip_report#>>'{{workerRetirement,basis}}'='{RELEASE}'
              AND j.strip_report#>>'{{workerRetirement,status}}'='removed'
              AND j.strip_report#>>'{{workerRetirement,state}}'='removed'
            ORDER BY j.id FOR UPDATE OF j NOWAIT""")
        documents = [json.loads(row) for row in rows]
        require({v["job"]: v["plan"] for v in documents} == plans and len(rows) == len(pairs),
                "missing committed removal")
        for doc in documents:
            for key in ("authorizedAt", "removedAt", "status", "state"):
                require(bool(doc.pop(key)), "incomplete committed removal")
            confirm_retirement(VOLUME, doc["job"], doc, replay=True)
        query("COMMIT")
    print(encode({"confirmed": len(documents)}))


# The only production entry point below is an in-process Python call. Neither
# this transport nor its package is added to the operator argument parser.
DRIVER_MAX_WIRE = 16 * 1024**2
DRIVER_HEARTBEAT = 15
DRIVER_BOOTSTRAP = r'''
import hashlib,json,sys
line=sys.stdin.readline(16*1024**2+1)
if not line.endswith("\n") or len(line)>16*1024**2: raise ValueError("driver transfer limit")
p=json.loads(line)
if set(p)!={"source","sourceSha256","sources","payload","payloadSha256"}: raise ValueError("driver transfer keys")
if hashlib.sha256(p["source"].encode()).hexdigest()!=p["sourceSha256"]: raise ValueError("driver source changed")
canonical=lambda v: json.dumps(v,separators=(",",":"),sort_keys=True,allow_nan=False)
if hashlib.sha256(canonical(p["payload"]).encode()).hexdigest()!=p["payloadSha256"]: raise ValueError("driver payload changed")
n={"__name__":"hz_interrupted_native","__file__":"retire-cancelled-delivered-hz.py","_INTERRUPTED_SOURCES":p["sources"]}
try:
    exec(compile(p["source"],n["__file__"],"exec"),n)
    n["_driver_python_modules"](p["payload"])
    n["_interrupted_worker"](p["payload"])
except Exception as e:
    print(canonical({"kind":"error","error":str(e)[:160]}),flush=True)
    raise SystemExit(1)
'''


def _driver_package(package):
    require(type(package) is dict and type(package.get("acknowledgement")) is dict,
            "invalid interrupted driver package")
    r = package["acknowledgement"]["registration"]
    job, signature = r["engineJobId"], r["dispatchSignature"]
    binding = interrupted_binding([[job, signature]], package)
    paths = []
    for key in ("archivePath", "proofPath", "restoreDirectory"):
        value = package["readback"][key]
        require(type(value) is str and value.startswith("/") and "\\" not in value
                and all(32 <= ord(c) < 127 for c in value) and all(p not in ("", ".", "..") for p in value[1:].split("/")),
                "invalid private HZ path")
        path = Path(value)
        if "_INTERRUPTED_SOURCES" not in globals():
            require(not path.is_relative_to(Path(__file__).resolve().parents[2]), "operations-host source is not HZ readback")
        require(not path.is_relative_to(VOLUME) and job not in path.parts,
                "readback cannot name a solver workspace")
        paths.append(path)
    require(len(set(paths)) == 3 and not any(paths[i].is_relative_to(paths[j])
            for i in range(3) for j in range(3) if i != j), "overlapping HZ readback paths")
    return binding


def _private_hz_readback(package):
    paths = [Path(package["readback"][k]) for k in ("archivePath", "proofPath", "restoreDirectory")]
    common = Path(os.path.commonpath([str(p.parent) for p in paths]))
    require(common not in (Path("/"), Path.home()) and common.resolve(strict=True) == common,
            "dedicated HZ readback directory required")
    owner = common.lstat()
    require(stat.S_ISDIR(owner.st_mode) and owner.st_uid == os.geteuid()
            and stat.S_IMODE(owner.st_mode) == 0o700, "HZ readback directory is not private")
    forensic_codec()["_no_mounts"](common)


def _driver_module_path(package, module_root):
    if module_root is None:
        return None
    require(type(module_root) is str and module_root.startswith("/") and "\\" not in module_root
            and all(32 <= ord(c) < 127 for c in module_root)
            and all(p not in ("", ".", "..") for p in module_root[1:].split("/")), "invalid HZ Python module root")
    path = Path(module_root)
    paths = [Path(package["readback"][k]) for k in ("archivePath", "proofPath", "restoreDirectory")]
    require(path.parent == paths[0].parent and path.parent not in (Path("/"), Path.home())
            and not path.is_relative_to(VOLUME) and not any(p == path or p.is_relative_to(path) or path.is_relative_to(p)
                for p in paths), "Python modules require a separate child of the HZ archive session")
    return path


def _driver_python_modules(payload):
    """Standard-library-only setup, before the first codec/dependency import.

    The owner stages hash-verified cp313 wheel contents; this function installs
    nothing and affects only this isolated stdin process. The module root is a
    direct 0700 child of archivePath.parent, with root-owned non-writable trees.
    """
    path = _driver_module_path(payload["package"], payload.get("pythonModuleRoot"))
    if path is None:
        return
    require(sys.version_info[:2] == (3, 13), "staged modules require Python 3.13")
    for ancestor in (path, *path.parents):
        require(ancestor.resolve(strict=True) == ancestor and stat.S_ISDIR(ancestor.lstat().st_mode)
                and ancestor.lstat().st_uid == 0, "Python module ancestors must be root-owned directories without links")
    for private in (path.parent, path):
        require(stat.S_IMODE(private.lstat().st_mode) == 0o700,
                "Python module session and root must be private 0700 directories")
    escapes = {"040": " ", "011": "\t", "012": "\n", "134": chr(92)}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields, separator, _ = line.partition(" - ")
        parts = fields.split()
        require(separator and len(parts) >= 6, "unreadable module mount identity")
        mount = Path(re.sub(r"\\(040|011|012|134)", lambda m: escapes[m[1]], parts[4]))
        require(mount.is_absolute() and not mount.is_relative_to(path.parent), "mounted Python module session")
    device = path.lstat().st_dev
    for directory, dirs, files in os.walk(path, followlinks=False):
        for name in dirs + files:
            item = Path(directory) / name
            st = item.lstat()
            require(st.st_uid == 0 and st.st_dev == device and not stat.S_IMODE(st.st_mode) & 0o022
                    and (stat.S_ISDIR(st.st_mode) or (stat.S_ISREG(st.st_mode) and st.st_nlink == 1)),
                    "unsafe staged Python module entry")
    sys.path.insert(0, str(path))


def interrupted_ack_sql(package):
    """0263 row + exact current assignment, with only package/dispatch/promise locks."""
    binding = _driver_package(package)
    r = binding["registration"]
    job, ack = r["simJobId"], package["acknowledgement"]["id"]
    nested = {
        "proofObject": ("proof_object", ("bucket", "key", "generation", "crc32c")),
        "object": ("object", ("sha256", "byteSize", "crc32c", "bucket", "key", "generation")),
        "verification": ("", ("mode", "restoredMemberCount", "generationPinned", "allMembersRestored")),
    }
    snake = lambda text: re.sub(r"[A-Z]", lambda m: "_" + m[0].lower(), text)
    def column(prefix, key):
        name = {"mode": "verification_mode"}.get(key, snake(key))
        return "q." + (prefix + "_" if prefix else "") + name
    fields = []
    for key in r:
        if key == "scope":
            scope = ("'engineJobId',q.engine_job_id,'engineCaseSlug',q.engine_case_slug,"
                     "'evidencePath',q.scope_cases_path,'hzJobStatus','cancelled',"
                     "'engineState',j.engine_state,'hubJobStatus',j.status,"
                     "'requestedAngleCount',j.total_cases,'deliveredAngleCount',q.delivered_case_count")
            value = "jsonb_build_object(" + scope + ")"
        elif key in nested:
            prefix, keys = nested[key]
            value = "jsonb_build_object(" + ",".join("'" + k + "'," + column(prefix, k) for k in keys) + ")"
        else:
            value = "q." + snake(key)
        fields.append("'" + key + "'," + value)
    date = lambda c: f"to_char(date_trunc('milliseconds',q.{c} AT TIME ZONE 'UTC'),'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')"
    return f"""SELECT jsonb_build_object('id',q.id,'registration',jsonb_build_object({','.join(fields)}),
        'verifiedAt',{date('verified_at')},'createdAt',{date('created_at')})
        FROM solver_evidence_interrupted_packages q
        JOIN sim_jobs j ON j.id=q.sim_job_id
        JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id
        JOIN sync_sweep_promises p ON p.id=d.promise_id
        WHERE q.id='{ack}' AND q.sim_job_id='{job}' AND j.engine_job_id=q.engine_job_id
          AND j.status='failed' AND j.engine_state='failed' AND j.completed_cases=q.delivered_case_count
          AND p.id=q.promise_id AND p.status='cancelled' AND p.registered_solver_id=q.registered_solver_id
          AND p.source_instance_id=q.source_instance_id AND d.solver_id=q.registered_solver_id
          AND d.content_signature=q.dispatch_signature AND d.envelope#>>'{{scope,executionId}}'=j.id::text
          AND d.envelope#>>'{{scope,generationId}}'=q.dispatch_generation_id::text
          AND d.envelope#>>'{{scope,epochId}}'=q.dispatch_epoch_id::text
          AND j.total_cases=jsonb_array_length(d.envelope#>'{{scope,units}}')
          AND (d.envelope#>>ARRAY['scope','units',q.delivered_case_count::text,'alpha'])::double precision=q.interrupted_aoa_deg
          AND j.request_payload->'engineRequest'=d.envelope->'request'
          AND jsonb_typeof(j.request_payload->'remoteStartAuthorization')='object'
          AND (j.request_payload->'remoteStartAuthorization')-
            ARRAY['kind','executionId','contentSignature','authorizedAt','expiresAt']='{{}}'::jsonb
          AND j.request_payload#>>'{{remoteStartAuthorization,kind}}'='authorized'
          AND j.request_payload#>>'{{remoteStartAuthorization,executionId}}'=j.id::text
          AND j.request_payload#>>'{{remoteStartAuthorization,contentSignature}}'=d.content_signature
          AND jsonb_typeof(j.request_payload#>'{{remoteStartAuthorization,authorizedAt}}')='string'
          AND jsonb_typeof(j.request_payload#>'{{remoteStartAuthorization,expiresAt}}')='string'
          AND btrim(j.request_payload#>>'{{remoteStartAuthorization,authorizedAt}}')<>''
          AND btrim(j.request_payload#>>'{{remoteStartAuthorization,expiresAt}}')<>''
          AND EXISTS (SELECT FROM registered_remote_solvers s WHERE s.id=q.registered_solver_id AND s.instance_id=q.source_instance_id)
          AND EXISTS (SELECT FROM sync_api_settings s WHERE s.id=1 AND NOT s.remote_solver_enabled)
          AND NOT EXISTS (SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.id::text) AND a.aoa_deg=q.interrupted_aoa_deg)
          AND NOT EXISTS (SELECT FROM results a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.id::text) AND a.aoa_deg=q.interrupted_aoa_deg)
          AND NOT EXISTS (SELECT FROM solver_evidence_artifacts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.id::text) AND a.aoa_deg=q.interrupted_aoa_deg)
        FOR SHARE OF q,d,p NOWAIT"""


def confirm_interrupted_ack(query, package):
    rows = query(interrupted_ack_sql(package))
    require(len(rows) == 1, "exact Hub interrupted acknowledgement unavailable")
    stored, expected = json.loads(rows[0]), package["acknowledgement"]
    codec = forensic_codec()
    require(type(stored) is dict and set(stored) == set(expected) and stored["id"] == expected["id"]
            and same_json(stored["registration"], expected["registration"])
            and all(codec["_timestamp"](stored[k]) == codec["_timestamp"](expected[k])
                    for k in ("verifiedAt", "createdAt")), "Hub interrupted acknowledgement differs")
    return stored


def _wire_write(stream, value):
    raw = encode(value)
    require(len(raw.encode()) <= DRIVER_MAX_WIRE, "driver message limit")
    stream.write(raw + "\n")
    stream.flush()


def _wire_read(stream, timeout=75):
    with selectors.DefaultSelector() as selector:
        selector.register(stream, selectors.EVENT_READ)
        require(selector.select(timeout), "driver peer timed out")
    raw = stream.readline(DRIVER_MAX_WIRE + 1)
    require(raw.endswith("\n") and len(raw.encode()) <= DRIVER_MAX_WIRE, "driver peer disconnected")
    return json.loads(raw)


class _DriverPeer:
    def __init__(self):
        self.lock, self.sequence = threading.RLock(), 0

    def alive(self):
        with self.lock:
            self.sequence += 1
            _wire_write(sys.stdout, {"kind": "lease", "sequence": self.sequence})
            reply = _wire_read(sys.stdin)
            return reply == {"kind": "lease", "sequence": self.sequence, "alive": True}


def _driver_live(job):
    """Count real job users while allowing this driver's own verification reads."""
    for pid in Path("/proc").glob("[0-9]*"):
        refs = [pid / "cwd"]
        with contextlib.suppress(FileNotFoundError, ProcessLookupError):
            refs.extend((pid / "fd").iterdir())
        for ref in refs:
            try:
                value = os.readlink(ref)
            except (FileNotFoundError, ProcessLookupError):
                continue
            for base in (str(VOLUME), "/data/airfoilfoam"):
                stem = base + "/jobs/" + job
                if value == stem or value.startswith(stem + "/"):
                    if pid.name == str(os.getpid()) and ref.parent.name == "fd":
                        if value in (stem + "/.execute.lock", stem + "/.publication.lock"):
                            continue
                        # Heartbeats can run while the codec holds raw evidence
                        # descriptors. Only our own read-only descriptors are
                        # exempt; another process or any writable handle owns it.
                        try:
                            info = (pid / "fdinfo" / ref.name).read_text()
                        except (FileNotFoundError, ProcessLookupError):
                            continue
                        flags = [line.split(":", 1)[1].strip() for line in info.splitlines() if line.startswith("flags:")]
                        if len(flags) == 1 and re.fullmatch(r"[0-7]+", flags[0]) and int(flags[0], 8) & os.O_ACCMODE == os.O_RDONLY:
                            continue
                    return True
    return False


@contextlib.contextmanager
def _driver_heartbeat(lease):
    stop, errors = threading.Event(), []
    def pulse():
        while not stop.wait(DRIVER_HEARTBEAT):
            try:
                require(lease(), "interrupted driver lost authority")
            except BaseException as exc:
                errors.append(exc)
                return
    thread = threading.Thread(target=pulse, name="interrupted-authority", daemon=True)
    thread.start()
    def healthy():
        require(not errors, "interrupted driver authority heartbeat failed")
        return lease()
    try:
        yield healthy
    finally:
        stop.set()
        thread.join(timeout=80)
        require(not thread.is_alive(), "interrupted authority heartbeat did not stop")
        require(not errors, "interrupted driver authority heartbeat failed")


def _worker_record(query, job, expected_plan):
    rows = query(f"SELECT strip_report->'workerRetirement' FROM sim_jobs WHERE id='{job}' FOR UPDATE NOWAIT")
    require(len(rows) == 1, "worker retirement owner missing")
    if rows == [""] or rows == ["null"]:
        return None
    stored = json.loads(rows[0])
    require(type(stored) is dict and stored.get("plan") == expected_plan and stored.get("job") == job
            and stored.get("basis") == RELEASE and stored.get("state") == stored.get("status") == "removed",
            "worker retirement record differs")
    info = dict(stored)
    for key in ("authorizedAt", "removedAt"):
        forensic_codec()["_timestamp"](info.pop(key))
    info.pop("state")
    info.pop("status")
    require(info["plan"] == digest({k: v for k, v in info.items() if k != "plan"}), "worker retirement digest differs")
    return info


def _interrupted_worker(payload):
    require(type(payload) is dict and set(payload) == {"package", "expectedPlan", "hub", "cloud", "pythonModuleRoot"}, "driver payload keys")
    package, expected = payload["package"], payload["expectedPlan"]
    binding = _driver_package(package)
    r = binding["registration"]
    job, signature = r["simJobId"], r["dispatchSignature"]
    pairs, apply = [[job, signature]], expected is not None
    require(not apply or (type(expected) is str and SHA.fullmatch(expected)), "invalid interrupted plan")
    check_volume()
    _private_hz_readback(package)
    peer, query_lock = _DriverPeer(), threading.RLock()
    with database(False) as raw_query:
        def query(sql):
            with query_lock:
                return raw_query(sql)
        query("BEGIN")
        try:
            tx, = query("SELECT txid_current()::text")
            def lease():
                with query_lock:
                    return (query("SELECT txid_current_if_assigned()::text") == [tx]
                            and len(query(locked_sql(pairs, False, interrupted_package=package, retirement_plan=expected))) == 1
                            and not _driver_live(job) and peer.alive())
            with _driver_heartbeat(lease) as alive:
                worker, held = snapshot(query, pairs, False, interrupted_package=package, retirement_plan=expected)
                require(not held and set(worker) == {job}, "worker interrupted ownership unavailable")
                require(set(payload["hub"]) == set(payload["cloud"]) == {job}, "incomplete driver authority")
                cloud = payload["cloud"][job]
                require(not cloud.get("error") and type(cloud.get("checked")) is int
                        and cloud["checked"] >= r["deliveredCaseCount"], "delivered cloud evidence unavailable")
                require((cloud["checked"] > 0) or (r["deliveredCaseCount"] == 0 and not worker[job][3]),
                        "zero cloud proof outside empty interrupted scope")
                points = compare(job, payload["hub"][job], worker[job], query)
                authority = digest([RELEASE, job, signature, payload["hub"][job], worker[job], cloud,
                                    binding["acknowledgementSha256"]])
                committed = _worker_record(query, job, expected)
                if committed is not None:
                    require(apply and committed["authority"] == authority
                            and committed.get("interruptedPackage", {}).get("acknowledgementSha256") == binding["acknowledgementSha256"],
                            "committed interrupted authority differs")
                    forensic_codec()["validate_readback"](package, job=job, signature=signature, solver=N["SOLVER"])
                    info = committed
                else:
                    if not os.path.lexists(VOLUME / "jobs" / job):
                        forensic_codec()["validate_readback"](package, job=job, signature=signature, solver=N["SOLVER"])
                    require(alive(), "interrupted authorities unavailable")
                    info = retire(VOLUME, job, "failed", points, authority, set(), alive, apply, expected,
                                  interrupted_package=package, assignment_signature=signature)
                    if apply:
                        require(alive() and query(record_sql(job, info)) == [job], "retirement record mismatch")
                        require(_worker_record(query, job, expected) == info, "written retirement record differs")
                require(alive(), "interrupted authorities lost before commit")
            query("COMMIT" if apply else "ROLLBACK")
            if apply:
                # Separate post-COMMIT readback; retain the journal on any gap.
                query("BEGIN")
                confirmed_tx, = query("SELECT txid_current()::text")
                ready, held = snapshot(query, pairs, False, interrupted_package=package, retirement_plan=expected)
                require(not held and set(ready) == {job} and _worker_record(query, job, expected) == info,
                        "committed retirement confirmation differs")
                require(query("SELECT txid_current_if_assigned()::text") == [confirmed_tx]
                        and not _driver_live(job) and peer.alive(), "authority lost before journal confirmation")
                confirm_retirement(VOLUME, job, info, replay=True)
                query("COMMIT")
            _wire_write(sys.stdout, {"kind": "result", "result": {"job": job, "plan": info["plan"],
                        "mode": "removed" if apply else "preview", "receipt": info}})
        finally:
            query("ROLLBACK")


def _driver_sources(payload):
    require("_INTERRUPTED_SOURCES" not in globals(), "operations-host callable required")
    source = Path(__file__).read_text()
    sources = {name: source_bytes(name).decode() for name in
               (SHARED, "hz_cancelled_forensic.py", "progressive-checkpoint-authority.ts")}
    for name, pin in ((SHARED, PIN), ("hz_cancelled_forensic.py", FORENSIC_SHA),
                      ("progressive-checkpoint-authority.ts", POLICY_SHA)):
        require(hashlib.sha256(sources[name].encode()).hexdigest() == pin, "transferred dependency changed")
    return {"source": source, "sourceSha256": hashlib.sha256(source.encode()).hexdigest(),
            "sources": sources, "payload": payload, "payloadSha256": digest(payload)}


def retire_interrupted_package(package, expected_plan=None, *, python_module_root=None):
    """Operations-host adapter AFTER the owner's 0263 confirm and HZ restore.

    This callable receives only the exact in-memory package and optional preview
    digest. Paths are the owner's dedicated private HZ locations, never local
    operations-host files. No retrieval, upload, registration, credentials or
    code installation is performed. Preview returns {job,plan,mode,receipt};
    apply requires that plan and freshly restored same generations. Both scoped
    DB authorities remain held, with heartbeats, until exact committed readback
    and native journal confirmation. No campaign or registered-solver row locks.
    python_module_root optionally names the owner's root-owned cp313 module
    staging directory, a direct 0700 child of readback.archivePath.parent.
    """
    # Freeze caller-owned structured data for this one synchronous operation.
    package = json.loads(encode(package))
    binding = _driver_package(package)
    _driver_module_path(package, python_module_root)
    r = binding["registration"]
    job, signature = r["simJobId"], r["dispatchSignature"]
    require(expected_plan is None or (type(expected_plan) is str and SHA.fullmatch(expected_plan)), "invalid preview digest")
    pairs = [[job, signature]]
    with database(True) as query:
        query("BEGIN")
        try:
            tx, = query("SELECT txid_current()::text")
            hub, held = snapshot(query, pairs, True, interrupted_package=package)
            require(not held and set(hub) == {job}, "Hub interrupted ownership unavailable")
            confirm_interrupted_ack(query, package)
            cloud = cloud_check(hub)
            require(set(cloud) == {job} and not cloud[job].get("error"), "Hub cloud custody unavailable")
            def alive():
                require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost Hub transaction")
                require(len(query(locked_sql(pairs, True, interrupted_package=package))) == 1, "lost Hub job authority")
                confirm_interrupted_ack(query, package)
                return True
            require(alive(), "Hub authority unavailable")
            packet = _driver_sources({"package": package, "expectedPlan": expected_plan, "hub": hub, "cloud": cloud,
                                      "pythonModuleRoot": python_module_root})
            command = N["ssh"]("hz-solver2") + [shlex.join(["ionice", "-c3", "nice", "-n19", "python3", "-IB", "-c", DRIVER_BOOTSTRAP])]
            with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, text=True, bufsize=1) as proc:
                try:
                    _wire_write(proc.stdin, packet)
                    deadline = time.monotonic() + 1800
                    sequence = 0
                    while True:
                        require(time.monotonic() < deadline, "interrupted driver deadline")
                        with selectors.DefaultSelector() as selector:
                            selector.register(proc.stdout, selectors.EVENT_READ)
                            readable = selector.select(DRIVER_HEARTBEAT)
                        if not readable:
                            alive()  # Keep the existing Hub transaction from idling out.
                            continue
                        message = _wire_read(proc.stdout)
                        if message.get("kind") == "lease":
                            require(set(message) == {"kind", "sequence"} and type(message["sequence"]) is int
                                    and message["sequence"] == sequence + 1, "driver lease sequence differs")
                            sequence += 1
                            _wire_write(proc.stdin, {"kind": "lease", "sequence": sequence, "alive": alive()})
                            continue
                        require(message.get("kind") == "result" and set(message) == {"kind", "result"},
                                "HZ interrupted driver failed")
                        result = message["result"]
                        require(set(result) == {"job", "plan", "mode", "receipt"} and result["job"] == job
                                and result["mode"] == ("preview" if expected_plan is None else "removed")
                                and result["plan"] == result["receipt"]["plan"]
                                and result["receipt"].get("job") == job and result["receipt"].get("basis") == RELEASE
                                and result["receipt"]["interruptedPackage"]["acknowledgementSha256"] == binding["acknowledgementSha256"]
                                and result["plan"] == digest({k: v for k, v in result["receipt"].items() if k != "plan"})
                                and (expected_plan is None or result["plan"] == expected_plan), "HZ driver result differs")
                        proc.stdin.close()
                        require(proc.wait(timeout=20) == 0 and alive(), "HZ driver exit or Hub authority lost")
                        return result
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(timeout=10)
        finally:
            query("ROLLBACK")


TERMINAL_BOOTSTRAP = r'''
import hashlib,json,sys
raw=sys.stdin.buffer.readline(16*1024**2+1)
if not raw.endswith(b"\n") or len(raw)>16*1024**2: raise ValueError("terminal transfer limit")
p=json.loads(raw)
canonical=lambda v: json.dumps(v,separators=(",",":"),sort_keys=True,allow_nan=False).encode()
if set(p)!={"kind","source","sourceSha256","args","argsSha256","argsByteSize"}: raise ValueError("terminal transfer keys")
if p["kind"] not in ("proof","action"): raise ValueError("terminal transfer kind")
if hashlib.sha256(p["source"].encode()).hexdigest()!=p["sourceSha256"]: raise ValueError("terminal source changed")
args=canonical(p["args"])
if len(args)!=p["argsByteSize"] or hashlib.sha256(args).hexdigest()!=p["argsSha256"]: raise ValueError("terminal arguments changed")
n={"__name__":"hz_terminal_retirement","__file__":"retire-cancelled-delivered-hz.py"}
exec(compile(p["source"],n["__file__"],"exec"),n)
result=n["terminal_worker_preview"](*p["args"]) if p["kind"]=="proof" else n["remote"](*p["args"])
n["_wire_write"](sys.stdout,n["terminal_packet"](p["kind"],p["argsSha256"],result))
'''


def terminal_packet(kind, request, payload):
    raw = encode(payload).encode()
    require(len(raw) < DRIVER_MAX_WIRE, "terminal payload limit")
    return {"kind": kind, "requestSha256": request, "payload": payload,
            "payloadSha256": hashlib.sha256(raw).hexdigest(), "payloadByteSize": len(raw)}


def terminal_unpack(message, kind, request):
    require(type(message) is dict and set(message) == {
        "kind", "requestSha256", "payload", "payloadSha256", "payloadByteSize"}
        and message["kind"] == kind and message["requestSha256"] == request,
        "terminal response identity")
    raw = encode(message["payload"]).encode()
    require(type(message["payloadByteSize"]) is int and len(raw) == message["payloadByteSize"]
            and len(raw) < DRIVER_MAX_WIRE
            and hashlib.sha256(raw).hexdigest() == message["payloadSha256"], "terminal response content differs")
    return message["payload"]


def terminal_read_snapshot(query, pairs, hub):
    """Discovery has no row locks and is never authority to remove files."""
    query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    try:
        return snapshot(query, pairs, hub, terminal_failed=True, read_only=True)
    finally:
        query("ROLLBACK")


def terminal_worker_preview(pairs):
    pairs = roster(pairs)
    require(len(pairs) == 1, "terminal proof batch limit")
    with database(False) as query:
        ready, held = terminal_read_snapshot(query, pairs, False)
    return {"ready": ready, "held": held}


def terminal_hz_call(source, kind, args, alive=None):
    """One bounded operator-to-HZ channel; HZ has no cloud reader or credentials."""
    packet = {"kind": kind, "source": source, "sourceSha256": hashlib.sha256(source.encode()).hexdigest(),
              "args": args, "argsSha256": digest(args), "argsByteSize": len(encode(args).encode())}
    require(kind in ("proof", "action") and len(encode(packet).encode()) + 1 <= DRIVER_MAX_WIRE,
            "terminal request limit")
    command = N["ssh"]("hz-solver2") + [shlex.join([
        "ionice", "-c3", "nice", "-n19", "python3", "-IB", "-c", TERMINAL_BOOTSTRAP])]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True, bufsize=1) as proc:
        try:
            _wire_write(proc.stdin, packet)
            deadline, sequence = time.monotonic() + 145, 0
            while True:
                require(time.monotonic() < deadline, "terminal worker deadline")
                with selectors.DefaultSelector() as selector:
                    selector.register(proc.stdout, selectors.EVENT_READ)
                    readable = selector.select(min(15, max(0, deadline - time.monotonic())))
                if not readable:
                    if alive is not None:
                        alive()
                    continue
                message = _wire_read(proc.stdout, timeout=1)
                if type(message) is dict and message.get("kind") == "lease":
                    require(kind == "action" and alive is not None and set(message) == {"kind", "sequence"}
                            and type(message["sequence"]) is int and message["sequence"] == sequence + 1,
                            "terminal lease sequence differs")
                    sequence += 1
                    _wire_write(proc.stdin, {"kind": "lease", "sequence": sequence, "alive": alive() is True})
                    continue
                result = terminal_unpack(message, kind, packet["argsSha256"])
                proc.stdin.close()
                require(proc.wait(timeout=12) == 0, "terminal worker exit")
                if alive is not None:
                    require(alive(), "lost Hub terminal authority")
                return result
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def inspect_terminal_failed_group(query, pairs, plans, source):
    """Read both receipts first, authenticate on the operator, then reacquire authority."""
    pairs = roster(pairs)
    require(len(pairs) == 1, "terminal proof batch limit")
    operation = "apply" if plans is not None else "preview"
    empty = {"mode": "terminal-failed-point-" + operation, "operation": operation,
             "ok": {}, "held": {}, "objects": 0, "terminalReportObjects": 0}
    hub, held = terminal_read_snapshot(query, pairs, True)
    if not hub:
        return {**empty, "held": held}
    selected = [p for p in pairs if p[0] in hub]
    stage = terminal_hz_call(source, "proof", [selected])
    require(type(stage) is dict and set(stage) == {"ready", "held"}
            and type(stage["ready"]) is dict and type(stage["held"]) is dict
            and set(stage["ready"]).isdisjoint(stage["held"])
            and set(stage["ready"]) | set(stage["held"]) == set(hub), "terminal worker proof count differs")
    worker = stage["ready"]
    held.update(stage["held"])
    hub = {j: row for j, row in hub.items() if j in worker}
    if not hub:
        return {**empty, "held": held}
    # Neither database transaction remains open during the generation-pinned
    # cloud reads. Only the operator can reach the trusted Hub reader.
    cloud = cloud_check(hub)
    for job in list(hub):
        if cloud[job].get("error"):
            held[job] = "cloud-" + cloud[job]["error"]
            del hub[job]
    if not hub:
        return {**empty, "held": held}
    terminal_cloud = terminal_cloud_check({j: [row[5], worker[j][5]] for j, row in hub.items()})
    selected = [p for p in pairs if p[0] in hub]
    query("BEGIN")
    try:
        tx, = query("SELECT txid_current()::text")
        current, unavailable = snapshot(query, selected, True, terminal_failed=True)
        for job in list(hub):
            if job not in current or not same_json(current[job], hub[job]):
                held[job] = unavailable.get(job, "hub-stage-changed")
                del hub[job]
                continue
            require(same_diagnostic_body(terminal_cloud[job]["reports"][0], hub[job][5]["report"], query),
                    "terminal compact header protocol differs")
        if not hub:
            return {**empty, "held": held}
        selected = [p for p in pairs if p[0] in hub]
        def alive():
            require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost Hub terminal ownership")
            fresh, refused = snapshot(query, selected, True, terminal_failed=True)
            require(not refused and same_json(fresh, hub), "Hub terminal authority changed")
            return True
        require(alive(), "lost Hub terminal authority")
        out = terminal_hz_call(source, "action", [selected, hub,
            {j: cloud[j] for j in hub}, {j: terminal_cloud[j] for j in hub}, plans, False, True,
            {j: digest(worker[j]) for j in hub}], alive)
        require(type(out) is dict and out.get("mode") == empty["mode"] and out.get("operation") == operation
                and type(out.get("ok")) is dict and type(out.get("held")) is dict
                and set(out["ok"]).isdisjoint(out["held"])
                and set(out["ok"]) | set(out["held"]) == set(hub), "incomplete terminal confirmation")
        out["held"].update(held)
        out["objects"] = sum(cloud[j]["checked"] for j in out["ok"])
        out["terminalReportObjects"] = sum(terminal_cloud[j]["checked"] for j in out["ok"])
        return out
    finally:
        query("ROLLBACK")


def remote(pairs, hub, proofs, terminal_cloud, plans, allow_interrupted=False, terminal_failed=False, terminal_stage=None,
           allow_unstaged_diagnostics=False):
    require((terminal_failed and not allow_unstaged_diagnostics and not allow_interrupted and type(terminal_stage) is dict
             and set(terminal_stage) == {p[0] for p in pairs} and set(terminal_cloud) == set(terminal_stage)
             and all(type(pin) is str and SHA.fullmatch(pin) for pin in terminal_stage.values()))
            or (not terminal_failed and terminal_stage is None), "terminal staged authority required")
    check_volume()
    apply = plans is not None
    good = {}
    before = os.statvfs(VOLUME)
    with database(False) as query:
        query("BEGIN")
        transaction, = query("SELECT txid_current()::text")
        parent = _DriverPeer() if terminal_failed else None
        def lease():
            return query("SELECT txid_current_if_assigned()::text") == [transaction] and (
                parent is None or parent.alive())
        worker, held = snapshot(query, pairs, False, terminal_failed=terminal_failed,
                                allow_unstaged_diagnostics=allow_unstaged_diagnostics,
                                authenticated_diagnostics=hub if allow_unstaged_diagnostics else None)
        live = N["in_use"](VOLUME)
        diagnostics = {}
        for job, signature in pairs:
            if job not in worker:
                expected_points = []
                for point in hub.get(job, [None, None, None, []])[3]:
                    if "diagnostic" in point:
                        verified = point.get("verified") if type(point.get("verified")) is dict else {}
                        expected_points.append({"point": diagnostic_short(point.get("point")),
                                                "copies": len(verified.get("copies", [])),
                                                "sequence": point.get("seq")})
                expected = {"hubAngles": len(hub.get(job, [None, None, None, []])[3]),
                            "signedPoints": expected_points[:DIAGNOSTIC_MAX_ANGLES]}
                diagnostics[job] = worker_scope_diagnostic(query, job, signature, expected)
                continue
            try:
                require(proofs[job]["checked"] > 0 and not proofs[job].get("error"), "cloud not checked")
                terminal_full_report = None
                compared_hub, compared_worker = hub[job], worker[job]
                if terminal_failed:
                    require(digest(worker[job]) == terminal_stage[job], "worker terminal authority changed")
                    require(hub[job][5]["sourceKind"] == "remote" and worker[job][5]["sourceKind"] == "worker",
                            "terminal report source differs")
                    validate_terminal_cloud([hub[job][5], worker[job][5]], terminal_cloud[job])
                    reports = terminal_cloud[job].get("reports")
                    require(type(reports) is list and len(reports) == 2, "terminal full report missing")
                    require(all(same_diagnostic_body(report, row[5]["report"], query)
                                for report, row in zip(reports, (hub[job], worker[job]))),
                            "terminal compact header protocol differs")
                    compared_hub, compared_worker = terminal_rehydrated_rows(
                        job, hub[job], worker[job], terminal_cloud[job], query)
                    validate_terminal_failed_report(job, compared_hub[3], hub[job][5], hub[job][1],
                                                    hub[job][5]["jobTotalCases"], full_report=reports[0])
                    validate_terminal_failed_report(job, compared_worker[3], worker[job][5], worker[job][1],
                                                    worker[job][5]["jobTotalCases"], full_report=reports[1])
                    terminal_full_report = reports[1]
                    terminal = compare_terminal_failed(job, compared_hub, compared_worker, terminal_cloud[job])
                else:
                    terminal = None
                inputs = [RELEASE, job, signature, hub[job], worker[job], proofs[job]]
                if terminal_failed:
                    inputs.append(terminal_cloud[job])
                proof = digest(inputs)
                points = compare(job, compared_hub, compared_worker, query,
                                 allow_unstaged_diagnostics=allow_unstaged_diagnostics)
                info = retire(VOLUME, job, worker[job][0], points, proof, live, lease,
                              apply, plans[job] if apply else None, worker[job][4], allow_interrupted,
                              terminal_failed_proof=worker[job][5] if terminal_failed else None,
                              terminal_failed_full_report=terminal_full_report,
                              preservation=proofs[job].get('preservation'))
            except (ValueError, KeyError, OSError, TypeError, IndexError) as exc:
                held[job] = str(exc)[:65] if isinstance(exc, ValueError) else type(exc).__name__
                if isinstance(exc, WorkspacePreservationError):
                    diagnostics[job] = exc.diagnostics
                    continue
                try:
                    diagnostics[job] = compare_diagnostic(job, hub[job], worker[job], query)
                except (ValueError, KeyError, TypeError, IndexError):
                    diagnostics[job] = {"kind": "diagnostic-compare", "queryError": "bounded-read-failed"}
                continue
            if apply:
                require(query(record_sql(job, info)) == [job], "retirement record mismatch")
            good[job] = info
        require(lease(), "lost worker connection")
        query("COMMIT" if apply else "ROLLBACK")
        if apply:
            for job, item in good.items():
                confirm_retirement(VOLUME, job, item)
    after = os.statvfs(VOLUME)
    out = {"mode": (("terminal-failed-point-" + ("apply" if apply else "preview"))
                           if terminal_failed else ("discard" if apply else "preview")),
                  "operation": "apply" if apply else "preview",
                  "ok": {j: [x["plan"], x["allocatedBytes"], x["files"]] for j, x in good.items()},
                  "held": held, "diagnostics": diagnostics, "free": after.f_bavail * after.f_frsize,
                  "delta": (after.f_bavail-before.f_bavail) * after.f_frsize}
    if terminal_failed:
        return out
    print(encode(out), flush=True)


def inspect_group(query, pairs, plans, source, allow_interrupted=False,
                  allow_unstaged_diagnostics=False, terminal_failed=False):
    if terminal_failed:
        require(not allow_interrupted and not allow_unstaged_diagnostics, "terminal failed mode cannot mix retirement policies")
        return inspect_terminal_failed_group(query, pairs, plans, source)
    query("BEGIN")
    try:
        tx, = query("SELECT txid_current()::text")
        ready, held = snapshot(query, pairs, True, allow_unstaged_diagnostics=allow_unstaged_diagnostics)
        diagnostics = {job: hub_scope_diagnostic(query, job, signature,
            allow_unstaged_diagnostics=allow_unstaged_diagnostics)
            for job, signature in pairs if held.get(job) == "hub-archives"}
        cloud = cloud_check(ready) if ready else {}
        terminal_cloud = {}
        for job, checked in cloud.items():
            if checked.get("error"):
                held[job] = "cloud-" + checked["error"]
                del ready[job]
        for job in list(ready):
            pair = next(pair for pair in pairs if pair[0] == job)
            try:
                preservation = delivered_preservation(query, [pair], {job: ready[job]})[job]
                require(same_json(delivered_report_pins(query, [pair], lock=True),
                                  {job: preservation['pin']}), 'delivered report custody changed before removal')
                cloud[job]['preservation'] = preservation
            except (ValueError, KeyError, TypeError, subprocess.SubprocessError):
                held[job] = 'delivered-terminal-report-preservation'
                del ready[job]
        selected = [p for p in pairs if p[0] in ready]
        if not selected:
            return {"ok": {}, "held": held, **({"diagnostics": diagnostics} if diagnostics else {})}
        require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost hub ownership")
        args = [selected, ready, cloud, terminal_cloud, plans, allow_interrupted, terminal_failed,
                None, allow_unstaged_diagnostics]
        command = N["ssh"]("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
        proc = subprocess.run(command, input=source + "\nremote(*json.loads(" + repr(encode(args)) + "))\n",
                              text=True, stdout=subprocess.PIPE, timeout=145, check=True)
        require(query("SELECT txid_current_if_assigned()::text") == [tx], "lost hub ownership")
        out = json.loads(proc.stdout)
        require(set(out["ok"]).isdisjoint(out["held"]) and
                set(out["ok"]) | set(out["held"]) == set(ready), "incomplete confirmation")
        out["held"].update(held)
        if diagnostics:
            out.setdefault("diagnostics", {}).update(diagnostics)
        out["objects"] = sum(cloud[j]["checked"] for j in out["ok"])
        if terminal_failed:
            out["terminalReportObjects"] = sum(terminal_cloud[j]["checked"] for j in out["ok"])
        out["operation"] = "apply" if plans is not None else "preview"
        if terminal_failed:
            out["mode"] = "terminal-failed-point-" + out["operation"]
        return out
    finally:
        query("ROLLBACK")


def controller():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--discard", help="digest of the reviewed [job,signature,plan] list")
    action.add_argument("--confirm-removed", help="same digest, only finalize journals of committed removals")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--include-aborted", action="store_true",
                      help="also authenticate one unreported trailing angle of a cancelled sweep")
    mode.add_argument("--historical-working-files", action="store_true",
                      help="retain historical originals and retire only authenticated duplicate time fields")
    mode.add_argument("--include-terminal-failed-point", action="store_true",
                      help="opt in to exactly one archived failed point beyond completed_cases from the cancelled last report")
    mode.add_argument("--include-unstaged-diagnostics", action="store_true",
                      help="prove unlinked v1 material or cancelled diagnostic-only v2 hard-solver copies against exact cloud originals and a staged terminal copy")
    mode.add_argument("--include-historical-aliases", action="store_true",
                      help="prove exact historical/registered raw custody aliases before retiring cancelled failed-attempt workspaces")
    args = parser.parse_args()
    if args.confirm_removed is not None and (
            args.include_aborted or args.historical_working_files or args.include_unstaged_diagnostics
            or args.include_terminal_failed_point or args.include_historical_aliases):
        parser.error("--confirm-removed cannot be combined with a retirement mode")
    values = json.load(sys.stdin)
    require(type(values) is list and all(type(x) is list for x in values), "input")
    if args.include_historical_aliases:
        alias = {}
        code = source_bytes('cancelled_delivered_aliases.py').decode()
        gates = source_bytes('cancelled_historical_receipts.py').decode()
        exec(compile(code, '<versioned historical aliases>', 'exec'), alias)
        source = Path(__file__).read_text().split('# operator entry point\n')[0]
        source = source.replace('exec(shared_code(), N)', 'exec(' + repr(shared_code()) + ', N)', 1)
        source = source.replace('def checkpoint_hold():', 'def checkpoint_hold():\n    return ' + repr(checkpoint_hold()), 1)
        alias['controller'](globals(), code, gates, source, values, args.discard)
        return
    if args.historical_working_files:
        require(args.confirm_removed is None, "historical originals cannot be retired")
        historical = {"__name__": "cancelled_historical_receipts"}
        code = Path(__file__).with_name("cancelled_historical_receipts.py").read_text()
        exec(compile(code, "<versioned historical receipts>", "exec"), historical)
        source = Path(__file__).read_text().split("# operator entry point\n")[0]
        source = source.replace("exec(shared_code(), N)", "exec(" + repr(shared_code()) + ", N)", 1)
        source = source.replace("def checkpoint_hold():", "def checkpoint_hold():\n    return " + repr(checkpoint_hold()), 1)
        historical["controller"](globals(), code, source, values, args.discard)
        return
    if args.discard is None and args.confirm_removed is None:
        pairs = roster(values)
        plans = None
    else:
        require(all(len(x) == 3 and SHA.fullmatch(x[2]) for x in values) and
                digest(sorted(values)) == (args.confirm_removed or args.discard), "exact reviewed plan required")
        pairs = roster([x[:2] for x in values])
        plans = {x[0]: x[2] for x in values}
    source = Path(__file__).read_text().split("# operator entry point\n")[0]
    source = source.replace("exec(shared_code(), N)", "exec(" + repr(shared_code()) + ", N)", 1)
    source = source.replace("def checkpoint_hold():", "def checkpoint_hold():\n    return " + repr(checkpoint_hold()), 1)
    if args.confirm_removed:
        command = N["ssh"]("hz-solver2") + ["ionice -c3 nice -n19 python3 -IB -"]
        invocation = "\nconfirm_committed(*json.loads(" + repr(encode([pairs, plans])) + "))\n"
        subprocess.run(command, input=source + invocation, text=True, timeout=90, check=True)
        return
    groups = []
    with database(True) as query:
        terminal_failed = args.include_terminal_failed_point
        batch = 1 if (args.include_aborted or terminal_failed) else 12
        for i in range(0, len(pairs), batch):
            group = inspect_group(query, pairs[i:i+batch], plans, source, args.include_aborted,
                                  args.include_unstaged_diagnostics, terminal_failed)
            groups.append(group)
            print(encode(group), flush=True)
    ready = {j: x for group in groups for j, x in group["ok"].items()}
    operation = "apply" if plans is not None else "preview"
    print(encode({"count": len(ready), "operation": operation,
                  "mode": (("terminal-failed-point-" + operation) if terminal_failed else
                           ("discard" if plans is not None else "preview")),
                  "sha": digest([[j, s, ready[j][0]] for j, s in pairs if j in ready])}), flush=True)


# operator entry point
if __name__ == "__main__":
    controller()
