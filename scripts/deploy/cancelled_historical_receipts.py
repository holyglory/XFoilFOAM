"""Historical cancellation custody: retain originals; remove only proven time-field copies.

The stock native operation retains every original manifest and raw source.
Only the separate manual directory entry point supplies directory_code, whose
complete Google custody proof and held commit gates own removal without copies.
Mixed canonical/historical jobs remain outside both narrow operations.
"""
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import select
import shlex
import stat
import subprocess
import time

BASIS = "cancelled-historical-working-files-v1"
INTENT = "cancelled_historical_working_files.intent.json"
DONE = "cancelled_historical_working_files.complete.json"
SHA = re.compile(r"[a-f0-9]{64}\Z")
DEPENDENCIES = ('__init__.py', 'closed_progressive_retention.py', 'evidence_runtime.py', 'evidence_store.py',
                'force_coefficient_files.py', 'retention.py', 'config.py')
COMMIT_SECONDS = 5
RETENTION_CONTAINER = 'hz-solver2-sweeper-1'
RETENTION_PYTHON = '/opt/airfoilfoam-retention/bin/python'
RETENTION_VOLUME = 'hz-solver2_results'
RETENTION_MOUNT = '/data/airfoilfoam'


def relations(hub):
    """Relations read by this proof, also used by the isolated schema fixtures."""
    tables = ['sim_jobs', 'sync_sweep_promises', 'progressive_cfd_attempts',
              'progressive_cfd_budget_extensions', 'progressive_cfd_evidence', 'progressive_cfd_units',
              'progressive_work', 'sim_campaigns', 'result_attempts',
              'results', 'result_media', 'result_media_repairs', 'solver_evidence_artifacts',
              'remote_asset_references', 'field_render_cache', 'solver_evidence_incomplete_quarantines',
              'solver_evidence_orphan_quarantines', 'sim_urans_requests', 'sim_urans_verify_queue',
              'progressive_cfd_recovery_plans', 'result_interpretation_recovery_actions']
    tables += (['progressive_remote_dispatches', 'progressive_remote_reports',
                'progressive_remote_report_sources', 'progressive_cfd_execution_stops',
                'registered_remote_solvers', 'calculation_epochs', 'progressive_generations',
                'progressive_historical_raw_archives', 'sync_brokered_evidence_uploads',
                'progressive_remote_evidence_receipts', 'progressive_remote_diagnostic_receipts'] if hub else
               ['sync_api_settings', 'progressive_worker_submission_intents', 'progressive_worker_reports',
                'progressive_worker_evidence_attempts', 'progressive_worker_evidence_receipts', 'progressive_worker_hub_receipts',
                'progressive_worker_archive_receipts', 'progressive_worker_archive_deliveries',
                'progressive_worker_archive_reclaims', 'progressive_worker_report_conflicts',
                'progressive_worker_evidence_delivery_claims'])
    tables += ['sync_sweep_promise_points']
    tables += ['progressive_remote_progress_receipts', 'progressive_remote_report_inventories'] if hub else []
    return sorted(tables)


def fence(n, query, pairs, hub):
    """Fence only this execution's exact owners for the final bounded action.

    UPDATE (not NO KEY UPDATE/SHARE) on referenced keys also fences new FK
    children. Existing children need their own locks: their non-key state can
    otherwise change without acquiring a new FK lock. Text/path references
    have no FK contract and are handled separately at the short commit gate.
    """
    # Refuse a schema that cannot provide the referenced-key barrier. In
    # particular never silently substitute a long table lock for a missing FK.
    require_foreign_keys(query, hub)
    chosen = n['selection'](pairs)
    def lock(table, predicate, mode='UPDATE'):
        # Drain the ordered locking subquery on the server. No caller needs a
        # ctid for every matching file over the operator connection.
        query(f'WITH chosen(id,signature) AS {chosen} SELECT count(*) FROM ('
              f'SELECT r.ctid FROM {table} r WHERE {predicate} '
              f'ORDER BY r.ctid FOR {mode} OF r NOWAIT) AS matched')
    jobs = 'SELECT id FROM chosen'
    # IN subqueries under OR were scanning every artifact while the parent
    # locks were held. The same small ID arrays use the three ownership indexes.
    # Retain both forms of job identity, including engine-only associations.
    def job_match(prefix):
        return (f'({prefix}sim_job_id IS NOT NULL AND {prefix}sim_job_id = ANY(ARRAY({jobs}))) '
                f'OR ({prefix}engine_job_id IS NOT NULL AND '
                f'{prefix}engine_job_id = ANY(ARRAY(SELECT id::text FROM chosen)))')
    attempts = f"SELECT id FROM result_attempts WHERE {job_match('')}"
    results = f'SELECT result_id FROM result_attempts WHERE id IN ({attempts})'
    lock('sim_jobs', f'r.id IN ({jobs})')
    lock('results', f"{job_match('r.')} OR r.id = ANY(ARRAY({results}))")
    lock('result_attempts', f'r.id IN ({attempts})')
    promise = (f'SELECT promise_id FROM progressive_remote_dispatches WHERE sim_job_id IN ({jobs})' if hub else
               f"SELECT p.id FROM sync_sweep_promises p JOIN sim_jobs j ON p.id={promise_key()} WHERE j.id IN ({jobs})")
    lock('sync_sweep_promises', f'r.id IN ({promise})')
    lock('sync_sweep_promise_points', f'r.promise_id IN ({promise})')
    lock('progressive_cfd_attempts', f'r.sim_job_id IN ({jobs})')
    lock('progressive_cfd_evidence', f'r.result_attempt_id = ANY(ARRAY({attempts})) OR '
         f'r.attempt_token = ANY(ARRAY(SELECT token FROM progressive_cfd_attempts WHERE sim_job_id IN ({jobs})))')
    lock('progressive_cfd_units', f'r.id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id IN ({jobs}))')
    lock('solver_evidence_artifacts', f'(r.result_attempt_id IS NOT NULL AND '
         f"r.result_attempt_id = ANY(ARRAY({attempts}))) OR {job_match('r.')}")
    lock('result_media_repairs', f'r.result_attempt_id IN ({attempts})')
    lock('sim_urans_verify_queue', f'r.latest_result_attempt_id IN ({attempts})')
    lock('sim_urans_requests', f'r.continue_from_result_id IN ({results})')
    lock('progressive_cfd_recovery_plans', f'r.parent_job_id IN ({jobs})')
    lock('result_interpretation_recovery_actions', f'r.result_attempt_id IN ({attempts})')
    if hub:
        for table in ('progressive_remote_dispatches', 'progressive_remote_reports',
                      'progressive_remote_progress_receipts', 'progressive_remote_report_inventories',
                      'progressive_remote_report_sources', 'progressive_cfd_execution_stops',
                      'progressive_historical_raw_archives'):
            lock(table, f'r.sim_job_id IN ({jobs})')
        lock('registered_remote_solvers', f"r.id='{n['N']['SOLVER']}'", 'SHARE')
        lock('calculation_epochs', f"r.id='{n['N']['CURRENT']}'", 'SHARE')
        lock('progressive_generations', f"r.id='{n['GENERATION']}'", 'SHARE')
        lock('sim_campaigns', f"r.id='{n['N']['CAMPAIGN']}'", 'SHARE')
    else:
        lock('sync_api_settings', 'r.id=1', 'SHARE')
        for table in ('progressive_worker_submission_intents', 'progressive_worker_reports',
                      'progressive_worker_evidence_receipts', 'progressive_worker_evidence_attempts', 'progressive_worker_evidence_delivery_claims',
                      'progressive_worker_hub_receipts', 'progressive_worker_archive_receipts',
                      'progressive_worker_archive_deliveries', 'progressive_worker_archive_reclaims',
                      'progressive_worker_report_conflicts'):
            lock(table, f'r.sim_job_id IN ({jobs})')


def require_foreign_keys(query, hub):
    edges = [
        ('progressive_cfd_attempts', 'sim_jobs', 'sim_job_id', 'id'),
        ('progressive_cfd_evidence', 'result_attempts', 'result_attempt_id', 'id'),
        ('sim_urans_requests', 'results', 'continue_from_result_id', 'id'),
        ('sim_urans_verify_queue', 'result_attempts', 'latest_result_attempt_id', 'id'),
        ('progressive_cfd_recovery_plans', 'sim_jobs', 'parent_job_id', 'id'),
        ('result_interpretation_recovery_actions', 'result_attempts', 'result_attempt_id,result_id', 'id,result_id'),
        ('result_media_repairs', 'result_attempts', 'result_attempt_id,result_id', 'id,result_id'),
    ]
    edges += [('sync_sweep_promise_points', 'sync_sweep_promises', 'promise_id', 'id')]
    edges += ([('progressive_remote_dispatches', 'sim_jobs', 'sim_job_id', 'id'),
               ('progressive_remote_reports', 'progressive_remote_dispatches', 'sim_job_id', 'sim_job_id'),
               ('progressive_remote_progress_receipts', 'progressive_remote_reports', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_remote_report_inventories', 'progressive_remote_reports', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_remote_report_sources', 'progressive_remote_report_inventories', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_remote_evidence_receipts', 'progressive_remote_reports', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_remote_diagnostic_receipts', 'progressive_remote_report_sources',
                'sim_job_id,sequence,point_content_signature', 'sim_job_id,sequence,point_content_signature'),
               ('progressive_historical_raw_archives', 'progressive_remote_report_sources',
                'sim_job_id,sequence,point_content_signature', 'sim_job_id,sequence,point_content_signature')] if hub else
              [('progressive_worker_submission_intents', 'sim_jobs', 'sim_job_id', 'id'),
               ('progressive_worker_reports', 'sim_jobs', 'sim_job_id', 'id'),
               ('progressive_worker_evidence_receipts', 'progressive_worker_reports', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_worker_evidence_attempts', 'progressive_worker_evidence_receipts', 'sim_job_id,sequence', 'sim_job_id,sequence'),
               ('progressive_worker_evidence_delivery_claims', 'progressive_worker_evidence_attempts',
                'sim_job_id,sequence,result_attempt_id', 'sim_job_id,sequence,result_attempt_id'),
               ('progressive_worker_hub_receipts', 'progressive_worker_evidence_attempts',
                'sim_job_id,sequence,result_attempt_id', 'sim_job_id,sequence,result_attempt_id'),
               ('progressive_worker_archive_receipts', 'progressive_worker_hub_receipts',
                'sim_job_id,point_content_signature', 'sim_job_id,point_content_signature'),
               ('progressive_worker_archive_deliveries', 'progressive_worker_hub_receipts',
                'sim_job_id,point_content_signature', 'sim_job_id,point_content_signature'),
               ('progressive_worker_archive_reclaims', 'progressive_worker_archive_receipts',
                'sim_job_id,point_content_signature', 'sim_job_id,point_content_signature'),
               ('progressive_worker_report_conflicts', 'sim_jobs', 'sim_job_id', 'id')])
    values = ','.join("('%s','%s','%s','%s')" % edge for edge in edges)
    missing = query(f"""WITH required(child,parent,child_key,parent_key) AS (VALUES {values})
      SELECT child||'.'||child_key FROM required r WHERE NOT EXISTS(
        SELECT FROM pg_constraint k
        WHERE k.contype='f' AND k.convalidated AND NOT k.condeferrable
          AND k.conrelid=to_regclass(r.child) AND k.confrelid=to_regclass(r.parent)
          AND k.conkey=ARRAY(SELECT a.attnum FROM unnest(string_to_array(r.child_key,',')) WITH ORDINALITY key(name,ord)
            JOIN pg_attribute a ON a.attrelid=k.conrelid AND a.attname=key.name ORDER BY key.ord)
          AND k.confkey=ARRAY(SELECT a.attnum FROM unnest(string_to_array(r.parent_key,',')) WITH ORDINALITY key(name,ord)
            JOIN pg_attribute a ON a.attrelid=k.confrelid AND a.attname=key.name ORDER BY key.ord)
          AND NOT EXISTS(SELECT FROM pg_trigger t WHERE t.tgconstraint=k.oid AND t.tgenabled NOT IN ('O','A')))
        ORDER BY child,child_key""")
    require(not missing, 'historical referenced-key contract unavailable')


def checked_query(query, seconds):
    deadline = time.monotonic() + seconds
    def checked(sql):
        left = int((deadline - time.monotonic()) * 1000)
        require(left > 0, 'historical commit deadline')
        result = query(f"SET LOCAL statement_timeout='{left}ms'; " + sql)
        require(time.monotonic() < deadline, 'historical commit deadline')
        return result
    checked.deadline = deadline
    return checked


def commit_fence(query, hub=False):
    """No archive, opaque payload scan or network readback may run under this gate.

    Legacy engine-id aliases, JSON continuation edges and arbitrary path keys
    are not foreign keys. A NOWAIT gate fences their phantoms only for the
    bounded, already-prepared unlink and exact final rechecks. In particular
    progressive_cfd_attempts is protected by its job FK, never a table lock.
    """
    query(f"SET LOCAL statement_timeout='{COMMIT_SECONDS}s'; SET LOCAL idle_in_transaction_session_timeout='15s'")
    tables = ('sim_jobs', 'results', 'result_attempts', 'progressive_cfd_budget_extensions',
              'result_media', 'solver_evidence_artifacts', 'remote_asset_references', 'field_render_cache',
              'solver_evidence_incomplete_quarantines', 'solver_evidence_orphan_quarantines')
    if hub:
        # Upload engine IDs are text aliases, not execution foreign keys.
        tables += ('sync_brokered_evidence_uploads',)
    query('LOCK TABLE ' + ','.join(sorted(tables)) + ' IN SHARE MODE NOWAIT')


def checkpoint_free_sql():
    """This narrow mode never retires any checkpoint-bearing execution.

    Even consumed/exhausted allocations can depend on live recovery state.
    Leave that graph to the ordinary runtime retention controller. Separate
    indexed ownership arms also cover damaged/mismatched source metadata.
    """
    return """NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions checkpoint
          WHERE checkpoint.source_engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions checkpoint
          WHERE checkpoint.source_result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id=j.id))
        AND NOT EXISTS(SELECT FROM progressive_cfd_budget_extensions checkpoint
          WHERE checkpoint.source_attempt_token IN (SELECT token FROM progressive_cfd_attempts WHERE sim_job_id=j.id))
        AND NOT EXISTS(SELECT FROM result_attempts source JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=source.id
          JOIN progressive_cfd_budget_extensions checkpoint ON checkpoint.source_attempt_token=receipt.attempt_token
          WHERE source.sim_job_id=j.id)"""


def promise_key():
    # Keep the cast on the selected job value, never on every promise's PK.
    return """CASE WHEN j.request_payload->>'syncPromiseId' ~ '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$'
      THEN (j.request_payload->>'syncPromiseId')::uuid END"""


def recheck(n, query, pair, hub, pinned, expected=None):
    current, held = snapshot(n, query, [pair], hub, expected, False)
    require(not held and current == pinned, 'historical terminal ownership changed')


def read_only_snapshot(n, query, pairs, hub, expected=None):
    """Take one repeatable-read rehearsal and release it before any transport."""
    query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
    try:
        result = snapshot(n, query, pairs, hub, expected, False)
    except BaseException:
        query('ROLLBACK')
        raise
    query('ROLLBACK')
    return result


def begin_final_commit_recheck(n, query, pair, hub, pinned, expected=None, paths=None, seconds=COMMIT_SECONDS):
    """Revalidate exact claims under NOWAIT immediately before the action."""
    query('BEGIN')
    try:
        active = checked_query(query, seconds)
        active("SET LOCAL lock_timeout='0'")
        transaction, = active('SELECT txid_current()::text')
        fence(n, active, [pair], hub)
        commit_fence(active, hub)
        recheck(n, active, pair, hub, pinned, expected)
        if paths is not None:
            require(active(working_paths_sql(pair[0], paths)) == ['f'],
                    'working path acquired a reference')
        require(active('SELECT txid_current_if_assigned()::text') == [transaction],
                'lost historical ownership during final recheck')
        return active
    except BaseException:
        query('ROLLBACK')
        raise


def final_commit_recheck(n, query, pair, hub, pinned, expected=None, paths=None, seconds=COMMIT_SECONDS):
    active = begin_final_commit_recheck(n, query, pair, hub, pinned, expected, paths, seconds)
    try:
        active('COMMIT')
    except BaseException:
        query('ROLLBACK')
        raise


@contextlib.contextmanager
def held_final_commit(n, query, pair, hub, pinned, expected=None, paths=None, seconds=COMMIT_SECONDS):
    active = begin_final_commit_recheck(n, query, pair, hub, pinned, expected, paths, seconds)
    try:
        yield active
        active('COMMIT')
    except BaseException:
        query('ROLLBACK')
        raise


def working_paths_sql(job, paths):
    require(re.fullmatch(r'[a-f0-9-]{36}', job), 'invalid historical execution')
    require(all(type(p) is str and p.startswith('cases/') and
                all(part not in ('', '.', '..') for part in p.split('/')) for p in paths),
            'invalid historical working paths')
    values = encode(paths).replace("'", "''")
    prefix = f"WITH planned AS MATERIALIZED (SELECT 'jobs/{job}/'||path AS key FROM jsonb_array_elements_text('{values}'::jsonb) files(path)) "
    arms = []
    for table, field in (('result_media','storage_key'), ('solver_evidence_artifacts','storage_key'),
                         ('field_render_cache','storage_key'), ('remote_asset_references','local_storage_key'),
                         ('remote_asset_references','cached_storage_key')):
        # Match the source-owned directory indexes, including cached remote
        # paths. The artifact's full storage-key index supplies its exact arm.
        scoped = '' if table == 'solver_evidence_artifacts' else f"starts_with({field},'jobs/') AND split_part({field},'/',2)='{job}' AND "
        arms.append(f'EXISTS(SELECT FROM {table} WHERE {scoped}{field} IN (SELECT key FROM planned))')
    return prefix + 'SELECT ' + ' OR '.join(arms)


def require(value, reason):
    if not value:
        raise ValueError(reason)


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def owner_sql(n, pairs, hub, lock=False):
    """Use current scope and continuation authority; require no checkpoint at all."""
    shared = n["N"]
    if hub:
        join = "JOIN progressive_remote_dispatches d ON d.sim_job_id=j.id JOIN sync_sweep_promises p ON p.id=d.promise_id"
        role = f"""j.status='cancelled' AND j.\"ingestedAt\" IS NULL AND j.campaign_id='{shared['CAMPAIGN']}'
          AND d.solver_id='{shared['SOLVER']}' AND d.content_signature=c.signature
          AND d.envelope#>>'{{scope,executionId}}'=j.id::text
          AND d.envelope#>>'{{scope,epochId}}'='{shared['CURRENT']}'
          AND d.envelope#>>'{{scope,generationId}}'='{n['GENERATION']}'
          AND EXISTS(SELECT FROM calculation_epochs WHERE current AND id='{shared['CURRENT']}')
          AND EXISTS(SELECT FROM progressive_generations WHERE id='{n['GENERATION']}'
              AND campaign_id=j.campaign_id AND epoch_id='{shared['CURRENT']}' AND status='active' AND NOT benchmark_only)
          AND EXISTS(SELECT FROM progressive_cfd_execution_stops stop
              JOIN progressive_remote_reports last ON last.sim_job_id=stop.sim_job_id
                AND last.sequence=(SELECT max(sequence) FROM progressive_remote_reports WHERE sim_job_id=j.id)
              WHERE stop.sim_job_id=j.id AND stop.engine_job_id=j.id::text AND stop.epoch_id='{shared['CURRENT']}'
                AND stop.acknowledged_at IS NOT NULL AND stop.observed_at IS NOT NULL
                AND stop.proof->>'execution_stopped'='true' AND stop.proof->>'job_id'=j.id::text
                AND stop.proof->>'producer_stopped'='true' AND stop.proof->>'namespace_verified'='true'
                AND stop.proof->'remaining'='[]'::jsonb AND stop.proof->>'error' IS NULL
                AND stop.proof->>'fence' IN ('cancel_marker','terminal_result')
                AND last.report#>>'{{stopProof,job_id}}'=j.id::text
                AND last.report->'stopProof' @> '{{"version":1,"execution_stopped":true,"producer_stopped":true,"namespace_verified":true,"error":null}}'::jsonb
                AND last.report#>'{{stopProof,remaining}}'='[]'::jsonb
                AND last.report#>>'{{stopProof,fence}}' IN ('cancel_marker','terminal_result')
                AND last.report#>>'{{status,state}}' IN ('cancelled','failed')
                AND last.report#>>'{{status,completed_cases}}'=j.completed_cases::text
                AND last.report->>'executionId'=j.id::text
                AND last.report->>'assignmentSignature'=c.signature
                AND last.report->>'promiseId'=p.id::text AND last.report->>'solverId'=d.solver_id::text
                AND last.sequence=(SELECT count(*) FROM progressive_remote_reports WHERE sim_job_id=j.id))
          AND NOT EXISTS(SELECT FROM progressive_remote_reports r
              LEFT JOIN progressive_remote_progress_receipts g ON (g.sim_job_id,g.sequence,g.content_signature)
                =(r.sim_job_id,r.sequence,r.content_signature)
              LEFT JOIN progressive_remote_report_inventories i ON (i.sim_job_id,i.sequence,i.report_content_signature)
                =(r.sim_job_id,r.sequence,r.content_signature)
              WHERE r.sim_job_id=j.id AND (g.sim_job_id IS NULL OR i.sim_job_id IS NULL
                OR i.source_count<>(SELECT count(*) FROM progressive_remote_report_sources s
                  WHERE (s.sim_job_id,s.sequence)=(r.sim_job_id,r.sequence))))
          AND j.completed_cases=(SELECT count(*) FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_remote_report_sources s WHERE s.sim_job_id=j.id
              AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=s.sim_job_id
                AND h.point_content_signature=s.point_content_signature AND h.assignment_signature=c.signature))
          AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
          AND NOT EXISTS(SELECT FROM progressive_remote_evidence_receipts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_remote_diagnostic_receipts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM sync_brokered_evidence_uploads u WHERE u.engine_job_id=j.id::text)
          AND {checkpoint_free_sql()}"""
    else:
        join = f"""JOIN progressive_worker_submission_intents i ON i.sim_job_id=j.id
          JOIN sync_sweep_promises p ON p.id={promise_key()}"""
        role = f"""j.status='cancelled' AND j.\"ingestedAt\" IS NOT NULL
          AND i.assignment_signature=c.signature AND j.request_payload->>'remoteSolver'='true'
          AND j.request_payload#>>'{{remoteProgressiveExecution,contentSignature}}'=c.signature
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,executionId}}'=j.id::text
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,epochId}}'='{shared['CURRENT']}'
          AND j.request_payload#>>'{{remoteProgressiveExecution,scope,generationId}}'='{n['GENERATION']}'
          AND EXISTS(SELECT FROM sync_api_settings settings WHERE settings.id=1
              AND settings.remote_solver_registered_id='{shared['SOLVER']}'
              AND settings.upstream_base_url=j.request_payload->>'upstreamBaseUrl'
              AND settings.upstream_base_url=p.source_base_url)
          AND j.completed_cases=(SELECT count(*) FROM result_attempts a WHERE a.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_historical_raw_archives h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_receipts h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_deliveries h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_archive_reclaims h WHERE h.sim_job_id=j.id)
          AND NOT EXISTS(SELECT FROM progressive_worker_evidence_delivery_claims h WHERE h.sim_job_id=j.id AND h.claim_expires_at>now())
          AND NOT EXISTS(SELECT FROM progressive_worker_reports w WHERE w.sim_job_id=j.id
              AND (w.acknowledged_at IS NULL OR w.assignment_signature IS DISTINCT FROM c.signature))
          AND (SELECT count(*) FROM progressive_worker_reports WHERE sim_job_id=j.id)
              =(SELECT max(sequence) FROM progressive_worker_reports WHERE sim_job_id=j.id)
          AND (SELECT count(*) FROM progressive_worker_reports w WHERE w.sim_job_id=j.id
              AND w.stopped_engine_job_id=j.id::text AND w.assignment_signature=c.signature)=1
          AND NOT EXISTS(SELECT FROM progressive_worker_report_conflicts h WHERE h.sim_job_id=j.id)
          AND {checkpoint_free_sql()}
          AND NOT EXISTS(SELECT FROM result_attempts a WHERE (a.sim_job_id=j.id OR a.engine_job_id=j.id::text)
              AND (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text
                OR a.status IS DISTINCT FROM 'failed' OR a.valid_for_polar IS NOT FALSE))"""
    return f"""WITH chosen(id,signature) AS {n['selection'](pairs)}
      SELECT j.id,j.engine_state,j.completed_cases,p.id FROM chosen c JOIN sim_jobs j ON j.id=c.id {join}
      WHERE {role} AND j.engine_job_id=j.id::text AND j.engine_state IN ('cancelled','failed')
        AND j.completed_cases BETWEEN 1 AND 64 AND j.\"finishedAt\" IS NOT NULL AND j.ingest_lease_token IS NULL
        AND (j.ingest_lease_expires_at IS NULL OR j.ingest_lease_expires_at<=now())
        AND p.registered_solver_id='{shared['SOLVER']}' AND p.status IN ('cancelled','expired')
        AND NOT EXISTS(SELECT FROM sync_sweep_promise_points point WHERE point.promise_id=p.id AND point.status='active')
        AND {n['released_child_sql']("o.request_payload#>>'{engineRequest,continue_from,engine_job_id}'")}
        AND {n['released_child_sql']("o.request_payload#>>'{remoteProgressiveExecution,request,continue_from,engine_job_id}'")}
        AND NOT EXISTS(SELECT FROM sim_jobs o WHERE o.id<>j.id AND o.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM results r WHERE (r.sim_job_id=j.id OR r.engine_job_id=j.id::text)
          AND (r.sim_job_id IS DISTINCT FROM j.id OR r.engine_job_id IS DISTINCT FROM j.id::text
            OR NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND a.engine_job_id=j.id::text
              AND a.result_id=r.id AND a.engine_case_slug IS NOT DISTINCT FROM r.engine_case_slug
              AND a.aoa_deg=r.aoa_deg)))
        AND NOT EXISTS(SELECT FROM result_attempts a WHERE a.sim_job_id=j.id AND a.result_id IS NOT NULL
          AND NOT EXISTS(SELECT FROM results r WHERE r.id=a.result_id))
        AND NOT EXISTS(SELECT FROM progressive_cfd_attempts a WHERE a.sim_job_id=j.id AND a.outcome='running')
        AND NOT COALESCE(j.strip_report ?| ARRAY['workerRetirement','historicalRawFiles','terminalRanks',
            'postCloseRanks','closedProcessorFileRead','closedProgressiveSiblingFiles'],false)
        AND NOT EXISTS(SELECT FROM solver_evidence_incomplete_quarantines q WHERE q.sim_job_id=j.id OR q.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM solver_evidence_orphan_quarantines q WHERE q.sim_job_id=j.id OR q.engine_job_id=j.id::text)
        AND NOT EXISTS(SELECT FROM result_media m WHERE m.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id OR engine_job_id=j.id::text)
          OR (starts_with(m.storage_key,'jobs/') AND split_part(m.storage_key,'/',2)=j.id::text))
        AND NOT EXISTS(SELECT FROM result_media_repairs m WHERE m.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND m.completed_at IS NULL)
        AND NOT EXISTS(SELECT FROM solver_evidence_artifacts a WHERE
          (a.sim_job_id=j.id OR a.engine_job_id=j.id::text) AND
          (a.sim_job_id IS DISTINCT FROM j.id OR a.engine_job_id IS DISTINCT FROM j.id::text OR
            NOT EXISTS(SELECT FROM result_attempts owner WHERE owner.id=a.result_attempt_id AND owner.sim_job_id=j.id)))
        AND NOT EXISTS(SELECT FROM field_render_cache f WHERE starts_with(f.storage_key,'jobs/') AND split_part(f.storage_key,'/',2)=j.id::text)
        AND NOT EXISTS(SELECT FROM sim_urans_verify_queue q WHERE q.latest_result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND q.state IN ('pending','running'))
        AND NOT EXISTS(SELECT FROM progressive_cfd_recovery_plans r WHERE r.parent_job_id=j.id)
        AND NOT EXISTS(SELECT FROM sim_urans_requests r WHERE r.continue_from_result_id IN
          (SELECT id FROM results WHERE sim_job_id=j.id OR engine_job_id=j.id::text)
          AND r.state IN ('pending','submitted','running','ingesting'))
        AND NOT EXISTS(SELECT FROM result_interpretation_recovery_actions r WHERE r.result_attempt_id IN
          (SELECT id FROM result_attempts WHERE sim_job_id=j.id) AND r.requested_action='continue_exact_case'
          AND r.state IN ('pending','routing','routed','waiting','blocked'))
      ORDER BY j.id{(' FOR UPDATE OF j NOWAIT' if lock else '')}"""


def rows_sql(n, pairs, hub, expected=None, lock=False):
    prefix = f"WITH chosen(id,signature) AS {n['selection'](pairs)} "
    if hub:
        suffix = ' FOR SHARE OF h,d,owner,r,s,stop NOWAIT' if lock else ''
        return prefix + """SELECT h.sim_job_id,jsonb_build_object('historicalRaw',to_jsonb(h),
          'case',s.case_slug,'alpha',s.aoa_deg,'stop',stop.proof,
          'terminal',(SELECT jsonb_build_object('sequence',sequence,'signature',content_signature,'stop',report->'stopProof')
            FROM progressive_remote_reports WHERE sim_job_id=h.sim_job_id ORDER BY sequence DESC LIMIT 1))
          FROM chosen c JOIN progressive_historical_raw_archives h ON h.sim_job_id=c.id AND h.assignment_signature=c.signature
          JOIN progressive_remote_dispatches d ON d.sim_job_id=c.id AND d.promise_id=h.promise_id
            AND d.solver_id=h.solver_id AND d.content_signature=h.assignment_signature
          JOIN registered_remote_solvers owner ON owner.id=h.solver_id AND owner.instance_id=h.source_instance_id AND owner.revoked_at IS NULL
          JOIN progressive_remote_reports r ON (r.sim_job_id,r.sequence,r.content_signature)=(h.sim_job_id,h.sequence,h.report_signature)
          JOIN progressive_remote_report_sources s ON (s.sim_job_id,s.sequence,s.point_content_signature)=(h.sim_job_id,h.sequence,h.point_content_signature)
          JOIN progressive_remote_progress_receipts g ON (g.sim_job_id,g.sequence,g.content_signature)=(r.sim_job_id,r.sequence,r.content_signature)
          JOIN progressive_remote_report_inventories i ON (i.sim_job_id,i.sequence,i.report_content_signature)=(r.sim_job_id,r.sequence,r.content_signature)
          JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=c.id AND stop.engine_job_id=c.id::text
            AND stop.proof_signature=h.stop_signature AND stop.acknowledged_at IS NOT NULL
          ORDER BY h.sim_job_id,h.point_content_signature""" + suffix
    exact = ''
    if expected is not None:
        entries = []
        for job, group in expected.items():
            require(n['UUID'].fullmatch(job), 'invalid historical report execution')
            for entry in group[3]:
                h = entry['historicalRaw']
                require(type(h['sequence']) is int and 0 < h['sequence'] <= 2**53-1
                        and SHA.fullmatch(h['point_content_signature']), 'invalid historical report selector')
                entries.append(f"('{job}'::uuid,{h['sequence']}::bigint,'{h['point_content_signature']}')")
        require(entries, 'empty historical report selection')
        exact = " AND (e.sim_job_id,e.sequence,e.point_content_signature) IN (VALUES " + ','.join(entries) + ')'
    suffix = ' FOR SHARE OF a,e,w NOWAIT' if lock else ''
    return prefix + """SELECT a.sim_job_id,jsonb_build_object('attempt',a.id,'result',a.result_id,
          'case',a.engine_case_slug,'alpha',a.aoa_deg,'method',a.method_key,
          'point',e.point_content_signature,'seq',e.sequence,'report',w.content_signature,
          'terminal',(SELECT jsonb_build_object('sequence',sequence,'signature',content_signature,'stop',report->'stopProof')
            FROM progressive_worker_reports WHERE sim_job_id=a.sim_job_id ORDER BY sequence DESC LIMIT 1),
          'artifacts',(SELECT jsonb_agg(jsonb_build_object('kind',f.kind,'storage_key',f.storage_key,
            'byte_size',f.byte_size,'sha256',f.sha256,'mime_type',f.mime_type,'metadata',f.metadata) ORDER BY f.storage_key,f.kind)
            FROM solver_evidence_artifacts f WHERE f.result_attempt_id=a.id
              AND f.sim_job_id=a.sim_job_id AND f.engine_job_id=a.engine_job_id
              AND f.engine_case_slug=a.engine_case_slug AND f.result_id IS NOT DISTINCT FROM a.result_id))
          FROM chosen c JOIN result_attempts a ON a.sim_job_id=c.id AND a.engine_job_id=c.id::text
          JOIN progressive_worker_evidence_attempts e ON e.sim_job_id=c.id AND e.result_attempt_id=a.id""" + exact + """
          JOIN progressive_worker_reports w ON w.sim_job_id=c.id AND w.sequence=e.sequence
            AND w.assignment_signature=c.signature AND w.acknowledged_at IS NOT NULL
          WHERE NOT EXISTS(SELECT FROM solver_evidence_artifacts f WHERE f.result_attempt_id=a.id AND
            (f.sim_job_id IS DISTINCT FROM a.sim_job_id OR f.engine_job_id IS DISTINCT FROM a.engine_job_id
             OR f.engine_case_slug IS DISTINCT FROM a.engine_case_slug OR f.result_id IS DISTINCT FROM a.result_id))
          ORDER BY a.sim_job_id,a.id,e.sequence""" + suffix


def snapshot(n, query, pairs, hub, expected=None, lock=False):
    ready = {}
    for row in query(owner_sql(n, pairs, hub, lock)):
        job, engine, count, promise = row.split("|")
        require(job not in ready, "ambiguous historical owner")
        ready[job] = [engine, int(count), promise, []]
    if ready:
        for row in query(rows_sql(n, [p for p in pairs if p[0] in ready], hub, expected, lock)):
            job, item = row.split("|", 1)
            ready[job][3].append(json.loads(item))
    held = {}
    for job, _ in pairs:
        group = ready.get(job)
        rows = group[3] if group else []
        keys = [r['historicalRaw']['point_content_signature'] if hub else r['attempt'] for r in rows]
        if group is None or len(rows) != group[1] or len(set(keys)) != len(rows):
            held[job] = "historical-hub-ownership-or-inventory" if hub else "historical-worker-ownership-or-inventory"
            ready.pop(job, None)
    return ready, held


# Use the existing signed-report resolver and exact-generation GCS contract.
# Credentials stay in the hub process. Return the original signed point for
# comparison with local history; canonical CFD results are never created.
AUTHORITY = r'''
import {readFileSync} from 'node:fs';
import {createClient,prepareProgressiveRemoteEvidence,analysisContentHash,validateProgressiveExecutionStopProof,validateProgressiveRemoteReport,resolveProgressiveReportedPoint} from '@aerodb/db';
import {sql as querySql} from 'drizzle-orm';
import {pinExactGcsGeneration} from '@aerodb/core/gcs-exact-generation';
import {installApiReportArchiveReader} from './src/progressive-report-archive-reader.ts';
import {verifiedProgressiveReportMember,resolveStoredProgressiveReport} from '@aerodb/db/progressive-report-reader';
import {verifyRetainedReportGeneration} from './src/progressive-report-archive-reader.ts';
import {brokerArchiveStorage,stageBrokerArchive} from './src/report-archive-broker.ts';
const {groups,requireGcsReports=false}=JSON.parse(readFileSync(0,'utf8')), result={}, client=brokerArchiveStorage();
const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
if(!bucket || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE!=='hub') throw Error('hub required');
const {db,sql}=createClient({max:1});
const must=(v,s)=>{if(!v)throw Error(s)};
const ownsReport=(report,job,h,sequence)=>report.executionId===job && report.solverId===h.solver_id &&
 report.promiseId===h.promise_id && report.assignmentSignature===h.assignment_signature && report.sequence===sequence;
const retainedMember=(report,job,sequence,signature,label)=>{
 const member=verifiedProgressiveReportMember(report);
 must(!requireGcsReports || member,label+' history is not durably archived in Google');
 if(member) must(member.identity.sourceKind==='remote' && member.identity.memberKind==='report' &&
  member.identity.executionId===job && member.identity.sequence===sequence && member.identity.signature===signature,
  label+' archived report member changed');
 return member;
};
await installApiReportArchiveReader();
try {
 for(const [job,group] of Object.entries(groups)) {
  result[job]=[];
  let terminal, terminalReport, terminalChecked, resultHeader;
  for(const entry of group[3]) {
   const h=entry.historicalRaw;
   validateProgressiveExecutionStopProof(entry.stop);
   must(entry.stop.job_id===job && analysisContentHash(entry.stop)===h.stop_signature,'stop changed');
   const source=await prepareProgressiveRemoteEvidence(db,{engineJobId:job,solverId:h.solver_id,
     promiseId:h.promise_id,engineCaseSlug:entry.case,aoaDeg:entry.alpha,
     progressiveEvidence:{sequence:h.sequence,reportContentSignature:h.report_signature,pointContentSignature:h.point_content_signature}});
   must(source && source.envelope.contentSignature===h.assignment_signature,'signed owner changed');
   if(!terminal) {
    const [stored]=await db.execute(querySql`SELECT sim_job_id,sequence,content_signature,report FROM progressive_remote_reports
      WHERE sim_job_id=${job}::uuid ORDER BY sequence DESC LIMIT 1`);
    must(stored && stored.sim_job_id===job && Number(stored.sequence)===entry.terminal.sequence && stored.content_signature===entry.terminal.signature,
      'terminal report owner changed');
    const resolved=await resolveStoredProgressiveReport(db,'remote',stored,job);
    const checked=validateProgressiveRemoteReport(resolved,source.envelope);
    must(ownsReport(checked.report,job,h,entry.terminal.sequence),'terminal report owner changed');
    must(checked.contentSignature===stored.content_signature && checked.report.status.completed_cases===group[1],
      'terminal report bytes changed');
    validateProgressiveExecutionStopProof(checked.report.stopProof);
    must(checked.report.stopProof.job_id===job,'terminal stop owner changed');
    const lastMember=retainedMember(resolved,job,checked.report.sequence,checked.contentSignature,'terminal');
    if(lastMember) await verifyRetainedReportGeneration(lastMember.identity);
    if(requireGcsReports) {
     must(checked.report.result,'terminal result is unavailable');
     const {polars,...header}=checked.report.result;
     resultHeader=header;
    }
    terminal={sequence:checked.report.sequence,signature:checked.contentSignature,stop:checked.report.stopProof};
    terminalReport=resolved;
    terminalChecked=checked;
   }
   must(analysisContentHash(terminal)===analysisContentHash(entry.terminal),'terminal report identity changed');
   // Preparation returns a validated clone, which cannot carry the resolver's
   // identity-based archive pin. Restore this exact stored report independently.
   let resolved=terminalReport, checked=terminalChecked;
   if(h.sequence!==terminal.sequence) {
    const [stored]=await db.execute(querySql`SELECT sim_job_id,sequence,content_signature,report FROM progressive_remote_reports
      WHERE sim_job_id=${job}::uuid AND sequence=${h.sequence}`);
    must(stored && stored.sim_job_id===job && Number(stored.sequence)===h.sequence && stored.content_signature===h.report_signature,
      'attempt report owner changed');
    resolved=await resolveStoredProgressiveReport(db,'remote',stored,job);
    checked=validateProgressiveRemoteReport(resolved,source.envelope);
   }
   must(ownsReport(checked.report,job,h,h.sequence) && checked.contentSignature===h.report_signature && checked.report.result,
     'attempt report owner or bytes changed');
   const projected=resolveProgressiveReportedPoint(checked.report.result,{alpha:entry.alpha,caseSlug:entry.case,
     speed:source.envelope.request.speeds[0],chord:source.envelope.request.chord_lengths[0]});
   must(projected.contentSignature===h.point_content_signature && source.contentSignature===h.point_content_signature &&
     analysisContentHash(projected.point)===analysisContentHash(source.point) &&
     analysisContentHash(projected.polar)===analysisContentHash(source.polar),'attempt report point changed');
   const member=retainedMember(resolved,job,h.sequence,h.report_signature,'attempt');
   if(member && resolved!==terminalReport) await verifyRetainedReportGeneration(member.identity);
   const f=pinExactGcsGeneration(client.bucket(bucket).file(h.object_key),h.generation),[m]=await f.getMetadata();
   const expected={'airfoilfoam-schema-version':'1',format:'tar+zstd','stored-sha256':h.stored_sha256,
    'stored-size':String(h.stored_bytes),'tar-sha256':h.tar_sha256,'tar-size':String(h.tar_bytes),
    'manifest-sha256':h.manifest_sha256,'manifest-size':String(h.manifest_bytes),
    'zstd-level':String(h.zstd_level),'bundled-file-count':String(h.bundled_file_count)};
   must(h.bucket===bucket && m.generation===h.generation && m.size===String(h.stored_bytes) &&
    m.crc32c===h.crc32c && !m.timeDeleted && !m.contentEncoding && m.contentType==='application/zstd' &&
    Object.keys(m.metadata??{}).length===Object.keys(expected).length &&
    Object.entries(expected).every(([k,v])=>m.metadata[k]===v),'historical generation changed');
   const staged=await stageBrokerArchive(f.createReadStream({validation:'crc32c',decompress:false}),
    {sha256:h.stored_sha256,byteSize:h.stored_bytes},h.crc32c,1024**3);
   await staged.remove();
   const {points,attempts,...polarHeader}=source.polar;
   result[job].push({...entry,signedPoint:source.point,polar:{chord:source.polar.chord,speed:source.polar.speed,
    reynolds:source.polar.reynolds,mach:source.polar.mach??null},
    ...(requireGcsReports ? {reportsGcsVerified:true,resultHeader,polarHeader} : {})});
  }
 }
 console.log(JSON.stringify(result));
} finally {await sql.end();}
'''

WORKER_AUTHORITY = r'''
import {readFileSync} from 'node:fs';
import {createClient,registeredWorkerArchiveOwner} from '@aerodb/db';
import {assertWorkingPathsUnreferenced} from './apps/sweeper/src/closed-progressive-retention.ts';
const q=JSON.parse(readFileSync(0,'utf8')), {db,sql}=createClient({max:1});
try {
 const owner=await registeredWorkerArchiveOwner(db,q.job);
 // The ordinary checkpoint endpoint deliberately rejects un-ingested jobs.
 // This operator path instead retains the hub's exact cancellation/STOP,
 // report-inventory and byte-custody locks, and challenges that same live
 // transaction before granting native removal. Null ingestedAt is not proof.
 if(!/^[a-f0-9]{64}$/.test(q.hubAuthority) || owner.envelope.contentSignature!==q.assignment ||
    owner.envelope.scope.epochId!==q.epoch || owner.envelope.scope.generationId!==q.generation ||
    owner.envelope.promiseId!==q.promise || owner.envelope.solverId!==q.solver ||
    owner.workerInstance!==q.instance) throw Error('registered historical owner changed');
 await assertWorkingPathsUnreferenced(db,q.job,q.paths);
 console.log(JSON.stringify({assignment:q.assignment,unreferenced:true}));
} finally {await sql.end();}
'''


def publication_identity(value):
    require(stat.S_ISREG(value.st_mode) and value.st_nlink == 1 and value.st_size == 0,
            'historical publication lock changed')
    return [value.st_dev, value.st_ino, value.st_ctime_ns, value.st_mtime_ns]


@contextlib.contextmanager
def native_barriers(root, identities):
    """The process that can unlink owns the native locks, even if SSH exits."""
    with contextlib.ExitStack() as stack:
        for name in ('.execute.lock', '.publication.lock'):
            path = root / name
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                require(name == '.publication.lock' and identities.get(name) is None,
                        'historical publication lock changed')
                continue
            stack.callback(os.close, fd)
            st = os.fstat(fd)
            if name == '.publication.lock':
                actual = publication_identity(st)
            else:
                require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1,
                        'historical execution lock changed')
                actual = [st.st_dev, st.st_ino]
            expected = identities.get(name)
            require(expected is None or expected == actual or
                    (name == '.publication.lock' and expected == actual[:2]),
                    'historical execution lock changed')
            require(st.st_dev == root.stat().st_dev, 'historical execution lock changed')
            identities[name] = actual
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def read_line(stream, deadline):
    value = bytearray()
    while True:
        left = deadline - time.monotonic()
        require(left > 0 and select.select([stream], [], [], left)[0], 'historical proof deadline')
        block = os.read(stream.fileno(), 65536)
        require(block, 'historical proof interrupted')
        value.extend(block)
        require(len(value) <= 32 * 1024**2, 'historical proof exceeded bound')
        if b'\n' in value:
            line, _, rest = value.partition(b'\n')
            require(not rest, 'unexpected historical proof frame')
            return json.loads(line)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def match(job, assignment, hub, worker):
    require(hub[1:3] == worker[1:3], "historical count or promise changed")
    signed = {e['historicalRaw']['point_content_signature']: e for e in hub[3]}
    require(len(signed) == hub[1] == len(worker[3]), "historical source inventory changed")
    proofs = []
    seen = set()
    for local in worker[3]:
        entry = signed.pop(local['point'], None)
        require(entry is not None, "unmatched historical attempt")
        # The acknowledged stop row retains its first proof. Runtime replay
        # may publish a later valid observation; its complete signed terminal
        # report must still be identical on both instances.
        require(local['terminal'] == entry['terminal'],
                'historical terminal report differs')
        h, point = entry['historicalRaw'], entry['signedPoint']
        key = (local['case'], local['alpha'])
        require(key not in seen and h['sim_job_id'] == job and h['assignment_signature'] == assignment
                and h['promise_id'] == worker[2] and h['sequence'] == local['seq']
                and h['report_signature'] == local['report'] and entry['case'] == local['case']
                and entry['alpha'] == local['alpha'] and point['method_key'] == local['method']
                and point['case_slug'] == local['case'] and point['aoa_deg'] == local['alpha']
                and point.get('converged') is False
                and not any(point.get(k) for k in ('images', 'mean_images', 'video')),
                "historical attempt identity changed")
        seen.add(key)
        artifacts = local['artifacts']
        require(type(artifacts) is list and artifacts, "historical artifacts missing")
        manifests = [f for f in artifacts if f['kind'] == 'manifest']
        bundles = [f for f in artifacts if f['kind'] == 'engine_bundle']
        require(len(manifests) == len(bundles) == 1, "historical archive binding ambiguous")
        mf, bundle = manifests[0], bundles[0]
        directory = str(PurePosixPath(mf['storage_key']).parent)
        prefix = f'jobs/{job}/'
        require(directory.startswith(prefix) and directory.endswith('/evidence')
                and directory.startswith(prefix + 'cases/' + local['case'] + '/')
                and mf['storage_key'] == directory + '/evidence_manifest.json'
                and bundle['storage_key'] == directory + '/engine_evidence.tar.zst'
                and (mf['sha256'], mf['byte_size']) == (h['manifest_sha256'], h['manifest_bytes'])
                and (bundle['sha256'], bundle['byte_size']) == (h['stored_sha256'], h['stored_bytes']),
                "historical archive binding changed")
        meta = bundle['metadata']
        evidence_base = directory.removeprefix(prefix + 'cases/' + local['case'] + '/')
        require(meta['uncompressedTarSha256'] == h['tar_sha256'] and meta['uncompressedTarByteSize'] == h['tar_bytes']
                and meta['bundledFileCount'] == h['bundled_file_count'] and meta['zstdLevel'] == h['zstd_level']
                and meta['evidenceBase'] == evidence_base and mf['metadata']['evidenceBase'] == evidence_base
                and meta['archiveFormat'] == 'tar+zstd' and meta['compression'] == 'zstd'
                and meta['storageBackend'] == 'volume' and meta['localEvidenceDisposition'] == 'volume'
                and mf['mime_type'] == 'application/json' and bundle['mime_type'] == 'application/zstd',
                "historical archive metadata changed")
        catalog = '\n'.join(sorted(f"{f['kind']}\t{f['storage_key']}\t{f['byte_size']}\t{f['sha256']}" for f in artifacts))
        proofs.append(dict(directory=directory[len(prefix):], catalogSha256=hashlib.sha256(catalog.encode()).hexdigest(),
                           manifestSha256=h['manifest_sha256'], manifestByteSize=h['manifest_bytes'],
                           generation=h['generation'], historicalRaw=h, signedPoint=point, polar=entry['polar'],
                           **({k: entry[k] for k in ('reportsGcsVerified', 'resultHeader', 'polarHeader')}
                              if entry.get('reportsGcsVerified') is True else {}),
                           **({'regime': 'urans'} if local['method'] == 'openfoam.urans' else {})))
    require(not signed, "unmatched historical custody")
    return sorted(proofs, key=lambda p: p['directory'])


def native(root, engine, proofs, authority, expected=None, dependencies=None, lock_identity=None, guard=None, guard_deadline=None):
    """Read and authenticate the whole job before the first unlink; retain every original."""
    from airfoilfoam import closed_progressive_retention as c
    from airfoilfoam.evidence_runtime import _atomic_create_json
    from airfoilfoam.evidence_store import _size_and_sha256

    deadline = time.monotonic() + 120
    require(dependencies is not None and set(dependencies) == set(DEPENDENCIES), 'historical verifier source is unpinned')
    for name in DEPENDENCIES:
        path = Path(c.__file__).with_name(name)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == dependencies[name], 'historical verifier source changed')
    require(root.resolve(strict=True) == root and root.is_dir(), "unsafe historical root")
    require(lock_identity is not None and set(lock_identity) == {'.execute.lock', '.publication.lock'}
            and lock_identity['.execute.lock'] is not None, 'historical lock identity missing')
    def check_locks():
        for name, identity in lock_identity.items():
            path = root / name
            if identity is None:
                require(name == '.publication.lock' and not os.path.lexists(path),
                        'historical publication lock changed')
                continue
            try:
                st = path.lstat()
            except FileNotFoundError:
                require(False, 'historical execution lock changed')
            if name == '.publication.lock':
                actual = publication_identity(st)
            else:
                require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1,
                        'historical execution lock changed')
                actual = [st.st_dev, st.st_ino]
            require(actual == identity or (name == '.publication.lock' and identity == actual[:2]),
                    'historical execution lock changed')
            lock_identity[name] = actual
    check_locks()
    require(c._json(root / 'request.json', 8 * 1024**2)['execution_id'] == root.name, 'historical request changed')
    state = c._json(root / 'status.json', 1024**2)
    require(state['job_id'] == root.name and state['state'] == engine
            and state['active_pids'] == [] and state['completed_cases'] == len(proofs), "historical engine unsettled")
    result = c._json(root / 'result.json', 192 * 1024**2)
    require(result['job_id'] == root.name and result['state'] == engine, "historical result changed")
    remaining = {p['directory']: p for p in proofs}
    seen = set()
    for polar in result['polars']:
        for point in (polar.get('points') or []) + (polar.get('attempts') or []):
            key = (point['case_slug'], point['aoa_deg'])
            source = next((p for p in proofs if (p['signedPoint']['case_slug'], p['signedPoint']['aoa_deg']) == key), None)
            require(source is not None and point == source['signedPoint']
                    and {k: polar.get(k) for k in ('chord', 'speed', 'reynolds', 'mach')} == source['polar'],
                    "local result differs from signed historical report")
            seen.add(source['directory'])
    require(seen == set(remaining), "historical report missing from local result")
    # This existing verifier streams every tar.zst to EOF, authenticates every
    # member, and rejects unregistered archives, forensic files and local media.
    c._historical_inventory(root, proofs, None, None, False, {})
    reported = c._result_manifests(root)
    candidates = {}
    for proof in proofs:
        directory = PurePosixPath(proof['directory'])
        folder = root / directory
        data = (folder / 'evidence_manifest.json').read_bytes()
        _, post, members = c._checked_point_manifest(root, directory, proof, reported[proof['directory']], None,
            data, proof['historicalRaw']['stored_bytes'], proof['historicalRaw']['stored_sha256'])
        h = proof['historicalRaw']
        member_set = [(m['path'], m['sha256'], m['byteSize']) for m in members]
        member_set.append(('evidence_manifest.json', hashlib.sha256(data).hexdigest(), len(data)))
        member_hash = hashlib.sha256()
        for name, sha, size in sorted(member_set):
            member_hash.update(f'{name}\0{sha}\0{size}\n'.encode())
        require(len(members) == h['bundled_file_count'] and member_hash.hexdigest() == h['manifest_set_sha256'],
                'historical manifest member-set changed')
        for member in members:
            parts = PurePosixPath(member['path']).parts
            # Report/force/log history and originals never enter this plan.
            if len(parts) < 3 or parts[0] != 'time_directories' or c._time(parts[1]) <= 0 or parts[2] == 'uniform':
                continue
            path = root / post / PurePosixPath(*parts[1:])
            if not os.path.lexists(path):
                continue
            st = path.lstat()
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and path.resolve(strict=True) == path,
                    "shared or redirected historical working field")
            require(_size_and_sha256(path) == (member['byteSize'], member['sha256']), "historical working field changed")
            name = path.relative_to(root).as_posix()
            item = [name, member['byteSize'], member['sha256']]
            require(name not in candidates or candidates[name] == item, "ambiguous historical working field")
            candidates[name] = item
    # Any other archive, including a sibling with a different spelling, blocks
    # the complete job. Authentication of one archive never covers another.
    allowed = {p['directory'] + '/engine_evidence.tar.zst' for p in proofs}
    for path in root.rglob('*'):
        if re.search(r'\.tar(?:\..*)?$|\.(?:tgz|tbz2?|txz|tzst|zip|7z|rar)$', path.name, re.I):
            require(path.relative_to(root).as_posix() in allowed, "extra historical archive")
    saved = c._json(root / INTENT, 32 * 1024**2) if (root / INTENT).exists() else None
    created_publication = None
    if saved is not None:
        saved = dict(saved)
        created_publication = saved.pop('createdPublicationLock', None)
        if created_publication is not None:
            require(type(created_publication) is list and len(created_publication) == 4
                    and all(type(value) is int and value >= 0 for value in created_publication),
                    'invalid historical publication lock')
            require(lock_identity['.publication.lock'] is not None and
                    publication_identity((root / '.publication.lock').lstat()) == created_publication,
                    'historical publication lock changed')
    rows = saved['workingFiles'] if saved is not None else sorted(candidates.values())
    require(len({r[0] for r in rows}) == len(rows) and all(candidates.get(r[0]) == r for r in rows if r[0] in candidates)
            and set(candidates) <= {r[0] for r in rows}, "historical working inventory changed")
    plan = dict(version=1, basis=BASIS, job=root.name, authority=authority, workingFiles=rows,
                proofs=digest(proofs), files=len(rows), bytes=sum(r[1] for r in rows))
    plan['plan'] = digest(plan)
    require(saved is None or saved == plan, "different historical working intent")
    done = c._json(root / DONE, 32 * 1024**2) if (root / DONE).exists() else None
    require(done is None or done == dict(plan, state='complete') and not candidates, "historical completion changed")
    require(saved is None or lock_identity['.publication.lock'] is not None,
            'historical publication lock replay missing')
    if expected is None:
        return plan
    require(SHA.fullmatch(expected) and expected == plan['plan'], "historical preview changed")
    # All byte reads precede the short database gate. Native execution and
    # publication locks exclude legitimate writers; exact inode/version checks
    # still refuse an unexpected replacement before unlinking.
    identities = {}
    for name, size, sha in candidates.values():
        require(_size_and_sha256(root / name) == (size, sha), "historical working field changed")
        st = (root / name).lstat()
        identities[name] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink)
    require(callable(guard) and guard(plan) is True, 'historical registered authority not affirmed')
    commit_until = time.monotonic() + COMMIT_SECONDS
    if guard_deadline is not None:
        require(callable(guard_deadline), 'historical commit lease missing')
        lease_until = guard_deadline()
        require(type(lease_until) in (float, int) and 0 < lease_until < float('inf'), 'invalid historical commit lease')
        commit_until = min(commit_until, lease_until)
    deadline = min(deadline, commit_until)
    publication_fd = None
    try:
        if lock_identity['.publication.lock'] is None:
            publication = root / '.publication.lock'
            try:
                publication_fd = os.open(publication,
                                         os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                require(False, 'historical publication lock race')
            created_publication = publication_identity(os.fstat(publication_fd))
            require(created_publication[0] == root.stat().st_dev, 'historical publication lock changed')
            os.fsync(publication_fd)
            fcntl.flock(publication_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock_identity['.publication.lock'] = created_publication
            sync_directory(root)
        check_locks()
        require(time.monotonic() < deadline, 'historical proof deadline')
        def unchanged(name):
            st = (root / name).lstat()
            require((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink) == identities[name],
                    'historical working field changed')
        for name in sorted(candidates):
            unchanged(name)
        if saved is None:
            journal = dict(plan)
            if created_publication is not None:
                journal['createdPublicationLock'] = created_publication
            _atomic_create_json(root / INTENT, journal)
        for name in sorted(candidates):
            require(time.monotonic() < deadline, 'historical proof deadline')
            unchanged(name)
            (root / name).unlink()
        for parent in {str((root / name).parent) for name in candidates}:
            sync_directory(parent)
        if done is None:
            _atomic_create_json(root / DONE, dict(plan, state='complete'))
        return plan
    finally:
        if publication_fd is not None:
            os.close(publication_fd)


NATIVE_ERROR_CODES = frozenset({
    'execution_lock_changed', 'historical_proof_rejected', 'lock_busy', 'missing_path',
    'native_proof_refused', 'native_timeout', 'permission_denied', 'proof_deadline',
    'proof_interrupted', 'publication_lock_changed', 'publication_lock_race',
    'verifier_changed', 'verifier_unavailable',
})


def native_error_code(error):
    reason = str(error).lower()
    if isinstance(error, BlockingIOError):
        return 'lock_busy'
    if isinstance(error, FileNotFoundError):
        return 'missing_path'
    if isinstance(error, PermissionError):
        return 'permission_denied'
    if isinstance(error, TimeoutError):
        return 'native_timeout'
    if 'publication lock race' in reason:
        return 'publication_lock_race'
    if 'publication lock' in reason:
        return 'publication_lock_changed'
    if 'execution lock' in reason:
        return 'execution_lock_changed'
    if 'deadline' in reason:
        return 'proof_deadline'
    if 'interrupted' in reason:
        return 'proof_interrupted'
    return 'native_proof_refused'


def require_native_result(response, directory=False):
    if isinstance(response, dict) and response.get('op') == 'error':
        code = response.get('code')
        require(type(code) is str and code in NATIVE_ERROR_CODES, 'historical native proof failed')
        detail = response.get('detail') if directory else None
        require(detail is None or type(detail) is str and len(detail) <= 512, 'historical native refusal changed')
        raise ValueError('historical native ' + code + (': ' + detail if detail else ''))


def remote(n, code, dependencies, pairs, hub, plans, directory_code=None):
    directory = None
    if directory_code is not None:
        directory = {'H': globals()}
        exec(compile(directory_code, '<historical directory extension>', 'exec'), directory)
    n['check_volume']()
    require(len(pairs) == 1, 'one historical execution per transaction required')
    pair, = pairs
    job, assignment = pair
    result, held = {}, {}
    with n['database'](False) as query:
        if directory is not None and plans is not None:
            committed = directory['committed_receipt'](n, query, pair, plans[job])
            if committed is not None:
                root, _ = n['position'](n['VOLUME'], job)
                directory['confirm_removal'](root, committed)
                result[job] = [committed['plan'], committed['allocatedBytes'], committed['files']]
                print(encode(dict(op='result', result=dict(ok=result, held={}))), flush=True)
                return
        # The worker-side rehearsal is a real read-only snapshot. It must not
        # hold a database lock while the native verifier hashes the saved case.
        worker, held = read_only_snapshot(n, query, pairs, False, hub)
        if job in worker:
            require(job not in n['N']['in_use'](n['VOLUME']), 'historical execution in use')
            proofs = match(job, assignment, hub[job], worker[job])
            root, sub = n['position'](n['VOLUME'], job)
            try:
                inspect_format = '{{.State.Running}}|{{range .Mounts}}{{if eq .Destination "' + RETENTION_MOUNT + '"}}'
                inspect_format += '{{.Type}}|{{.Name}}|{{.Source}}|{{.RW}}{{end}}{{end}}'
                mount = subprocess.check_output(['docker', 'inspect', '--format', inspect_format, RETENTION_CONTAINER],
                    text=True).strip()
            except (OSError, subprocess.SubprocessError):
                raise ValueError('historical native verifier_unavailable') from None
            require(mount == f'true|volume|{RETENTION_VOLUME}|{n["VOLUME"]}|true',
                    'historical sweeper volume changed')
            # The native child owns execute/publication locks itself. Losing
            # its observer cannot expose a still-running unlink to a writer.
            submission = contextlib.nullcontext() if directory is not None else n['N']['locked'](sub / '.submission.lock')
            with submission:
                require(n['N']['stable_read'](sub / '.submission-accepted.json', job)['state'] == 'accepted', 'acceptance missing')
                require(n['N']['stable_read'](sub / '.submission-cancelled.json', job)['state'] == 'cancelled', 'cancellation missing')
                authority = digest([BASIS if directory is None else directory['BASIS'], job, assignment,
                                    hub[job], worker[job], dependencies, hashlib.sha256(code.encode()).hexdigest(),
                                    *([hashlib.sha256(directory_code.encode()).hexdigest()] if directory is not None else [])])
                boot = """import hashlib,json,stat,sys
from pathlib import Path
q=json.loads(sys.stdin.readline())
verifier_files=('__init__.py','closed_progressive_retention.py','evidence_runtime.py','evidence_store.py',
 'force_coefficient_files.py','retention.py','config.py')
if q.get('directoryCode') is not None:
 verifier_files+=('worker_retirement.py','automatic_retention.py')
def verifier_error(code):
 print(json.dumps({'op':'error','code':code}),flush=True)
 raise SystemExit(1)
try:
 source_root=Path('/app/src')
 package=source_root/'airfoilfoam'
 if source_root.resolve(strict=True)!=source_root or not package.is_dir():verifier_error('verifier_unavailable')
 if set(q.get('dependencies',{}))!=set(verifier_files):verifier_error('verifier_changed')
 for name in verifier_files:
  path=package/name
  try:st=path.lstat()
  except FileNotFoundError:verifier_error('verifier_unavailable')
  if path.resolve(strict=True)!=path or not stat.S_ISREG(st.st_mode) or st.st_nlink!=1:verifier_error('verifier_changed')
  if hashlib.sha256(path.read_bytes()).hexdigest()!=q['dependencies'][name]:verifier_error('verifier_changed')
except SystemExit:
 raise
except FileNotFoundError:
 verifier_error('verifier_unavailable')
except Exception:
 verifier_error('verifier_unavailable')
sys.path.insert(0,'/app/src')
m={};exec(q['code'],m)
d=None
if q.get('directoryCode') is not None:
 d={'H':m};exec(q['directoryCode'],d)
lease=[0]
def guard(plan):
 started=m['time'].monotonic()
 print(json.dumps({'op':'plan','plan':plan}),flush=True)
 reply=m['read_line'](sys.stdin.buffer,m['time'].monotonic()+65)
 m['require'](set(reply)=={'plan','authorized','maxAgeSeconds'} and reply['plan']==plan['plan'] and
  reply['authorized'] is True and type(reply['maxAgeSeconds']) in (float,int) and
  0<reply['maxAgeSeconds']<=125,'historical commit lease missing')
 lease[0]=started+reply['maxAgeSeconds']
 return m['time'].monotonic()<lease[0]
try:
 barrier=m['contextlib'].nullcontext() if d is not None else m['native_barriers'](Path(q['root']),q['locks'])
 with barrier:
  item=(d or m)['native'](Path(q['root']),q['engine'],q['proofs'],q['authority'],q['expected'],q['dependencies'],q['locks'],guard,guard_deadline=lambda:lease[0])
  print(json.dumps({'op':'result','result':item}),flush=True)
except Exception as error:
 failure={'op':'error','code':m['native_error_code'](error)}
 if d is not None:failure['detail']=str(error)[:512]
 print(json.dumps(failure),flush=True)
 raise
"""
                identities = None
                if directory is None:
                    execute = (root / '.execute.lock').lstat()
                    identities = {'.execute.lock': [execute.st_dev, execute.st_ino], '.publication.lock': None}
                payload = dict(code=code, root='/data/airfoilfoam/jobs/' + job, engine=worker[job][0],
                               proofs=proofs, authority=authority, expected=plans[job] if plans is not None else None,
                               dependencies=dependencies, locks=identities)
                if directory is not None:
                    payload['directoryCode'] = directory_code
                cmd = ['docker', 'exec', '-i', '-w', '/app', RETENTION_CONTAINER, RETENTION_PYTHON, '-IB', '-c', boot]
                try:
                    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
                except OSError:
                    raise ValueError('historical native verifier_unavailable') from None
                with proc:
                    try:
                        proc.stdin.write((encode(payload)+'\n').encode()); proc.stdin.flush()
                        response = read_line(proc.stdout, time.monotonic()+125)
                        require_native_result(response, directory is not None)
                        native_challenge_at = time.monotonic()
                        authorized = False
                        if plans is not None:
                            require(response['op'] == 'plan' and response['plan']['plan'] == plans[job], 'historical plan challenge changed')
                            source = hub[job][3][0]['historicalRaw']
                            auth = dict(job=job, assignment=assignment, paths=[r[0] for r in response['plan']['workingFiles']],
                                        hubAuthority=authority, epoch=n['N']['CURRENT'], generation=n['GENERATION'],
                                        promise=hub[job][2], solver=source['solver_id'], instance=source['source_instance_id'])
                            auth_cmd = ['docker','exec','-i','-w','/app',RETENTION_CONTAINER,'node','--import','tsx','--input-type=module','-e',WORKER_AUTHORITY]
                            checked = subprocess.run(auth_cmd,input=encode(auth),text=True,stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL,timeout=60,check=True)
                            require(json.loads(checked.stdout) == dict(assignment=assignment,unreferenced=True), 'historical registered owner differs')
                            # The hub has already completed its own short
                            # revalidation before sending this reply. Repeat
                            # the exact local claim/pin check immediately before
                            # the native unlink, after all network and hashing.
                            print(encode(dict(op='commit',job=job,plan=plans[job])), flush=True)
                            reply = read_line(n['sys'].stdin.buffer, time.monotonic()+15)
                            require(reply == dict(job=job,plan=plans[job],authorized=True), 'historical hub authority not affirmed')
                            # The directory child's lease starts before the hub
                            # gate. It must expire before that gate's deadline,
                            # including the owner check and both transport legs.
                            budget = COMMIT_SECONDS if directory is not None else COMMIT_SECONDS * 2
                            left = budget - (time.monotonic() - native_challenge_at) - 1
                            require(left > 0, 'historical hub commit lease expired')
                            commit = directory['held_commit'] if directory is not None else held_final_commit
                            with commit(n, query, pair, False, worker, hub, auth['paths'], min(COMMIT_SECONDS, left)) as active_query:
                                max_age = active_query.deadline - native_challenge_at
                                require(max_age > 0, 'historical commit lease expired')
                                proc.stdin.write((encode(dict(plan=plans[job],authorized=True,
                                    maxAgeSeconds=min(125, max_age)))+'\n').encode()); proc.stdin.flush()
                                authorized = True
                                response = read_line(proc.stdout, active_query.deadline)
                                require_native_result(response, directory is not None)
                                require(response['op'] == 'result', 'historical native result missing')
                                item = response['result']
                                require(proc.wait(timeout=2) == 0, 'historical native verification failed')
                                require(item['job'] == job and item['authority'] == authority and item['plan'] == digest({k:v for k,v in item.items() if k != 'plan'}),
                                        'historical native receipt changed')
                                recheck(n, active_query, pair, False, worker, hub)
                                if directory is not None:
                                    receipt_sql = n['record_sql'](job, item)
                                else:
                                    value = encode(dict(item, state='complete'))
                                    require("'" not in value, 'invalid historical receipt')
                                    receipt_sql = f"UPDATE sim_jobs SET strip_report=COALESCE(strip_report,'{{}}'::jsonb)||jsonb_build_object('historicalCancelledWorkingFiles','{value}'::jsonb) WHERE id='{job}' RETURNING id"
                                require(active_query(receipt_sql) == [job], 'historical receipt not recorded')
                            if directory is not None:
                                # This fresh read is outside the completed commit
                                # gate. An uncertain/lost COMMIT keeps the journal
                                # for an exact retry; no history is retained here.
                                committed = directory['committed_receipt'](n, query, pair, plans[job])
                                require(committed == item, 'historical committed removal not confirmed')
                                directory['confirm_removal'](root, committed)
                        else:
                            require(response['op'] == 'result', 'historical native result missing')
                            item = response['result']
                            require(proc.wait(timeout=2) == 0, 'historical native verification failed')
                    finally:
                        if proc.poll() is None:
                            proc.kill(); proc.wait(timeout=2)
                require(item['job'] == job and item['authority'] == authority and item['plan'] == digest({k:v for k,v in item.items() if k != 'plan'}),
                        'historical native receipt changed')
                if plans is None:
                    current, changed = read_only_snapshot(n, query, [pair], False, hub)
                    require(not changed and current == worker, 'historical terminal ownership changed after action')
                result[job] = [item['plan'], item['allocatedBytes'] if directory is not None else item['bytes'], item['files']]
    print(encode(dict(op='result',result=dict(ok=result,held=held))), flush=True)

def controller(n, code, source, values, discard, directory_code=None):
    repo = Path(n['__file__']).resolve().parents[2]
    dependencies = {name: hashlib.sha256((repo / 'src/airfoilfoam' / name).read_bytes()).hexdigest() for name in DEPENDENCIES}
    directory = None
    if directory_code is not None:
        directory = {'H': globals()}
        exec(compile(directory_code, '<historical directory extension>', 'exec'), directory)
        dependencies.update({name: hashlib.sha256((repo / 'src/airfoilfoam' / name).read_bytes()).hexdigest()
                             for name in directory['EXTRA_DEPENDENCIES']})
    if discard is None:
        pairs, plans = n['roster'](values), None
    else:
        require(all(len(v) == 3 and SHA.fullmatch(v[2]) for v in values) and digest(sorted(values)) == discard,
                'exact historical reviewed plan required')
        pairs = n['roster']([v[:2] for v in values])
        plans = {v[0]: v[2] for v in values}
    all_ready = {}
    for pair in pairs:
        job = pair[0]
        with n['database'](True) as query:
            # The hub-side rehearsal is also a real read-only snapshot. GCS,
            # SSH and the worker's full local proof all run after this rollback.
            pinned, held = read_only_snapshot(n, query, [pair], True)
            if pinned:
                command = ['docker', 'exec', '-i', '-w', '/app/apps/api', 'app-node-api-1',
                           'node', '--import', 'tsx', '--input-type=module', '-e', AUTHORITY]
                proc = subprocess.run(n['N']['ssh']('airfoils.pro') + [shlex.join(command)],
                    input=encode(dict(groups=pinned, requireGcsReports=directory is not None)),
                    text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=60, check=True)
                checked = json.loads(proc.stdout)
                require(set(checked) == {job} and len(checked[job]) == pinned[job][1], 'historical hub proof incomplete')
                hub = json.loads(encode(pinned))
                hub[job][3] = checked[job]
                current, changed = read_only_snapshot(n, query, [pair], True)
                require(not changed and current == pinned, 'historical terminal ownership changed during hub proof')
                extra = ',directory_code=' + repr(directory_code) if directory is not None else ''
                boot = source + '\nH={};exec(' + repr(code) + ',H);H["remote"](globals(),' + repr(code) + ',' + repr(dependencies) + ',*json.loads(' + repr(encode([[pair],hub,plans])) + ')' + extra + ')\n'
                # A framed first line leaves stdin available for the final
                # ownership challenge; python '-' would consume it to EOF.
                command = 'ionice -c3 nice -n19 ' + shlex.join(['python3','-IB','-c',
                    "import json,sys;exec(compile(json.loads(sys.stdin.buffer.readline()),'<historical operator>','exec'))"])
                with subprocess.Popen(n['N']['ssh']('hz-solver2') + [command],
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
                    try:
                        proc.stdin.write((encode(boot)+'\n').encode()); proc.stdin.flush()
                        response = read_line(proc.stdout, time.monotonic()+190)
                        authorized = False
                        if plans is not None and response.get('op') == 'commit':
                            require(response == dict(op='commit',job=job,plan=plans[job]), 'historical worker challenge changed')
                            # The worker has completed all remote/opaque work
                            # and local hashing before sending this challenge.
                            # Revalidate the hub claims in a short NOWAIT
                            # transaction, then release them before replying.
                            if directory is None:
                                final_commit_recheck(n, query, pair, True, pinned, seconds=COMMIT_SECONDS)
                                proc.stdin.write((encode(dict(job=job,plan=plans[job],authorized=True))+'\n').encode()); proc.stdin.flush()
                                authorized = True
                                response = read_line(proc.stdout, time.monotonic()+15)
                            else:
                                # Keep both owners' final fences held through
                                # the native removal, not merely the reply.
                                with directory['held_commit'](n, query, pair, True, pinned, seconds=COMMIT_SECONDS) as active:
                                    proc.stdin.write((encode(dict(job=job,plan=plans[job],authorized=True))+'\n').encode()); proc.stdin.flush()
                                    authorized = True
                                    response = read_line(proc.stdout, active.deadline)
                        require(response['op'] == 'result', 'historical worker result missing')
                        out = response['result']
                        require(plans is None or authorized, 'historical result bypassed hub authorization')
                        require(proc.wait(timeout=2) == 0, 'historical worker failed')
                        current, changed = read_only_snapshot(n, query, [pair], True)
                        require(not changed and current == pinned, 'historical terminal ownership changed after worker action')
                        require(set(out['ok']).isdisjoint(out['held']) and set(out['ok']) | set(out['held']) == {job}, 'historical worker response incomplete')
                        all_ready.update(out['ok'])
                        print(encode(out), flush=True)
                    finally:
                        if proc.poll() is None:
                            proc.kill(); proc.wait(timeout=2)
            else:
                print(encode(dict(ok={}, held=held)), flush=True)
    print(encode(dict(count=len(all_ready), mode='historical-directory' if directory is not None else 'historical-working-files',
                      sha=digest([[j,s,all_ready[j][0]] for j,s in pairs if j in all_ready]))), flush=True)
