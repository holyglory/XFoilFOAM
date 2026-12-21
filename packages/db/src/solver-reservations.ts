import { sql, type SQL } from "drizzle-orm";

export function solverLocalExecutionSql(alias = "sim_jobs"): SQL {
  const job = sql.identifier(alias);
  return sql`NOT EXISTS (SELECT 1 FROM progressive_remote_dispatches remote_dispatch
    WHERE remote_dispatch.sim_job_id = ${job}.id)`;
}

export function solverDirectLifecycleSql(alias = "sim_jobs"): SQL {
  const job = sql.identifier(alias);
  return sql`(${solverLocalExecutionSql(alias)} AND NOT coalesce(${job}.request_payload ? 'remoteProgressiveExecution', false))`;
}

/**
 * Activity only. Historical worker staging borrows an ingest lease and keeps
 * the original finish and ingestion times. A direct claim clears finishedAt.
 * CPU reservations are independent and always take precedence on the worker.
 * Never use this observation to release a lease or skip evidence processing.
 */
export function solverInFlightSql(alias = "sim_jobs"): SQL {
  const j = sql.identifier(alias);
  // Keep the status index usable and restrict proof reads to one old mirror.
  // Select the latest header before testing it, never an older matching stop.
  return sql`(${j}.status IN ('submitted','running','ingesting') AND CASE WHEN
      ${j}.status='ingesting' AND ${j}.engine_job_id=${j}.id::text
      AND ((${j}.ingest_lease_previous_status='done' AND ${j}.engine_state='completed')
        OR (${j}.ingest_lease_previous_status='failed' AND ${j}.engine_state='failed')
        OR (${j}.ingest_lease_previous_status='cancelled' AND ${j}.engine_state='cancelled'))
      AND ${j}."finishedAt"<=${j}.ingest_lease_claimed_at
      AND ${j}."ingestedAt"<=${j}.ingest_lease_claimed_at
      AND ${j}.ingest_lease_token<>'' AND ${j}.ingest_lease_claimed_at<=clock_timestamp()
      AND ${j}.ingest_lease_expires_at>clock_timestamp()
      AND ${j}.request_payload->>'remoteSolver'='true'
      AND ${j}.request_payload#>>'{remoteProgressiveExecution,scope,executionId}'=${j}.id::text
    THEN NOT EXISTS (
      SELECT FROM sync_api_settings cfg
      JOIN sync_sweep_promises p ON p.registered_solver_id=cfg.remote_solver_registered_id
        AND p.source_base_url=cfg.upstream_base_url
      JOIN progressive_worker_submission_intents i ON i.sim_job_id=${j}.id
      CROSS JOIN LATERAL (
        SELECT sequence,report,content_signature,assignment_signature,stopped_engine_job_id,
          acknowledged_at,archived_at,archive_bundle_id FROM progressive_worker_reports
        WHERE sim_job_id=${j}.id ORDER BY sequence DESC LIMIT 1
      ) last_report
      JOIN progressive_worker_evidence_receipts staged ON staged.sim_job_id=${j}.id
        AND staged.sequence=last_report.sequence AND staged.content_signature=last_report.content_signature
      JOIN progressive_report_archive_members m ON m.source_kind='worker' AND m.member_kind='report'
        AND m.sim_job_id=${j}.id AND m.sequence=last_report.sequence
        AND m.bundle_id=last_report.archive_bundle_id AND m.content_signature=last_report.content_signature
      JOIN progressive_report_archive_bundles b ON b.id=m.bundle_id AND b.source_kind=m.source_kind
        AND b.sim_job_id=m.sim_job_id AND m.sequence BETWEEN b.first_sequence AND b.last_sequence
        AND b.verified_at IS NOT NULL
      WHERE cfg.id=1 AND cfg.remote_solver_enabled
        AND cfg.upstream_base_url=${j}.request_payload->>'upstreamBaseUrl'
        AND p.id=CASE WHEN ${j}.request_payload->>'syncPromiseId' ~
          '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$' THEN (${j}.request_payload->>'syncPromiseId')::uuid END
        AND p.status IN ('fulfilled','expired','cancelled')
        AND p.id::text=${j}.request_payload#>>'{remoteProgressiveExecution,promiseId}'
        AND p.registered_solver_id::text=${j}.request_payload#>>'{remoteProgressiveExecution,solverId}'
        AND i.assignment_signature=${j}.request_payload#>>'{remoteProgressiveExecution,contentSignature}'
        AND last_report.acknowledged_at IS NOT NULL AND last_report.archived_at IS NOT NULL
        AND last_report.stopped_engine_job_id=${j}.engine_job_id
        AND last_report.assignment_signature=i.assignment_signature
        AND last_report.report->>'executionId'=${j}.id::text
        AND last_report.report->>'promiseId'=p.id::text
        AND last_report.report->>'solverId'=p.registered_solver_id::text
        AND last_report.report->>'sequence'=last_report.sequence::text
        AND last_report.report#>>'{status,state}'=${j}.engine_state
        AND last_report.report#>>'{result,state}'=${j}.engine_state
        AND last_report.report#>>'{stopProof,job_id}'=${j}.engine_job_id
        AND last_report.report#>>'{stopProof,observed_at}' IS NOT NULL
        AND last_report.report#>>'{stopProof,fence}'=CASE WHEN ${j}.engine_state='cancelled'
          THEN 'cancel_marker' ELSE 'terminal_result' END
        AND last_report.report->'stopProof' @> '{"version":1,"execution_stopped":true,"producer_stopped":true,
          "namespace_verified":true,"ownership_basis":"recorded_execution_namespace","error":null}'::jsonb
        AND last_report.report#>'{stopProof,remaining}'='[]'::jsonb
        AND ${solverLocalExecutionSql(alias)}
        AND NOT EXISTS (SELECT FROM progressive_cfd_attempts WHERE sim_job_id=${j}.id)
        AND NOT EXISTS (SELECT FROM progressive_worker_reports WHERE sim_job_id=${j}.id AND acknowledged_at IS NULL)
        AND NOT EXISTS (SELECT FROM progressive_worker_report_conflicts WHERE sim_job_id=${j}.id)
        AND NOT EXISTS (SELECT FROM progressive_worker_staging_failures WHERE sim_job_id=${j}.id)
        AND NOT EXISTS (SELECT FROM progressive_worker_delivery_failures WHERE sim_job_id=${j}.id)
        AND NOT EXISTS (SELECT FROM progressive_worker_evidence_delivery_claims WHERE sim_job_id=${j}.id
          AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp()))
        -- Repeated reports can share one delivery. Require a real final source
        -- and the same attempt AND signed point for every staged association.
        AND EXISTS (SELECT FROM progressive_worker_evidence_attempts
          WHERE sim_job_id=${j}.id AND sequence=last_report.sequence)
        AND NOT EXISTS (
          SELECT FROM progressive_worker_evidence_attempts a WHERE a.sim_job_id=${j}.id
          AND NOT EXISTS (SELECT FROM progressive_worker_hub_receipts h WHERE h.sim_job_id=${j}.id
            AND h.point_content_signature=a.point_content_signature AND h.result_attempt_id=a.result_attempt_id)
        )
        -- Check each immutable receipt once, not once for every report alias.
        AND NOT EXISTS (
          SELECT FROM progressive_worker_hub_receipts h
          LEFT JOIN result_attempts a ON a.id=h.result_attempt_id AND a.sim_job_id=h.sim_job_id
            AND a.engine_job_id=${j}.engine_job_id
          WHERE h.sim_job_id=${j}.id AND (
            h.receipt @> '{"kind":"retained-progressive-attempt","version":1}'::jsonb
            AND h.receipt->>'executionId'=${j}.id::text AND h.receipt->>'sequence'=h.sequence::text
            AND h.receipt->>'pointContentSignature'=h.point_content_signature
            AND h.receipt->>'remoteResultAttemptId'=a.id::text AND h.receipt->>'remoteResultId'=a.result_id::text
          ) IS NOT TRUE
        )
    ) ELSE true END)`;
}

export function solverCpuReservationSql(alias = "sim_jobs"): SQL {
  const job = sql.identifier(alias);
  return sql`CASE WHEN EXISTS (
    SELECT 1 FROM progressive_cfd_attempts reserved_attempt
    WHERE reserved_attempt.sim_job_id = ${job}.id
  ) THEN NOT EXISTS (
    SELECT 1 FROM progressive_cfd_execution_stops stopped
    WHERE stopped.sim_job_id = ${job}.id
      AND stopped.engine_job_id = ${job}.engine_job_id
  ) WHEN EXISTS (
    SELECT 1 FROM progressive_worker_submission_intents intent WHERE intent.sim_job_id = ${job}.id
  ) THEN (
    (${job}.engine_job_id IS NOT NULL AND ${job}.engine_job_id <> ${job}.id::text)
    OR NOT EXISTS (
      SELECT 1 FROM progressive_worker_reports report
      JOIN progressive_worker_submission_intents intent ON intent.sim_job_id = report.sim_job_id
      WHERE report.sim_job_id = ${job}.id
        AND report.assignment_signature = intent.assignment_signature
        AND report.stopped_engine_job_id IS NOT NULL
        AND report.stopped_engine_job_id = ${job}.id::text
    )
  ) ELSE (
    ${job}.status IN ('submitted', 'running', 'ingesting')
    OR (${job}.status = 'pending' AND ${job}.engine_state IN (
      'submitting', 'submission_cancel_pending', 'submission_identity_conflict'
    ))
    OR (${job}.status = 'cancelled' AND ${job}.engine_state IN ('cancelling', 'cancel_pending'))
  ) END`;
}

export function solverCpuReservedJobIdsSql(): SQL {
  // The intent arm needs all owners. The legacy anti-join usually has only
  // a handful of candidates and can probe the primary key directly instead
  // of spooling all historical signatures and reading them a second time.
  return sql`WITH reservation_cfd_jobs AS MATERIALIZED (
    SELECT DISTINCT sim_job_id FROM progressive_cfd_attempts
  ), reservation_worker_intents AS NOT MATERIALIZED (
    SELECT sim_job_id,assignment_signature FROM progressive_worker_submission_intents
  )
  SELECT job.id FROM reservation_cfd_jobs owner JOIN sim_jobs job ON job.id=owner.sim_job_id
  WHERE NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
    WHERE stopped.sim_job_id=job.id AND stopped.engine_job_id=job.engine_job_id)
  UNION ALL
  SELECT job.id FROM reservation_worker_intents owner JOIN sim_jobs job ON job.id=owner.sim_job_id
  WHERE NOT EXISTS (SELECT 1 FROM reservation_cfd_jobs cfd WHERE cfd.sim_job_id=job.id)
    AND ((job.engine_job_id IS NOT NULL AND job.engine_job_id<>job.id::text)
      OR NOT EXISTS (SELECT 1 FROM progressive_worker_reports report
        WHERE report.sim_job_id=job.id AND report.assignment_signature=owner.assignment_signature
          AND report.stopped_engine_job_id IS NOT NULL
          AND report.stopped_engine_job_id=job.id::text))
  UNION ALL
  SELECT job.id FROM sim_jobs job
  WHERE (job.status IN ('submitted','running','ingesting')
    OR (job.status='pending' AND job.engine_state IN ('submitting','submission_cancel_pending','submission_identity_conflict'))
    OR (job.status='cancelled' AND job.engine_state IN ('cancelling','cancel_pending')))
    AND NOT EXISTS (SELECT 1 FROM reservation_cfd_jobs owner WHERE owner.sim_job_id=job.id)
    AND NOT EXISTS (SELECT 1 FROM reservation_worker_intents owner WHERE owner.sim_job_id=job.id)`;
}
