import { sql } from "drizzle-orm";

const PROGRESSIVE_REPORT_JOB_LIMIT = 64;
const PROGRESSIVE_ACTIVE_REPORT_JOB_HEADROOM = 6;
const PROGRESSIVE_TERMINAL_REPORT_JOB_HEADROOM = 2;
const PROGRESSIVE_SETTLEMENT_JOB_LIMIT = 128;
const PROGRESSIVE_NORMAL_SETTLEMENT_JOB_HEADROOM = 6;
const PROGRESSIVE_CLOSED_SETTLEMENT_JOB_RESERVE = 2;
const PROGRESSIVE_HISTORICAL_SETTLEMENT_JOB_RESERVE = 2;
export const CANCELLED_REVIEW_MS = 5 * 60_000;
const MAX_CANCELLED_REVIEW_MEMBERS = 128;

const unappliedReports = sql`EXISTS (
  SELECT 1 FROM progressive_remote_report_obligations obligation
  WHERE obligation.sim_job_id = job.id)`;

// Each report can owe both sides. Count it once, and fetch timestamps only for
// those sparse keys. OFFSET keeps the report lookup on its existing primary key
// even before the planner has current statistics for the new work list.
const pendingReportKeys = sql`SELECT sim_job_id, sequence
  FROM progressive_remote_report_obligations GROUP BY sim_job_id, sequence`;
const pendingReportState = sql`SELECT pending.sim_job_id,
    count(*)::integer AS reports, min(report.received_at) AS oldest
  FROM (${pendingReportKeys}) pending
  CROSS JOIN LATERAL (
    SELECT received_at FROM progressive_remote_reports report
    WHERE report.sim_job_id = pending.sim_job_id AND report.sequence = pending.sequence
    OFFSET 0
  ) report
  GROUP BY pending.sim_job_id`;

function executionScope(jobIds?: string[]) {
  return jobIds
    ? jobIds.length
      ? sql`job.id IN (${sql.join(
          jobIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )})`
      : sql`false`
    : sql`true`;
}

function excludedExecutionScope(excludeJobIds?: readonly string[]) {
  return excludeJobIds?.length
    ? sql`AND job.id NOT IN (${sql.join(
        excludeJobIds.map((id) => sql`${id}::uuid`),
        sql`, `,
      )})`
    : sql``;
}

const terminalReportJob = sql`(job.status NOT IN ('pending', 'submitted', 'running')
  OR EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
    WHERE stopped.sim_job_id = job.id
      AND stopped.engine_job_id = job.engine_job_id
      AND stopped.engine_job_id = job.id::text))`;

/** Migration 0247 must commit before these readers roll out. Old writers are
 * covered by its triggers; an absent projection fails rather than admitting
 * work from an incomplete sample of historical reports. */
export function progressiveAdmissionReportPressureSql(limit: number) {
  if (!Number.isSafeInteger(limit) || limit < 1) throw new Error("Invalid admission report threshold");
  return sql`SELECT EXISTS (
    SELECT 1 FROM (${pendingReportKeys}) pending OFFSET ${limit - 1}
  ) AS throttled`;
}

export function progressiveReportPressureSql(jobIds?: string[]) {
  return sql`WITH pending AS MATERIALIZED (
    ${pendingReportState}
  ), eligible AS (
    SELECT pending.*, ${terminalReportJob} AS terminal_job
    FROM pending JOIN sim_jobs job ON job.id = pending.sim_job_id
    WHERE ${executionScope(jobIds)}
      AND EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id = job.id)
  )
  SELECT coalesce(sum(reports), 0)::integer AS pending_reports,
    count(*) FILTER (WHERE terminal_job)::integer AS pending_terminal_jobs,
    coalesce(max(extract(epoch FROM (clock_timestamp() - oldest)) * 1000)
      FILTER (WHERE terminal_job), 0)::double precision AS oldest_terminal_age_ms
  FROM eligible`;
}

export function progressiveReportJobsSql(
  jobIds?: string[],
  reportBudget = 8,
  options: { automatic?: boolean; excludeJobIds?: readonly string[]; activeOnly?: boolean } = {},
) {
  if (!Number.isSafeInteger(reportBudget) || reportBudget < 8 || reportBudget > PROGRESSIVE_REPORT_JOB_LIMIT)
    throw new Error("Report drain budget must preserve live headroom within its selection bound");
  return sql`WITH report_state AS MATERIALIZED (
      SELECT pending.sim_job_id, pending.oldest AS oldest_unapplied_report, true AS has_unapplied
      FROM (${pendingReportState}) pending
      UNION ALL
      -- Fully indexed reports can still owe the first job projection. Discover
      -- those jobs through the small partial index, then probe the first key.
      -- An unordered EXISTS can choose a history scan when one owner dominates.
      SELECT job.id, NULL::timestamptz, false
      FROM sim_jobs job
      WHERE ${executionScope(jobIds)} ${excludedExecutionScope(options.excludeJobIds)}
        AND job.status = 'pending' AND job.engine_job_id IS NULL
        AND NOT ${unappliedReports}
        AND (SELECT report.sequence FROM progressive_remote_reports report
          WHERE report.sim_job_id = job.id ORDER BY report.sequence LIMIT 1) IS NOT NULL
        AND EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id = job.id)
    ), eligible AS MATERIALIZED (
      SELECT job.id AS sim_job_id, job.campaign_id,
        state.has_unapplied, state.oldest_unapplied_report,
        -- An authenticated stop can arrive before its final report is applied.
        -- Keep that report in the reserved lane even while job.status lags.
        ${terminalReportJob} AS terminal_job,
        CASE WHEN state.has_unapplied THEN 0 ELSE 1 END AS report_priority,
        CASE WHEN job.status = 'pending' AND job.engine_job_id IS NOT NULL THEN 0
          WHEN job.status = 'pending' AND job.engine_job_id IS NULL THEN 1
          WHEN job.status IN ('submitted', 'running') THEN 2
          ELSE 3 END AS lifecycle_priority,
        coalesce(job."polledAt", job."updatedAt") AS last_polled_at
      FROM report_state state
      JOIN sim_jobs job ON job.id = state.sim_job_id
      WHERE ${executionScope(jobIds)} ${excludedExecutionScope(options.excludeJobIds)}
        AND EXISTS (SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id = job.id)
        ${options.activeOnly ? sql`AND NOT ${terminalReportJob}` : sql``}
    ), active_head AS MATERIALIZED (
      SELECT eligible.*
      FROM eligible
      WHERE NOT eligible.terminal_job
      ORDER BY eligible.report_priority, eligible.lifecycle_priority,
        eligible.oldest_unapplied_report NULLS LAST, eligible.last_polled_at,
        eligible.sim_job_id
      LIMIT ${PROGRESSIVE_ACTIVE_REPORT_JOB_HEADROOM}
    ), terminal_head AS MATERIALIZED (
      SELECT eligible.*
      FROM eligible
      WHERE eligible.terminal_job AND eligible.has_unapplied
      ORDER BY eligible.report_priority, eligible.oldest_unapplied_report NULLS LAST,
        eligible.last_polled_at, eligible.sim_job_id
      LIMIT ${PROGRESSIVE_TERMINAL_REPORT_JOB_HEADROOM}
    ), ordered AS (
      SELECT active_head.*, 0 AS lane FROM active_head
      UNION ALL
      SELECT terminal_head.*, 1 AS lane FROM terminal_head
      UNION ALL
      SELECT eligible.*, 2 AS lane
      FROM eligible
      WHERE NOT EXISTS (
        SELECT 1 FROM active_head selected
        WHERE selected.sim_job_id = eligible.sim_job_id
      )
      AND NOT EXISTS (
        SELECT 1 FROM terminal_head selected
        WHERE selected.sim_job_id = eligible.sim_job_id
      )
    )
    SELECT sim_job_id, campaign_id
      ${options.automatic === true && jobIds === undefined ? sql`, statement_timestamp()::text AS review_started_at` : sql``}
    FROM ordered
    -- Guaranteed heads retain their existing order. The shared remainder ages
    -- live and terminal reports together, ahead of lifecycle priority.
    ORDER BY lane, report_priority,
      CASE WHEN lane = 2 THEN oldest_unapplied_report END NULLS LAST,
      lifecycle_priority,
      oldest_unapplied_report NULLS LAST, last_polled_at, sim_job_id
    LIMIT ${PROGRESSIVE_REPORT_JOB_LIMIT}`;
}

// Consult freshness for historical classification/publication reviews and
// observed cancelled waits. These keyed header/receipt probes never resolve
// archived report payloads or read archive bytes. Historical raw custody can
// cover an outstanding point only under its original closed owner; it never
// becomes a scientific receipt.
// Unknown physical custody and ownership stay in the urgent set.
const unchangedHistoricalSettlement = (retained: boolean) => sql`coalesce((
  job."polledAt" IS NOT NULL
  -- Retirement touches a closed promise's updatedAt even on a no-op review.
  -- Active promises have their own urgent reason; close events are meaningful.
  AND job."polledAt" >= greatest(job."updatedAt", job."finishedAt", job."ingestedAt",
    dispatch.created_at, historical_promise."fulfilledAt",
    historical_promise."cancelledAt", historical_promise."expiredAt")
  AND historical_promise.status IN ('expired', 'cancelled', 'fulfilled')
  AND ((job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL)
    OR job.ingest_lease_expires_at <= least(job."polledAt", clock_timestamp()))
  AND job.engine_job_id = job.id::text
  AND dispatch.envelope->>'solverId' = dispatch.solver_id::text
  AND dispatch.envelope->>'promiseId' = dispatch.promise_id::text
  AND dispatch.envelope->'scope' = job.request_payload->'progressive'
  AND dispatch.envelope#>>'{scope,executionId}' = job.id::text
  AND dispatch.envelope->'request' = job.request_payload->'engineRequest'
  AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
    WHERE stopped.sim_job_id = job.id AND stopped.engine_job_id = job.engine_job_id
      AND stopped.proof->>'job_id' = job.engine_job_id
      AND stopped.proof->>'execution_stopped' = 'true'
      AND stopped.proof->>'producer_stopped' = 'true'
      AND stopped.proof->>'namespace_verified' = 'true'
      AND stopped.proof->'remaining' = '[]'::jsonb
      AND stopped.acknowledged_at <= job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts attempt
    JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
    WHERE attempt.sim_job_id = job.id
      AND (unit.state = 'leased' OR unit.lease_token IS NOT NULL
        OR unit.lease_owner IS NOT NULL OR unit.lease_until IS NOT NULL))
  -- The retained CTE already requires a current archive or diagnostic for
  -- every source. Do not rescan all repeated sources for that lane.
  ${retained ? sql`` : sql`AND (
    -- Cumulative reports repeat points. Materialize the exact source rows once,
    -- then probe custody once per signature and report proof once per sequence.
    -- OFFSET fences keep full primary-key probes even with skewed statistics.
    WITH source_rows AS MATERIALIZED (
      SELECT sequence, point_content_signature, aoa_deg, case_slug
      FROM progressive_remote_report_sources WHERE sim_job_id = job.id
    ), point_keys AS MATERIALIZED (
      SELECT DISTINCT point_content_signature FROM source_rows
    ), unreceipted_points AS MATERIALIZED (
      SELECT point.point_content_signature FROM point_keys point
      WHERE NOT EXISTS (SELECT 1 FROM progressive_remote_diagnostic_receipts diagnostic
        WHERE diagnostic.sim_job_id = job.id
          AND diagnostic.point_content_signature = point.point_content_signature OFFSET 0)
        AND NOT EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
          WHERE evidence.sim_job_id = job.id
            AND evidence.point_content_signature = point.point_content_signature OFFSET 0)
    ), raw_sources AS MATERIALIZED (
      SELECT source.* FROM source_rows source
      JOIN unreceipted_points point USING (point_content_signature)
    ), raw_owner AS MATERIALIZED (
      SELECT stopped.proof_signature
      FROM registered_remote_solvers owner
      JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = job.id
        AND stopped.engine_job_id = job.engine_job_id
      WHERE owner.id = dispatch.solver_id AND owner.revoked_at IS NULL
        AND owner.instance_id = historical_promise.source_instance_id
        AND dispatch.envelope->>'contentSignature' = dispatch.content_signature
        AND historical_promise.request_payload->>'solverId' = dispatch.solver_id::text
        AND historical_promise.status IN ('expired', 'cancelled')
        AND job.status = 'cancelled' AND job."ingestedAt" IS NULL
        AND job.engine_state IN ('completed', 'failed', 'cancelled')
        AND NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts attempt
          WHERE attempt.sim_job_id = job.id AND (attempt.outcome = 'running'
            OR greatest(attempt.started_at, attempt.finished_at) > job."polledAt"))
    ), historical_keys AS MATERIALIZED (
      SELECT historical.sequence, historical.point_content_signature, historical.report_signature
      FROM unreceipted_points point CROSS JOIN raw_owner
      CROSS JOIN LATERAL (
        SELECT sequence, point_content_signature, report_signature, solver_id, promise_id,
          assignment_signature, source_instance_id, stop_signature, verified_at
        FROM progressive_historical_raw_archives historical
        WHERE historical.sim_job_id = job.id
          AND historical.point_content_signature = point.point_content_signature OFFSET 0
      ) historical
      WHERE historical.verified_at <= job."polledAt"
        AND historical.solver_id = dispatch.solver_id AND historical.promise_id = dispatch.promise_id
        AND historical.assignment_signature = dispatch.content_signature
        AND historical.source_instance_id = historical_promise.source_instance_id
        AND historical.stop_signature = raw_owner.proof_signature
    ), report_keys AS MATERIALIZED (
      SELECT sequence FROM raw_sources UNION SELECT sequence FROM historical_keys
    ), report_proofs AS MATERIALIZED (
      SELECT key.sequence, report.content_signature,
        coalesce(report.report @> jsonb_build_object('executionId', job.id::text,
          'sequence', key.sequence, 'solverId', dispatch.solver_id::text,
          'promiseId', dispatch.promise_id::text, 'assignmentSignature', dispatch.content_signature,
          'status', jsonb_build_object('job_id', job.engine_job_id)), false) AS owner_matches
      FROM report_keys key
      CROSS JOIN LATERAL (
        SELECT content_signature, report FROM progressive_remote_reports report
        WHERE report.sim_job_id = job.id AND report.sequence = key.sequence OFFSET 0
      ) report
      WHERE EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
        WHERE inventory.sim_job_id = job.id AND inventory.sequence = key.sequence
          AND inventory.report_content_signature = report.content_signature OFFSET 0)
        AND EXISTS (SELECT 1 FROM progressive_remote_progress_receipts progress
          WHERE progress.sim_job_id = job.id AND progress.sequence = key.sequence
            AND progress.content_signature = report.content_signature OFFSET 0)
    ), verified_historical AS MATERIALIZED (
      SELECT historical.point_content_signature, archived_source.aoa_deg, archived_source.case_slug
      FROM historical_keys historical
      JOIN source_rows archived_source ON archived_source.sequence = historical.sequence
        AND archived_source.point_content_signature = historical.point_content_signature
      JOIN report_proofs report ON report.sequence = historical.sequence
        AND report.content_signature = historical.report_signature AND report.owner_matches
      WHERE archived_source.case_slug IS NOT NULL
    )
    SELECT EXISTS (SELECT 1 FROM source_rows)
      AND NOT EXISTS (
        SELECT 1 FROM raw_sources source
        LEFT JOIN verified_historical historical
          ON historical.point_content_signature = source.point_content_signature
          AND historical.aoa_deg = source.aoa_deg AND historical.case_slug = source.case_slug
        LEFT JOIN report_proofs report ON report.sequence = source.sequence AND report.owner_matches
        -- The original source is also checked here: its exact sequence,
        -- content pin and owner proof cannot be borrowed from a later report.
        WHERE historical.point_content_signature IS NULL OR report.sequence IS NULL
      )
  )`}
  AND NOT EXISTS (SELECT 1 FROM progressive_historical_raw_archives historical
    WHERE historical.sim_job_id = job.id AND historical.verified_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_remote_reports report
    WHERE report.sim_job_id = job.id AND report.received_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
    WHERE receipt.sim_job_id = job.id AND receipt.applied_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_inventories inventory
    WHERE inventory.sim_job_id = job.id AND inventory.created_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
    WHERE evidence.sim_job_id = job.id AND evidence.received_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM progressive_remote_diagnostic_receipts diagnostic
    WHERE diagnostic.sim_job_id = job.id AND diagnostic.received_at > job."polledAt")
  AND NOT EXISTS (SELECT 1 FROM result_attempts raw
    LEFT JOIN results result ON result.id = raw.result_id
    LEFT JOIN result_classifications classification ON classification.result_attempt_id = raw.id
    WHERE raw.sim_job_id = job.id AND (
      raw."createdAt" > job."polledAt" OR result."updatedAt" > job."polledAt"
      OR classification."updatedAt" > job."polledAt"
      OR EXISTS (SELECT 1 FROM solver_evidence_archives archive
        WHERE archive.result_attempt_id = raw.id
          AND greatest(archive."createdAt", archive."supersededAt") > job."polledAt")
      OR EXISTS (SELECT 1 FROM solver_evidence_artifacts artifact
        WHERE artifact.result_attempt_id = raw.id AND artifact."createdAt" > job."polledAt")
      OR EXISTS (SELECT 1 FROM result_media media
        WHERE media.result_id = raw.result_id
          AND (media.result_attempt_id = raw.id OR media.result_attempt_id IS NULL)
          AND (media."createdAt" > job."polledAt"
            OR EXISTS (SELECT 1 FROM result_media_storage_bindings binding
              WHERE binding.result_media_id = media.id AND binding."updatedAt" > job."polledAt")))
      OR EXISTS (SELECT 1 FROM result_media_repairs repair
        WHERE repair.result_attempt_id = raw.id AND repair."updatedAt" > job."polledAt")
      OR EXISTS (SELECT 1 FROM result_review_verdicts review
        WHERE review.result_id = raw.result_id
          AND greatest(review."createdAt", review."revokedAt") > job."polledAt")
    ))
), false)`;

// The last poll time also rotates on errors and explicit reviews. Bind an
// automatic wait to the headers observed *before* archive I/O instead. Row
// versions are only cache invalidators; no version can authorize settlement.
// Use only job-keyed metadata, never resolve the signed report payload here.
const cancelledReviewKey = sql`CASE WHEN job.status='cancelled'
    AND job.engine_state IN ('completed','failed','cancelled')
    AND promise.status IN ('expired','cancelled')
    -- Oversized or ownerless evidence inventories take the original path.
    AND EXISTS (SELECT FROM result_attempts raw WHERE raw.sim_job_id=job.id)
    AND NOT EXISTS (SELECT FROM result_attempts raw WHERE raw.sim_job_id=job.id OFFSET ${MAX_CANCELLED_REVIEW_MEMBERS})
    AND NOT EXISTS (SELECT FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id=job.id OFFSET ${MAX_CANCELLED_REVIEW_MEMBERS})
  THEN encode(sha256(convert_to(jsonb_build_array(
    job.campaign_id,job.engine_state,dispatch.content_signature,promise.id,promise.status,promise.xmin::text,
    (SELECT jsonb_build_array(owner.status,owner.current_plan_revision_id) FROM sim_campaigns owner WHERE owner.id=job.campaign_id),
    (SELECT solver.revoked_at IS NULL FROM registered_remote_solvers solver WHERE solver.id=dispatch.solver_id),
    (SELECT stopped.proof_signature FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id=job.id),
    (SELECT report.content_signature FROM progressive_remote_reports report
      WHERE report.sim_job_id=job.id ORDER BY report.sequence DESC LIMIT 1),
    (SELECT jsonb_agg(jsonb_build_array(attempt.token,attempt.xmin::text,unit.xmin::text,
        work.xmin::text,generation.status,generation.stage,generation.plan_revision_id,epoch.current) ORDER BY attempt.token)
      FROM progressive_cfd_attempts attempt LEFT JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      LEFT JOIN progressive_work work ON work.id=unit.work_id
      LEFT JOIN progressive_generations generation ON generation.id=work.generation_id
      LEFT JOIN calculation_epochs epoch ON epoch.id=generation.epoch_id
      WHERE attempt.sim_job_id=job.id),
    (SELECT jsonb_agg(jsonb_build_array(raw.id,raw.xmin::text,receipt.point_content_signature,
        receipt.storage_only,archive.xmin::text,classification.xmin::text,cell.xmin::text,evidence.xmin::text,
        -- A foreign reservation can end by wall clock without a row update.
        (SELECT jsonb_build_array(other.id,other.xmin::text,other."expiresAt">statement_timestamp())
          FROM sync_sweep_promise_points point JOIN sync_sweep_promises other ON other.id=point.promise_id
          WHERE point.airfoil_id=cell.airfoil_id AND point.simulation_preset_revision_id=cell.simulation_preset_revision_id
            AND point.aoa_deg=cell.aoa_deg AND point.status='active' AND other.status='active')
      ) ORDER BY raw.id)
      FROM result_attempts raw
      LEFT JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      LEFT JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=job.id AND receipt.result_attempt_id=raw.id
      LEFT JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.state='current'
      LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
      LEFT JOIN results cell ON cell.id=raw.result_id
      WHERE raw.sim_job_id=job.id)
  )::text,'UTF8')), 'hex') END`;

export type CancelledReview = {
  id: string;
  startedAt: string;
  key: string;
  reason: "campaign_lock" | "accepted_point_publication" | "incomplete";
};

export function progressiveSettlementJobsSql(
  jobIds?: string[],
  options: { automatic?: boolean; cancelledReviews?: readonly CancelledReview[] } = {},
) {
  // Explicit manual scopes and the ordinary API retain their exact ordering.
  const automatic = options.automatic === true && jobIds === undefined;
  const reason = (historical: boolean) => automatic ? sql`, ${historical}::boolean AS historical_reason` : sql``;
  const reviews = automatic ? options.cancelledReviews : undefined;
  // Filter before both the reserved closed slots and the overflow lane.
  // Expiry starts at selection, even if preparation took minutes.
  const backoff = reviews?.length ? sql`AND NOT EXISTS (
    SELECT 1 FROM (VALUES ${sql.join(reviews.map(review =>
      sql`(${review.id}::uuid,${review.startedAt}::timestamptz,${review.key}::text,${review.reason}::text)`), sql`,`)})
      prior(id,started_at,review_key,reason)
    WHERE prior.id=job.id AND prior.started_at=job."polledAt" AND prior.review_key=retained.review_key
      AND prior.started_at > statement_timestamp() - ${CANCELLED_REVIEW_MS} * interval '1 millisecond'
      AND prior.started_at <= statement_timestamp()
      AND ${unchangedHistoricalSettlement(true)}
      AND NOT EXISTS (SELECT FROM sync_brokered_evidence_uploads upload
        WHERE upload.promise_id=dispatch.promise_id AND upload.solver_id=dispatch.solver_id
          AND greatest(upload."createdAt",upload."updatedAt",upload.bound_at,upload.verified_at,upload.revoked_at)
            > job."polledAt")
      AND NOT EXISTS (SELECT FROM progressive_cfd_attempts attempt
        LEFT JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        WHERE attempt.sim_job_id=job.id AND (attempt.outcome='running' OR attempt.finished_at IS NULL
          OR unit.state IS DISTINCT FROM 'gap' OR greatest(attempt.started_at,attempt.finished_at)>job."polledAt"
          OR EXISTS (SELECT FROM progressive_cfd_attempts sibling WHERE sibling.unit_id=attempt.unit_id
            AND (sibling.outcome='running' OR greatest(sibling.started_at,sibling.finished_at)>job."polledAt"))))
      AND CASE WHEN prior.reason='campaign_lock' THEN job.campaign_id IS NULL
        ELSE campaign.id IS NOT NULL AND EXISTS (SELECT FROM progressive_cfd_attempts owner WHERE owner.sim_job_id=job.id)
        END
      AND NOT EXISTS (
        SELECT FROM result_attempts raw
        LEFT JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=job.id AND receipt.result_attempt_id=raw.id
        LEFT JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.state='current'
        LEFT JOIN result_classifications classification ON classification.result_attempt_id=raw.id
        LEFT JOIN results cell ON cell.id=raw.result_id
        WHERE raw.sim_job_id=job.id AND (
          receipt.result_attempt_id IS NULL OR archive.result_attempt_id IS NULL OR cell.id IS NULL
          OR cell.current_result_attempt_id IS NOT NULL OR cell.sim_job_id IS NOT NULL
          OR (raw.status='failed' AND NOT raw.valid_for_polar AND
                (classification.result_attempt_id IS NULL OR classification.state='rejected')
            OR raw.status='done' AND cell.status='pending' AND cell.source='queued' AND (
                prior.reason='campaign_lock' AND receipt.storage_only AND raw.regime='rans' AND classification.result_attempt_id IS NULL
                OR prior.reason='accepted_point_publication' AND NOT receipt.storage_only
                  AND job.request_payload#>>'{progressive,stage}'='3' AND raw.regime='urans'
                  AND (classification.state='rejected' OR (classification.state='accepted' AND raw.valid_for_polar AND NOT raw.unsteady))
              )) IS NOT TRUE))
  )` : sql``;
  // Build the complete keyed set before checking report history or computing
  // cohort priority. UNION removes overlapping reasons without sampling jobs.
  return sql`WITH retained AS MATERIALIZED (
    SELECT job.id AS sim_job_id ${automatic ? sql`, ${cancelledReviewKey} AS review_key` : sql``}
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
    LEFT JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
    WHERE ${executionScope(jobIds)}
      -- These necessary conditions keep the full closed proof off settled history.
      AND job.status IN ('done', 'failed', 'cancelled') AND job."ingestedAt" IS NULL
      AND promise.status IN ('expired', 'cancelled', 'fulfilled')
      AND coalesce((job.status IN ('done', 'failed', 'cancelled') AND job."ingestedAt" IS NULL
          AND (job.ingest_lease_expires_at <= clock_timestamp()
            OR (job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL))
          AND promise.status IN ('expired', 'cancelled', 'fulfilled')
          AND job.engine_job_id = job.id::text
          AND dispatch.envelope->>'solverId' = dispatch.solver_id::text
          AND dispatch.envelope->>'promiseId' = dispatch.promise_id::text
          AND dispatch.envelope#>>'{scope,executionId}' = job.id::text
          AND dispatch.envelope->'scope' = job.request_payload->'progressive'
          AND dispatch.envelope->'request' = job.request_payload->'engineRequest'
          AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
            WHERE stopped.sim_job_id = job.id AND stopped.engine_job_id = job.engine_job_id
              AND stopped.proof->>'job_id' = job.engine_job_id
              AND stopped.proof->>'execution_stopped' = 'true'
              AND stopped.proof->>'producer_stopped' = 'true'
              AND stopped.proof->>'namespace_verified' = 'true'
              AND stopped.proof->'remaining' = '[]'::jsonb)
          AND EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
            WHERE evidence.sim_job_id = job.id AND evidence.storage_only)
          AND EXISTS (SELECT 1 FROM progressive_remote_report_sources source WHERE source.sim_job_id = job.id)
          AND NOT EXISTS (SELECT 1 FROM progressive_remote_report_sources source
            WHERE source.sim_job_id = job.id
              AND NOT EXISTS (SELECT 1 FROM progressive_remote_diagnostic_receipts diagnostic
                WHERE diagnostic.sim_job_id = source.sim_job_id
                  AND diagnostic.point_content_signature = source.point_content_signature)
              AND NOT EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
                JOIN solver_evidence_archives archive ON archive.result_attempt_id = evidence.result_attempt_id AND archive.state = 'current'
                WHERE evidence.sim_job_id = source.sim_job_id
                  AND evidence.point_content_signature = source.point_content_signature))), false)
  ), candidate_ids AS MATERIALIZED (
    SELECT job.id AS sim_job_id ${reason(false)} FROM sim_jobs job
    WHERE ${executionScope(jobIds)} AND (job.status = 'ingesting' AND job.engine_state IN ('completed', 'failed', 'cancelled'))
    UNION
    SELECT job.id AS sim_job_id ${reason(false)} FROM sim_jobs job
    WHERE ${executionScope(jobIds)} AND (EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id = job.id)
          AND EXISTS (SELECT 1 FROM progressive_cfd_attempts attempt
            WHERE attempt.sim_job_id = job.id AND attempt.outcome = 'running'))
    UNION
    SELECT job.id AS sim_job_id ${reason(false)}
    FROM progressive_cfd_units unit
    JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id
    JOIN sim_jobs job ON job.id = attempt.sim_job_id
    WHERE ${executionScope(jobIds)} AND job.status IN ('done', 'failed', 'cancelled')
      AND ((unit.state = 'leased' AND unit.lease_token = attempt.token
        AND unit.lease_until <= clock_timestamp())
        OR (unit.state = 'blocked' AND unit.lease_token IS NULL AND unit.lease_until IS NULL))
      AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id = job.id)
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts newer
        WHERE newer.unit_id = unit.id
          AND (newer.started_at, newer.token) > (attempt.started_at, attempt.token))
    UNION
    SELECT job.id AS sim_job_id ${reason(false)} FROM sim_jobs job
    WHERE ${executionScope(jobIds)} AND (job.status IN ('done', 'failed', 'cancelled') AND EXISTS (
          SELECT 1 FROM progressive_remote_dispatches dispatch JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
          WHERE dispatch.sim_job_id = job.id AND promise.status = 'active'))
    UNION
    SELECT job.id AS sim_job_id ${reason(true)} FROM sim_jobs job
    -- Ingested invalid-only history has no classification/publication action.
    -- Other reasons above/below independently retain stopped work obligations.
    WHERE ${executionScope(jobIds)} AND (job.status IN ('done', 'failed', 'cancelled')
          AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
            WHERE stopped.sim_job_id = job.id)
          AND EXISTS (SELECT 1 FROM progressive_remote_evidence_receipts evidence
            WHERE evidence.sim_job_id = job.id AND NOT evidence.storage_only)
          AND EXISTS (SELECT 1 FROM result_attempts raw
            WHERE raw.sim_job_id = job.id AND raw.status = 'done'
              AND (job."ingestedAt" IS NULL OR (raw.valid_for_polar AND NOT EXISTS (
                SELECT 1 FROM result_classifications classified
                WHERE classified.result_attempt_id = raw.id)))))
    UNION
    SELECT job.id AS sim_job_id ${reason(true)} FROM sim_jobs job
    WHERE ${executionScope(jobIds)} AND (job.status IN ('done', 'failed', 'cancelled')
          AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
            WHERE stopped.sim_job_id = job.id)
          AND EXISTS (SELECT 1
            FROM results result
            JOIN result_attempts raw ON raw.result_id = result.id
            JOIN result_classifications classification
              ON classification.result_attempt_id = raw.id
            WHERE raw.sim_job_id = job.id
              AND raw.status = 'done'
              AND raw.valid_for_polar
              AND classification.state = 'accepted'
              AND result.current_result_attempt_id IS NULL
              AND coalesce((SELECT review.verdict::text
                FROM result_review_verdicts review
                WHERE review.result_id = result.id AND review."revokedAt" IS NULL
                ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '')
                NOT IN ('exclude', 'defer')))
    UNION
    SELECT sim_job_id ${reason(false)} FROM retained
  ), ${automatic ? sql`candidate_jobs AS MATERIALIZED (
    SELECT sim_job_id, bool_and(historical_reason) AS historical_candidate
    FROM candidate_ids GROUP BY sim_job_id
  ),` : sql``} eligible AS MATERIALIZED (
    SELECT job.id AS sim_job_id, job.campaign_id,
      retained.sim_job_id IS NOT NULL AS ready_closed,
      ${automatic ? sql`CASE WHEN candidate.historical_candidate AND retained.sim_job_id IS NULL
        THEN ${unchangedHistoricalSettlement(false)} ELSE false END AS historical_only, retained.review_key,` : sql``}
      coalesce(cohort_priority.priority, 1) AS cohort_priority,
      CASE WHEN campaign.status IN ('active', 'attention', 'paused') THEN 0 ELSE 1 END AS campaign_priority,
      CASE WHEN job.status = 'ingesting' AND job.engine_state IN ('completed', 'failed', 'cancelled')
        THEN 0 ELSE 1 END AS lifecycle_priority,
      coalesce(job."polledAt", job."updatedAt") AS last_polled_at
    FROM ${automatic ? sql`candidate_jobs` : sql`candidate_ids`} candidate
    JOIN sim_jobs job ON job.id = candidate.sim_job_id
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
    LEFT JOIN sim_campaigns campaign ON campaign.id = job.campaign_id
    LEFT JOIN retained ON retained.sim_job_id = job.id
    ${automatic ? sql`LEFT JOIN sync_sweep_promises historical_promise ON historical_promise.id = dispatch.promise_id` : sql``}
    LEFT JOIN LATERAL (
      SELECT CASE WHEN bool_or(member.cohort = 'low') THEN 0 ELSE 1 END AS priority
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generation_cohort_targets member
        ON member.generation_id = work.generation_id AND member.target_id = work.target_id
      WHERE attempt.sim_job_id = job.id
    ) cohort_priority ON true
    WHERE NOT ${unappliedReports}
      ${backoff}
  ), ${automatic ? sql`historical_head AS MATERIALIZED (
      SELECT eligible.* FROM eligible WHERE historical_only
        -- Only fully proven unchanged history waits; changed obligations stay urgent.
        AND last_polled_at <= statement_timestamp() - interval '6 hours'
      ORDER BY last_polled_at, sim_job_id
      LIMIT ${PROGRESSIVE_HISTORICAL_SETTLEMENT_JOB_RESERVE}
    ), paced AS MATERIALIZED (
      SELECT eligible.* FROM eligible WHERE NOT historical_only
      UNION ALL SELECT historical_head.* FROM historical_head
    ),` : sql``} normal_head AS MATERIALIZED (
      SELECT eligible.* FROM ${automatic ? sql`paced` : sql`eligible`} eligible WHERE NOT ready_closed
        ${automatic ? sql`AND NOT historical_only` : sql``}
      ORDER BY cohort_priority, campaign_priority, lifecycle_priority, last_polled_at, sim_job_id
      LIMIT ${PROGRESSIVE_NORMAL_SETTLEMENT_JOB_HEADROOM - (automatic ? PROGRESSIVE_HISTORICAL_SETTLEMENT_JOB_RESERVE : 0)}
    ), closed_head AS MATERIALIZED (
      SELECT eligible.* FROM eligible WHERE ready_closed
      ORDER BY cohort_priority, campaign_priority, lifecycle_priority, last_polled_at, sim_job_id
      LIMIT ${PROGRESSIVE_CLOSED_SETTLEMENT_JOB_RESERVE}
    ), ordered AS (
      SELECT normal_head.*, 0 AS lane FROM normal_head
      UNION ALL
      SELECT closed_head.*, 1 AS lane FROM closed_head
      UNION ALL
      ${automatic ? sql`SELECT historical_head.*, 2 AS lane FROM historical_head
      UNION ALL` : sql``}
      SELECT eligible.*, ${automatic ? 3 : 2} AS lane FROM ${automatic ? sql`paced` : sql`eligible`} eligible
      WHERE NOT EXISTS (SELECT 1 FROM normal_head selected WHERE selected.sim_job_id = eligible.sim_job_id)
        AND NOT EXISTS (SELECT 1 FROM closed_head selected WHERE selected.sim_job_id = eligible.sim_job_id)
        ${automatic ? sql`AND NOT eligible.historical_only` : sql``}
    )
    SELECT sim_job_id, campaign_id ${automatic ? sql`, historical_only, review_key, statement_timestamp()::text AS review_started_at` : sql``} FROM ordered
    ORDER BY ${automatic ? sql`lane, CASE WHEN historical_only THEN last_polled_at END,` : sql``}
      cohort_priority, campaign_priority, ${automatic ? sql`` : sql`lane,`} lifecycle_priority, last_polled_at, sim_job_id
    LIMIT ${PROGRESSIVE_SETTLEMENT_JOB_LIMIT}`;
}
