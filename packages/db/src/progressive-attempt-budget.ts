import { sql, type SQL } from "drizzle-orm";

const PROGRESSIVE_BOUNDED_NO_EVIDENCE_RECOVERY_REASONS = [
  "terminal execution has no measured case evidence",
  "Stale HZ remote execution released during disposable solver reset",
  "obsolete execution physically stopped",
  "unstarted submission retry budget exhausted or history incomplete",
] as const;
const PROGRESSIVE_BOUNDED_NO_EVIDENCE_RECOVERY_REASONS_SQL = sql`(${sql.join(
  PROGRESSIVE_BOUNDED_NO_EVIDENCE_RECOVERY_REASONS.map((reason) => sql`${reason}`),
  sql`, `,
)})`;

export function progressiveCfdNoAcceptedHistoryAndSettledSql(alias = "unit") {
  const unit = sql.identifier(alias);
  return sql`(
    NOT EXISTS (
      SELECT 1
      FROM progressive_cfd_attempts history
      JOIN progressive_cfd_evidence evidence
        ON evidence.attempt_token = history.token
      JOIN result_attempts raw
        ON raw.id = evidence.result_attempt_id
      LEFT JOIN result_classifications accepted_attempt
        ON accepted_attempt.result_attempt_id = raw.id
      LEFT JOIN result_classifications accepted_result
        ON accepted_result.result_id = raw.result_id
      WHERE history.unit_id = ${unit}.id
        AND (
          accepted_attempt.state = 'accepted'
          OR accepted_result.state = 'accepted'
        )
    )
    AND NOT EXISTS (
      SELECT 1
      FROM progressive_cfd_attempts history
      LEFT JOIN sim_jobs history_job
        ON history_job.id = history.sim_job_id
      LEFT JOIN progressive_cfd_execution_stops history_stop
        ON history_stop.sim_job_id = history.sim_job_id
        AND history_stop.engine_job_id = history_job.engine_job_id
      WHERE history.unit_id = ${unit}.id
        AND history.sim_job_id IS NOT NULL
        AND (
          history.outcome = 'running'
          OR (
            history_stop.sim_job_id IS NULL
            AND NOT (
              history.error = 'Stale HZ remote execution released during disposable solver reset'
              AND history_job.status = 'cancelled'
              AND history_job.engine_state = 'cancelled'
              AND history_job.engine_job_id IS NULL
              AND NOT EXISTS (
                SELECT 1
                FROM progressive_remote_dispatches dispatch
                JOIN sync_sweep_promises promise
                  ON promise.id = dispatch.promise_id
                WHERE dispatch.sim_job_id = history.sim_job_id
                  AND promise.status = 'active'
              )
            )
          )
        )
    )
    AND NOT EXISTS (
      SELECT 1
      FROM progressive_cfd_attempts history
      JOIN progressive_remote_dispatches dispatch
        ON dispatch.sim_job_id = history.sim_job_id
      JOIN sync_sweep_promises promise
        ON promise.id = dispatch.promise_id
      WHERE history.unit_id = ${unit}.id
        AND promise.status = 'active'
    )
  )`;
}

export function progressiveCfdBoundedNoEvidenceRecoveryAvailableSql(
  alias = "unit",
) {
  const unit = sql.identifier(alias);
  return sql`(
    ${unit}.attempts = 3
    AND ${unit}.active_seconds < ${unit}.active_budget_seconds
    AND ${unit}.error IN ${PROGRESSIVE_BOUNDED_NO_EVIDENCE_RECOVERY_REASONS_SQL}
    AND ${progressiveCfdNoAcceptedHistoryAndSettledSql(alias)}
  )`;
}

export function progressiveCfdNeverStartedAttemptCountSql(alias = "unit") {
  const unit = sql.identifier(alias);
  return sql`(
    SELECT count(*)::int FROM progressive_cfd_attempts stopped_attempt
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = stopped_attempt.sim_job_id
    WHERE stopped_attempt.unit_id = ${unit}.id AND stopped_attempt.outcome = 'cancelled'
      AND stopped_attempt.active_seconds = 0
      AND stopped.proof->>'ownership_basis' = 'never_started_cancellation_fence'
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence receipt
        WHERE receipt.attempt_token = stopped_attempt.token)
  )`;
}

export function progressiveCfdOrdinaryAttemptCountSql(alias = "unit") {
  const unit = sql.identifier(alias);
  return sql`(${unit}.attempts - CASE WHEN EXISTS (
    SELECT 1 FROM progressive_publication_recovery_claims correction WHERE correction.unit_id=${unit}.id
  ) THEN 1 ELSE 0 END - ${progressiveCfdNeverStartedAttemptCountSql(alias)})`;
}

// Subtracting zero-work cancellations does not renew their separate submission
// allowance. Ordinary retries need complete history and fewer than two proven
// no-starts. Four indexed rows distinguish every ordinary candidate (at most
// three prior claims) from missing or extra history; fresh units need no probe.
// Immutable publication/numerical grants and checkpoint extensions retain their
// own eligibility checks rather than acquiring an ordinary retry here.
export function progressiveCfdOrdinaryRetryHistoryAvailableSql(alias = "unit") {
  const unit = sql.identifier(alias);
  return sql`CASE WHEN ${unit}.attempts = 0 THEN true
    WHEN ${unit}.attempts BETWEEN 1 AND 3 THEN (
      SELECT count(*) = ${unit}.attempts
        AND count(*) FILTER (WHERE history.outcome = 'cancelled'
          AND history.active_seconds = 0
          AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
            WHERE stopped.sim_job_id = history.sim_job_id
              AND stopped.proof->>'ownership_basis' = 'never_started_cancellation_fence')
          AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence receipt
            WHERE receipt.attempt_token = history.token)) < 2
      FROM (
        SELECT token, sim_job_id, outcome, active_seconds
        FROM progressive_cfd_attempts
        WHERE unit_id = ${unit}.id
        LIMIT 4
      ) history
    ) ELSE false END`;
}

export function progressiveCfdCompletionRetryAvailableSql(
  unitAlias = "unit",
  workAlias = "work",
) {
  const unit = sql.identifier(unitAlias);
  const work = sql.identifier(workAlias);
  return sql`(
    ${unit}.attempts = 2
    AND ${unit}.active_seconds < ${unit}.active_budget_seconds
    AND (
      (${work}.stage = 2 AND ${unit}.error IN (
        'terminal execution has no measured case evidence',
        'fast pass has no informative accepted evidence'
      ))
      OR (${work}.stage = 3 AND ${unit}.error IN (
        'terminal execution has no measured case evidence',
        'precise evidence remains unresolved'
      ))
    )
  )`;
}

/** Shared consumption proof; read-only retention also needs to distinguish
 * spent numerical history from an independently unspent recovery grant. */
export function recoveryClaimConsumedSql(settlingAttemptAlias?: string) {
  const settlingToken = settlingAttemptAlias
    ? sql`${sql.identifier(settlingAttemptAlias)}.token`
    : sql`NULL::uuid`;
  return sql`EXISTS (
    SELECT 1 FROM progressive_cfd_recovery_claims claimed
    JOIN progressive_cfd_attempts claimed_attempt ON claimed_attempt.token = claimed.attempt_token
    WHERE claimed.recovery_plan_id = recovery.id
      -- Retry, admission and settlement must all see the same live proof.
      -- A later report or target evidence invalidates only this exception.
      AND NOT (recovery.ordinal = 1 AND recovery.reason = 'material_domain' AND EXISTS (
        SELECT 1 FROM progressive_unused_material_claims unused
        WHERE unused.attempt_token = claimed.attempt_token
          AND unused.recovery_plan_id = recovery.id
          AND unused.unit_id = recovery.unit_id
          AND unused.unit_id = claimed_attempt.unit_id
          AND unused.source_execution_id = claimed_attempt.sim_job_id
          AND progressive_unused_material_claim_current(unused)
      )) AND NOT (
      (claimed_attempt.outcome = 'cancelled' OR claimed_attempt.token IS NOT DISTINCT FROM ${settlingToken})
      AND claimed_attempt.active_seconds = 0
      AND EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
        WHERE stopped.sim_job_id = claimed_attempt.sim_job_id
          AND stopped.proof->>'ownership_basis' = 'never_started_cancellation_fence')
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_evidence evidence
        WHERE evidence.attempt_token = claimed_attempt.token)
    )
  )`;
}

export function progressiveCfdPreciseVerificationAvailableSql(
  alias = "unit",
  settlingAttemptAlias?: string,
) {
  const unit = sql.identifier(alias);
  return sql`EXISTS (
    SELECT 1 FROM progressive_cfd_recovery_plans recovery
    WHERE recovery.unit_id = ${unit}.id AND recovery.ordinal = 2
      AND NOT ${recoveryClaimConsumedSql(settlingAttemptAlias)}
  )`;
}

export function progressiveCfdMaterialDomainRecoveryAvailableSql(
  alias = "unit",
  settlingAttemptAlias?: string,
) {
  return sql`EXISTS (${progressiveAvailableMaterialUnitIds(sql`${sql.identifier(alias)}.id`, settlingAttemptAlias)})`;
}

export function progressiveAvailableMaterialUnitIds(unitId?: SQL, settlingAttemptAlias?: string) {
  return sql`SELECT recovery.unit_id FROM progressive_cfd_recovery_plans recovery
    WHERE recovery.ordinal = 1 AND recovery.reason = 'material_domain'
      ${unitId ? sql`AND recovery.unit_id = ${unitId}` : sql``}
      AND NOT ${recoveryClaimConsumedSql(settlingAttemptAlias)}
  `;
}

// Diagnostic acknowledgements are immutable, authenticated failure evidence,
// even without a raw result_attempts row. Count exact attempts, not reports or
// error strings: a zero-start between two material failures cannot erase one.
// The unit-history and receipt/source keys keep admission metadata-only and
// stop after the second match. A settling attempt may not yet be marked failed.
export function progressiveCfdRepeatedMaterialFailureSql(alias = "unit", settlingAttemptAlias?: string) {
  const unit = sql.identifier(alias);
  const settlingToken = settlingAttemptAlias ? sql`${sql.identifier(settlingAttemptAlias)}.token` : sql`NULL::uuid`;
  return sql`CASE WHEN ${unit}.attempts >= 2 AND ${unit}.recipe#>>'{selection,solver}' = 'rhoSimpleFoam'
    AND ${unit}.state IN ('pending','gap','leased','blocked')
    AND (${unit}.active_seconds < ${unit}.active_budget_seconds OR EXISTS (
      SELECT 1 FROM progressive_cfd_budget_extensions extension WHERE extension.unit_id = ${unit}.id
        AND extension.state IN ('pending','claimed','consumed')
        AND ${unit}.active_seconds < ${unit}.active_budget_seconds + extension.extension_seconds
    )) THEN (
    SELECT count(*) = 2 FROM (
      SELECT history.token FROM progressive_cfd_attempts history
      WHERE history.unit_id = ${unit}.id
        AND ((history.outcome = 'failed' AND history.finished_at IS NOT NULL) OR history.token = ${settlingToken})
        AND EXISTS (
          SELECT 1 FROM progressive_remote_diagnostic_receipts diagnostic
          JOIN progressive_remote_report_sources source ON source.sim_job_id = diagnostic.sim_job_id
            AND source.sequence = diagnostic.sequence AND source.point_content_signature = diagnostic.point_content_signature
          JOIN progressive_remote_report_inventories inventory ON inventory.sim_job_id = source.sim_job_id
            AND inventory.sequence = source.sequence
          WHERE diagnostic.sim_job_id = history.sim_job_id AND source.aoa_deg = ${unit}.aoa_deg
            AND diagnostic.receipt->>'kind' = 'retained-progressive-diagnostic'
            AND diagnostic.receipt->>'version' = '1' AND NOT (diagnostic.receipt ? 'failureKind')
            AND diagnostic.receipt->>'executionId' = history.sim_job_id::text
            AND diagnostic.receipt->>'sequence' = diagnostic.sequence::text
            AND diagnostic.receipt->>'pointContentSignature' = diagnostic.point_content_signature
            AND diagnostic.receipt->>'reportContentSignature' = inventory.report_content_signature
        )
      LIMIT 2
    ) material_failures
  ) ELSE false END`;
}

// A general retry cannot start the same material fallback again. A pending
// budget extension resumes the exact checkpoint receipted from that plan.
export function progressiveCfdMaterialPlanAllowsAttemptSql(
  alias = "unit",
  settlingAttemptAlias?: string,
) {
  return sql`(NOT ${progressiveCfdRepeatedMaterialFailureSql(alias, settlingAttemptAlias)}
    AND ${progressiveCfdMaterialPlanConsumptionAllowsAttemptSql(alias, settlingAttemptAlias)})`;
}

// Settlement evaluates the diagnostic-history fence once beside this existing
// plan-consumption guard, including the pending checkpoint exception.
export function progressiveCfdMaterialPlanConsumptionAllowsAttemptSql(
  alias = "unit",
  settlingAttemptAlias?: string,
) {
  const unit = sql.identifier(alias);
  return sql`NOT EXISTS (
    SELECT 1 FROM progressive_cfd_recovery_plans recovery
    WHERE recovery.unit_id = ${unit}.id AND recovery.ordinal = 1 AND recovery.reason = 'material_domain'
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_recovery_plans successor
        WHERE successor.unit_id = recovery.unit_id AND successor.ordinal > recovery.ordinal)
      AND ${recoveryClaimConsumedSql(settlingAttemptAlias)}
      AND NOT EXISTS (
        SELECT 1 FROM progressive_cfd_budget_extensions extension
        JOIN progressive_cfd_recovery_claims source ON source.attempt_token = extension.source_attempt_token
        WHERE extension.unit_id = recovery.unit_id AND extension.state = 'pending'
          AND source.recovery_plan_id = recovery.id
      )
  )`;
}
