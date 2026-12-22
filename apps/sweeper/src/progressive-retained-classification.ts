import { refreshPolarClassificationsForJob, steadySchemeStatusSql, type DB, type Sql } from "@aerodb/db";
import { fastFiniteDArchivedHoldSql, fastGasSelectorArchivedHoldSql, fastRhoTailArchivedHoldSql, fastWakeArchivedHoldSql } from "@aerodb/db/progressive-fast-wake-hold";
import { FAST_WAKE_MESHER_V1 } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { runNotificationDrain } from "./notification-drain";
import { observeSweeperPhase } from "./progressive-phase-diagnostics";

// A stopped report can be classified while the matching archive upload is
// outstanding. Only revisit that exact hold when the proof becomes decisive.
const settledClassification = sql`classification.result_attempt_id = attempt.id
  AND CASE WHEN classification.state='rejected'
      AND 'rans-unverified-momentum-scheme'=ANY(classification.reasons)
    THEN ${steadySchemeStatusSql(sql`attempt.id`)}='unverified'
    ELSE true END`;

export const RETAINED_CLASSIFICATION_CHANNEL = "progressive_retained_classification";
const CLASSIFICATION_FALLBACK_INTERVAL_MS = 120_000;
const MAX_PENDING_CLASSIFICATION_JOBS = 256;
const JOB_UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

// Diagnostics deliberately omit exception text, causes, SQL and parameters.
function reportJobFailure(jobId: string) {
  console.error(JSON.stringify({ component: "progressive-terminal-evidence-classification",
    jobId, reason: "job-classification-failed" }));
}

function databaseUnavailable(error: unknown): boolean {
  let cause = error;
  for (let depth = 0; depth < 8 && cause && typeof cause === "object"; depth++) {
    const detail = cause as { code?: unknown; cause?: unknown };
    if (typeof detail.code === "string" && (
      /^(08|28|3D|3F|42|53|54|58|XX)[0-9A-Z]{3}$|^57P0[1-5]$/.test(detail.code) ||
      /^(ECONN|EHOST|ENET|EPIPE|ETIMEDOUT|CONNECTION_|CONNECT_TIMEOUT)/.test(detail.code)
    )) return true;
    cause = detail.cause;
  }
  return false;
}

/** A notification is only a wake hint. Missing notifications are recovered by
 * the bounded unclassified-evidence scan, including after process restarts. */
export async function requestRetainedProgressiveClassification(db: DB, jobId: string): Promise<void> {
  try {
    await db.execute(sql`SELECT pg_notify(${RETAINED_CLASSIFICATION_CHANNEL}, ${jobId})`);
  } catch {
    console.error(JSON.stringify({ component: "progressive-terminal-evidence-classification",
      jobId, reason: "classification-wake-failed" }));
  }
}

export interface RetainedProgressiveClassificationCursor {
  afterJobId?: string;
}

/** Page only jobs with unclassified evidence, never the full dispatch history.
 * Ineligible and broken jobs rotate out of the way; manual job scopes fail loudly. */
export async function classifyRetainedProgressiveEvidence(
  db: DB,
  opts: { cursor?: RetainedProgressiveClassificationCursor; jobIds?: readonly string[]; limit?: number } = {},
): Promise<number> {
  const limit = opts.limit ?? 32;
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 32 ||
      (opts.cursor?.afterJobId && !uuid.test(opts.cursor.afterJobId)) ||
      (opts.jobIds && (!opts.jobIds.length || opts.jobIds.length > 32 || opts.jobIds.some(id => !uuid.test(id)))))
    throw new Error("Retained classification requires a bounded job scope");
  const page = await db.execute(sql`
    SELECT DISTINCT receipt.sim_job_id AS id
    FROM progressive_remote_evidence_receipts receipt
    WHERE NOT receipt.storage_only
      ${opts.cursor?.afterJobId ? sql`AND receipt.sim_job_id > ${opts.cursor.afterJobId}::uuid` : sql``}
      ${opts.jobIds ? sql`AND receipt.sim_job_id IN (${sql.join(opts.jobIds.map(id => sql`${id}::uuid`), sql`, `)})` : sql``}
      AND EXISTS (
        SELECT 1 FROM result_attempts attempt
        WHERE attempt.id = receipt.result_attempt_id AND attempt.status = 'done' AND attempt.valid_for_polar
          AND NOT EXISTS (SELECT 1 FROM result_classifications classification
            WHERE ${settledClassification})
      )
    ORDER BY receipt.sim_job_id LIMIT ${limit}
  `);
  if (!page.length) {
    if (opts.cursor) delete opts.cursor.afterJobId;
    return 0;
  }
  const candidates = await db.execute(sql`
    SELECT job.id, job.airfoil_id, job.simulation_preset_revision_id
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
    JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = job.id
      AND stopped.engine_job_id = job.engine_job_id
    JOIN progressive_generations generation
      ON generation.id::text = job.request_payload->'progressive'->>'generationId'
    JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
    JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
    JOIN progressive_remote_evidence_receipts receipt
      ON receipt.sim_job_id = job.id AND NOT receipt.storage_only
    JOIN result_attempts attempt ON attempt.id = receipt.result_attempt_id
    WHERE generation.status = 'active'
      AND job.id IN (${sql.join(page.map(row => sql`${row.id}::uuid`), sql`, `)})
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND campaign.status IN ('active', 'attention', 'paused')
      AND job.status IN ('ingesting', 'done', 'failed', 'cancelled')
      AND (job."ingestedAt" IS NULL OR (
        job.status IN ('done', 'failed', 'cancelled')
        AND attempt.regime = 'rans'
        AND (job.ingest_lease_expires_at <= clock_timestamp()
          OR (job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL))
        AND EXISTS (
          SELECT FROM progressive_cfd_evidence evidence
          JOIN progressive_cfd_attempts original ON original.token = evidence.attempt_token
            AND original.sim_job_id = job.id AND original.outcome IN ('complete', 'failed', 'cancelled')
          JOIN progressive_cfd_units unit ON unit.id = original.unit_id
          JOIN progressive_work work ON work.id = unit.work_id AND work.generation_id = generation.id
          JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
          JOIN polar_analysis_targets target ON target.id = work.target_id
          JOIN progressive_cfd_execution_recipes recipe ON recipe.id = original.execution_recipe_id
            AND recipe.source_revision_id = scope.revision_id AND recipe.execution_revision_id = attempt.simulation_preset_revision_id
          JOIN results cell ON cell.id = attempt.result_id
            AND cell.airfoil_id = attempt.airfoil_id AND cell.aoa_deg = attempt.aoa_deg
            AND cell.simulation_preset_revision_id = attempt.simulation_preset_revision_id
          WHERE evidence.result_attempt_id = attempt.id AND work.stage IN (2, 3)
            AND NOT generation.benchmark_only AND work.state IN ('pending', 'gap')
            AND unit.state IN ('pending', 'gap') AND unit.lease_token IS NULL
            AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
            AND attempt.airfoil_id = target.airfoil_id AND attempt.aoa_deg = unit.aoa_deg
            AND attempt.aoa_deg = ANY(scope.angles)
            AND cell.status = 'pending' AND cell.current_result_attempt_id IS NULL AND cell.sim_job_id IS NULL
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id = unit.id
              AND (newer.started_at, newer.token) > (original.started_at, original.token))
        )
      ))
      AND attempt.status = 'done'
      AND attempt.valid_for_polar
      -- A stop notification can beat archive delivery. Do not let this
      -- independent lane classify a pilot on the point receipt alone.
      AND CASE
        WHEN job.request_payload#>'{engineRequest,solver}' ? 'fast_finite_d_version'
          OR dispatch.envelope#>'{request,solver}' ? 'fast_finite_d_version'
        THEN attempt.sim_job_id=job.id AND dispatch.envelope->'request'=job.request_payload->'engineRequest'
          AND ${fastFiniteDArchivedHoldSql(sql`attempt`)}
        WHEN job.request_payload#>'{engineRequest,solver}' ? 'fast_rho_tail_version'
          OR dispatch.envelope#>'{request,solver}' ? 'fast_rho_tail_version'
        THEN attempt.sim_job_id=job.id AND dispatch.envelope->'request'=job.request_payload->'engineRequest'
          AND ${fastRhoTailArchivedHoldSql(sql`attempt`)}
        WHEN job.request_payload#>'{engineRequest,solver}' ? 'fast_gas_selector_version'
          OR dispatch.envelope#>'{request,solver}' ? 'fast_gas_selector_version'
        THEN attempt.sim_job_id=job.id AND dispatch.envelope->'request'=job.request_payload->'engineRequest'
          AND ${fastGasSelectorArchivedHoldSql(sql`attempt`)}
        WHEN job.request_payload#>>'{engineRequest,mesh,mesher}'=${FAST_WAKE_MESHER_V1}
          OR dispatch.envelope#>>'{request,mesh,mesher}'=${FAST_WAKE_MESHER_V1}
        THEN attempt.sim_job_id=job.id AND dispatch.envelope->'request'=job.request_payload->'engineRequest'
          AND ${fastWakeArchivedHoldSql(sql`attempt`)}
        ELSE true END
      AND NOT EXISTS (
        SELECT 1 FROM result_classifications classification
        WHERE ${settledClassification}
      )
    GROUP BY job.id, job.airfoil_id, job.simulation_preset_revision_id
    ORDER BY min(receipt.received_at), job.id
    LIMIT 32
  `);
  let classified = 0;
  for (const candidate of candidates) {
    try {
      const rows = await observeSweeperPhase("retained_classification_job", () =>
        refreshPolarClassificationsForJob(
          db,
          String(candidate.airfoil_id),
          String(candidate.simulation_preset_revision_id),
          String(candidate.id),
        ),
      );
      classified += rows.length;
    } catch (error) {
      // A database outage must retain the page for retry. Scientific/source
      // failures belong to one job and must not starve the rest of the page.
      if (opts.jobIds) throw error;
      reportJobFailure(String(candidate.id));
      if (databaseUnavailable(error)) throw error;
    }
  }
  if (opts.cursor) {
    if (page.length < limit) delete opts.cursor.afterJobId;
    else opts.cursor.afterJobId = String(page[page.length - 1].id);
  }
  return classified;
}

/** Separate from progress, admission and fitting. At most 32 wake hints are
 * handled per turn and a full fallback page continues without a two-minute gap. */
export async function runRetainedProgressiveClassificationService(
  db: DB,
  notifications: Pick<Sql, "listen">,
  signal: AbortSignal,
  report: (receipt: Record<string, unknown>) => void = receipt => console.log(JSON.stringify(receipt)),
): Promise<void> {
  const pending = new Set<string>();
  const cursor: RetainedProgressiveClassificationCursor = {};
  let nextFallback = 0;
  const listener: Pick<Sql, "listen"> = {
    listen: (channel, onnotify, onlisten) => notifications.listen(channel, payload => {
      if (JOB_UUID.test(payload) && pending.size < MAX_PENDING_CLASSIFICATION_JOBS) pending.add(payload);
      onnotify(payload);
    }, onlisten),
  };
  await runNotificationDrain(listener, RETAINED_CLASSIFICATION_CHANNEL, signal, {
    drain: async () => {
      let classified = 0;
      for (const jobId of [...pending].slice(0, 32)) {
        if (signal.aborted) return false;
        // A later wake for this same job must survive a refresh already in
        // flight (for example, another receipt committed during its read).
        pending.delete(jobId);
        try {
          classified += await classifyRetainedProgressiveEvidence(db, { jobIds: [jobId] });
        } catch (error) {
          reportJobFailure(jobId);
          if (databaseUnavailable(error)) {
            if (pending.size < MAX_PENDING_CLASSIFICATION_JOBS) pending.add(jobId);
            throw error;
          }
        }
      }
      if (!signal.aborted && Date.now() >= nextFallback) {
        classified += await classifyRetainedProgressiveEvidence(db, { cursor });
        nextFallback = cursor.afterJobId ? 0 : Date.now() + CLASSIFICATION_FALLBACK_INTERVAL_MS;
      }
      if (classified) report({ component: "progressive-terminal-evidence-classification", classified });
      return !signal.aborted && (pending.size > 0 || nextFallback === 0);
    },
    nextWakeAt: async () => new Date(nextFallback),
    reportError: () => report({ component: "progressive-terminal-evidence-classification",
      reason: "classification-pass-failed" }),
  });
}
