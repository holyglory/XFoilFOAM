import { randomUUID } from "node:crypto";
import {
  reconcileProgressiveGenerationRequest,
  initializeProgressiveCfdWork,
  advanceProgressiveCfdStages,
  recoverUnboundProgressiveCfdLeases,
  recoverInactiveProgressiveRemoteGaps,
  retryTerminalProgressiveNoEvidenceGaps,
  settleSpentProgressiveMaterialGaps,
  refreshPolarClassificationsForJob,
  invalidateProgressiveFitPolicy,
  type DB,
  type Sql,
} from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { effectiveProgressiveStageSql } from "@aerodb/db/progressive-execution-policy";
import { reconcileAcceptedProgressiveCfdEvidence } from "@aerodb/db/progressive-cfd-reuse";
import { runProgressiveBaselineBatch } from "./progressive-baselines";
import { requeueExpiredProgressiveDeliveries } from "./progressive-expired-evidence-retry";
import {
  PROGRESSIVE_FIT_POLICY_ID,
  runProgressiveFitBatch,
} from "./progressive-fitting";
import { runProgressiveFitBatches } from "./progressive-fit-concurrency";

const PROGRESSIVE_MAINTENANCE_INTERVAL_MS = 120_000;

function configuredNeuralFoilConcurrency(env: NodeJS.ProcessEnv = process.env) {
  const raw =
    env.AIRFOILFOAM_NEURALFOIL_CONCURRENCY ??
    env.AIRFOILFOAM_WORKER_CPU_BUDGET ??
    "1";
  const value = Number(raw);
  return Number.isSafeInteger(value) && value > 0 ? value : 1;
}

function configuredProgressiveFitConcurrency(
  env: NodeJS.ProcessEnv = process.env,
) {
  const raw =
    env.AIRFOILFOAM_PROGRESSIVE_FIT_CONCURRENCY ??
    env.AIRFOILFOAM_WORKER_CPU_BUDGET ??
    "1";
  const value = Number(raw);
  return Number.isSafeInteger(value) && value > 0 ? Math.min(value, 16) : 1;
}

export interface RetainedProgressiveClassificationCursor {
  afterJobId?: string;
}

/** Rotate over job keys before inspecting evidence. A blocked or unrelated
 * prefix must not starve already-ingested, unselected precise RANS evidence. */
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
    SELECT dispatch.sim_job_id AS id FROM progressive_remote_dispatches dispatch
    WHERE true
      ${opts.cursor?.afterJobId ? sql`AND dispatch.sim_job_id > ${opts.cursor.afterJobId}::uuid` : sql``}
      ${opts.jobIds ? sql`AND dispatch.sim_job_id IN (${sql.join(opts.jobIds.map(id => sql`${id}::uuid`), sql`, `)})` : sql``}
    ORDER BY dispatch.sim_job_id LIMIT ${limit}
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
          WHERE evidence.result_attempt_id = attempt.id AND work.stage = 3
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
      AND NOT EXISTS (
        SELECT 1 FROM result_classifications classification
        WHERE classification.result_attempt_id = attempt.id
      )
    GROUP BY job.id, job.airfoil_id, job.simulation_preset_revision_id
    ORDER BY min(receipt.received_at), job.id
    LIMIT 32
  `);
  let classified = 0;
  for (const candidate of candidates) {
    const rows = await refreshPolarClassificationsForJob(
      db,
      String(candidate.airfoil_id),
      String(candidate.simulation_preset_revision_id),
      String(candidate.id),
    );
    classified += rows.length;
  }
  if (opts.cursor) {
    if (page.length < limit) delete opts.cursor.afterJobId;
    else opts.cursor.afterJobId = String(page[page.length - 1].id);
  }
  return classified;
}

export async function runProgressiveBaselineService(
  db: DB,
  notifications: Pick<Sql, "listen">,
  engine: Pick<EngineClient, "predictNeuralFoil" | "fitProgressivePolar">,
  signal: AbortSignal,
  report: (receipt: Record<string, unknown>) => void = (receipt) =>
    console.log(JSON.stringify(receipt)),
): Promise<void> {
  const owner = `neuralfoil-${randomUUID()}`;
  let pending = true;
  let policyReconciled = false;
  let cfdFitTurn = true;
  let wake: (() => void) | null = null;
  let deadline: ReturnType<typeof setTimeout> | null = null;
  let maintenanceTimer: ReturnType<typeof setTimeout> | null = null;
  let maintenancePage: Promise<void> | undefined;
  let nextMaintenance = Infinity;
  let maintenanceDue = true;
  let contentionDelay = 2_000;
  let afterMaterialCampaign: string | undefined;
  const classificationCursor: RetainedProgressiveClassificationCursor = {};
  const notify = () => {
    pending = true;
    wake?.();
  };
  const scheduleMaintenance = () => {
    if (nextMaintenance === Infinity) nextMaintenance = Date.now() + PROGRESSIVE_MAINTENANCE_INTERVAL_MS;
  };
  // Use the service's existing maintenance timer for both roles. A full page
  // can continue while unrelated fitting or archive reads are still pending.
  const maintain = async () => {
    if (signal.aborted) return;
    let pageDelay = PROGRESSIVE_MAINTENANCE_INTERVAL_MS;
    try {
      const page = await settleSpentProgressiveMaterialGaps(db, afterMaterialCampaign);
      afterMaterialCampaign = page.continueAfter;
      if (page.settled) {
        report({ component: "progressive-spent-material-gaps", settled: page.settled });
        // Every positive page gets one confirming pass, including the last
        // partial page of a campaign when another campaign may still be ready.
        pageDelay = 1_000;
        contentionDelay = 2_000;
      } else if (page.busy) {
        pageDelay = contentionDelay;
        contentionDelay = Math.min(30_000, contentionDelay * 2);
      } else {
        if (page.continueAfter) pageDelay = 1_000;
        contentionDelay = 2_000;
      }
    } catch (error) {
      report({ component: "progressive-spent-material-gaps", error: String(error) });
      pageDelay = 30_000;
    }
    if (signal.aborted) return;
    const now = Date.now();
    if (now >= nextMaintenance) {
      nextMaintenance = Infinity;
      maintenanceDue = true;
      notify();
    }
    maintenanceTimer = setTimeout(() => { maintenancePage = maintain(); },
      Math.min(pageDelay, nextMaintenance - now));
    maintenanceTimer.unref();
  };
  signal.addEventListener("abort", notify);
  let unlisten: (() => Promise<void>) | null = null;
  try {
    const subscription = await notifications.listen(
      "progressive_work_changed",
      notify,
      notify,
    );
    unlisten = () => subscription.unlisten();
    await maintain();
    while (!signal.aborted) {
      if (!pending)
        await new Promise<void>((resolve) => {
          wake = resolve;
          if (pending || signal.aborted) resolve();
        });
      wake = null;
      pending = false;
      if (deadline) clearTimeout(deadline);
      deadline = null;
      if (signal.aborted) break;
      try {
        let runMaintenance = maintenanceDue;
        maintenanceDue = false;
        const [settings] = (await db.execute(sql`
          SELECT state.enabled, coalesce((SELECT remote_solver_enabled FROM sync_api_settings LIMIT 1), false) AS remote
          FROM sweeper_state state WHERE state.id = 1
        `)) as unknown as Array<{ enabled: boolean; remote: boolean }>;
        const scope = await reconcileProgressiveGenerationRequest(db);
        if (scope) {
          pending = true;
          runMaintenance = true;
          report({ component: "progressive-scope", ...scope });
        }
        const cfdUnits = runMaintenance
          ? await initializeProgressiveCfdWork(db)
          : 0;
        if (cfdUnits) {
          pending = true;
          report({ component: "progressive-cfd-scope", units: cfdUnits });
        }
        const reusedCfd = runMaintenance
          ? await reconcileAcceptedProgressiveCfdEvidence(db)
          : 0;
        if (reusedCfd) {
          pending = true;
          report({ component: "progressive-cfd-reuse", reused: reusedCfd });
        }
        const recovery = runMaintenance
          ? await recoverUnboundProgressiveCfdLeases(db)
          : { retried: 0, gaps: 0 };
        if (recovery.retried || recovery.gaps) {
          pending = true;
          report({
            component: "progressive-cfd-unbound-recovery",
            ...recovery,
          });
        }
        const inactiveRemoteGaps = runMaintenance
          ? await recoverInactiveProgressiveRemoteGaps(db)
          : 0;
        if (inactiveRemoteGaps) {
          pending = true;
          report({
            component: "progressive-inactive-remote-recovery",
            retried: inactiveRemoteGaps,
          });
        }
        const terminalNoEvidenceGaps = runMaintenance
          ? await retryTerminalProgressiveNoEvidenceGaps(db)
          : 0;
        if (terminalNoEvidenceGaps) {
          pending = true;
          report({
            component: "progressive-terminal-no-evidence-recovery",
            retried: terminalNoEvidenceGaps,
          });
        }
        const retainedClassifications = runMaintenance
          ? await classifyRetainedProgressiveEvidence(db, { cursor: classificationCursor })
          : 0;
        if (retainedClassifications) {
          pending = true;
          report({
            component: "progressive-terminal-evidence-classification",
            classified: retainedClassifications,
          });
        }
        if (settings?.remote) {
          if (runMaintenance) {
            const count = await requeueExpiredProgressiveDeliveries(db);
            if (count) report({ component: "progressive-expired-evidence-retry", requeued: count });
          }
          continue;
        }
        if (!settings?.enabled || signal.aborted) continue;
        if (!policyReconciled) {
          const invalidated = await invalidateProgressiveFitPolicy(
            db,
            PROGRESSIVE_FIT_POLICY_ID,
            { preserveCurrent: false },
          );
          policyReconciled = true;
          if (invalidated)
            report({ component: "progressive-fit-policy", invalidated });
        }
        const baselineBatches = await Promise.all(
          Array.from({ length: configuredNeuralFoilConcurrency() }, () =>
            runProgressiveBaselineBatch(db, engine, owner, {
              requireSweeperEnabled: true,
            }),
          ),
        );
        const batch = baselineBatches.reduce(
          (summary, current) => ({
            claimed: summary.claimed + current.claimed,
            stored: summary.stored + current.stored,
            reused: summary.reused + current.reused,
            errors: [...summary.errors, ...current.errors],
          }),
          { claimed: 0, stored: 0, reused: 0, errors: [] as string[] },
        );
        if (batch.claimed) {
          pending = true;
          report({ component: "progressive-baseline", ...batch });
        }
        if (signal.aborted) break;
        let fitting = await runProgressiveFitBatches(
          configuredProgressiveFitConcurrency(),
          () =>
            runProgressiveFitBatch(db, engine, owner, {
              requireCfdEvidence: cfdFitTurn,
              currentCampaignEvidenceOnly: cfdFitTurn,
              requireSweeperEnabled: true,
            }),
        );
        if (!fitting.claimed && cfdFitTurn && !signal.aborted)
          fitting = await runProgressiveFitBatches(
            configuredProgressiveFitConcurrency(),
            () =>
              runProgressiveFitBatch(db, engine, owner, {
                requireCfdEvidence: false,
                requireSweeperEnabled: true,
              }),
          );
        if (fitting.claimed) {
          cfdFitTurn = !cfdFitTurn;
          pending = true;
          report({ component: "progressive-fitting", ...fitting });
        }
        const stages = runMaintenance
          ? await advanceProgressiveCfdStages(db)
          : { admitted: 0, closed: 0, waiting: 0, campaignsCompleted: 0 };
        if (stages.admitted || stages.closed || stages.campaignsCompleted) {
          pending = true;
          report({ component: "progressive-cfd-stages", ...stages });
        }
        if (!pending) {
          const [expiry] = (await db.execute(sql`
            SELECT min(expiry.at) AS at FROM (
            SELECT work.lease_until AS at FROM progressive_work work
            JOIN progressive_generations generation ON generation.id = work.generation_id
            JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
            JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
            WHERE work.stage = 1 AND work.state = 'leased' AND generation.stage = 1
              AND generation.status = 'active' AND campaign.status IN ('active', 'attention')
            UNION ALL SELECT fit.lease_until AS at FROM progressive_polar_fit_work fit
              JOIN neuralfoil_predictions prediction ON prediction.id = fit.prediction_id
              JOIN calculation_epochs epoch ON epoch.id = prediction.epoch_id AND epoch.current
              WHERE fit.state = 'leased'
            UNION ALL SELECT unit.lease_until AS at FROM progressive_cfd_units unit
              JOIN progressive_work work ON work.id = unit.work_id
              JOIN progressive_generations generation ON generation.id = work.generation_id
              JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
              JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
              JOIN progressive_cfd_attempts attempt ON attempt.token = unit.lease_token AND attempt.unit_id = unit.id
              WHERE unit.state = 'leased' AND attempt.outcome = 'running' AND attempt.sim_job_id IS NULL
                AND generation.status = 'active' AND ${effectiveProgressiveStageSql()} = work.stage AND work.state = 'pending'
                AND generation.plan_revision_id = campaign.current_plan_revision_id
                AND campaign.status IN ('active', 'attention', 'paused')
            ) expiry
          `)) as unknown as Array<{ at: Date | null }>;
          if (expiry?.at)
            deadline = setTimeout(
              notify,
              Math.max(0, new Date(expiry.at).getTime() - Date.now()),
            );
        }
        scheduleMaintenance();
      } catch (error) {
        report({ component: "progressive-baseline", error: String(error) });
        scheduleMaintenance();
      }
    }
  } finally {
    signal.removeEventListener("abort", notify);
    if (deadline) clearTimeout(deadline);
    if (maintenanceTimer) clearTimeout(maintenanceTimer);
    await maintenancePage;
    await unlisten?.();
  }
}
