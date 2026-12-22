import { randomUUID } from "node:crypto";
import { runRetainedProgressiveClassificationService } from "./progressive-retained-classification";
import { runProgressivePublicationRecheckService } from "./progressive-publication-recheck";
import {
  reconcileProgressiveGenerationRequest,
  initializeProgressiveCfdWork,
  advanceProgressiveCfdStages,
  recoverUnboundProgressiveCfdLeases,
  recoverInactiveProgressiveRemoteGaps,
  retryTerminalProgressiveNoEvidenceGaps,
  settleSpentProgressiveMaterialGaps,
  invalidateProgressiveFitPolicy,
  type DB,
  type Sql,
} from "@aerodb/db";
import type { EngineClient } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { effectiveProgressiveStageSql } from "@aerodb/db/progressive-execution-policy";
import { reconcileAcceptedProgressiveCfdEvidence } from "@aerodb/db/progressive-cfd-reuse";
import { refreshFastPassTargets } from "@aerodb/db/progressive-fast-pass-planner";
import { processDiagnosticRetryReviews } from "@aerodb/db/progressive-diagnostic-retry-reviews";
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

export { classifyRetainedProgressiveEvidence, type RetainedProgressiveClassificationCursor }
  from "./progressive-retained-classification";

/** All lanes share shutdown; proof repair and classification never block fitting or admission. */
export async function runProgressiveBaselineService(
  db: DB,
  notifications: Pick<Sql, "listen">,
  engine: Pick<EngineClient, "predictNeuralFoil" | "fitProgressivePolar">,
  signal: AbortSignal,
  report: (receipt: Record<string, unknown>) => void = receipt => console.log(JSON.stringify(receipt)),
): Promise<void> {
  const owner = new AbortController();
  const stop = () => owner.abort();
  signal.addEventListener("abort", stop);
  if (signal.aborted) stop();
  const lanes = [
    runRetainedProgressiveClassificationService(db, notifications, owner.signal, report),
    runProgressivePublicationRecheckService(db, notifications, owner.signal, report),
    runProgressiveBaselineWork(db, notifications, engine, owner.signal, report),
  ];
  try {
    await Promise.all(lanes);
  } finally {
    owner.abort();
    signal.removeEventListener("abort", stop);
    await Promise.allSettled(lanes);
  }
}

async function runProgressiveBaselineWork(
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
  let fastStageDue: boolean = false;
  let remoteExpiryDue = false;
  let nextRemoteExpiry = Infinity;
  let remoteWorker = false;
  let initialForegroundPass = true;
  let contentionDelay = 2_000;
  let afterMaterialCampaign: string | undefined;
  let diagnosticRetryAfter = 0;
  const notify = () => {
    pending = true;
    wake?.();
  };
  const scheduleMaintenance = () => {
    if (nextMaintenance === Infinity) nextMaintenance = Date.now() + PROGRESSIVE_MAINTENANCE_INTERVAL_MS;
  };
  const scheduleRemoteExpiry = () => {
    if (nextRemoteExpiry === Infinity) nextRemoteExpiry = Date.now() + PROGRESSIVE_MAINTENANCE_INTERVAL_MS;
  };
  // Use the service's existing maintenance timer for both roles. A full page
  // can continue while unrelated fitting or archive reads are still pending.
  const maintain = async () => {
    if (signal.aborted) return;
    let pageDelay = PROGRESSIVE_MAINTENANCE_INTERVAL_MS;
    try {
      // Both operations must finish before the next page or shutdown. A
      // failed review must not discard an independently committed spent page.
      const [pageResult, reviewResult] = await Promise.allSettled([
        settleSpentProgressiveMaterialGaps(db, afterMaterialCampaign),
        Date.now() >= diagnosticRetryAfter ? processDiagnosticRetryReviews(db) : Promise.resolve(null),
      ]);
      if (reviewResult.status === "rejected") {
        diagnosticRetryAfter = Date.now() + 30_000;
        report({ component: "progressive-diagnostic-retry-reviews", error: String(reviewResult.reason) });
      } else if (reviewResult.value) {
        diagnosticRetryAfter = 0;
        if (reviewResult.value.inspected) {
          report({ component: "progressive-diagnostic-retry-reviews", ...reviewResult.value });
          pageDelay = 1_000;
        }
      }
      if (pageResult.status === "rejected") throw pageResult.reason;
      const page = pageResult.value;
      afterMaterialCampaign = page.continueAfter;
      if (page.settled) {
        report({ component: "progressive-spent-material-gaps", settled: page.settled });
        // Every positive page gets one confirming pass, including the last
        // partial page of a campaign when another campaign may still be ready.
        pageDelay = 1_000;
        contentionDelay = 2_000;
      } else if (page.busy) {
        pageDelay = Math.min(pageDelay,contentionDelay);
        contentionDelay = Math.min(30_000, contentionDelay * 2);
      } else {
        if (page.continueAfter) pageDelay = 1_000;
        contentionDelay = 2_000;
      }
      // Only shorten an idle scan for a review retry. Productive pages and
      // admission contention retain their existing continuation delays.
      if (diagnosticRetryAfter && !page.settled && !page.busy && !page.continueAfter) {
        pageDelay = Math.min(pageDelay, Math.max(0, diagnosticRetryAfter - Date.now()));
      }
    } catch (error) {
      report({ component: "progressive-spent-material-gaps", error: String(error) });
      pageDelay = 30_000;
    }
    if (signal.aborted) return;
    const now = Date.now();
    let wake = false;
    if (now >= nextMaintenance) {
      nextMaintenance = Infinity;
      maintenanceDue = true;
      wake = true;
    }
    if (remoteWorker && now >= nextRemoteExpiry) {
      nextRemoteExpiry = Infinity;
      remoteExpiryDue = true;
      wake = true;
    }
    if (wake) notify();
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
          SELECT state.enabled, coalesce((SELECT remote_solver_enabled FROM sync_api_settings LIMIT 1), false) AS remote,
            (SELECT id FROM calculation_epochs WHERE current AND EXISTS
              (SELECT FROM campaign_fast_pass_policies)) AS fast_epoch
          FROM sweeper_state state WHERE state.id = 1
        `)) as unknown as Array<{ enabled: boolean; remote: boolean; fast_epoch: string | null }>;
        remoteWorker = Boolean(settings?.remote);
        const firstForegroundPass = initialForegroundPass;
        initialForegroundPass = false;
        // A periodic remote wake only requeues expired delivery pages. Keep
        // the foreground campaign and recovery reads on their existing lane.
        if (settings?.remote && remoteExpiryDue && !firstForegroundPass) {
          remoteExpiryDue = false;
          const count = await requeueExpiredProgressiveDeliveries(db);
          if (count) report({ component: "progressive-expired-evidence-retry", requeued: count });
          scheduleRemoteExpiry();
          continue;
        }
        if (!settings?.remote) {
          remoteExpiryDue = false;
          nextRemoteExpiry = Infinity;
        }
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
        if (settings?.remote) {
          if (firstForegroundPass) {
            remoteExpiryDue = false;
            const count = await requeueExpiredProgressiveDeliveries(db);
            if (count) report({ component: "progressive-expired-evidence-retry", requeued: count });
          }
          scheduleRemoteExpiry();
          continue;
        }
        if (!settings?.enabled || signal.aborted) continue;
        // One independently committed planner page per foreground turn. A
        // productive page wakes its successor without rerunning all recovery
        // scans. The empty confirmation pass checks for a newly settled cohort.
        const refreshed = settings.fast_epoch
          ? await refreshFastPassTargets(db, settings.fast_epoch)
          : 0;
        if (refreshed > 0) {
          pending = true;
          fastStageDue = true;
          report({ component: "progressive-fast-passes", targets: refreshed });
        }
        if (signal.aborted) break;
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
        const settleFast: boolean = fastStageDue && !refreshed;
        const stages: Awaited<ReturnType<typeof advanceProgressiveCfdStages>> = runMaintenance || settleFast
          ? await advanceProgressiveCfdStages(db)
          : { admitted: 0, closed: 0, waiting: 0, campaignsCompleted: 0 };
        if (runMaintenance || settleFast)
          fastStageDue = Boolean(settings.fast_epoch && (refreshed || stages.closed));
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
        if (remoteWorker) scheduleRemoteExpiry();
        else scheduleMaintenance();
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
