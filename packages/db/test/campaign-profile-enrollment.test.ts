import { verifySpentMaterialPages } from "../test-support/spent-material-pages";
import { createHash, randomUUID } from "node:crypto";
import {
  adoptProgressiveSubsonicPriority,
  progressiveAdmissionFrontierSql,
  progressiveTargetCohortSql,
} from "../src/progressive-execution-policy";
import { authorizeProgressiveRemoteStart } from "../src/progressive-remote-start";
import { readProgressiveRemoteContinuation } from "../src/progressive-remote-continuation";
import { solverGeometryCompatibility } from "../src/solver-evidence-geometry";
import { claimSimJobCancellation } from "../src/job-lifecycle";
import { releaseResultClaimsForJob } from "../src/result-claim-lifecycle";
import { loadDiskAdmissionExposure } from "../../../apps/sweeper/src/disk-admission";
import {
  localPredictionRepairEngines,
  trustedRepairGeometry,
} from "./prediction-repair-live-fixture";
import { repairMissingPredictions } from "../../../apps/sweeper/src/repair-missing-predictions";
import {
  claimMissingPredictionRepair,
  failPredictionRepair,
  storeRepairedPrediction,
} from "../src/progressive-prediction-repair";
import { acknowledgeLatestProgressiveRemoteStop } from "../../../apps/sweeper/src/progressive-remote-stop-receipt";
import {
  adoptProgressivePreciseSelectionPolicy,
  adoptProgressiveWallPolicy,
  previewProgressivePreciseSelectionPolicy,
  reuseAcceptedProgressiveCfdEvidence,
  reusePreviousBaselines,
} from "../src/progressive-recipe-adoption";
import { adoptProgressiveNumerics2, prepareSourcePreservingDefaults } from "../src/progressive-numerics-transition";
import { OPENCFD_2606_SOLVER_IMPLEMENTATION_ID, OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID, OPENCFD_2606_EXECUTION_POOL_ID, OPENCFD_2606_NUMERICS2_EXECUTION_POOL_ID } from "../src/solver-implementations";
import { adoptProgressiveLocalTimeStepPolicy, inheritLocalStepPolicy } from "../src/campaign-local-step-policy";
import { progressiveRemoteActivePromiseCount } from "../src/progressive-remote-dispatch";
import { execFileSync, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import {
  deriveFlowConditionState,
  evaluateGasState,
  materialPhysicsValues,
  parseCoordinates,
  PROGRESSIVE_COMPUTE_POLICY,
  PRECISE_SOLVER_SELECTION_POLICY,
} from "@aerodb/core";
import { sourceAirModel } from "../../core/test/fixtures/source-air-model";
import { progressivePredictionFixture as predictionFixture } from "../test-support/progressive-prediction";
import { buildPolarRequest, REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION } from "../../../apps/sweeper/src/build-request";
import { progressiveRecipes } from "../src/progressive-materialization";
import { delimiter, dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { and, eq, inArray, sql, SQL, StringChunk } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import * as progressiveCampaigns from "../src/progressive-campaigns";
import { migrate } from "drizzle-orm/postgres-js/migrator";
import postgres from "postgres";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { EngineClient, EngineError } from "../../engine-client/src/client";
import type { EngineExecutionStopProof, JobResult, PolarRequest } from "../../engine-client/src/types";
import type { SteadyHistory } from "../../engine-client/src/fidelity";
import {
  acknowledgeProgressiveCfdExecutionStop,
  settleProgressiveCfdExecution,
} from "../src/progressive-cfd-settlement";
import {
  progressiveMaterialDomainRecipe,
  progressiveUnsteadyRecipe,
  recordProgressiveCfdMaterialDomainRecoveryPlans,
  recordProgressiveCfdRecoveryPlans,
  supersedeProgressivePriorEvidence,
  progressiveParentRevisionIds,
} from "../src/progressive-cfd-numerical-recovery";
import type {
  ProgressivePolarFitRequest,
  ProgressivePolarFitResponse,
  ProgressiveCoefficientVector,
} from "../../engine-client/src/progressive-polar";
import {
  claimProgressivePolarFit,
  failProgressivePolarFit,
  storeProgressivePolarFit,
  invalidateProgressiveFitPolicy,
  type ProgressiveFitLease,
} from "../src/progressive-polar-cache";
import { runProgressiveBaselineBatch } from "../../../apps/sweeper/src/progressive-baselines";
import { runProgressiveBaselineService } from "../../../apps/sweeper/src/progressive-service";
import { composeProgressiveCfdJob } from "../../../apps/sweeper/src/progressive-cfd-jobs";
import { verifyProgressiveClaimDeferral } from "./progressive-claim-deferral-fixture";
import { admitProgressiveCfdBatch } from "../../../apps/sweeper/src/progressive-admission";
import { reconcileProgressiveExecutions } from "../../../apps/sweeper/src/progressive-execution";
import {
  activeReconcileCandidates,
  pollActiveReconcileJob,
  prioritizeActiveReconcileJobs,
  reconcileProgressiveCfdJob,
  reconcile,
  resetOrphans,
} from "../../../apps/sweeper/src/reconcile";
import { recoverProgressiveSubmissions } from "../../../apps/sweeper/src/progressive-submission";
import {
  prepareProgressiveRemoteDispatch,
  prepareProgressiveRemoteFleet,
} from "../../../apps/sweeper/src/progressive-remote-admission";
import {
  applyProgressiveRemoteProgress,
  reconcileProgressiveRemoteProgress,
} from "../../../apps/sweeper/src/progressive-remote-progress";
import { storeProgressiveRemoteReport } from "../src/progressive-remote-reports";
import { settleProgressiveRemoteJob } from "../../../apps/sweeper/src/progressive-remote-settlement";
import { verifyRepeatedProgress } from "./progressive-repeated-progress-fixture";
import { verifyProgressiveWorkerReportDelivery } from "./progressive-worker-report-fixture";
import { verifyProgressiveAcceptedArchiveReplay } from "./progressive-accepted-archive-fixture";
import { verifyProgressiveRemoteReportInventory } from "./progressive-remote-inventory-fixture";
import { verifyProgressiveRemoteStart } from "./progressive-remote-start-fixture";
import { verifyRegisteredPreciseCompletion, verifyRegisteredShortWork } from "./registered-short-work-window-fixture";
import { verifyHistoricalWorkerCutover } from "./progressive-historical-cutover-fixture";
import { periodicPoint } from "../test-support/periodic-urans-point";
import { verifyProgressiveWorkerJobMirror } from "./progressive-worker-job-fixture";
import { verifyExpiredProgressiveIntake } from "./progressive-expired-intake-fixture";
import {
  progressiveRemoteEvidenceResult,
  verifyProgressiveRemoteEvidenceSource,
} from "./progressive-remote-evidence-fixture";
import type { ProgressiveRemoteReport } from "../src/progressive-remote-report";
import {
  sealProgressiveRemoteExecution,
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "../src/progressive-remote-execution";
import { advanceProgressiveCfdStages } from "../src/progressive-cfd-stages";
import {
  recoverInactiveProgressiveRemoteGaps,
  recoverTerminalProgressiveNoEvidenceGaps,
  recoverUnboundProgressiveCfdLeases,
} from "../src/progressive-cfd-recovery";
import { acquireProgressiveAdmissionLock } from "../src/progressive-admission-lock";
import { requeueProgressiveCompletionRetries } from "../src/progressive-completion-retry";
import {
  AmbiguousRansRetryRefused,
  retryWithdrawnAmbiguousRans,
  type AmbiguousRansRetrySelection,
  type CorrectedRansEngineVerification,
} from "../src/progressive-ambiguous-rans-retry";
import { recoverStaleProgressiveRemoteDispatches } from "../src/progressive-remote-stale-recovery";
import { recoverProgressiveIngestionOwnership } from "../src/progressive-ingestion-ownership-recovery";
import {
  buildProgressiveFitRequest,
  PROGRESSIVE_FIT_POLICY_ID,
  runProgressiveFitBatch,
} from "../../../apps/sweeper/src/progressive-fitting";
import { claimAoas } from "../../../apps/sweeper/src/claim";
import {
  submitPendingJobWithLifecycleGuard,
  solverQueuePressure,
} from "../../../apps/sweeper/src/submit-lifecycle";
import {
  solverCpuReservationSql,
  solverCpuReservedJobIdsSql,
} from "../src/solver-reservations";
import { claimJobForIngest } from "../../../apps/sweeper/src/ingest-lease";
import { materializeProgressiveCfdExecution } from "../src/progressive-cfd-execution";
import {
  assertProgressiveCfdEvidenceJob,
  recordProgressiveCfdEvidence,
  recordProgressiveCfdRuntimeProgress,
} from "../src/progressive-cfd-evidence";
import { recoverProgressiveStorageOnlyEvidence } from "../src/progressive-storage-evidence-recovery";
import { registerVerifiedBrokeredEvidenceArchive } from "../src/brokered-evidence-archive";
import { readProgressiveEvidenceCustodyReceipt } from "../src/progressive-evidence-custody";
import {
  progressiveArchiveManifestBytes,
  progressiveArchiveManifestSha256,
  progressiveArchiveMembers,
} from "./progressive-archive-data";
import { solverEvidenceArtifacts, syncBrokeredEvidenceUploads } from "../src/schema";
import { recordProgressiveRemoteEvidenceReceipt } from "../src/progressive-remote-evidence-receipts";
import { progressiveRemotePointProjection } from "../src/progressive-remote-point-projection";
import { resolveProgressiveReportedPoint, validateProgressiveRemoteReport } from "../src/progressive-remote-report";
import {
  materializeProgressiveCampaignScope,
  reconcileProgressiveGenerationRequest,
} from "../src/progressive-materialization";
import { publicProgressivePolars } from "../src/progressive-public";
import {
  initializeProgressiveCfdWork,
  claimProgressiveCfdUnit,
  PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT,
  PROGRESSIVE_CFD_COMPLETION_EXACT_LIMIT,
  claimProgressiveCfdBatch,
  progressiveCfdBatchMaximum,
  PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE,
  heartbeatProgressiveCfdUnit,
  type ProgressiveCfdLease,
} from "../src/progressive-cfd";
import {
  admitProgressiveCfdBudgetExtension,
  recoverProgressiveFastBudgetExtensions,
} from "../src/progressive-cfd-budget-extension";
import { progressiveCfdOrdinaryAttemptCountSql } from "../src/progressive-attempt-budget";

import { createClient, type DB } from "../src/client";
import { databaseUrl } from "../src/env";
import {
  campaignAirfoilRows,
  campaignSummary,
  listCampaigns,
  listCampaignsFast,
  materializeCampaignLaunch,
  reconcileCampaignProfileEnrollment,
} from "../src/campaigns";
import { cleanupCampaignFixtures } from "../src/test-cleanup";
import {
  cleanupOwnedFixtureIds,
  fixtureCleanupLifecycle,
} from "../test-support/fixture-ownership";
import { simCampaignConditions } from "../src/schema";
import {
  bindProgressiveRemoteDispatch,
  clearHubWorkerPayloadFields,
  progressiveRemoteAdmissionReservedSlots,
  progressiveRemoteReservedSlots,
} from "../src/progressive-remote-dispatch";
import {
  createAnalysisTarget,
  analysisContentHash,
  canonicalAnalysisJson,
  progressiveComparisonConditionKey,
} from "../src/analysis-target";
import {
  ensureSimulationPresetRevision,
  physicsHashForSnapshot,
  methodCompatibilityHashForSnapshot,
  simulationSetupSignature,
  type SimulationSetupSnapshot,
} from "../src/simulation-setup";
import {
  claimProgressiveWork,
  failProgressiveWork,
  rotateCalculationEpoch,
  sealProgressiveGeneration,
  storeNeuralFoilPrediction,
  type ProgressiveLease,
  type SealedPolarTarget,
} from "../src/progressive-campaigns";
import {
  airfoils,
  boundaryProfiles,
  campaignProfileExpansions,
  categories,
  mediums,
  meshProfiles,
  outputProfiles,
  simCampaignAirfoils,
  simCampaignPoints,
  simCampaigns,
  simJobs,
  solverProfiles,
  simulationPresetRevisions,
  solverExecutionPools,
  sweeperState,
  syncSweepPromises,
  results,
  resultAttempts,
} from "../src/schema";

const workerMedia = await vi.hoisted(async () => {
  const { mkdtemp } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const previous = process.env.MEDIA_DIR;
  const directory = await mkdtemp(join(tmpdir(), "progressive-worker-media-"));
  process.env.MEDIA_DIR = directory;
  return { directory, previous };
});

const PREFIX = `enrollment-${process.pid}-${Date.now().toString(36)}`;
const DATABASE = `enrollment_${randomUUID().replaceAll("-", "")}`;
const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const maintenanceUrl = new URL(databaseUrl());
maintenanceUrl.pathname = "/postgres";
const targetUrl = new URL(databaseUrl());
const useCaseDatabase = process.env.CAMPAIGN_ENROLLMENT_CASE_DB === "1";
if (useCaseDatabase) {
  if (!/^\/dc2_case_[0-9a-f]{32}$/.test(targetUrl.pathname))
    throw new Error("Enrollment requires its assigned PostgreSQL case database");
} else targetUrl.pathname = `/${DATABASE}`;
const admin = postgres(maintenanceUrl.toString(), { max: 1 });
let client: ReturnType<typeof createClient>;
let db: DB;
let created = false;
let categoryId: string;
let originalId: string;
let excludedId: string;
let mediumId: string;
let numerics: {
  boundaryProfileId: string;
  meshProfileId: string;
  solverProfileId: string;
  outputProfileId: string;
};
const campaignIds: string[] = [];
const addedProfileIds: string[] = [];
let sequence = 0;
const points = [
  { x: 1, y: 0 },
  { x: 0.75, y: 0.05 },
  { x: 0.5, y: 0.08 },
  { x: 0.25, y: 0.06 },
  { x: 0, y: 0 },
  { x: 0.25, y: -0.02 },
  { x: 0.5, y: -0.03 },
  { x: 0.75, y: -0.02 },
  { x: 1, y: 0 },
];

describe("durable progressive scope requests", () => {
  it("numerical revision transition defaults protect old snapshots and select corrected numerics for a new campaign", async () => {
    const id = await campaign();
    const [source] = await db.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`);
    await expect(prepareSourcePreservingDefaults(db)).rejects.toThrow("Transition existing campaigns");
    const snapshots = await db.execute(sql`SELECT revision.id,revision.snapshot FROM sim_campaign_conditions condition
      JOIN simulation_preset_revisions revision ON revision.id=condition.simulation_preset_revision_id WHERE condition.campaign_id=${id}`);
    try {
      await adoptProgressiveNumerics2(db,id,String(source.current_plan_revision_id));
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await expect(prepareSourcePreservingDefaults(db)).rejects.toThrow("Pause new solver admissions");
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      expect((await prepareSourcePreservingDefaults(db)).profilesUpdated).toBeGreaterThan(0);
      expect((await prepareSourcePreservingDefaults(db)).profilesUpdated).toBe(0);
      const next = await campaign();
      const [scope] = await db.execute(sql`SELECT revision.solver_implementation_id FROM sim_campaign_conditions condition
        JOIN simulation_preset_revisions revision ON revision.id=condition.simulation_preset_revision_id WHERE condition.campaign_id=${next}`);
      expect(scope.solver_implementation_id).toBe(OPENCFD_2606_NUMERICS2_SOLVER_IMPLEMENTATION_ID);
      expect(await db.execute(sql`SELECT id,snapshot FROM simulation_preset_revisions WHERE id=${snapshots[0].id}`)).toEqual(snapshots);
    } finally {
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      await db.update(solverProfiles).set({solverImplementationId:OPENCFD_2606_SOLVER_IMPLEMENTATION_ID}).where(eq(solverProfiles.id,numerics.solverProfileId));
    }
  });

  it.each(["cancelled","archived"])("numerical revision transition upgrades %s campaigns only after explicit reactivation", async (status) => {
    const id=await campaign();
    await reconcileProgressiveGenerationRequest(db);
    const baseline=(await claim([1]))!;
    await storeNeuralFoilPrediction(db,baseline,predictionFixture(baseline));
    await db.update(simCampaigns).set({status}).where(eq(simCampaigns.id,id));
    await reconcileProgressiveGenerationRequest(db);
    const [source]=await db.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`);
    const pools=await db.select().from(solverExecutionPools).where(inArray(solverExecutionPools.id,[OPENCFD_2606_EXECUTION_POOL_ID,OPENCFD_2606_NUMERICS2_EXECUTION_POOL_ID]));
    try {
      await db.update(solverExecutionPools).set({enabled:false}).where(eq(solverExecutionPools.id,OPENCFD_2606_EXECUTION_POOL_ID));
      await db.update(solverExecutionPools).set({enabled:true}).where(eq(solverExecutionPools.id,OPENCFD_2606_NUMERICS2_EXECUTION_POOL_ID));
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      expect(await reconcileProgressiveGenerationRequest(db)).toBeNull();
      expect((await db.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`))[0]).toEqual(source);
      await db.update(simCampaigns).set({status:"active"}).where(eq(simCampaigns.id,id));
      const resumed=await reconcileProgressiveGenerationRequest(db);
      expect(resumed).toMatchObject({campaignId:id,error:null});
      const [current]=await db.execute(sql`SELECT current_condition_generation FROM sim_campaigns WHERE id=${id}`);
      expect(current.current_condition_generation).toBe(2);
      expect((await db.execute(sql`SELECT prediction_id FROM progressive_prediction_links link JOIN progressive_work work ON work.id=link.work_id WHERE work.generation_id=${resumed!.generationId}`))).toHaveLength(1);
    } finally {
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
      for(const pool of pools) await db.update(solverExecutionPools).set({enabled:pool.enabled}).where(eq(solverExecutionPools.id,pool.id));
    }
  });

  it.each(["active", "paused", "completed"])(
    "numerical revision transition preserves scope and predictions for %s campaigns",
    async (status) => {
      const id = await campaign("active", [32.173, 900]);
      const [sourcePlan] = await db.execute(
        sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
      );
      const planId = String(sourcePlan.current_plan_revision_id);
      const originalConditions = await db.execute(
        sql`SELECT id,simulation_preset_revision_id FROM sim_campaign_conditions WHERE campaign_id=${id} ORDER BY ord`,
      );
      const kept = originalConditions[1];
      await db.execute(
        sql`UPDATE sim_campaign_conditions SET status='kept' WHERE id=${kept.id}`,
      );
      await db.execute(
        sql`INSERT INTO campaign_condition_scopes(condition_id,angles,source_plan_revision_id) VALUES(${kept.id},ARRAY[-2,0]::float8[],${planId})`,
      );
      await db.execute(
        sql`UPDATE sim_campaign_points SET state='released' WHERE condition_id=${kept.id} AND aoa_deg=2`,
      );
      await adoptProgressiveLocalTimeStepPolicy(db, id, 0.35);
      const initial = (await reconcileProgressiveGenerationRequest(db))!;
      for (let index = 0; index < 2; index++) {
        const lease = (await claim([1]))!;
        await storeNeuralFoilPrediction(db, lease, predictionFixture(lease));
      }
      const previous =
        await db.execute(sql`SELECT scope.target_id,scope.angles,scope.recipes,revision.snapshot
      FROM progressive_generation_targets scope JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id
      WHERE generation_id=${initial.generationId} ORDER BY target_id`);
      const predictions =
        await db.execute(sql`SELECT prediction.* FROM neuralfoil_predictions prediction
      JOIN progressive_prediction_links link ON link.prediction_id=prediction.id
      JOIN progressive_work work ON work.id=link.work_id WHERE work.generation_id=${initial.generationId} ORDER BY prediction.id`);
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, id));
      const rollback = new Error("isolated numerical transition rollback");
      await expect(
        db.transaction(async (transaction) => {
          await adoptProgressiveNumerics2(
            transaction as unknown as DB,
            id,
            planId,
          );
          throw rollback;
        }),
      ).rejects.toBe(rollback);
      expect(
        (
          await db.execute(
            sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
          )
        )[0],
      ).toEqual(sourcePlan);
      const adopted = await adoptProgressiveNumerics2(db, id, planId);
      expect(adopted).toMatchObject({
        kind: "adopted",
        conditions: 2,
        points: 5,
        conditionGeneration: 2,
      });
      if (adopted.kind !== "adopted")
        throw new Error("Expected a real transition");
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      try {
        expect(await adoptProgressiveNumerics2(db, id, planId)).toMatchObject({
          kind: "replayed",
          planRevisionId: adopted.planRevisionId,
        });
      } finally {
        await db.execute(
          sql`UPDATE sweeper_state SET enabled=false WHERE id=1`,
        );
      }
      const [current] = await db.execute(
        sql`SELECT status,current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
      );
      expect(current).toEqual({
        status: status === "completed" ? "active" : status,
        current_plan_revision_id: adopted.planRevisionId,
      });
      const scopes =
        await db.execute(sql`SELECT scope.target_id,scope.angles,scope.recipes,revision.snapshot
      FROM progressive_generation_targets scope JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id
      WHERE generation_id=${adopted.generationId} ORDER BY target_id`);
      expect(scopes.map((scope) => [scope.target_id, scope.angles])).toEqual(
        previous.map((scope) => [scope.target_id, scope.angles]),
      );
      for (let index = 0; index < scopes.length; index++) {
        const snapshot = scopes[index].snapshot as SimulationSetupSnapshot;
        const prior = previous[index].snapshot as SimulationSetupSnapshot;
        expect(snapshot.engine?.numericsRevision).toBe("2");
        expect(snapshot.flowState).toEqual(prior.flowState);
        expect(snapshot.referenceGeometry).toEqual(prior.referenceGeometry);
        expect(snapshot.boundary).toEqual(prior.boundary);
        expect(snapshot.mesh).toEqual(prior.mesh);
        expect(snapshot.material).toEqual(prior.material);
        expect(physicsHashForSnapshot(snapshot)).toBe(
          physicsHashForSnapshot(prior),
        );
        expect(methodCompatibilityHashForSnapshot(snapshot)).not.toBe(
          methodCompatibilityHashForSnapshot(prior),
        );
      }
      expect(
        await db.execute(sql`SELECT scope.target_id,scope.angles,scope.recipes,revision.snapshot
      FROM progressive_generation_targets scope JOIN simulation_preset_revisions revision ON revision.id=scope.revision_id
      WHERE generation_id=${initial.generationId} ORDER BY target_id`),
      ).toEqual(previous);
      expect(
        await db.execute(sql`SELECT prediction.* FROM neuralfoil_predictions prediction
      JOIN progressive_prediction_links link ON link.prediction_id=prediction.id
      JOIN progressive_work work ON work.id=link.work_id WHERE work.generation_id=${adopted.generationId} ORDER BY prediction.id`),
      ).toEqual(predictions);
      expect(
        (
          await db.execute(
            sql`SELECT smoothing FROM campaign_local_step_policies WHERE plan_revision_id=${adopted.planRevisionId}`,
          )
        )[0].smoothing,
      ).toBe(0.35);
      expect(
        (
          await db.execute(
            sql`SELECT stage FROM progressive_generations WHERE id=${adopted.generationId}`,
          )
        )[0].stage,
      ).toBe(2);
      expect(
        (
          await db.execute(
            sql`SELECT count(*)::int AS count FROM sim_campaign_points WHERE campaign_id=${id} AND plan_revision_number=2 AND result_id IS NOT NULL`,
          )
        )[0].count,
      ).toBe(0);
      await reconcileProgressiveGenerationRequest(db);
      const added = await newProfile();
      await reconcileCampaignProfileEnrollment(db);
      const expanded = await reconcileProgressiveGenerationRequest(db);
      expect(expanded?.profiles).toBe(1);
      expect(
        (
          await db.execute(sql`SELECT count(*)::int AS count FROM sim_campaign_points point JOIN sim_campaign_conditions condition ON condition.id=point.condition_id
      JOIN simulation_preset_revisions revision ON revision.id=point.revision_id WHERE point.campaign_id=${id} AND point.airfoil_id=${added}
      AND condition.generation=2 AND revision.snapshot#>>'{engine,numericsRevision}'='2'`)
        )[0].count,
      ).toBe(5);
      expect(
        (
          await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${id}`)
        )[0].status,
      ).toBe(status === "paused" ? "paused" : "active");
    },
  );

  it("numerical revision transition refuses new admissions, stale plans and live ownership without changing scope", async () => {
    const id = await campaign();
    const initial = (await reconcileProgressiveGenerationRequest(db))!;
    const [source] = await db.execute(
      sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
    );
    const plan = String(source.current_plan_revision_id);
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    try {
      await expect(adoptProgressiveNumerics2(db, id, plan)).rejects.toThrow(
        "Pause new solver admissions",
      );
    } finally {
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    }
    await expect(
      adoptProgressiveNumerics2(db, id, randomUUID()),
    ).rejects.toThrow("plan changed");
    const lease = (await claim([1]))!;
    await expect(adoptProgressiveNumerics2(db, id, plan)).rejects.toThrow(
      "physically stopped and settled",
    );
    await storeNeuralFoilPrediction(db, lease, predictionFixture(lease));
    for (const status of ["cancelled", "archived"]) {
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, id));
      expect(await adoptProgressiveNumerics2(db, id, plan)).toEqual({
        kind: "not_required",
        campaignId: id,
      });
    }
    expect(
      (
        await db.execute(
          sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
        )
      )[0],
    ).toEqual(source);
    expect(
      (
        await db.execute(
          sql`SELECT count(*)::int AS count FROM progressive_generations WHERE campaign_id=${id}`,
        )
      )[0].count,
    ).toBe(1);
    expect(initial.campaignId).toBe(id);
  });

  it("numerical revision transition waits for exact CFD stop and preserves stored attempts and retry history", async () => {
    const fixture = await fitFixture();
    const [source] = await db.execute(
      sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${fixture.campaignId}`,
    );
    const plan = String(source.current_plan_revision_id);
    const attempt = await fixture.save(10, "rans", fixture.leases[0].alpha, {
      cl: 0.3,
      cd: 0.04,
      cm: -0.02,
    });
    await fixture.record([attempt]);
    await expect(
      adoptProgressiveNumerics2(db, fixture.campaignId, plan),
    ).rejects.toThrow("physically stopped and settled");
    await db
      .update(simJobs)
      .set({ status: "done", engineState: "completed", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await expect(
      adoptProgressiveNumerics2(db, fixture.campaignId, plan),
    ).rejects.toThrow("physically stopped and settled");
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await expect(
      adoptProgressiveNumerics2(db, fixture.campaignId, plan),
    ).rejects.toThrow("physically stopped and settled");
    const fit = (await fixture.acquire())!;
    const retainedAttempts = await db.select().from(resultAttempts).where(eq(resultAttempts.simJobId,fixture.composed.jobId));
    const rollback = new Error("isolated stopped fitting handoff rollback");
    await expect(db.transaction(async transaction=>{
      const connection=transaction as unknown as DB;
      expect(await adoptProgressiveNumerics2(connection,fixture.campaignId,plan,{deferStoppedEvidence:true}))
        .toMatchObject({kind:"adopted",stoppedEvidenceHandoffJobs:1});
      expect(await settleProgressiveCfdExecution(connection,fixture.composed.jobId))
        .toMatchObject({complete:0,cancelled:fixture.leases.length});
      expect(await connection.select().from(resultAttempts).where(eq(resultAttempts.simJobId,fixture.composed.jobId))).toEqual(retainedAttempts);
      throw rollback;
    })).rejects.toBe(rollback);
    const request = buildProgressiveFitRequest(fit);
    await storeProgressivePolarFit(
      db,
      fit,
      request,
      await fitUsingPython(request),
    );
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ waiting: 0 });
    const oldResults = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, fixture.composed.jobId));
    const oldAttempts = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.simJobId, fixture.composed.jobId));
    const transitions = await Promise.allSettled([
      adoptProgressiveNumerics2(db, fixture.campaignId, plan),
      adoptProgressiveNumerics2(db, fixture.campaignId, plan),
    ]);
    const rejected = transitions.filter((result) => result.status === "rejected");
    for (const result of rejected) {
      if (result.status === "rejected")
        console.error(JSON.stringify({code:result.reason.code,detail:result.reason.detail,where:result.reason.where}));
    }
    const receipts = transitions.flatMap((result) => result.status === "fulfilled" ? [result.value] : []);
    expect(rejected).toHaveLength(0);
    expect(receipts.map((receipt) => receipt.kind).sort()).toEqual([
      "adopted",
      "replayed",
    ]);
    expect(
      await db
        .select()
        .from(results)
        .where(eq(results.simJobId, fixture.composed.jobId)),
    ).toEqual(oldResults);
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simJobId, fixture.composed.jobId)),
    ).toEqual(oldAttempts);
    expect(
      (
        await db.execute(
          sql`SELECT count(*)::int AS count FROM progressive_recipe_adoptions WHERE campaign_id=${fixture.campaignId}`,
        )
      )[0].count,
    ).toBe(1);
  }, 120_000);

  it("freezes explicit gas material in campaign revisions and preserves prior physical targets after edits", async () => {
    const [originalMedium] = await db
      .select()
      .from(mediums)
      .where(eq(mediums.id, mediumId));
    const gas = sourceAirModel();
    try {
      await db
        .update(mediums)
        .set({ gasThermodynamics: gas })
        .where(eq(mediums.id, mediumId));
      const id = await campaign("active", [137.376]);
      const [row] = await db.execute(sql`
        SELECT revision.id, revision.preset_id, revision.snapshot
        FROM sim_campaign_conditions condition JOIN simulation_preset_revisions revision
          ON revision.id = condition.simulation_preset_revision_id
        WHERE condition.campaign_id = ${id} LIMIT 1
      `);
      const snapshot = row.snapshot as SimulationSetupSnapshot;
      const originalSnapshotJson = JSON.stringify(snapshot);
      expect(snapshot.material?.gasThermodynamics).toEqual(gas);
      const state = evaluateGasState(
        gas,
        snapshot.flowState.temperatureK,
        snapshot.flowState.pressurePa,
      );
      expect(snapshot.flowState).toMatchObject({
        density: state.density,
        dynamicViscosity: state.dynamicViscosity,
        kinematicViscosity: state.kinematicViscosity,
        mach: snapshot.flowState.speedMps / state.speedOfSound,
      });
      expect(snapshot.derived.reynolds).toBe(
        Math.round(
          (snapshot.flowState.speedMps *
            snapshot.referenceGeometry.referenceLengthM) /
            state.kinematicViscosity,
        ),
      );
      const target = (source: SimulationSetupSnapshot) =>
        createAnalysisTarget({
          airfoilId: originalId,
          points,
          snapshot: source,
          material: {
            ...source.material!,
            speedOfSound: source.material!.speedOfSound ?? null,
          },
          transition: {
            model: "fully_turbulent",
            nCrit: 9,
            upper: 0,
            lower: 0,
          },
          branch: "increasing",
        });
      const originalTarget = target(snapshot);
      expect(originalTarget.physical.material.gasThermodynamics).toEqual(
        materialPhysicsValues(snapshot.material!).gasThermodynamics,
      );
      const metadataOnly = structuredClone(snapshot);
      const attributed = sourceAirModel();
      attributed.provenance = "Updated source attribution";
      attributed.nasa7.provenance = "Updated caloric attribution";
      attributed.polynomial_transport.provenance =
        "Updated transport attribution";
      metadataOnly.material!.gasThermodynamics = attributed;
      metadataOnly.material!.density *= 1.01;
      metadataOnly.material!.refTemperatureK = 300;
      metadataOnly.material!.refPressurePa = 100000;
      metadataOnly.flowState.mediumId = randomUUID();
      metadataOnly.flowState.mediumSlug = "equivalent-air-model";
      expect(target(metadataOnly).signature).toBe(originalTarget.signature);
      expect(physicsHashForSnapshot(metadataOnly)).toBe(
        physicsHashForSnapshot(snapshot),
      );
      expect(methodCompatibilityHashForSnapshot(metadataOnly)).toBe(
        methodCompatibilityHashForSnapshot(snapshot),
      );
      expect(simulationSetupSignature(metadataOnly)).not.toBe(
        simulationSetupSignature(snapshot),
      );
      const [profileRow] = await db
        .select()
        .from(airfoils)
        .where(eq(airfoils.id, originalId));
      const executionSnapshot = structuredClone(snapshot);
      executionSnapshot.solver.flowSolverFamily = "rhoSimpleFoam";
      executionSnapshot.solver.turbulentPrandtl = 0.85;
      const request = buildPolarRequest({
        airfoil: profileRow,
        setup: executionSnapshot,
        aoaList: [0, 2],
        wave: 1,
      }).request;
      expect(request.fluid?.gas).toEqual(gas);
      expect(request.fluid?.density).toBe(state.density);
      expect(request.fluid?.kinematic_viscosity).toBe(state.kinematicViscosity);
      const changed = { ...gas, gas_constant: gas.gas_constant * 1.0001 };
      await db
        .update(mediums)
        .set({ gasThermodynamics: changed })
        .where(eq(mediums.id, mediumId));
      const successor = await ensureSimulationPresetRevision(
        db,
        String(row.preset_id),
      );
      expect(successor?.revision.id).not.toBe(row.id);
      expect(successor?.snapshot.material?.gasThermodynamics).toEqual(changed);
      expect(target(successor!.snapshot).signature).not.toBe(
        originalTarget.signature,
      );
      const [retained] = await db.execute(
        sql`SELECT snapshot FROM simulation_preset_revisions WHERE id = ${row.id}`,
      );
      expect(retained.snapshot).toEqual(JSON.parse(originalSnapshotJson));
      expect(
        buildPolarRequest({
          airfoil: profileRow,
          setup: executionSnapshot,
          aoaList: [0],
          wave: 1,
        }).request.fluid?.gas,
      ).toEqual(gas);
      await expect(
        db
          .update(mediums)
          .set({ phase: "liquid" })
          .where(eq(mediums.id, mediumId)),
      ).rejects.toThrow();
    } finally {
      await db
        .update(mediums)
        .set({ gasThermodynamics: originalMedium.gasThermodynamics })
        .where(eq(mediums.id, mediumId));
    }
  });

  it("cancels live ownership on explicit stop and creates fresh work only after reactivation", async () => {
    const id = await campaign();
    const original = await reconcileProgressiveGenerationRequest(db);
    const lease = (await claim([1]))!;
    await db
      .update(simCampaigns)
      .set({ status: "archived" })
      .where(eq(simCampaigns.id, id));
    await expect(
      storeNeuralFoilPrediction(db, lease, predictionFixture(lease)),
    ).rejects.toThrow("no longer accepts");
    expect(await claim([1])).toBeNull();
    await reconcileProgressiveGenerationRequest(db);
    const [attempt] = await db.execute(
      sql`SELECT outcome FROM progressive_work_attempts WHERE token = ${lease.token}`,
    );
    expect(attempt.outcome).toBe("cancelled");
    await db
      .update(simCampaigns)
      .set({ status: "active" })
      .where(eq(simCampaigns.id, id));
    const resumed = await reconcileProgressiveGenerationRequest(db);
    expect(resumed?.generationId).toBeTruthy();
    expect(resumed?.generationId).not.toBe(original?.generationId);
    expect((await claim([1]))?.generationId).toBe(resumed?.generationId);
    await expect(
      storeNeuralFoilPrediction(db, lease, predictionFixture(lease)),
    ).rejects.toThrow("obsolete");
  });

  it("fences old plans before reconciliation and preserves their immutable history", async () => {
    const id = await campaign();
    const original = await reconcileProgressiveGenerationRequest(db);
    const scope = await progressiveScope(id);
    const lease = (await claim([1]))!;
    const [replacement] = await db.execute(sql`
      INSERT INTO sim_campaign_plan_revisions (campaign_id, revision_number, kind, plan, summary)
      SELECT campaign_id, revision_number + 1, 'edit', plan, summary
      FROM sim_campaign_plan_revisions WHERE id = ${scope.planRevisionId} RETURNING id
    `);
    await db.execute(
      sql`UPDATE sim_campaigns SET current_plan_revision_id = ${replacement.id} WHERE id = ${id}`,
    );
    expect(await claim([1, 2, 3])).toBeNull();
    await expect(
      storeNeuralFoilPrediction(db, lease, predictionFixture(lease)),
    ).rejects.toThrow("obsolete");
    await expect(sealProgressiveGeneration(db, scope)).rejects.toThrow(
      "no longer current",
    );
    const current = await reconcileProgressiveGenerationRequest(db);
    expect(current?.generationId).not.toBe(original?.generationId);
    expect((await claim([1]))?.generationId).toBe(current?.generationId);
    const [history] = await db.execute(sql`
      SELECT generation.status, attempt.outcome FROM progressive_generations generation
      JOIN progressive_work work ON work.generation_id = generation.id
      JOIN progressive_work_attempts attempt ON attempt.work_id = work.id
      WHERE generation.id = ${original!.generationId} AND attempt.token = ${lease.token}
    `);
    expect(history).toMatchObject({
      status: "cancelled",
      outcome: "cancelled",
    });
  });

  it("seals a campaign once and preserves separate finite expansion generations", async () => {
    const id = await campaign();
    const initial = await reconcileProgressiveGenerationRequest(db);
    expect(initial).toMatchObject({ campaignId: id, profiles: 1, error: null });
    expect(initial?.generationId).toBeTruthy();
    expect(await reconcileProgressiveGenerationRequest(db)).toBeNull();
    await db.execute(
      sql`UPDATE progressive_generations SET status = 'complete' WHERE id = ${initial!.generationId}`,
    );
    await db
      .update(simCampaigns)
      .set({ status: "completed" })
      .where(eq(simCampaigns.id, id));
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const expansion = await reconcileProgressiveGenerationRequest(db);
    expect(expansion).toMatchObject({
      campaignId: id,
      profiles: 1,
      error: null,
    });
    expect(expansion?.generationId).not.toBe(initial?.generationId);
    const targets = await db.execute(sql`
      SELECT target.airfoil_id FROM progressive_generation_targets scope
      JOIN polar_analysis_targets target ON target.id = scope.target_id WHERE generation_id = ${expansion!.generationId}
    `);
    expect(targets.map((target) => target.airfoil_id)).toEqual([added]);
    expect(await reconcileProgressiveGenerationRequest(db)).toBeNull();
  });

  it("seals guarded fast recipes for new profiles without rewriting a completed cohort", async () => {
    const id = await campaign();
    const initial = (await reconcileProgressiveGenerationRequest(db))!;
    const before = await db.execute(
      sql`SELECT target_id, recipes FROM progressive_generation_targets WHERE generation_id = ${initial.generationId} ORDER BY target_id`,
    );
    const [plan] = await db.execute(
      sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${id}`,
    );
    await db.execute(
      sql`UPDATE progressive_generations SET status='complete' WHERE id=${initial.generationId}`,
    );
    await db
      .update(simCampaigns)
      .set({ status: "completed" })
      .where(eq(simCampaigns.id, id));
    const normal = await newProfile({
      points: parseCoordinates(
        readFileSync(
          resolve(ROOT, "packages/db/seed/selig-database/ag24.dat"),
          "utf8",
        ),
      ).points,
    });
    const concave = await newProfile({
      points: parseCoordinates(
        readFileSync(
          resolve(ROOT, "packages/db/seed/selig-database/s1223.dat"),
          "utf8",
        ),
      ).points,
    });
    await reconcileCampaignProfileEnrollment(db);
    const expanded = (await reconcileProgressiveGenerationRequest(db))!;
    expect(expanded).toMatchObject({ profiles: 2, error: null });
    const targets = await db.execute(sql`
      SELECT target.airfoil_id, scope.recipes FROM progressive_generation_targets scope
      JOIN polar_analysis_targets target ON target.id=scope.target_id
      WHERE scope.generation_id=${expanded.generationId}
    `);
    expect(
      targets.find((row) => row.airfoil_id === normal)?.recipes,
    ).toMatchObject({
      fast: {
        mesh: { targetYPlus: 40 },
        wallSpacing: { selection: "wall_function" },
      },
      precise: {
        mesh: { targetYPlus: 40 },
        recipe_id: "openfoam-precise-wall-v2",
        wallSpacing: { selection: "wall_function" },
      },
    });
    expect(
      targets.find((row) => row.airfoil_id === concave)?.recipes,
    ).toMatchObject({
      fast: {
        mesh: { targetYPlus: 1 },
        wallSpacing: { selection: "requested" },
      },
      precise: {
        mesh: { targetYPlus: 1 },
        recipe_id: "openfoam-precise-v1",
        wallSpacing: { selection: "requested" },
      },
    });
    expect(
      await db.execute(
        sql`SELECT target_id, recipes FROM progressive_generation_targets WHERE generation_id = ${initial.generationId} ORDER BY target_id`,
      ),
    ).toEqual(before);
    const [after] = await db.execute(
      sql`SELECT current_plan_revision_id,status FROM sim_campaigns WHERE id=${id}`,
    );
    expect(after).toMatchObject({ ...plan, status: "active" });
    expect(await reconcileProgressiveGenerationRequest(db)).toBeNull();
  }, 30_000);

  it("adopts an old preliminary recipe transactionally without changing sealed truth", async () => {
    const id = await campaign();
    const original = (await reconcileProgressiveGenerationRequest(db))!;
    const [scope] = await db.execute(sql`
      SELECT scope.*,target.physical,target.airfoil_id FROM progressive_generation_targets scope
      JOIN polar_analysis_targets target ON target.id=scope.target_id WHERE generation_id=${original.generationId}
    `);
    const [plan] = await db.execute(
      sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
    );
    await db.execute(
      sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${original.generationId}`,
    );
    const recipes = structuredClone(
      scope.recipes,
    ) as SealedPolarTarget["recipes"];
    delete recipes.precise.wallSpacing;
    recipes.precise.recipe_id = "openfoam-precise-v1";
    (recipes.precise.mesh as Record<string, unknown>).targetYPlus = 1;
    const legacy = await sealProgressiveGeneration(db, {
      campaignId: id,
      planRevisionId: String(plan.current_plan_revision_id),
      scopeKey: "isolated-old-wall-policy",
      targets: [
        {
          airfoilId: String(scope.airfoil_id),
          targetId: String(scope.target_id),
          physical: scope.physical as SealedPolarTarget["physical"],
          revisionId: String(scope.revision_id),
          angles: scope.angles as number[],
          recipes,
        },
      ],
    });
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await expect(adoptProgressiveWallPolicy(db, id)).rejects.toThrow(
      "Pause new solver admissions",
    );
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    for (const status of ["paused", "completed", "cancelled", "archived"]) {
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, id));
      await expect(adoptProgressiveWallPolicy(db, id)).rejects.toThrow(
        "active preliminary",
      );
    }
    await db
      .update(simCampaigns)
      .set({ status: "active" })
      .where(eq(simCampaigns.id, id));
    await db.execute(
      sql`UPDATE progressive_generations SET stage=3 WHERE id=${legacy.id}`,
    );
    const preciseAdoptionRollback = new Error(
      "isolated-precise-adoption-dry-run",
    );
    await expect(
      db.transaction(async (transaction) => {
        expect(
          (await adoptProgressiveWallPolicy(transaction as unknown as DB, id))
            .kind,
        ).toBe("adopted");
        throw preciseAdoptionRollback;
      }),
    ).rejects.toBe(preciseAdoptionRollback);
    await db.execute(
      sql`UPDATE progressive_generations SET stage=1 WHERE id=${legacy.id}`,
    );
    const [work] = await db.execute(
      sql`SELECT id FROM progressive_work WHERE generation_id=${legacy.id} AND stage=1`,
    );
    await db.execute(
      sql`UPDATE progressive_work SET state='leased',lease_token=${randomUUID()}::uuid,lease_owner='isolated-live-prediction',lease_until=clock_timestamp()+interval '1 minute' WHERE id=${work.id}`,
    );
    await expect(adoptProgressiveWallPolicy(db, id)).rejects.toThrow(
      "physically stopped and settled",
    );
    await db.execute(
      sql`UPDATE progressive_work SET state='pending',lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${work.id}`,
    );
    const baseline = (await claim([1]))!;
    expect(baseline.generationId).toBe(legacy.id);
    const predictionId = await storeNeuralFoilPrediction(
      db,
      baseline,
      predictionFixture(baseline),
    );
    await initializeProgressiveCfdWork(db);
    const cfd = (await claimCfd())!;
    const jobId = randomUUID();
    await db.insert(simJobs).values({
      id: jobId,
      engineJobId: jobId,
      airfoilId: originalId,
      bcIds: [],
      referenceChordM: 0.76319,
      campaignId: id,
      status: "done",
    });
    await db.execute(
      sql`UPDATE progressive_cfd_attempts SET sim_job_id=${jobId},outcome='failed',finished_at=clock_timestamp() WHERE token=${cfd.token}`,
    );
    await expect(adoptProgressiveWallPolicy(db, id)).rejects.toThrow(
      "physically stopped and settled",
    );
    const foreign = randomUUID();
    const proof = executionStopProof(jobId);
    await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${jobId},${foreign},${legacy.epochId},${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);
    await expect(adoptProgressiveWallPolicy(db, id)).rejects.toThrow(
      "physically stopped and settled",
    );
    await db.execute(
      sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${jobId}`,
    );
    await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${jobId},${jobId},${legacy.epochId},${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);
    const retainedPrediction = await db.execute(
      sql`SELECT id,payload FROM neuralfoil_predictions WHERE id=${predictionId}`,
    );
    const rollback = new Error("isolated-adoption-dry-run");
    await expect(
      db.transaction(async (transaction) => {
        expect(
          (await adoptProgressiveWallPolicy(transaction as unknown as DB, id))
            .kind,
        ).toBe("adopted");
        throw rollback;
      }),
    ).rejects.toBe(rollback);
    const [stillActive] = await db.execute(
      sql`SELECT status FROM progressive_generations WHERE id=${legacy.id}`,
    );
    expect(stillActive.status).toBe("active");
    for (const cacheCase of ["missing", "wrong-angles", "wrong-content-hash"]) {
      await expect(
        db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await connection.execute(
            sql`DELETE FROM progressive_prediction_links WHERE work_id=${baseline.id}`,
          );
          if (cacheCase !== "missing") {
            const payload = predictionFixture(baseline);
            if (cacheCase === "wrong-angles") payload.alpha = [99];
            const identity =
              cacheCase === "wrong-content-hash"
                ? "c".repeat(64)
                : analysisContentHash({ epochId: legacy.epochId, payload });
            await connection.execute(
              sql`INSERT INTO neuralfoil_predictions(id,epoch_id,target_id,payload) VALUES(${identity},${legacy.epochId},${baseline.targetId},${JSON.stringify(payload)}::jsonb)`,
            );
            await connection.execute(
              sql`INSERT INTO progressive_prediction_links(work_id,prediction_id) VALUES(${baseline.id},${identity})`,
            );
          }
          const result = await adoptProgressiveWallPolicy(connection, id);
          if (result.kind !== "adopted")
            throw new Error("Expected isolated adoption");
          const [generation] = await connection.execute(
            sql`SELECT stage FROM progressive_generations WHERE id=${result.generation_id}`,
          );
          expect(generation.stage).toBe(1);
          const [count] = await connection.execute(
            sql`SELECT count(*)::int AS count FROM progressive_work work JOIN progressive_prediction_links link ON link.work_id=work.id WHERE work.generation_id=${result.generation_id}`,
          );
          expect(count.count).toBe(0);
          throw rollback;
        }),
      ).rejects.toBe(rollback);
    }
    const adopted = await adoptProgressiveWallPolicy(db, id);
    expect(adopted.kind).toBe("adopted");
    expect(await adoptProgressiveWallPolicy(db, id)).toMatchObject({
      ...adopted,
      kind: "replayed",
    });
    expect(
      await db.execute(
        sql`SELECT recipes FROM progressive_generation_targets WHERE generation_id=${legacy.id}`,
      ),
    ).toEqual([{ recipes }]);
    const [unchangedPlan] = await db.execute(
      sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`,
    );
    expect(unchangedPlan).toEqual(plan);
    const [receipt] = await db.execute(
      sql`SELECT generation_id FROM progressive_recipe_adoptions WHERE campaign_id=${id}`,
    );
    const [successor] = await db.execute(
      sql`SELECT stage,status FROM progressive_generations WHERE id=${receipt.generation_id}`,
    );
    expect(successor).toMatchObject({ stage: 2, status: "active" });
    const links = await db.execute(
      sql`SELECT link.prediction_id FROM progressive_work work JOIN progressive_prediction_links link ON link.work_id=work.id WHERE generation_id=${receipt.generation_id}`,
    );
    expect(links).toEqual([{ prediction_id: predictionId }]);
    const [newAttempts] = await db.execute(
      sql`SELECT count(*)::int AS count FROM progressive_work_attempts attempt JOIN progressive_work work ON work.id=attempt.work_id WHERE work.generation_id=${receipt.generation_id}`,
    );
    expect(newAttempts.count).toBe(0);
    expect(
      await db.execute(
        sql`SELECT id,payload FROM neuralfoil_predictions WHERE id=${predictionId}`,
      ),
    ).toEqual(retainedPrediction);
    const [cancelled] = await db.execute(
      sql`SELECT state FROM progressive_cfd_units WHERE id=${cfd.id}`,
    );
    expect(cancelled.state).toBe("cancelled");
  }, 30_000);

  it("coalesces concurrent requests without duplicate generations", async () => {
    const id = await campaign();
    const receipts = await Promise.all([
      reconcileProgressiveGenerationRequest(db),
      reconcileProgressiveGenerationRequest(db),
    ]);
    expect(receipts.filter(Boolean)).toHaveLength(1);
    const [count] = await db.execute(
      sql`SELECT count(*)::int AS count FROM progressive_generations WHERE campaign_id = ${id}`,
    );
    expect(count.count).toBe(1);
  });

  it("adopts the explicit local-step policy without changing current work or legacy attempts", async () => {
    const id = await campaign("active", [32.173, 900], [-2, 0, 2, 4]);
    await db.execute(sql`DELETE FROM campaign_local_step_policies WHERE campaign_id=${id}`);
    await reconcileProgressiveGenerationRequest(db);
    for (let index = 0; index < 2; index++) {
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    }
    await initializeProgressiveCfdWork(db);
    const low = await claimProgressiveCfdUnit(db, { owner: "unchanged-low-mach", leaseSeconds: 120, allowedSolverFamilies: ["simpleFoam", "rhoSimpleFoam"] });
    expect(low).toBeTruthy();
    const lowExecution = await materializeProgressiveCfdExecution(db, low!);
    const [pool] = await db.select().from(solverExecutionPools).where(eq(solverExecutionPools.solverImplementationId, lowExecution.revision.solverImplementationId!));
    await db.update(solverExecutionPools).set({ enabled: true }).where(eq(solverExecutionPools.id, pool.id));
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    let lowJob: Awaited<ReturnType<typeof composeProgressiveCfdJob>>;
    try {
      lowJob = await composeProgressiveCfdJob(db, [low!], { cpuSlots: 1, meshRecoveryVersion: 2, solverBudgetVersion: 2 });
    } finally {
      await db.update(solverExecutionPools).set({ enabled: pool.enabled }).where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    }
    await heartbeatProgressiveCfdUnit(db, low!, { attemptActiveSeconds: 120, leaseSeconds: 120 });
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    const snapshot = () => db.execute(sql`
      SELECT jsonb_build_object('generation',to_jsonb(generation),'work',to_jsonb(work),'unit',to_jsonb(unit)) AS value
      FROM progressive_generations generation JOIN progressive_work work ON work.generation_id=generation.id
      LEFT JOIN progressive_cfd_units unit ON unit.work_id=work.id
      WHERE generation.campaign_id=${id} ORDER BY generation.id,work.id,unit.id
    `);
    const before = await snapshot();
    const beforeRequest = await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${lowJob.jobId}`);
    const beforePredictions = await db.execute(sql`SELECT prediction.* FROM neuralfoil_predictions prediction
      JOIN progressive_prediction_links link ON link.prediction_id=prediction.id
      JOIN progressive_work work ON work.id=link.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE generation.campaign_id=${id} ORDER BY prediction.id`);
    const rollback = new Error("isolated-numerical-policy-dry-run");
    await expect(db.transaction(async (transaction) => {
      expect((await adoptProgressiveLocalTimeStepPolicy(transaction as unknown as DB, id)).kind).toBe("adopted");
      throw rollback;
    })).rejects.toBe(rollback);
    expect(await db.execute(sql`SELECT id FROM campaign_local_step_policies WHERE campaign_id=${id}`)).toHaveLength(0);
    const adopted = await adoptProgressiveLocalTimeStepPolicy(db, id);
    expect(adopted.kind).toBe("adopted");
    expect(await adoptProgressiveLocalTimeStepPolicy(db, id)).toEqual({ ...adopted, kind: "replayed" });
    expect(await snapshot()).toEqual(before);
    expect(await db.execute(sql`SELECT request_payload FROM sim_jobs WHERE id=${lowJob.jobId}`)).toEqual(beforeRequest);
    expect(await db.execute(sql`SELECT prediction.* FROM neuralfoil_predictions prediction
      JOIN progressive_prediction_links link ON link.prediction_id=prediction.id
      JOIN progressive_work work ON work.id=link.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE generation.campaign_id=${id} ORDER BY prediction.id`)).toEqual(beforePredictions);
    expect(await claimProgressiveCfdUnit(db, { owner: "old-engine", leaseSeconds: 120, allowedSolverFamilies: ["rhoCentralFoam"] })).toBeNull();
    const high = (await claimProgressiveCfdUnit(db, { owner: "new-engine", leaseSeconds: 120, allowedSolverFamilies: ["rhoCentralFoam"], localTimeStepVersion: 1 }))!;
    expect(high).toMatchObject({ localStepPolicyId: adopted.policyId, recipe: { solver: { localTimeStepSmoothing: 0.2 } } });
    const resolved = await materializeProgressiveCfdExecution(db, high);
    expect(resolved.snapshot.solver.localTimeStepSmoothing).toBe(0.2);
    await expect(adoptProgressiveLocalTimeStepPolicy(db, id, 0.5)).rejects.toThrow("physically stopped and settled");
    expect((await materializeProgressiveCfdExecution(db, low!)).snapshot.solver.localTimeStepSmoothing).toBeUndefined();
    await expect(materializeProgressiveCfdExecution(db, { ...high, localStepPolicyId: randomUUID() })).rejects.toThrow("sealed scope");
    await expect(materializeProgressiveCfdExecution(db, { ...high, recipe: { ...high.recipe, solver: { ...(high.recipe.solver as object), localTimeStepSmoothing: 0.5 } } })).rejects.toThrow("sealed scope");
  }, 30_000);

  it("adopts the explicit local-step policy after an exact stopped job leaves only an expired ingest row", async () => {
    const id = await campaign("active", [32.173, 900], [-2, 0]);
    await db.execute(sql`DELETE FROM campaign_local_step_policies WHERE campaign_id=${id}`);
    await reconcileProgressiveGenerationRequest(db);
    for (let index = 0; index < 2; index++) {
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    }
    await initializeProgressiveCfdWork(db);
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    const lease = (await claimProgressiveCfdUnit(db, {
      owner: "settled-old-job",
      leaseSeconds: 120,
      allowedSolverFamilies: ["rhoCentralFoam"],
      localTimeStepVersion: 1,
    }))!;
    const execution = await materializeProgressiveCfdExecution(db, lease);
    const [pool] = await db
      .select()
      .from(solverExecutionPools)
      .where(eq(solverExecutionPools.solverImplementationId, execution.revision.solverImplementationId!))
      .limit(1);
    await db.update(solverExecutionPools).set({ enabled: true }).where(eq(solverExecutionPools.id, pool.id));
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    let composed: Awaited<ReturnType<typeof composeProgressiveCfdJob>>;
    try {
      composed = await composeProgressiveCfdJob(db, [lease], {
        cpuSlots: 1,
        meshRecoveryVersion: 2,
        solverBudgetVersion: 2,
        localTimeStepVersion: 1,
      });
    } finally {
      await db.update(solverExecutionPools).set({ enabled: pool.enabled }).where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    }
    const jobId = composed.jobId;
    await db.execute(sql`UPDATE sim_jobs SET engine_job_id=${jobId},status='ingesting',engine_state='completed',ingest_lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=${jobId}`);
    const proof = executionStopProof(jobId);
    await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES(${jobId},${jobId},${lease.epochId},${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())`);

    const adopted = await adoptProgressiveLocalTimeStepPolicy(db, id);
    expect(adopted.kind).toBe("adopted");
    expect(await db.execute(sql`SELECT status,engine_state FROM sim_jobs WHERE id=${jobId}`)).toEqual([
      { status: "ingesting", engine_state: "completed" },
    ]);
  }, 30_000);

  it("adopts the explicit local-step policy for completed campaign enrollment without replaying completed work", async () => {
    const id = await campaign("active", [900], [-2, 0, 2]);
    const initial = (await reconcileProgressiveGenerationRequest(db))!;
    const [policy] = await db.execute(sql`SELECT id,smoothing,source FROM campaign_local_step_policies WHERE campaign_id=${id}`);
    expect(policy).toMatchObject({ smoothing: 0.2, source: "default" });
    await db.execute(sql`UPDATE progressive_generations SET status='complete' WHERE id=${initial.generationId}`);
    await db.update(simCampaigns).set({ status: "completed" }).where(eq(simCampaigns.id, id));
    const original = await db.execute(sql`SELECT * FROM progressive_generation_targets WHERE generation_id=${initial.generationId} ORDER BY target_id`);
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const expanded = (await reconcileProgressiveGenerationRequest(db))!;
    const baseline = (await claim([1]))!;
    expect(baseline.generationId).toBe(expanded.generationId);
    expect(baseline.physical.airfoilId).toBe(added);
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    const lease = (await claimProgressiveCfdUnit(db, { owner: "new-profile", leaseSeconds: 120, localTimeStepVersion: 1 }))!;
    expect(lease.generationId).toBe(expanded.generationId);
    expect(lease.recipe).toMatchObject({ solver: { localTimeStepSmoothing: 0.2 } });
    expect(lease.localStepPolicyId).toBe(policy.id);
    expect(await db.execute(sql`SELECT * FROM progressive_generation_targets WHERE generation_id=${initial.generationId} ORDER BY target_id`)).toEqual(original);
  }, 30_000);

  it("adopts the explicit local-step policy only with typed inputs and permitted campaign state", async () => {
    const id = await campaign("active", [900]);
    await db.execute(sql`DELETE FROM campaign_local_step_policies WHERE campaign_id=${id}`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
    await expect(adoptProgressiveLocalTimeStepPolicy(db, id)).rejects.toThrow("Pause new solver admissions");
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    for (const value of [true, "0.2", NaN, Infinity, -1, 1.01])
      await expect(adoptProgressiveLocalTimeStepPolicy(db, id, value as number)).rejects.toThrow("finite smoothing");
    for (const status of ["cancelled", "archived"]) {
      await db.update(simCampaigns).set({ status }).where(eq(simCampaigns.id, id));
      await expect(adoptProgressiveLocalTimeStepPolicy(db, id)).rejects.toThrow("unavailable");
    }
    await db.update(simCampaigns).set({ status: "paused" }).where(eq(simCampaigns.id, id));
    expect((await adoptProgressiveLocalTimeStepPolicy(db, id)).kind).toBe("adopted");
    const [campaignState] = await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${id}`);
    expect(campaignState.status).toBe("paused");
  });

  it("adopts the explicit local-step policy through plan inheritance and a fresh calculation epoch", async () => {
    const id = await campaign("active", [900]);
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    const adopted = await adoptProgressiveLocalTimeStepPolicy(db, id, 0.5);
    const [original] = await db.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${id}`);
    const [next] = await db.execute(sql`
      INSERT INTO sim_campaign_plan_revisions(campaign_id,revision_number,kind,plan,summary)
      SELECT campaign_id,revision_number+1,'edit',plan,summary FROM sim_campaign_plan_revisions
      WHERE id=${original.current_plan_revision_id} RETURNING id
    `);
    await db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${next.id} WHERE id=${id}`);
    await inheritLocalStepPolicy(db,id,String(original.current_plan_revision_id),String(next.id));
    await inheritLocalStepPolicy(db,id,String(original.current_plan_revision_id),String(next.id));
    const inherited = await db.execute(sql`SELECT id,smoothing,source FROM campaign_local_step_policies WHERE plan_revision_id=${next.id}`);
    expect(inherited).toHaveLength(1);
    expect(inherited[0]).toMatchObject({ smoothing: 0.5, source: "inherited" });
    expect(inherited[0].id).not.toBe(adopted.policyId);
    await rotateCalculationEpoch(db,"isolated local-step preservation fixture");
    expect(await db.execute(sql`SELECT id,smoothing,source FROM campaign_local_step_policies WHERE plan_revision_id=${next.id}`)).toEqual(inherited);
  });

  it("keeps paused work sealed but dormant and inactive campaigns dormant until reactivation", async () => {
    const id = await campaign("paused");
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: id,
      profiles: 1,
      error: null,
    });
    expect(
      await claimProgressiveWork(db, {
        owner: "paused",
        stages: [1],
        leaseSeconds: 60,
      }),
    ).toBeNull();
    const inactive = await campaign("cancelled");
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: inactive,
      generationId: null,
      profiles: 0,
    });
    await db
      .update(simCampaigns)
      .set({ status: "active" })
      .where(eq(simCampaigns.id, inactive));
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: inactive,
      profiles: 1,
      error: null,
    });
  });

  it("re-seals preserved campaign scope in a fresh reset epoch", async () => {
    const id = await campaign();
    const initial = await reconcileProgressiveGenerationRequest(db);
    await rotateCalculationEpoch(db, "scope reset regression");
    const reset = await reconcileProgressiveGenerationRequest(db);
    expect(reset).toMatchObject({ campaignId: id, profiles: 1, error: null });
    expect(reset?.generationId).not.toBe(initial?.generationId);
  });

  it("records unsupported scope honestly without spinning or blocking another campaign", async () => {
    const unsupported = await campaign("active", [1200]);
    const supported = await campaign();
    const first = await reconcileProgressiveGenerationRequest(db);
    expect(first?.campaignId).toBe(unsupported);
    expect(first?.error).toBeTruthy();
    expect(first?.generationId).toBeNull();
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: supported,
      error: null,
    });
    expect(await reconcileProgressiveGenerationRequest(db)).toBeNull();
    const [request] = await db.execute(
      sql`SELECT error, requested_version = processed_version AS handled FROM progressive_scope_requests WHERE campaign_id = ${unsupported}`,
    );
    expect(request.handled).toBe(true);
    expect(request.error).toBeTruthy();
  });
});

async function profile(
  label: string,
  values: Partial<typeof airfoils.$inferInsert> = {},
) {
  const [row] = await db
    .insert(airfoils)
    .values({
      slug: `${PREFIX}-${label}-${sequence++}`,
      name: label,
      categoryId,
      points,
      isSymmetric: false,
      ...values,
    })
    .returning();
  return row.id;
}

async function newProfile(values: Partial<typeof airfoils.$inferInsert> = {}) {
  const id = await profile("new", values);
  addedProfileIds.push(id);
  return id;
}

async function campaign(
  status = "active",
  speeds = [32.173],
  angles = [-2, 0, 2],
  physical: { mediumId?: string; chordM?: number } = {},
  airfoilIds = [originalId],
) {
  const launch = await materializeCampaignLaunch(db, {
    name: `${PREFIX}-${sequence++}`,
    priority: 5,
    idempotencyKey: randomUUID(),
    airfoilIds,
    plan: {
      mediumId: physical.mediumId ?? mediumId,
      ambients: [[288.15, 101325]],
      speedsMps: speeds,
      chordsM: [physical.chordM ?? 0.76319],
      spanM: 1,
      areaMode: "derived",
      excludedConditions: [],
      baseSweep: {
        fromDeg: null,
        toDeg: null,
        stepDeg: null,
        listDeg: angles,
      },
      objectives: {
        ldMax: { enabled: false, toleranceDeg: 0.1, maxRounds: 4 },
        clZero: { enabled: false, toleranceDeg: 0.05, maxRounds: 4 },
        clMax: { enabled: false, toleranceDeg: 0.1, maxRounds: 4 },
      },
      numerics,
    },
  });
  const id = launch.campaign.id;
  campaignIds.push(id);
  if (status !== "active")
    await db
      .update(simCampaigns)
      .set({ status })
      .where(eq(simCampaigns.id, id));
  return id;
}

beforeAll(async () => {
  if (!useCaseDatabase) {
    await admin.unsafe(`CREATE DATABASE "${DATABASE}"`);
    created = true;
  }
  client = createClient({ url: targetUrl.toString(), max: 4 });
  db = client.db;
  if (useCaseDatabase) {
    const [scope] = await client.sql`SELECT current_database() AS name,
      datdba=(SELECT oid FROM pg_roles WHERE rolname=current_user) AS owned,
      to_regclass('public.sim_jobs') IS NULL AND to_regclass('drizzle.__drizzle_migrations') IS NULL AS empty
      FROM pg_database WHERE datname=current_database()`;
    expect(scope).toEqual({name:targetUrl.pathname.slice(1),owned:true,empty:true});
  }
  await migrate(db, {
    migrationsFolder: resolve(
      dirname(fileURLToPath(import.meta.url)),
      "../migrations",
    ),
  });
  const completeUnitIndexes = await db.execute(sql`
    SELECT indexname
    FROM pg_indexes
    WHERE schemaname = 'public'
      AND tablename = 'progressive_cfd_units'
      AND indexname = 'progressive_cfd_units_complete_idx'
  `);
  expect(completeUnitIndexes).toEqual([
    { indexname: "progressive_cfd_units_complete_idx" },
  ]);
  const openUnitIndexes = await db.execute(sql`
    SELECT indexname
    FROM pg_indexes
    WHERE schemaname = 'public'
      AND tablename = 'progressive_cfd_units'
      AND indexname = 'progressive_cfd_units_open_work_idx'
  `);
  expect(openUnitIndexes).toEqual([
    { indexname: "progressive_cfd_units_open_work_idx" },
  ]);
  const [category] = await db
    .insert(categories)
    .values({ slug: PREFIX, name: PREFIX, path: PREFIX, depth: 0 })
    .returning();
  categoryId = category.id;
  originalId = await profile("original");
  excludedId = await profile("intentionally-excluded");
  const [medium] = await db
    .insert(mediums)
    .values({
      slug: PREFIX,
      name: PREFIX,
      phase: "gas",
      density: 1.225,
      viscosityModel: "constant",
      constantDynamicViscosity: 1.789e-5,
      dynamicViscosity: 1.789e-5,
      kinematicViscosity: 1.789e-5 / 1.225,
      speedOfSound: 340.3,
    })
    .returning();
  mediumId = medium.id;
  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({ slug: PREFIX, name: PREFIX })
    .returning();
  const [mesh] = await db
    .insert(meshProfiles)
    .values({ slug: PREFIX, name: PREFIX })
    .returning();
  const [solver] = await db
    .insert(solverProfiles)
    .values({ slug: PREFIX, name: PREFIX, solverImplementationId: OPENCFD_2606_SOLVER_IMPLEMENTATION_ID })
    .returning();
  const [output] = await db
    .insert(outputProfiles)
    .values({ slug: PREFIX, name: PREFIX })
    .returning();
  numerics = {
    boundaryProfileId: boundary.id,
    meshProfileId: mesh.id,
    solverProfileId: solver.id,
    outputProfileId: output.id,
  };
}, 120_000);

const fixtureCleanup = fixtureCleanupLifecycle(async () => {
  if (campaignIds.length)
    await cleanupOwnedFixtureIds(campaignIds, (owned) =>
      cleanupCampaignFixtures(db, {
        campaignIds: owned,
        presetSlugPrefix: `campaign-${PREFIX}`,
      }),
    );
  if (addedProfileIds.length)
    await cleanupOwnedFixtureIds(addedProfileIds, (owned) =>
      db.delete(airfoils).where(inArray(airfoils.id, owned)),
    );
});
beforeEach(fixtureCleanup.beforeEach);
afterEach(fixtureCleanup.afterEach);

async function progressiveScope(
  campaignId: string,
  scopeKey = "initial",
  profileIds = [originalId],
  completeCfdRecipes = false,
) {
  const [source] = await client.sql<
    {
      revision_id: string;
      snapshot: SimulationSetupSnapshot;
      plan_revision_id: string;
    }[]
  >`
    SELECT condition.simulation_preset_revision_id AS revision_id, revision.snapshot,
      campaign.current_plan_revision_id AS plan_revision_id
    FROM sim_campaign_conditions condition
    JOIN simulation_preset_revisions revision ON revision.id = condition.simulation_preset_revision_id
    JOIN sim_campaigns campaign ON campaign.id = condition.campaign_id
    WHERE campaign.id = ${campaignId} LIMIT 1
  `;
  const targets: SealedPolarTarget[] = profileIds.map((airfoilId) => {
    const target = createAnalysisTarget({
      airfoilId,
      points,
      snapshot: source.snapshot,
      material: {
        phase: "gas",
        density: 1.225,
        refTemperatureK: 288.15,
        refPressurePa: 101325,
        speedOfSound: 340.3,
        viscosity: { model: "constant", mu: 1.789e-5 },
      },
      transition: { model: "fully_turbulent", nCrit: 9, upper: 0, lower: 0 },
      branch: "increasing",
    });
    return {
      airfoilId,
      targetId: target.signature,
      physical: target.physical,
      revisionId: source.revision_id,
      angles: [-2, 0, 2],
      recipes: completeCfdRecipes
        ? {
            neuralfoil: {
              recipe_id: "test-neuralfoil",
              model_size: "large",
              maximum_geometry_rms: 0.003,
              maximum_geometry_error: 0.012,
            },
            ...progressiveRecipes(source.snapshot),
          }
        : {
            neuralfoil: {
              recipe_id: "test-neuralfoil",
              model_size: "large",
              maximum_geometry_rms: 0.003,
              maximum_geometry_error: 0.012,
            },
            fast: { recipe_id: "test-fast" },
            precise: { recipe_id: "test-precise" },
          },
    };
  });
  return {
    campaignId,
    planRevisionId: source.plan_revision_id,
    scopeKey,
    targets,
  };
}

const claim = (stages: (1 | 2 | 3)[] = [1, 2, 3]) =>
  claimProgressiveWork(db, {
    owner: "isolated-test",
    stages,
    leaseSeconds: 120,
  });

const claimCfd = () =>
  claimProgressiveCfdUnit(db, { owner: "isolated-cfd", leaseSeconds: 120, localTimeStepVersion: 1 });

async function fastCfdGeneration(twoProfiles = false) {
  const id = await campaign();
  const profiles = [originalId];
  if (twoProfiles) {
    profiles.push(await newProfile());
    await reconcileCampaignProfileEnrollment(db);
  }
  const generation = await sealProgressiveGeneration(
    db,
    await progressiveScope(id, "cfd-test", profiles, true),
  );
  for (const _profile of profiles) {
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
  }
  return { campaignId: id, generationId: generation.id };
}

async function cfdEvidenceFixture(
  speed = 32.173,
  stage: 2 | 3 = 2,
  extraSpeeds: number[] = [],
  angles = [-2, 0, 2],
  retryWithAllocations = false,
  prepared?: { campaignId: string; leases: ProgressiveCfdLease[] },
  physical: { mediumId?: string; chordM?: number } = {},
  maximumUnits?: number,
  deferSubmission = false,
  historicalRansSweep = false,
  cpuSlots = 1,
  dispatchFixture: {
    historicalTransient?: boolean;
    minimumCriticalMach?: number;
    legacyPolicy?: boolean;
  } = {},
) {
  const campaignId = prepared?.campaignId ?? await campaign("active", [speed, ...extraSpeeds], angles, physical);
  let retriedUnitId: string | undefined;
  let generationId: string | undefined;
  if (!prepared) {
  const legacyScope = dispatchFixture.legacyPolicy
    ? await progressiveScope(campaignId, `legacy-dispatch-${sequence}`, [originalId], true)
    : null;
  if (legacyScope) {
    legacyScope.targets[0].angles = angles;
    delete legacyScope.targets[0].recipes.precise.selectionPolicy;
  }
  const materialized = legacyScope
    ? await sealProgressiveGeneration(db, legacyScope)
    : await materializeProgressiveCampaignScope(
    db,
    campaignId,
    undefined,
    `cfd-evidence-fixture-${sequence}-${stage}`,
  );
  const [existingGeneration] = await db.execute(sql`
    SELECT id FROM progressive_generations
    WHERE campaign_id = ${campaignId}::uuid AND status = 'active'
    ORDER BY created_at DESC, id DESC LIMIT 1
  `);
  generationId = materialized?.id ?? String(existingGeneration?.id);
  if (stage === 3) {
    await db.execute(sql`
      INSERT INTO progressive_work (generation_id, target_id, stage)
      SELECT scope.generation_id, scope.target_id, stages.stage
      FROM progressive_generation_targets scope
      CROSS JOIN generate_series(1, 3) AS stages(stage)
      WHERE scope.generation_id = ${generationId}::uuid
      ON CONFLICT (generation_id, target_id, stage) DO NOTHING
    `);
    const [target] = await db.execute(sql`
      SELECT scope.generation_id, target.physical->'geometry' AS geometry,
        scope.recipes->'neuralfoil' AS recipe
      FROM progressive_generation_targets scope
      JOIN polar_analysis_targets target ON target.id = scope.target_id
      WHERE scope.generation_id = ${generationId}::uuid AND target.airfoil_id = ${originalId}
      ORDER BY scope.target_id LIMIT 1
    `);
    const baseline = (await claimProgressiveWork(db, {
      owner: "isolated-test",
      stages: [1],
      leaseSeconds: 120,
      baselineGroup: {
        generationId: String(target.generation_id),
        airfoilId: originalId,
        geometry: target.geometry,
        recipe: target.recipe,
        maximumAngles: 32768,
      },
    }))!;
    await storeNeuralFoilPrediction(db, baseline, {
      ...predictionFixture(baseline),
      ...(dispatchFixture.minimumCriticalMach != null ? {
        compressibility_diagnostics: {
          critical_mach: baseline.angles.map(() => dispatchFixture.minimumCriticalMach),
        },
      } : {}),
    });
    await db.execute(sql`UPDATE progressive_generations SET stage = 2 WHERE id = ${generationId}::uuid`);
    await initializeProgressiveCfdWork(db);
    await db.execute(sql`UPDATE progressive_work SET state = 'complete', completed_at = clock_timestamp()
      WHERE generation_id = ${generationId}::uuid AND stage = 2`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state = 'gap', attempts = GREATEST(attempts, 1),
      lease_token = NULL, lease_owner = NULL, lease_until = NULL
      WHERE work_id IN (SELECT id FROM progressive_work WHERE generation_id = ${generationId}::uuid AND stage = 2)`);
    await db.execute(sql`UPDATE progressive_generations SET stage = 3 WHERE id = ${generationId}::uuid`);
    await db.execute(sql`UPDATE progressive_generation_cohorts
      SET stage = 3, status = 'active', updated_at = clock_timestamp()
      WHERE generation_id = ${generationId}::uuid`);
  } else {
    const baseline = (await claim([1]))!;
    generationId = baseline.generationId;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    for (let remaining = extraSpeeds.length; remaining > 0; remaining -= 1) {
      const nextBaseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(
        db,
        nextBaseline,
        predictionFixture(nextBaseline),
      );
    }
  }
  await initializeProgressiveCfdWork(db);
  if (retryWithAllocations) {
    const previous = (await claimCfd())!;
    retriedUnitId = previous.id;
    await heartbeatProgressiveCfdUnit(db, previous, {
      attemptActiveSeconds: 120,
      leaseSeconds: 60,
    });
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome = 'failed', finished_at = clock_timestamp()
      WHERE token = ${previous.token}`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state = 'pending', lease_token = NULL,
      lease_owner = NULL, lease_until = NULL WHERE id = ${previous.id}`);
  }
  }
  let leases: ProgressiveCfdLease[];
  try {
    leases = prepared?.leases ?? await claimProgressiveCfdBatch(db, {
      owner: "evidence-fixture",
      leaseSeconds: 120,
      ...(maximumUnits == null ? {} : { maximumUnits }),
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
    });
  } catch (error) {
    console.error(
      "precise fixture claim failed",
      error,
      await db.execute(sql`SELECT work.stage,work.state AS work_state,unit.state,
        unit.lease_token,unit.lease_owner,unit.lease_until,unit.purpose
        FROM progressive_work work LEFT JOIN progressive_cfd_units unit ON unit.work_id=work.id
        WHERE work.generation_id=${generationId}::uuid ORDER BY work.stage,unit.ordinal`),
    );
    throw error;
  }
  const execution = await materializeProgressiveCfdExecution(db, leases[0]);
  const [pool] = await db
    .select()
    .from(solverExecutionPools)
    .where(
      eq(
        solverExecutionPools.solverImplementationId,
        execution.revision.solverImplementationId,
      ),
    )
    .limit(1);
  const [priorAdmission] = await db.select({ enabled: sweeperState.enabled }).from(sweeperState).where(eq(sweeperState.id, 1));
  await db
    .insert(sweeperState)
    .values({ id: 1, enabled: true })
    .onConflictDoUpdate({ target: sweeperState.id, set: { enabled: true } });
  await db
    .update(solverExecutionPools)
    .set({ enabled: true })
    .where(eq(solverExecutionPools.id, pool.id));
  let composed: Awaited<ReturnType<typeof composeProgressiveCfdJob>>;
  try {
    composed = await composeProgressiveCfdJob(db, leases, {
      cpuSlots,
      meshRecoveryVersion: 1,
      uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION,
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
    });
  } finally {
    await db
      .update(solverExecutionPools)
      .set({ enabled: pool.enabled })
      .where(eq(solverExecutionPools.id, pool.id));
    await db
      .update(sweeperState)
      .set({ enabled: prepared ? priorAdmission?.enabled ?? false : false })
      .where(eq(sweeperState.id, 1));
  }
  if (historicalRansSweep) {
    // Reconstruct a historical RANS request while this fixture is unstarted.
    // Never rewrite a submitted request, report, stop fence, or result history.
    expect(stage).toBe(3);
    expect(composed.request.solver?.force_transient).toBe(false);
    const family = execution.snapshot.solver.flowSolverFamily;
    expect(["simpleFoam", "rhoSimpleFoam"]).toContain(family);
    const [airfoil] = await db.select().from(airfoils).where(eq(airfoils.id, leases[0].physical.airfoilId));
    const { request } = buildPolarRequest({
      airfoil: { ...airfoil, points: leases[0].physical.geometry.map(([x, y]) => ({ x, y })) },
      setup: execution.snapshot, aoaList: leases.map((lease) => lease.alpha).sort((a, b) => a - b),
      wave: 1, ransFailurePolicy: "abort_for_precalc", cpuSlots: 1,
    });
    const historicalRequest = {
      ...request, execution_id: composed.request.execution_id,
      expected_execution_pool: composed.request.expected_execution_pool,
      expected_mesh_recovery_version: composed.request.expected_mesh_recovery_version,
      expected_solver_budget_version: composed.request.expected_solver_budget_version,
      resources: composed.request.resources,
    };
    const updated = await db.execute(sql`UPDATE sim_jobs job SET wave=1,method_key='openfoam.rans',
      request_payload=jsonb_set(request_payload,'{engineRequest}',${JSON.stringify(historicalRequest)}::jsonb)
      WHERE job.id=${composed.jobId}::uuid AND job.status='pending' AND job.engine_job_id IS NULL
        AND NOT EXISTS(SELECT 1 FROM result_attempts raw WHERE raw.sim_job_id=job.id)
        AND NOT EXISTS(SELECT 1 FROM progressive_remote_dispatches dispatch WHERE dispatch.sim_job_id=job.id)
        AND NOT EXISTS(SELECT 1 FROM progressive_remote_reports report WHERE report.sim_job_id=job.id)
        AND NOT EXISTS(SELECT 1 FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id=job.id)
      RETURNING id`);
    expect(updated).toEqual([{ id: composed.jobId }]);
    composed = { ...composed, request: historicalRequest };
    expect(composed.request.solver).toMatchObject({ rans_failure_policy: "abort_for_precalc", force_transient: false });
    expect(composed.request.aoa?.angles).toEqual([...angles].sort((a, b) => a - b));
  }
  if (dispatchFixture.historicalTransient) {
    // Reproduce 7f04bf99's historical actual/recorded mismatch before any
    // dispatch or evidence exists. Production history is never rewritten.
    const selected = execution.snapshot.solver.flowSolverFamily;
    const family = selected === "simpleFoam" ? "pimpleFoam" : "rhoPimpleFoam";
    expect(["simpleFoam", "rhoSimpleFoam"]).toContain(selected);
    const [airfoil] = await db.select().from(airfoils).where(eq(airfoils.id, leases[0].physical.airfoilId));
    const request = buildPolarRequest({
      airfoil,
      setup: { ...execution.snapshot, solver: {
        ...execution.snapshot.solver, flowSolverFamily: family, timeCoordinate: undefined,
      } },
      aoaList: leases.map(lease => lease.alpha).sort((a, b) => a - b),
      wave: 2, uransFidelity: "full", cpuSlots,
    }).request;
    request.solver = { ...request.solver, warm_start: true };
    const historicalRequest = {
      ...request, execution_id: composed.request.execution_id,
      expected_execution_pool: composed.request.expected_execution_pool,
      expected_mesh_recovery_version: composed.request.expected_mesh_recovery_version,
      expected_solver_budget_version: composed.request.expected_solver_budget_version,
      resources: composed.request.resources,
    };
    const updated = await db.execute(sql`UPDATE sim_jobs SET wave=2,method_key='openfoam.urans',
      request_payload=jsonb_set(request_payload,'{engineRequest}',${JSON.stringify(historicalRequest)}::jsonb)
      WHERE id=${composed.jobId}::uuid AND status='pending' AND engine_job_id IS NULL
      AND NOT EXISTS(SELECT 1 FROM result_attempts WHERE sim_job_id=${composed.jobId}::uuid)
      RETURNING id`);
    expect(updated).toEqual([{ id: composed.jobId }]);
    composed = { ...composed, request: historicalRequest };
  }
  const engineJobId = composed.request.execution_id!;
  if (!deferSubmission)
    await db
      .update(simJobs)
      .set({ engineJobId, status: "running" })
      .where(eq(simJobs.id, composed.jobId));
  const cells = await db
    .select()
    .from(results)
    .where(eq(results.simJobId, composed.jobId));
  const save = async (
    seconds: unknown,
    regime: "rans" | "urans" = "rans",
    alpha = leases[0].alpha,
    extraPayload: Record<string, unknown> = {},
  ) => {
    const [attempt] = await db
      .insert(resultAttempts)
      .values({
        resultId: (cells.find((cell) => cell.aoaDeg === alpha) ??
          cells.find((cell) => cell.aoaDeg === leases[0].alpha))!.id,
        airfoilId: prepared ? leases[0].physical.airfoilId : originalId,
        bcId: execution.snapshot.preset.legacyBoundaryConditionId!,
        simulationPresetRevisionId: execution.revision.id,
        simJobId: composed.jobId,
        engineJobId,
        aoaDeg: alpha,
        regime,
        status: "failed",
        source: "queued",
        validForPolar: false,
        evidencePayload: {
          ...extraPayload,
          solver_active_seconds: seconds,
          error: "isolated rejected-attempt fixture",
        },
      })
      .returning();
    return attempt.id;
  };
  const record = (ids: string[]) =>
    recordProgressiveCfdEvidence(db, {
      simJobId: composed.jobId,
      engineJobId,
      resultAttemptIds: ids,
    });
  return {
    campaignId,
    leases,
    composed,
    engineJobId,
    execution,
    save,
    record,
    retriedUnitId,
  };
}

async function fitFixture(
  stage: 2 | 3 = 2,
  extraCondition = false,
  angles = [-2, 0, 2],
  maximumUnits?: number,
) {
  const fixture = await cfdEvidenceFixture(
    32.173 + (sequence + 1) / 100,
    stage,
    extraCondition ? [42.173 + (sequence + 1) / 100] : [],
    angles,
    false,
    undefined,
    {},
    maximumUnits,
  );
  const [prediction] = await db.execute(sql`
    SELECT id FROM neuralfoil_predictions WHERE target_id = ${fixture.leases[0].targetId}
      AND epoch_id = ${fixture.leases[0].epochId} ORDER BY created_at DESC, id LIMIT 1
  `);
  const acquire = () =>
    claimProgressivePolarFit(db, {
      predictionId: String(prediction.id),
      owner: "isolated-fit",
      leaseSeconds: 120,
    });
  return { ...fixture, predictionId: String(prediction.id), acquire };
}

async function ambiguousRansFitFixture(stage: 2 | 3 = 3) {
  // The real fitting gateway requires a curve prior with at least two
  // increasing angles. Keep that actual campaign/prediction scope, while
  // bounding the solver execution to the one incident angle under test.
  const fixture = await fitFixture(stage, false, [0, 2], 1);
  expect(fixture.leases).toHaveLength(1);
  expect(fixture.leases[0]).toMatchObject({ stage, alpha: 0 });
  expect(fixture.composed.request.aoa?.angles).toEqual([0]);
  const [prior] = await db.execute(sql`SELECT payload->'alpha' AS alpha,
    jsonb_array_length(payload->'coefficients') AS coefficient_count,
    payload#>'{condition,alpha}' AS condition_angles FROM neuralfoil_predictions WHERE id=${fixture.predictionId}`);
  expect(prior).toEqual({ alpha: [0, 2], coefficient_count: 2, condition_angles: [0, 2] });
  return fixture;
}

function fittingRequest(
  lease: ProgressiveFitLease,
): ProgressivePolarFitRequest {
  const { source } = lease;
  return {
    epoch_id: source.epochId,
    lease_token: lease.token,
    prior: {
      prediction_id: source.predictionId,
      target_signature: source.targetId,
      branch: source.physical.branch,
      alpha: source.prediction.alpha as number[],
      coefficients: source.prediction
        .coefficients as ProgressiveCoefficientVector[],
      standard_deviation: (source.prediction.alpha as number[]).map(() => [
        0.3, 0.02, 0.1,
      ]),
      provenance: {
        model: source.prediction.model,
        geometry_fit: source.prediction.geometry_fit,
        geometry_provenance: source.prediction.geometry_provenance,
      },
    },
    observations: source.evidence.map((row) => ({
      observation_id: row.resultAttemptId,
      result_id: row.resultId,
      attempt_id: row.resultAttemptId,
      lineage_id: row.lineageId,
      target_signature: source.targetId,
      branch: source.physical.branch,
      method: row.stage === 2 ? "openfoam_fast" : "openfoam_precise",
      alpha: row.alpha,
      coefficients: row.payload.converged
        ? [
            Number(row.payload.cl),
            Number(row.payload.cd),
            Number(row.payload.cm),
          ]
        : null,
      standard_error: row.payload.converged ? [0.02, 0.002, 0.003] : null,
      eligible: row.payload.converged === true,
      numerical_convergence: row.payload.converged
        ? "converged"
        : "unconverged",
      statistical_certification: row.payload.converged
        ? "steady"
        : "insufficient_evidence",
      exclusion_reason: row.payload.converged ? null : "insufficient_evidence",
    })),
    histories: [],
    history_policy: null,
    policy: {
      policy_id: "isolated-fit-policy",
      fast_discrepancy_std: [0.4, 0.4, 0.1],
      precise_discrepancy_std: [0.15, 0.15, 0.03],
      slope_std: [0.5, 0.3, 0.1],
      local_std: [0.15, 0.2, 0.03],
      fast_noise_floor: [0.03, 0.03, 0.005],
      precise_noise_floor: [0.01, 0.01, 0.001],
      correlation_length_deg: 2,
      lineage_correlation: 0.8,
      calibration_status: "unvalidated",
    },
  };
}

function pythonFixtureEnvironment() {
  return {
    ...process.env,
    PATH: [resolve(ROOT, ".venv", "bin"), process.env.PATH].filter(Boolean).join(delimiter),
    PYTHONPATH: [resolve(ROOT, "src"), process.env.PYTHONPATH]
      .filter(Boolean)
      .join(delimiter),
  };
}

function fitUsingPython(
  request: ProgressivePolarFitRequest,
): Promise<ProgressivePolarFitResponse> {
  return new Promise((resolveResponse, reject) => {
    const child = spawn(
      process.env.XFOILFOAM_PYTHON ?? process.env.PYTHON ?? "python3",
      [resolve(ROOT, "tests/progressive_fit_gateway_fixture.py")],
      { cwd: ROOT, env: pythonFixtureEnvironment(), stdio: ["pipe", "pipe", "pipe"] },
    );
    let output = "";
    let errors = "";
    const deadline = setTimeout(() => child.kill("SIGKILL"), 20_000);
    child.stdout.on("data", (chunk) => {
      output += chunk.toString();
    });
    child.stderr.on("data", (chunk) => {
      errors = (errors + chunk.toString()).slice(-4000);
    });
    child.on("error", (error) => {
      clearTimeout(deadline);
      reject(error);
    });
    child.on("close", (code) => {
      clearTimeout(deadline);
      if (code !== 0)
        reject(new Error(`Progressive fit gateway failed: ${errors}`));
      else {
        try {
          resolveResponse(JSON.parse(output));
        } catch (error) {
          reject(error);
        }
      }
    });
    child.stdin.end(JSON.stringify(request));
  });
}

function executionStopProof(engineJobId: string): EngineExecutionStopProof {
  return {
    version: 1,
    job_id: engineJobId,
    execution_stopped: true,
    producer_stopped: true,
    namespace_verified: true,
    remaining: [],
    observed_at: new Date().toISOString(),
    error: null,
    fence: "terminal_result",
  };
}

async function addNeverStartedAttemptHistory(
  fixture: { composed: { jobId: string } },
  lease: ProgressiveCfdLease,
) {
  const [currentJob] = await db.execute(sql`
    SELECT airfoil_id, bc_ids, reference_chord_m, campaign_id,
      simulation_preset_revision_id, request_payload
    FROM sim_jobs WHERE id = ${fixture.composed.jobId}::uuid
  `);
  const [currentEpoch] = await db.execute(sql`
    SELECT generation.epoch_id
    FROM progressive_cfd_units unit
    JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_generations generation ON generation.id = work.generation_id
    WHERE unit.id = ${lease.id}::uuid
  `);
  const priorJobId = randomUUID();
  const priorToken = randomUUID();
  const proof = {
    ...executionStopProof(priorJobId),
    fence: "cancel_marker" as const,
    ownership_basis: "never_started_cancellation_fence" as const,
  };
  await db.execute(sql`
    INSERT INTO sim_jobs
      (id, engine_job_id, airfoil_id, bc_ids, reference_chord_m, campaign_id,
       simulation_preset_revision_id, status, engine_state, request_payload,
       "ingestedAt", "finishedAt")
    VALUES (${priorJobId}::uuid, ${priorJobId}, ${currentJob.airfoil_id},
      ${JSON.stringify(currentJob.bc_ids)}::jsonb, ${currentJob.reference_chord_m},
      ${currentJob.campaign_id}, ${currentJob.simulation_preset_revision_id},
      'cancelled'::sim_job_status, 'cancelled',
      ${JSON.stringify(currentJob.request_payload)}::jsonb,
      clock_timestamp(), clock_timestamp())
  `);
  await db.execute(sql`
    INSERT INTO progressive_cfd_attempts
      (token, unit_id, owner, execution_recipe_id, sim_job_id, started_at,
       lease_until, outcome, active_seconds, finished_at, error)
    SELECT ${priorToken}::uuid, unit_id, owner, execution_recipe_id,
      ${priorJobId}::uuid, started_at - interval '1 second',
      started_at - interval '1 second', 'cancelled', 0,
      started_at - interval '1 second', 'never-started fixture history'
    FROM progressive_cfd_attempts WHERE token = ${lease.token}::uuid
  `);
  await db.execute(sql`
    INSERT INTO progressive_cfd_execution_stops
      (sim_job_id, engine_job_id, epoch_id, proof, proof_signature, observed_at)
    VALUES (${priorJobId}::uuid, ${priorJobId}, ${currentEpoch.epoch_id}::uuid,
      ${JSON.stringify(proof)}::jsonb, ${analysisContentHash(proof)}, clock_timestamp())
  `);
}

describe("progressive durable stage transitions", () => {
  it("keeps campaign coverage tied to stored predictions and each current target scope", async () => {
    const fixture = await cfdEvidenceFixture(32.713, 2, [42.713]);
    const source = fixture.leases[0];
    const evidence = await fixture.save(10);
    await fixture.record([evidence]);
    const read = async () => {
      const page = await campaignAirfoilRows(db, fixture.campaignId);
      const row = page.items.find((item) => item.airfoilId === originalId)!;
      const [condition] = await db.execute(sql`SELECT id FROM sim_campaign_conditions
        WHERE campaign_id=${fixture.campaignId} AND simulation_preset_revision_id=${source.revisionId}`);
      return row.perCondition.find((cell) => cell.conditionId === condition.id)!;
    };
    expect((await read()).progressive).toMatchObject({ requested: 3, preliminary: 3, cfdEvidence: 1 });
    expect((await read()).solved).toBe(0);
    await db.execute(sql`UPDATE progressive_generations SET status='complete' WHERE id=${source.generationId}`);
    expect((await read()).progressive?.cfdEvidence).toBe(1);
    await db.execute(sql`UPDATE progressive_generations SET status='active' WHERE id=${source.generationId}`);
    await db.execute(sql`UPDATE progressive_work SET state='gap' WHERE generation_id=${source.generationId} AND stage=1`);
    expect((await read()).progressive?.preliminary).toBe(3);

    const expansionId = randomUUID();
    await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature)
      SELECT ${expansionId},epoch_id,campaign_id,plan_revision_id,${expansionId},scope_signature
      FROM progressive_generations WHERE id=${source.generationId}`);
    await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
      SELECT ${expansionId},target_id,revision_id,angles,recipes FROM progressive_generation_targets
      WHERE generation_id=${source.generationId} AND target_id<>${source.targetId}`);
    expect((await read()).progressive?.cfdEvidence).toBe(1);

    await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
      SELECT ${expansionId},target_id,revision_id,angles,recipes FROM progressive_generation_targets
      WHERE generation_id=${source.generationId} AND target_id=${source.targetId}`);
    expect((await read()).progressive).toMatchObject({ preliminary: 3, cfdEvidence: 0, fastComplete: 0, preciseComplete: 0 });
    const rollback = new Error("restore missing-prediction fixture");
    await expect(db.transaction(async (transaction) => {
      await transaction.execute(sql`DELETE FROM neuralfoil_predictions WHERE target_id=${source.targetId}`);
      await transaction.execute(sql`UPDATE progressive_work SET state='complete' WHERE generation_id=${source.generationId} AND stage=1`);
      const page = await campaignAirfoilRows(transaction as unknown as DB, fixture.campaignId);
      expect(page.items[0].perCondition.filter((cell) => cell.progressive?.preliminary === 0)).toHaveLength(1);
      throw rollback;
    })).rejects.toBe(rollback);
    await db.execute(sql`UPDATE sim_campaign_conditions SET status='released'
      WHERE campaign_id=${fixture.campaignId} AND simulation_preset_revision_id=${source.revisionId}`);
    expect((await read()).progressive).toBeUndefined();
  }, 120_000);

  it("counts the sealed NeuralFoil scope when its prediction exists and none when absent", async () => {
    const fixture = await cfdEvidenceFixture(32.913);
    const source = fixture.leases[0];
    const read = async () => {
      const page = await campaignAirfoilRows(db, fixture.campaignId);
      const row = page.items.find((item) => item.airfoilId === originalId)!;
      const [condition] = await db.execute(sql`SELECT id FROM sim_campaign_conditions
        WHERE campaign_id=${fixture.campaignId} AND simulation_preset_revision_id=${source.revisionId}`);
      return row.perCondition.find((cell) => cell.conditionId === condition.id)!.progressive;
    };

    expect(await read()).toMatchObject({ requested: 3, preliminary: 3 });
    await db.execute(sql`DELETE FROM neuralfoil_predictions
      WHERE target_id=${source.targetId} AND epoch_id=${source.epochId}`);
    expect(await read()).toMatchObject({ requested: 3, preliminary: 0 });
  }, 120_000);

  it("keeps progressive coverage visible without legacy progress rows", async () => {
    const fixture = await cfdEvidenceFixture(32.713, 2, [42.713]);
    const source = fixture.leases[0];
    const legacyProgressRows = await db.execute(sql`
      SELECT condition_id, requested::int AS requested
      FROM sim_campaign_progress
      WHERE campaign_id = ${fixture.campaignId}
      ORDER BY condition_id
    `);
    expect(legacyProgressRows).toHaveLength(2);
    expect(legacyProgressRows.every((row) => Number(row.requested) === 3)).toBe(
      true,
    );
    const expectedCoverage = {
      requested: 3,
      preliminary: 3,
      cfdEvidence: 0,
      fastComplete: 0,
      preciseComplete: 0,
    };
    await db.execute(sql`
      UPDATE sim_campaign_progress
      SET requested = 99, solved = 17
      WHERE campaign_id = ${fixture.campaignId}
        AND condition_id = (
          SELECT condition_id
          FROM sim_campaign_progress
          WHERE campaign_id = ${fixture.campaignId}
          ORDER BY condition_id
          LIMIT 1
        )
    `);
    const beforeDeletion = await campaignSummary(db, fixture.campaignId);
    expect(beforeDeletion.totals).toMatchObject({
      requested: 6,
      solved: 0,
      remaining: 6,
    });
    expect(beforeDeletion.conditions.map((condition) => condition.progressive))
      .toEqual([expectedCoverage, expectedCoverage]);
    expect(beforeDeletion.conditions[0]?.counters).toMatchObject({
      requested: 3,
      solved: 0,
      remaining: 3,
    });
    const mixedListed = await listCampaigns(db, {
      statuses: ["active"],
      limit: 100,
    });
    expect(
      mixedListed.items.find((item) => item.id === fixture.campaignId)?.totals,
    ).toMatchObject({ requested: 6, solved: 0, remaining: 6 });
    const mixedFastListed = await listCampaignsFast(db, {
      statuses: ["active"],
      limit: 100,
    });
    expect(
      mixedFastListed.items.find((item) => item.id === fixture.campaignId)?.totals,
    ).toMatchObject({ requested: 6, solved: 0, remaining: 6 });
    await db.execute(
      sql`DELETE FROM sim_campaign_progress WHERE campaign_id=${fixture.campaignId}`,
    );

    const summary = await campaignSummary(db, fixture.campaignId);
    expect(summary.conditions.map((condition) => condition.progressive)).toEqual([
      expectedCoverage,
      expectedCoverage,
    ]);
    expect(summary.conditions[0]?.progressive).toMatchObject({
      requested: 3,
      preliminary: 3,
      cfdEvidence: 0,
      fastComplete: 0,
      preciseComplete: 0,
    });
    expect(summary.conditions[0]?.counters).toMatchObject({
      requested: 3,
      solved: 0,
      remaining: 3,
    });
    const campaignUpdatedAt = new Date("2020-01-01T00:00:00.000Z");
    const jobUpdatedAt = new Date("2021-01-01T00:00:00.000Z");
    const jobActivityAt = new Date("2022-01-01T00:00:00.000Z");
    await db
      .update(simCampaigns)
      .set({ updatedAt: campaignUpdatedAt })
      .where(eq(simCampaigns.id, fixture.campaignId));
    await db
      .update(simJobs)
      .set({ updatedAt: jobUpdatedAt, polledAt: jobActivityAt })
      .where(eq(simJobs.id, fixture.composed.jobId));
    const listed = await listCampaigns(db, {
      statuses: ["active"],
      limit: 100,
    });
    const listedCampaign = listed.items.find(
      (item) => item.id === fixture.campaignId,
    );
    expect(listedCampaign?.totals).toMatchObject({
      requested: 6,
      solved: 0,
      remaining: 6,
    });
    expect(listedCampaign?.activityAt).toBeDefined();
    expect(new Date(listedCampaign!.activityAt!).toISOString()).toBe(
      jobActivityAt.toISOString(),
    );
    const sharedRequestId = randomUUID();
    await db.execute(sql`
      INSERT INTO sim_urans_requests
        (id, airfoil_id, revision_id, aoa_deg, fidelity, state)
      VALUES
        (${sharedRequestId}, ${originalId}, ${source.revisionId}, 0, 'precalc', 'running')
    `);
    await db.execute(sql`
      INSERT INTO sim_urans_request_campaigns (request_id, campaign_id, state)
      VALUES (${sharedRequestId}, ${fixture.campaignId}, 'active')
    `);
    const sharedActivityAt = new Date("2023-01-01T00:00:00.000Z");
    const [sharedJob] = await db
      .insert(simJobs)
      .values({
        engineJobId: `${PREFIX}-shared-activity`,
        airfoilId: originalId,
        bcIds: [fixture.execution.snapshot.preset.legacyBoundaryConditionId!],
        simulationPresetRevisionId: source.revisionId,
        jobKind: "targeted",
        referenceChordM:
          fixture.execution.snapshot.referenceGeometry.referenceLengthM,
        wave: 1,
        status: "running",
        totalCases: 1,
        completedCases: 0,
        requestPayload: { uransRequestId: sharedRequestId },
        updatedAt: sharedActivityAt,
        polledAt: sharedActivityAt,
      })
      .returning({ id: simJobs.id });
    await db.execute(sql`
      UPDATE sim_urans_requests
      SET sim_job_id = ${sharedJob.id}
      WHERE id = ${sharedRequestId}
    `);
    try {
      const withSharedActivity = await listCampaigns(db, {
        statuses: ["active"],
        limit: 100,
      });
      const campaignWithSharedActivity = withSharedActivity.items.find(
        (item) => item.id === fixture.campaignId,
      );
      expect(campaignWithSharedActivity?.activityAt).toBeDefined();
      expect(
        new Date(campaignWithSharedActivity!.activityAt!).toISOString(),
      ).toBe(sharedActivityAt.toISOString());
    } finally {
      await db.delete(simJobs).where(eq(simJobs.id, sharedJob.id));
      await db.execute(
        sql`DELETE FROM sim_urans_requests WHERE id = ${sharedRequestId}`,
      );
    }
    const page = await campaignAirfoilRows(db, fixture.campaignId);
    const row = page.items.find((item) => item.airfoilId === originalId)!;
    const [condition] = await db.execute(
      sql`SELECT id FROM sim_campaign_conditions
      WHERE campaign_id=${fixture.campaignId} AND simulation_preset_revision_id=${source.revisionId}`,
    );
    const cell = row.perCondition.find(
      (item) => item.conditionId === condition.id,
    )!;
    expect(cell.progressive).toMatchObject({ requested: 3 });
    expect(cell.solved).toBe(0);
  }, 120_000);

  it.skipIf(process.env.PROGRESSIVE_PREDICTION_REPAIR_LIVE !== "1")(
    "repairs real old-engine geometry gaps through the new prediction engine without CFD replay",
    async () => {
      const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
      const engines = localPredictionRepairEngines(root);
      expect(
        (await engines.original.healthDetails())
          .neuralfoil_geometry_fit_version,
      ).not.toBe(2);
      expect(
        (await engines.repaired.healthDetails())
          .neuralfoil_geometry_fit_version,
      ).toBe(2);
      const [state] = await db.execute(
        sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
      );
      await db.execute(
        sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`,
      );
      try {
        for (const profile of ["b707b", "b707c", "cap21c", "e49"]) {
          const geometry = trustedRepairGeometry(root, profile);
          await db
            .update(airfoils)
            .set({ points: geometry.points })
            .where(eq(airfoils.id, originalId));
          const campaignId = await campaign();
          const generation = await materializeProgressiveCampaignScope(
            db,
            campaignId,
          );
          const original = await runProgressiveBaselineBatch(
            db,
            engines.original,
            `real-old-fit-${profile}`,
            { requireSweeperEnabled: true },
          );
          expect(original).toMatchObject({ claimed: 1, stored: 0 });
          expect(original.errors.join(" ")).toContain(
            "not represented accurately enough",
          );
          const before =
            await db.execute(sql`SELECT work.id, work.state, work.error, work.stage, generation.stage AS campaign_stage
          FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
          WHERE generation.id = ${generation!.id}::uuid ORDER BY work.stage`);
          expect(before[0]).toMatchObject({ state: "gap", campaign_stage: 2 });
          const receipt = await repairMissingPredictions(
            db,
            engines.repaired,
            campaignId,
            1,
          );
          expect(receipt).toEqual({
            claimed: 1,
            stored: 1,
            gaps: 0,
            errors: [],
          });
          expect(
            await db.execute(sql`SELECT work.id, work.state, work.error, work.stage, generation.stage AS campaign_stage
          FROM progressive_work work JOIN progressive_generations generation ON generation.id = work.generation_id
          WHERE generation.id = ${generation!.id}::uuid ORDER BY work.stage`),
          ).toEqual(before);
          const [stored] =
            await db.execute(sql`SELECT prediction.id, prediction.payload, scope.revision_id
          FROM progressive_prediction_repairs repair JOIN neuralfoil_predictions prediction ON prediction.id = repair.prediction_id
          JOIN progressive_work work ON work.id = repair.work_id
          JOIN progressive_generation_targets scope ON scope.generation_id = work.generation_id AND scope.target_id = work.target_id
          WHERE work.generation_id = ${generation!.id}::uuid`);
          const payload = stored.payload as {
            coefficients: number[][];
            geometry_fit: { method: string };
            cfd_evidence: boolean;
          };
          expect(payload.geometry_fit.method).toBe(
            "retained-polyline-segment-sampling-v1",
          );
          expect(payload.cfd_evidence).toBe(false);
          expect(
            payload.coefficients.every(
              (row) => row.every(Number.isFinite) && row[1] > 0,
            ),
          ).toBe(true);
          expect(
            (
              await publicProgressivePolars(
                db,
                originalId,
                String(stored.revision_id),
              )
            ).some((series) => series.modelId === stored.id),
          ).toBe(true);
          expect(
            (
              await db.execute(
                sql`SELECT count(*)::integer AS jobs FROM sim_jobs WHERE campaign_id = ${campaignId}::uuid`,
              )
            )[0].jobs,
          ).toBe(0);
          console.log(
            JSON.stringify({
              operation: "real-missing-prediction-repair",
              profile,
              geometrySha256: geometry.sha256,
              predictionId: stored.id,
              rows: payload.coefficients.length,
              originalGapPreserved: true,
              campaignStage: 2,
              cfdJobs: 0,
            }),
          );
        }
      } finally {
        await db
          .update(airfoils)
          .set({ points })
          .where(eq(airfoils.id, originalId));
        await db.execute(
          sql`UPDATE sweeper_state SET enabled = ${state.enabled} WHERE id = 1`,
        );
      }
    },
    120000,
  );

  it("supplemental prediction repair preserves advanced stages, gap history and existing CFD ownership", async () => {
    const campaignId = await campaign("active", [32.1741]);
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    await failProgressiveWork(
      db,
      baseline,
      "original geometry fit unavailable",
      false,
    );
    await initializeProgressiveCfdWork(db);
    const [state] = await db.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    await db.execute(sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`);
    try {
      const before =
        await db.execute(sql`SELECT generation.stage, work.id, work.state, work.attempts
        FROM progressive_generations generation JOIN progressive_work work ON work.generation_id = generation.id
        WHERE generation.id = ${baseline.generationId}::uuid ORDER BY work.stage`);
      const unitsBefore =
        await db.execute(sql`SELECT unit.* FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
        WHERE work.generation_id = ${baseline.generationId}::uuid ORDER BY unit.id`);
      expect(before[0].stage).toBe(2);
      const leases = await Promise.all([
        claimMissingPredictionRepair(db, campaignId, "repair-first"),
        claimMissingPredictionRepair(db, campaignId, "repair-second"),
      ]);
      expect(leases.filter(Boolean)).toHaveLength(1);
      const lease = leases.find(Boolean)!;
      const payload = predictionFixture(lease);
      const rollback = new Error("isolated repair lifecycle rollback");
      await expect(
        db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await connection.execute(
            sql`UPDATE sim_campaigns SET status = 'cancelled' WHERE id = ${campaignId}::uuid`,
          );
          await expect(
            storeRepairedPrediction(connection, lease, payload),
          ).rejects.toThrow("obsolete or expired");
          throw rollback;
        }),
      ).rejects.toBe(rollback);
      await expect(
        storeRepairedPrediction(db, { ...lease, token: randomUUID() }, payload),
      ).rejects.toThrow("obsolete or expired");
      await expect(
        storeRepairedPrediction(db, lease, {
          ...payload,
          target_signature: "other",
        }),
      ).rejects.toThrow("sealed target");
      await expect(
        storeRepairedPrediction(db, lease, {
          ...payload,
          geometry_fit: { rms_chord: 1, maximum_chord: 2 },
        }),
      ).rejects.toThrow("provenance");
      const predictionId = await storeRepairedPrediction(db, lease, payload);
      expect(await storeRepairedPrediction(db, lease, payload)).toBe(
        predictionId,
      );
      await expect(
        storeRepairedPrediction(db, lease, {
          ...payload,
          prediction_id: "b".repeat(64),
        }),
      ).rejects.toThrow("changed content");
      expect(
        await claimMissingPredictionRepair(db, campaignId, "after-success"),
      ).toBeNull();
      expect(
        await db.execute(sql`SELECT generation.stage, work.id, work.state, work.attempts
        FROM progressive_generations generation JOIN progressive_work work ON work.generation_id = generation.id
        WHERE generation.id = ${baseline.generationId}::uuid ORDER BY work.stage`),
      ).toEqual(before);
      expect(
        await db.execute(sql`SELECT unit.* FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
        WHERE work.generation_id = ${baseline.generationId}::uuid ORDER BY unit.id`),
      ).toEqual(unitsBefore);
      const [history] = await db.execute(
        sql`SELECT outcome, error FROM progressive_work_attempts WHERE token = ${baseline.token}::uuid`,
      );
      expect(history).toEqual({
        outcome: "failed",
        error: "original geometry fit unavailable",
      });
      const [fit] = await db.execute(
        sql`SELECT state FROM progressive_polar_fit_work WHERE prediction_id = ${predictionId}`,
      );
      expect(fit.state).toBe("pending");
      expect(
        (
          await publicProgressivePolars(
            db,
            baseline.physical.airfoilId,
            baseline.revisionId,
          )
        ).some((series) => series.targetId === baseline.targetId),
      ).toBe(true);
    } finally {
      await db.execute(
        sql`UPDATE sweeper_state SET enabled = ${state.enabled} WHERE id = 1`,
      );
    }
  });

  it("supplemental prediction repair respects pause, obsolete ownership and bounded retry history", async () => {
    const campaignId = await campaign("active", [36.174]);
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    const [state] = await db.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    await db.execute(sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`);
    try {
      expect(
        await claimMissingPredictionRepair(db, campaignId, "not-a-gap"),
      ).toBeNull();
      await failProgressiveWork(db, baseline, "geometry unavailable", false);
      await db.execute(
        sql`UPDATE sim_campaigns SET status = 'paused' WHERE id = ${campaignId}::uuid`,
      );
      expect(
        await claimMissingPredictionRepair(db, campaignId, "paused"),
      ).toBeNull();
      await db.execute(
        sql`UPDATE sim_campaigns SET status = 'active' WHERE id = ${campaignId}::uuid`,
      );
      const first = (await claimMissingPredictionRepair(
        db,
        campaignId,
        "first",
      ))!;
      await db.execute(
        sql`UPDATE progressive_prediction_repairs SET lease_until = clock_timestamp() - interval '1 second' WHERE work_id = ${first.workId}::uuid`,
      );
      const second = (await claimMissingPredictionRepair(
        db,
        campaignId,
        "second",
      ))!;
      expect(second.token).not.toBe(first.token);
      await expect(
        storeRepairedPrediction(db, first, predictionFixture(first)),
      ).rejects.toThrow("obsolete or expired");
      await failPredictionRepair(db, second, "second transport failure", true);
      expect(
        await claimMissingPredictionRepair(db, campaignId, "third"),
      ).toBeNull();
      const attempts = await db.execute(
        sql`SELECT outcome FROM progressive_prediction_repair_attempts WHERE work_id = ${first.workId}::uuid ORDER BY created_at`,
      );
      expect(attempts.map((attempt) => attempt.outcome)).toEqual([
        "expired",
        "failed",
      ]);
      expect(
        (
          await db.execute(
            sql`SELECT stage FROM progressive_generations WHERE id = ${baseline.generationId}::uuid`,
          )
        )[0].stage,
      ).toBe(2);
    } finally {
      await db.execute(
        sql`UPDATE sweeper_state SET enabled = ${state.enabled} WHERE id = 1`,
      );
    }
  });

  it("supplemental prediction repair exhausts an expired final retry without leaving a live lease", async () => {
    const campaignId = await campaign("active", [38.174]);
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    await failProgressiveWork(db, baseline, "geometry unavailable", false);
    const [state] = await db.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    await db.execute(sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`);
    try {
      const first = (await claimMissingPredictionRepair(
        db,
        campaignId,
        "first",
      ))!;
      await failPredictionRepair(
        db,
        first,
        "temporary transport failure",
        true,
      );
      const second = (await claimMissingPredictionRepair(
        db,
        campaignId,
        "second",
      ))!;
      await db.execute(
        sql`UPDATE progressive_prediction_repairs SET lease_until = clock_timestamp() - interval '1 second' WHERE work_id = ${second.workId}::uuid`,
      );
      expect(
        await claimMissingPredictionRepair(db, campaignId, "third"),
      ).toBeNull();
      const [repair] = await db.execute(
        sql`SELECT state, lease_token, attempts FROM progressive_prediction_repairs WHERE work_id = ${second.workId}::uuid`,
      );
      expect(repair).toEqual({ state: "gap", lease_token: null, attempts: 2 });
      expect(
        (
          await db.execute(
            sql`SELECT outcome FROM progressive_prediction_repair_attempts WHERE work_id = ${second.workId}::uuid ORDER BY created_at`,
          )
        ).map((attempt) => attempt.outcome),
      ).toEqual(["failed", "expired"]);
    } finally {
      await db.execute(
        sql`UPDATE sweeper_state SET enabled = ${state.enabled} WHERE id = 1`,
      );
    }
  });

  it("recovers only expired unbound claims, bounds retries, and advances an evidence-free fast gap", async () => {
    const campaignId = await campaign();
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    const count = await initializeProgressiveCfdWork(db);
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "unbound-before-submit",
      leaseSeconds: 120,
    });
    expect(leases).toHaveLength(count);
    expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
      retried: 0,
      gaps: 0,
    });
    const expire = () =>
      db.execute(
        sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 second' WHERE work_id = ${leases[0].workId}`,
      );
    await expire();
    const receipts = await Promise.all([
      recoverUnboundProgressiveCfdLeases(db),
      recoverUnboundProgressiveCfdLeases(db),
    ]);
    expect(
      receipts.reduce((total, receipt) => total + receipt.retried, 0),
    ).toBe(count);
    const retried = await claimProgressiveCfdBatch(db, {
      owner: "unbound-retry",
      leaseSeconds: 120,
    });
    expect(retried).toHaveLength(count);
    expect(
      retried.every(
        (lease) => !leases.some((previous) => previous.token === lease.token),
      ),
    ).toBe(true);
    await expire();
    expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
      retried: 0,
      gaps: count,
    });
    expect(
      await claimProgressiveCfdBatch(db, {
        owner: "unbound-exhausted",
        leaseSeconds: 120,
      }),
    ).toHaveLength(0);
    const attempts = await db.execute(
      sql`SELECT outcome, sim_job_id, active_seconds FROM progressive_cfd_attempts WHERE unit_id = ANY(${sql`ARRAY[${sql.join(
        leases.map((lease) => sql`${lease.id}::uuid`),
        sql`, `,
      )}]`})`,
    );
    expect(attempts).toHaveLength(count * 2);
    expect(
      attempts.every(
        (attempt) =>
          attempt.outcome === "expired" &&
          attempt.sim_job_id === null &&
          Number(attempt.active_seconds) === 0,
      ),
    ).toBe(true);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 1,
    });
    const [generation] = await db.execute(
      sql`SELECT stage FROM progressive_generations WHERE id = ${baseline.generationId}`,
    );
    expect(generation.stage).toBe(3);
    expect(await db.select().from(resultAttempts)).toHaveLength(0);
  });

  it("never treats a bound job as safe to retry just because its work lease expired", async () => {
    const fixture = await cfdEvidenceFixture();
    await db.execute(
      sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 second' WHERE work_id = ${fixture.leases[0].workId}`,
    );
    expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
      retried: 0,
      gaps: 0,
    });
    const units = await db.execute(
      sql`SELECT state, lease_token FROM progressive_cfd_units WHERE work_id = ${fixture.leases[0].workId}`,
    );
    expect(
      units.every(
        (unit) =>
          unit.state === "leased" &&
          fixture.leases.some((lease) => lease.token === unit.lease_token),
      ),
    ).toBe(true);
    expect(
      await claimProgressiveCfdBatch(db, {
        owner: "no-duplicate-bound-work",
        leaseSeconds: 120,
      }),
    ).toHaveLength(0);
  });

  it("defers automatic recovery while progressive admission is held, then recovers after release", async () => {
    const unboundCampaignId = await campaign();
    await materializeProgressiveCampaignScope(db, unboundCampaignId);
    const unboundBaseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(
      db,
      unboundBaseline,
      predictionFixture(unboundBaseline),
    );
    const unboundCount = await initializeProgressiveCfdWork(db);
    const unboundLeases = await claimProgressiveCfdBatch(db, {
      owner: "admission-lock-unbound-recovery",
      leaseSeconds: 120,
    });
    expect(unboundLeases).toHaveLength(unboundCount);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET lease_until = clock_timestamp() - interval '1 second'
      WHERE id IN (${sql.join(
        unboundLeases.map((lease) => sql`${lease.id}::uuid`),
        sql`, `,
      )})
    `);

    const inactiveCampaignId = await campaign();
    await materializeProgressiveCampaignScope(db, inactiveCampaignId);
    const inactiveBaseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(
      db,
      inactiveBaseline,
      predictionFixture(inactiveBaseline),
    );
    await initializeProgressiveCfdWork(db);
    const inactiveLeases = await claimProgressiveCfdBatch(db, {
      owner: "admission-lock-inactive-recovery",
      leaseSeconds: 120,
    });
    expect(inactiveLeases.length).toBeGreaterThan(0);
    const inactiveLease = inactiveLeases[0];
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, retry_after = NULL, active_seconds = 1,
        error = 'Inactive remote delivery has unresolved evidence'
      WHERE id = ${inactiveLease.id}::uuid
    `);

    const terminalFixture = await fitFixture(2, false, [0]);
    const terminalLease = terminalFixture.leases[0];
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: terminalFixture.composed.jobId,
      proof: executionStopProof(terminalFixture.engineJobId),
    });
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', sim_job_id = ${terminalFixture.composed.jobId}::uuid,
        error = 'terminal execution has no measured case evidence'
      WHERE token = ${terminalLease.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, attempts = 1, active_seconds = 0,
        error = 'terminal execution has no measured case evidence'
      WHERE id = ${terminalLease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work
      SET state = 'gap', error = 'terminal execution has no measured case evidence'
      WHERE id = ${terminalLease.workId}::uuid
    `);

    const owner = createClient({ url: targetUrl.toString(), max: 1 });
    let release!: () => void;
    let signalLocked!: () => void;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    const locked = new Promise<void>((resolve) => {
      signalLocked = resolve;
    });
    const holding = owner.db.transaction(async (transaction) => {
      await acquireProgressiveAdmissionLock(transaction as unknown as DB);
      signalLocked();
      await released;
    });
    try {
      await Promise.race([
        locked,
        holding.then(() => {
          throw new Error("Admission lock owner exited before acquisition");
        }),
      ]);
      expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
        retried: 0,
        gaps: 0,
      });
      expect(await recoverInactiveProgressiveRemoteGaps(db)).toBe(0);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);

      for (const recover of [
        (connection: DB) => requeueProgressiveCompletionRetries(connection, {
          campaignId: unboundCampaignId, expectedCount: 1,
        }),
        (connection: DB) => recoverStaleProgressiveRemoteDispatches(connection, {
          campaignId: unboundCampaignId, expectedJobs: 1,
        }),
      ]) {
        await expect(db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`SET LOCAL lock_timeout = '100ms'`);
          await recover(connection);
        })).rejects.toMatchObject({ code: "55P03" });
      }

      release();
      await holding;

      expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
        retried: unboundCount,
        gaps: 0,
      });
      expect(await recoverInactiveProgressiveRemoteGaps(db)).toBe(1);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    } finally {
      release();
      await holding.catch(() => undefined);
      await owner.sql.end();
    }
  });

  it("requeues only bounded inactive remote delivery gaps", async () => {
    const campaignId = await campaign();
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "inactive-remote-gap-recovery",
      leaseSeconds: 120,
    });
    expect(leases.length).toBeGreaterThanOrEqual(2);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        attempts = CASE WHEN id = ${leases[1].id}::uuid THEN 3 ELSE 2 END,
        active_seconds = 1,
        error = 'Inactive remote delivery has unresolved evidence'
      WHERE id IN (${leases[0].id}::uuid, ${leases[1].id}::uuid)
    `);
    expect(await recoverInactiveProgressiveRemoteGaps(db)).toBe(1);
    const rows = await db.execute(sql`
      SELECT id, state, attempts, error FROM progressive_cfd_units
      WHERE id IN (${leases[0].id}::uuid, ${leases[1].id}::uuid)
      ORDER BY id
    `);
    expect(rows).toHaveLength(2);
    const recovered = rows.find((row) => row.id === leases[0].id)!;
    const exhausted = rows.find((row) => row.id === leases[1].id)!;
    expect(recovered).toMatchObject({
      state: "pending",
      attempts: 2,
      error: "Retrying after inactive remote delivery",
    });
    expect(exhausted).toMatchObject({
      state: "gap",
      attempts: 3,
      error: "Inactive remote delivery has unresolved evidence",
    });
  });

  it.each([
    { state: "completed", sources: "physical" },
    { state: "failed", sources: "physical" },
    { state: "cancelled", sources: "physical" },
    { state: "failed", sources: "metadata" },
    { state: "failed", sources: "diagnostics" },
    { state: "completed", sources: "other-angle" },
    { state: "failed", sources: "archived" },
  ] as const)("terminal evidence inventory preserves exact ownership only for physical sources ($state/$sources)", async ({ state, sources }) => {
    const angles = [-4, -2, 0, 2, 4, 6, 8, 10];
    const campaignId = await campaign("active", [32.173 + (sequence + 1) / 100], angles);
    await materializeProgressiveCampaignScope(db, campaignId);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    await db.execute(sql`UPDATE progressive_cfd_units unit
      SET state = 'gap', error = 'Isolated fast-stage gap fixture'
      FROM progressive_work work
      WHERE work.id = unit.work_id AND work.generation_id = ${baseline.generationId}::uuid AND work.stage = 2`);
    await advanceProgressiveCfdStages(db);
    await initializeProgressiveCfdWork(db);
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "terminal-inventory-precise-fixture", leaseSeconds: 120,
      solverBudgetVersion: 2, localTimeStepVersion: 1,
    });
    const fixture = await cfdEvidenceFixture(undefined, 3, [], angles, false, { campaignId, leases });
    expect(fixture.leases).toHaveLength(8);
    const executionId = fixture.composed.jobId;
    const rollback = new Error("Restore isolated terminal inventory recovery fixture");
    await expect(db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [job] = await connection.select().from(simJobs).where(eq(simJobs.id, executionId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      await connection.execute(sql`UPDATE sweeper_state SET enabled = true,
        admission_fence_active = false, disk_admission_blocked = false WHERE id = 1`);
      await connection.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled = false WHERE id = 1`);
      await connection.execute(sql`UPDATE sim_jobs SET status = 'pending', engine_job_id = NULL,
        engine_state = NULL WHERE id = ${executionId}::uuid`);
      await connection.execute(sql`INSERT INTO registered_remote_solvers
        (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'terminal inventory recovery fixture', 96, 96, 96)`);
      await connection.execute(sql`INSERT INTO sync_sweep_promises
        (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, 8, clock_timestamp() + interval '1 hour')`);
      for (const lease of fixture.leases)
        await connection.execute(sql`INSERT INTO sync_sweep_promise_points
          (promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
          VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid,
            ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})`);
      const bound = await bindProgressiveRemoteDispatch(connection, { simJobId: executionId, solverId, promiseId });
      const result = progressiveRemoteEvidenceResult(bound.envelope);
      result.state = state;
      const polar = result.polars[0];
      const template = polar.attempts![0];
      polar.reynolds = fixture.execution.snapshot.derived.reynolds;
      polar.mach = fixture.execution.snapshot.derived.mach;
      polar.attempts = fixture.leases.filter((lease) => sources !== "other-angle" || lease.alpha !== 10).map((lease) => ({
        ...template,
        aoa_deg: lease.alpha,
        case_slug: `terminal-inventory-${lease.alpha}`,
        cl: sources === "diagnostics" ? null : 0.4,
        cd: sources === "diagnostics" ? null : 0.03,
        cm: sources === "diagnostics" ? null : -0.02,
        converged: sources !== "diagnostics",
        solver_active_seconds: sources === "diagnostics" ? 0 : 1,
        error: sources === "diagnostics" ? "Infrastructure failure before solver execution" : null,
        failure_disposition: sources === "diagnostics" ? "infrastructure" : "none",
        evidence_artifacts: sources === "diagnostics" ? [] : template.evidence_artifacts,
      }));
      if (sources === "metadata") result.polars = [];
      const report: ProgressiveRemoteReport = {
        version: 1,
        solverId,
        promiseId,
        executionId,
        assignmentSignature: bound.envelope.contentSignature,
        sequence: 1,
        status: { job_id: executionId, state, total_cases: 8, completed_cases: 8, engine: result.engine },
        result,
        stopProof: executionStopProof(executionId),
      };
      const stored = await storeProgressiveRemoteReport(connection, { solverId, promiseId, executionId, report });
      expect(await applyProgressiveRemoteProgress(connection, executionId)).toMatchObject({ kind: "applied", stopped: true });
      const deliver = async (alpha: number) => {
        const source = resolveProgressiveReportedPoint(result, {
          alpha, speed: polar.speed, chord: polar.chord, caseSlug: `terminal-inventory-${alpha}`,
        });
        const projection = progressiveRemotePointProjection({ ...source, envelope: bound.envelope, report });
        const [cell] = await connection.select().from(results)
          .where(and(eq(results.simJobId, executionId), eq(results.aoaDeg, alpha)));
        const [attempt] = await connection.insert(resultAttempts).values({
          resultId: cell.id,
          airfoilId: job.airfoilId,
          bcId: cell.bcId,
          simulationPresetRevisionId: job.simulationPresetRevisionId,
          simJobId: executionId,
          engineJobId: executionId,
          engineCaseSlug: projection.engineCaseSlug,
          aoaDeg: alpha,
          status: projection.status,
          source: projection.source,
          regime: projection.regime,
          cl: projection.cl,
          cd: projection.cd,
          cm: projection.cm,
          clCd: projection.clCd,
          clStd: projection.clStd,
          cdStd: projection.cdStd,
          cmStd: projection.cmStd,
          stalled: projection.stalled,
          unsteady: projection.unsteady,
          converged: projection.converged,
          finalResidual: projection.finalResidual,
          iterations: projection.iterations,
          yPlusAvg: projection.yPlusAvg,
          yPlusMax: projection.yPlusMax,
          nCells: projection.nCells,
          firstOrderFallback: projection.firstOrderFallback,
          strouhal: projection.strouhal,
          error: projection.error,
          qualityWarnings: projection.qualityWarnings,
          methodKey: projection.methodKey,
          evidencePayload: projection.evidencePayload,
          validForPolar: false,
        }).returning();
        return recordProgressiveRemoteEvidenceReceipt(connection, {
          solverId, promiseId, engineJobId: executionId, aoaDeg: alpha,
          engineCaseSlug: projection.engineCaseSlug,
          remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID(),
          progressiveEvidence: {
            sequence: stored.sequence,
            reportContentSignature: stored.contentSignature,
            pointContentSignature: source.contentSignature,
          },
          resultAttemptId: attempt.id,
        });
      };
      if (sources === "physical" || sources === "other-angle")
        for (const lease of fixture.leases.filter((lease) => lease.alpha !== 10))
          await deliver(lease.alpha);
      await connection.execute(sql`UPDATE sim_jobs SET "updatedAt" = clock_timestamp() - interval '20 minutes'
        WHERE id = ${executionId}::uuid`);
      await connection.execute(sql`UPDATE sync_sweep_promises SET status = 'expired',
        "expiresAt" = clock_timestamp() - interval '1 minute' WHERE id = ${promiseId}::uuid`);
      const readOwnership = () => connection.execute(sql`
        SELECT unit.id, unit.aoa_deg, unit.state, unit.lease_token, unit.lease_owner, unit.lease_until,
          unit.attempts, unit.active_seconds, unit.error, attempt.token, attempt.outcome
        FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
        WHERE attempt.sim_job_id = ${executionId}::uuid ORDER BY unit.ordinal
      `);
      const readEvidence = () => connection.execute(sql`
        SELECT (SELECT count(*)::int FROM progressive_remote_report_sources WHERE sim_job_id = ${executionId}::uuid) AS sources,
          (SELECT count(*)::int FROM progressive_remote_evidence_receipts WHERE sim_job_id = ${executionId}::uuid) AS receipts,
          (SELECT count(*)::int FROM result_attempts WHERE sim_job_id = ${executionId}::uuid) AS attempts,
          (SELECT count(*)::int FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt
            ON attempt.token = evidence.attempt_token WHERE attempt.sim_job_id = ${executionId}::uuid) AS linked,
          (SELECT count(*)::int FROM results WHERE sim_job_id = ${executionId}::uuid
            AND current_result_attempt_id IS NOT NULL) AS published
      `);
      const evidenceBefore = await readEvidence();
      expect(evidenceBefore).toEqual([{
        sources: sources === "metadata" ? 0 : sources === "other-angle" ? 7 : 8,
        receipts: sources === "physical" || sources === "other-angle" ? 7 : 0,
        attempts: sources === "physical" || sources === "other-angle" ? 7 : 0,
        linked: sources === "physical" || sources === "other-angle" ? 7 : 0,
        published: 0,
      }]);
      const ownershipBefore = await readOwnership();
      if (sources === "archived") {
        // Exercise damaged/reopened ownership without mutating canonical report
        // custody. A compact header cannot justify a new no-evidence retry.
        await connection.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
          SELECT * FROM public.progressive_remote_reports WHERE sim_job_id=${executionId}::uuid`);
        await connection.execute(sql`UPDATE progressive_remote_reports SET
          report=public.progressive_report_compact_header(report)||'{"archivedReport":true}'::jsonb,
          result_payload_hash=NULL,archived_at=clock_timestamp(),archive_bundle_id=${randomUUID()}::uuid`);
      }
      expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(
        sources === "physical" || sources === "archived" ? 0 : sources === "other-angle" ? 1 : 8,
      );
      expect(await readEvidence()).toEqual(evidenceBefore);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(0);
      if (sources === "archived") {
        expect(await readOwnership()).toEqual(ownershipBefore);
        throw rollback;
      }
      if (sources === "physical") {
        expect(await readOwnership()).toEqual(ownershipBefore);
        const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
        process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
        try {
        if (state === "cancelled") {
          const late = fixture.leases.find((lease) => lease.alpha === 10)!;
          await expect(recoverProgressiveIngestionOwnership(connection, {
            jobId: executionId, solverId, promiseId, unitIds: [late.id], expectedUnitCount: 1,
          })).rejects.toThrow("stopped ingestion");
          throw rollback;
        }
        const late = fixture.leases.find((lease) => lease.alpha === 10)!;
        await connection.execute(sql`UPDATE progressive_cfd_units unit
          SET error = 'Another execution owns these result cells; preparation deferred',
              retry_after = clock_timestamp() + interval '1 minute'
          FROM progressive_work work
          WHERE unit.work_id = work.id AND work.generation_id = ${fixture.leases[0].generationId}::uuid
            AND unit.aoa_deg = 10`);
        const selection = {
            jobId: executionId,
            solverId,
            promiseId,
            unitIds: [late.id],
            expectedUnitCount: 1,
          };
        await expect(recoverProgressiveIngestionOwnership(connection, {
            ...selection,
            solverId: randomUUID(),
        })).rejects.toThrow("stored assignment");
        const foreignJobId = randomUUID();
          await connection.execute(sql`INSERT INTO sim_jobs
            (id, airfoil_id, bc_ids, simulation_preset_revision_id, campaign_id, reference_chord_m, status)
            SELECT ${foreignJobId}::uuid, airfoil_id, bc_ids, simulation_preset_revision_id,
              campaign_id, reference_chord_m, 'pending' FROM sim_jobs WHERE id = ${executionId}::uuid`);
        await connection.execute(sql`UPDATE results SET sim_job_id = ${foreignJobId}::uuid
            WHERE sim_job_id = ${executionId}::uuid AND aoa_deg = 10`);
          await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome = 'failed',
            error = 'terminal execution has no measured case evidence'
            WHERE token = ${late.token}::uuid`);
          await connection.execute(sql`UPDATE progressive_cfd_units SET state = 'pending',
            lease_token = NULL, lease_owner = NULL, lease_until = NULL,
            error = 'Another execution owns these result cells; preparation deferred'
            WHERE id = ${late.id}::uuid`);
        await expect(recoverProgressiveIngestionOwnership(connection, selection)).rejects.toThrow("canonical result cell");
          await connection.execute(sql`UPDATE results SET sim_job_id = ${executionId}::uuid
            WHERE sim_job_id = ${foreignJobId}::uuid AND aoa_deg = 10`);
        await connection.execute(sql`DELETE FROM sim_jobs WHERE id = ${foreignJobId}::uuid`);
        const dryRun = await recoverProgressiveIngestionOwnership(connection, selection);
          expect(dryRun.mode).toBe("dry-run");
          expect(dryRun.restoredUnitIds).toEqual([]);
          const rejectedInSavepoint = async (
            mutate: (transaction: DB) => Promise<void>,
            message: string,
          ) => {
            const savepointRollback = new Error("rollback recovery rejection fixture");
            await expect(connection.transaction(async (raw) => {
              const transaction = raw as unknown as DB;
              await mutate(transaction);
              await expect(recoverProgressiveIngestionOwnership(transaction, selection)).rejects.toThrow(message);
              throw savepointRollback;
            })).rejects.toBe(savepointRollback);
          };
          await rejectedInSavepoint(async (transaction) => {
            await transaction.execute(sql`INSERT INTO progressive_cfd_attempts
              (token, unit_id, owner, lease_until, outcome, execution_recipe_id)
              SELECT ${randomUUID()}::uuid, unit_id, 'newer-owner', clock_timestamp() + interval '10 minutes',
                'running', execution_recipe_id FROM progressive_cfd_attempts WHERE token = ${late.token}::uuid`);
          }, "latest unleased");
          await rejectedInSavepoint(async (transaction) => {
            await transaction.execute(sql`DELETE FROM progressive_cfd_execution_stops
              WHERE sim_job_id = ${executionId}::uuid`);
          }, "physical stop");
          await rejectedInSavepoint(async (transaction) => {
            await transaction.execute(sql`UPDATE progressive_cfd_units SET state = 'leased',
              lease_token = ${late.token}::uuid, lease_owner = 'competing-owner',
              lease_until = clock_timestamp() + interval '10 minutes' WHERE id = ${late.id}::uuid`);
          }, "latest unleased");
          await rejectedInSavepoint(async (transaction) => {
            await transaction.execute(sql`UPDATE progressive_cfd_units SET active_seconds = active_budget_seconds
              WHERE id = ${late.id}::uuid`);
          }, "budget");
          await connection.execute(sql`UPDATE sim_jobs SET "polledAt" = clock_timestamp()
            WHERE id = ${executionId}::uuid`);
          const applied = await recoverProgressiveIngestionOwnership(connection, selection, {
            apply: true,
            manifest: dryRun.manifest,
          });
          expect(applied.restoredUnitIds).toEqual([late.id]);
          expect(await recoverProgressiveIngestionOwnership(connection, selection, {
            apply: true,
            manifest: dryRun.manifest,
          })).toMatchObject({ replayed: true, restoredUnitIds: [] });
          await expect(recoverProgressiveIngestionOwnership(connection, {
            ...selection,
            unitIds: [fixture.leases.find((lease) => lease.alpha === 8)!.id],
          }, { apply: true, manifest: dryRun.manifest })).rejects.toThrow("manifest");
        } finally {
          if (previousRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
          else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previousRole;
        }
        expect(await deliver(10)).toMatchObject({ executionId, storageOnly: false });
        expect(await readEvidence()).toEqual([{ sources: 8, receipts: 8, attempts: 8, linked: 8, published: 0 }]);
      } else {
        const ownershipAfter = await readOwnership();
        expect(ownershipAfter.find((unit) => unit.aoa_deg === 10)).toMatchObject({
          state: "pending", outcome: "failed", lease_token: null, lease_owner: null, lease_until: null,
          error: "Retrying after terminal execution without measurable case evidence",
        });
        if (sources === "other-angle")
          expect(ownershipAfter.filter((unit) => unit.aoa_deg !== 10))
            .toEqual(ownershipBefore.filter((unit) => unit.aoa_deg !== 10));
      }
      throw rollback;
    })).rejects.toBe(rollback);
  }, 120_000);

  describe("bounded completion retry eligibility", () => {
    async function stoppedCompletionRetryFixture(
      stage: 2 | 3,
      reason: string,
      angles = [8],
      recordFailedEvidence = false,
    ) {
      const first = await fitFixture(stage, false, [0, ...angles]);
      const accepted = first.leases.find((lease) => lease.alpha === 0)!;
      const evidence = await first.save(20, stage === 3 ? "urans" : "rans", 0);
      await first.record([evidence]);
      await db.update(resultAttempts).set({
        status: "done", source: "solved", validForPolar: true, converged: true,
        cl: 0.1, cd: 0.02, cm: -0.01,
      }).where(eq(resultAttempts.id, evidence));
      await db.execute(sql`INSERT INTO result_classifications(result_attempt_id, airfoil_id,
        simulation_preset_revision_id, aoa_deg, classifier_version, state, reasons)
        SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg,
          'completion-retry-accepted-history', 'accepted', '{}'
        FROM result_attempts WHERE id = ${evidence}::uuid`);
      await db.execute(sql`UPDATE results cell SET status = 'done', source = 'solved',
        current_result_attempt_id = raw.id, regime = raw.regime, converged = raw.converged,
        cl = raw.cl, cd = raw.cd, cm = raw.cm
        FROM result_attempts raw WHERE raw.id = ${evidence}::uuid AND cell.id = raw.result_id`);
      const stop = async (
        fixture: Awaited<ReturnType<typeof cfdEvidenceFixture>>,
        seconds: number,
      ) => {
        for (const lease of fixture.leases)
          await heartbeatProgressiveCfdUnit(db, lease, {
            attemptActiveSeconds: seconds, leaseSeconds: 120,
          });
        await acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId: fixture.composed.jobId,
          proof: executionStopProof(fixture.engineJobId),
        });
        await db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`UPDATE sim_jobs SET status = 'failed', engine_state = 'failed',
            "updatedAt" = clock_timestamp() - interval '20 minutes'
            WHERE id = ${fixture.composed.jobId}::uuid`);
          await releaseResultClaimsForJob(connection, fixture.composed.jobId, ["queued", "running"]);
        });
        await db.execute(sql`UPDATE progressive_cfd_attempts
          SET outcome = 'failed', finished_at = clock_timestamp(), error = ${reason}
          WHERE sim_job_id = ${fixture.composed.jobId}::uuid`);
        await db.execute(sql`UPDATE progressive_cfd_units
          SET state = 'gap', lease_token = NULL, lease_owner = NULL, lease_until = NULL,
            retry_after = NULL, error = ${reason}
          WHERE id IN (${sql.join(fixture.leases.map((lease) => sql`${lease.id}::uuid`), sql`, `)})`);
        await db.execute(sql`UPDATE progressive_work
          SET state = 'gap', error = ${reason}, completed_at = clock_timestamp()
          WHERE id = ${fixture.leases[0].workId}::uuid`);
      };
      const failedEvidence: string[] = [];
      if (recordFailedEvidence) {
        for (const alpha of angles) failedEvidence.push(await first.save(50, "rans", alpha));
        await first.record(failedEvidence);
      }
      await stop(first, 50);
      if (recordFailedEvidence) {
        // Physical failures are deliberately outside automatic no-evidence recovery.
        expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
        await db.execute(sql`UPDATE progressive_cfd_units SET state = 'pending'
          WHERE id IN (${sql.join(first.leases.filter((lease) => angles.includes(lease.alpha))
            .map((lease) => sql`${lease.id}::uuid`), sql`, `)})`);
        await db.execute(sql`UPDATE progressive_work SET state = 'pending'
          WHERE id = ${first.leases[0].workId}::uuid`);
      } else {
        expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(angles.length);
      }
      const second = await claimProgressiveCfdBatch(db, {
        owner: "completion-retry-second-attempt", leaseSeconds: 120,
        maximumUnits: angles.length, solverBudgetVersion: 2, localTimeStepVersion: 1,
      });
      expect(second.map((lease) => lease.alpha).sort((a, b) => a - b))
        .toEqual([...angles].sort((a, b) => a - b));
      const fixture = await cfdEvidenceFixture(undefined, stage, [], angles, false, {
        campaignId: first.campaignId, leases: second,
      });
      if (recordFailedEvidence) {
        const current = await Promise.all(angles.map((alpha) => fixture.save(57, "rans", alpha)));
        await fixture.record(current);
        failedEvidence.push(...current);
      }
      await stop(fixture, 57);
      return { fixture, first, lease: second[0], accepted, evidence, failedEvidence };
    }

    async function completionRetrySnapshot(connection: DB, campaignId: string) {
      const units = sql`SELECT unit.id FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id = unit.work_id
        JOIN progressive_generations generation ON generation.id = work.generation_id
        WHERE generation.campaign_id = ${campaignId}::uuid`;
      const jobs = sql`SELECT id FROM sim_jobs WHERE campaign_id = ${campaignId}::uuid`;
      return {
        units: await connection.execute(sql`SELECT * FROM progressive_cfd_units
          WHERE id IN (${units}) ORDER BY id`),
        work: await connection.execute(sql`SELECT work.* FROM progressive_work work
          JOIN progressive_generations generation ON generation.id = work.generation_id
          WHERE generation.campaign_id = ${campaignId}::uuid ORDER BY work.id`),
        attempts: await connection.execute(sql`SELECT * FROM progressive_cfd_attempts
          WHERE unit_id IN (${units}) ORDER BY token`),
        evidence: await connection.execute(sql`SELECT * FROM progressive_cfd_evidence
          WHERE attempt_token IN (SELECT token FROM progressive_cfd_attempts WHERE unit_id IN (${units}))
          ORDER BY attempt_token, result_attempt_id`),
        raw: await connection.execute(sql`SELECT * FROM result_attempts
          WHERE sim_job_id IN (${jobs}) ORDER BY id`),
        results: await connection.execute(sql`SELECT * FROM results
          WHERE sim_job_id IN (${jobs}) ORDER BY id`),
        classifications: await connection.execute(sql`SELECT * FROM result_classifications
          WHERE result_attempt_id IN (SELECT id FROM result_attempts WHERE sim_job_id IN (${jobs}))
            OR result_id IN (SELECT id FROM results WHERE sim_job_id IN (${jobs})) ORDER BY id`),
        jobs: await connection.execute(sql`SELECT * FROM sim_jobs WHERE id IN (${jobs}) ORDER BY id`),
        stops: await connection.execute(sql`SELECT * FROM progressive_cfd_execution_stops
          WHERE sim_job_id IN (${jobs}) ORDER BY sim_job_id`),
        plans: await connection.execute(sql`SELECT * FROM progressive_cfd_recovery_plans
          WHERE unit_id IN (${units}) ORDER BY id`),
        recoveryClaims: await connection.execute(sql`SELECT * FROM progressive_cfd_recovery_claims
          WHERE recovery_plan_id IN (SELECT id FROM progressive_cfd_recovery_plans WHERE unit_id IN (${units}))
          ORDER BY attempt_token`),
      };
    }

    async function completionRetryPromise(connection: DB, jobId: string) {
      const solverId = randomUUID();
      const promiseId = randomUUID();
      const [job] = await connection.select().from(simJobs).where(eq(simJobs.id, jobId));
      const payload = job.requestPayload as {
        engineRequest: Awaited<ReturnType<typeof cfdEvidenceFixture>>["composed"]["request"];
        progressive: unknown;
      };
      const envelope = sealProgressiveRemoteExecution({
        solverId, promiseId, request: payload.engineRequest, scope: payload.progressive,
      });
      await connection.execute(sql`INSERT INTO registered_remote_solvers
        (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'completion retry guard', 1, 1, 1)`);
      await connection.execute(sql`INSERT INTO sync_sweep_promises
        (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, 1, clock_timestamp() + interval '1 hour')`);
      await connection.execute(sql`INSERT INTO progressive_remote_dispatches
        (sim_job_id, promise_id, solver_id, cpu_slots, content_signature, envelope)
        VALUES (${job.id}::uuid, ${promiseId}::uuid, ${solverId}::uuid, 1,
          ${envelope.contentSignature}, ${JSON.stringify(envelope)}::jsonb)`);
    }

    it("requeues only the exact stopped physical failures while paused, then normal admission claims them", async () => {
      const { fixture, lease } = await stoppedCompletionRetryFixture(
        3, "precise evidence remains unresolved", [8, 10, 12], true,
      );
      const selected = fixture.leases.filter((candidate) => candidate.alpha !== 10);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      await db.update(simCampaigns).set({ status: "paused" }).where(eq(simCampaigns.id, fixture.campaignId));
      const before = await completionRetrySnapshot(db, fixture.campaignId);
      expect(await requeueProgressiveCompletionRetries(db, {
        campaignId: fixture.campaignId, expectedCount: 2,
        unitIds: selected.map((candidate) => candidate.id).reverse(),
      })).toEqual({ requeued: 2 });
      const after = await completionRetrySnapshot(db, fixture.campaignId);
      expect(after).toEqual({
        ...before,
        units: before.units.map((unit) => selected.some((candidate) => candidate.id === unit.id)
          ? { ...unit, state: "pending" } : unit),
        work: before.work.map((work) => work.id === lease.workId
          ? { ...work, state: "pending", error: null, completed_at: null } : work),
      });
      expect(await claimProgressiveCfdBatch(db, {
        owner: "exact-completion-paused", leaseSeconds: 120, maximumUnits: 3,
        solverBudgetVersion: 2, localTimeStepVersion: 1,
      })).toEqual([]);
      await db.update(simCampaigns).set({ status: "active" }).where(eq(simCampaigns.id, fixture.campaignId));
      const claimed = await claimProgressiveCfdBatch(db, {
        owner: "exact-completion-normal", leaseSeconds: 120, maximumUnits: 3,
        solverBudgetVersion: 2, localTimeStepVersion: 1,
      });
      expect(claimed.map((candidate) => candidate.id).sort()).toEqual(selected.map((candidate) => candidate.id).sort());
      for (const candidate of claimed) {
        const prior = before.units.find((unit) => unit.id === candidate.id)!;
        expect(candidate.remainingActiveSeconds).toBe(Number(prior.active_budget_seconds) - Number(prior.active_seconds));
        expect(candidate.recipe).toEqual(prior.recipe);
      }
      const final = await completionRetrySnapshot(db, fixture.campaignId);
      expect(final.attempts.filter((attempt) => !claimed.some((candidate) => candidate.token === attempt.token)))
        .toEqual(before.attempts);
      for (const key of ["evidence", "raw", "results", "classifications", "jobs", "stops", "plans", "recoveryClaims"] as const)
        expect(final[key]).toEqual(before[key]);
      await expect(requeueProgressiveCompletionRetries(db, {
        campaignId: fixture.campaignId, expectedCount: 2, unitIds: selected.map((candidate) => candidate.id),
      })).rejects.toThrow("candidate count changed");
      expect(await completionRetrySnapshot(db, fixture.campaignId)).toEqual(final);
    }, 120_000);

    it.each([
      "current promise", "historical promise", "live unbound attempt", "unfinished history",
      "foreign campaign", "foreign unit", "obsolete epoch", "obsolete plan", "unacknowledged stop",
      "unacknowledged historical stop", "foreign engine", "active historical job", "accepted attempt history",
      "accepted result history", "exhausted budget", "exhausted attempts", "stale lease", "changed reason",
    ])("rejects the whole exact completion retry set with %s", async (guard) => {
      const { fixture, first, failedEvidence, accepted } = await stoppedCompletionRetryFixture(
        3, "precise evidence remains unresolved", [8, 10], true,
      );
      const unit = fixture.leases.find((candidate) => candidate.alpha === 10)!;
      const rollback = new Error("Restore exact completion retry guard fixture");
      await expect(db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        const input = { campaignId: fixture.campaignId, expectedCount: 2, unitIds: fixture.leases.map((candidate) => candidate.id) };
        switch (guard) {
          case "current promise": await completionRetryPromise(connection, fixture.composed.jobId); break;
          case "historical promise": await completionRetryPromise(connection, first.composed.jobId); break;
          case "live unbound attempt":
            await connection.execute(sql`INSERT INTO progressive_cfd_attempts
              (token, unit_id, owner, lease_until, started_at, outcome, execution_recipe_id)
              SELECT ${randomUUID()}::uuid, unit_id, 'exact-completion-live',
                clock_timestamp() + interval '10 minutes', clock_timestamp() + interval '1 second',
                'running', execution_recipe_id FROM progressive_cfd_attempts WHERE token = ${unit.token}::uuid`);
            break;
          case "unfinished history":
            await connection.execute(sql`UPDATE progressive_cfd_attempts SET finished_at = NULL
              WHERE unit_id = ${unit.id}::uuid AND sim_job_id = ${first.composed.jobId}::uuid`); break;
          case "foreign campaign": input.campaignId = randomUUID(); break;
          case "foreign unit": input.unitIds[1] = accepted.id; break;
          case "obsolete epoch":
            await connection.execute(sql`UPDATE calculation_epochs SET current = false WHERE current`);
            await connection.execute(sql`INSERT INTO calculation_epochs (reason) VALUES ('exact completion obsolete epoch')`); break;
          case "obsolete plan":
            await connection.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id = NULL
              WHERE id = ${fixture.campaignId}::uuid`); break;
          case "unacknowledged stop":
          case "unacknowledged historical stop":
            await connection.execute(sql`DELETE FROM progressive_cfd_execution_stops
              WHERE sim_job_id = ${guard === "unacknowledged stop" ? fixture.composed.jobId : first.composed.jobId}::uuid`); break;
          case "foreign engine":
            await connection.execute(sql`UPDATE sim_jobs SET engine_job_id = ${randomUUID()}
              WHERE id = ${fixture.composed.jobId}::uuid`); break;
          case "active historical job":
            await connection.execute(sql`UPDATE sim_jobs SET status = 'ingesting'
              WHERE id = ${first.composed.jobId}::uuid`); break;
          case "accepted attempt history":
          case "accepted result history": {
            const evidenceId = failedEvidence[1];
            const identity = guard === "accepted attempt history" ? sql`result_attempt_id` : sql`result_id`;
            const value = guard === "accepted attempt history" ? sql`id` : sql`result_id`;
            await connection.execute(sql`INSERT INTO result_classifications
              (${identity}, airfoil_id, simulation_preset_revision_id, aoa_deg, classifier_version, state, reasons)
              SELECT ${value}, airfoil_id, simulation_preset_revision_id, aoa_deg,
                'exact-completion-history-guard', 'accepted', '{}' FROM result_attempts WHERE id = ${evidenceId}::uuid`);
            break;
          }
          case "exhausted budget":
            await connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds = active_budget_seconds
              WHERE id = ${unit.id}::uuid`); break;
          case "exhausted attempts":
            await connection.execute(sql`UPDATE progressive_cfd_units SET attempts = 3 WHERE id = ${unit.id}::uuid`); break;
          case "stale lease":
            await connection.execute(sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 hour'
              WHERE id = ${unit.id}::uuid`); break;
          case "changed reason":
            await connection.execute(sql`UPDATE progressive_cfd_units SET error = 'a different unresolved failure'
              WHERE id = ${unit.id}::uuid`); break;
        }
        const before = await completionRetrySnapshot(connection, fixture.campaignId);
        await expect(requeueProgressiveCompletionRetries(connection, input)).rejects.toThrow("candidate count changed");
        expect(await completionRetrySnapshot(connection, fixture.campaignId)).toEqual(before);
        // The count-only API inherits the same ownership and history fences.
        if (!["foreign campaign", "foreign unit", "exhausted budget", "exhausted attempts", "stale lease", "changed reason"].includes(guard)) {
          await expect(requeueProgressiveCompletionRetries(connection, {
            campaignId: fixture.campaignId, expectedCount: 2,
          })).rejects.toThrow("candidate count changed");
          expect(await completionRetrySnapshot(connection, fixture.campaignId)).toEqual(before);
        }
        throw rollback;
      })).rejects.toBe(rollback);
    }, 120_000);

    it("rejects duplicate or malformed exact IDs and count mismatches without changing any unit", async () => {
      const { fixture } = await stoppedCompletionRetryFixture(3, "precise evidence remains unresolved", [8, 10]);
      const ids = fixture.leases.map((candidate) => candidate.id);
      const before = await completionRetrySnapshot(db, fixture.campaignId);
      for (const request of [
        { unitIds: [], expectedCount: 1 },
        { unitIds: ids, expectedCount: 1 },
        { unitIds: [ids[0], ids[0].toUpperCase()], expectedCount: 2 },
        { unitIds: [ids[0], "invalid-uuid"], expectedCount: 2 },
        { unitIds: ids, expectedCount: 0 },
        { unitIds: ids, expectedCount: 2049 },
        { unitIds: [ids[0], randomUUID()], expectedCount: 2 },
        { expectedCount: 3 },
      ]) {
        await expect(requeueProgressiveCompletionRetries(db, {
          campaignId: fixture.campaignId, ...request,
        })).rejects.toThrow(/Completion retry/);
        expect(await completionRetrySnapshot(db, fixture.campaignId)).toEqual(before);
      }
    }, 120_000);

    async function waitForCompletionRetryBlock(waiter: number, owner: number) {
      const deadline = Date.now() + 5_000;
      while (Date.now() < deadline) {
        const [row] = await db.execute(sql`SELECT ${owner}::integer = ANY(pg_blocking_pids(${waiter}::integer)) AS blocked`);
        if (row.blocked) return;
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      throw new Error("Exact completion retry did not reach the expected database lock");
    }

    it("locks the epoch before admission so an overlapping reset cannot invert completion retry locks", async () => {
      const { fixture } = await stoppedCompletionRetryFixture(3, "precise evidence remains unresolved");
      const holder = createClient({ url: targetUrl.toString(), max: 1 });
      const actor = createClient({ url: targetUrl.toString(), max: 1 });
      const resetter = createClient({ url: targetUrl.toString(), max: 1 });
      let unlock!: () => void;
      let locked!: () => void;
      const release = new Promise<void>((resolve) => { unlock = resolve; });
      const ready = new Promise<void>((resolve) => { locked = resolve; });
      let retry: Promise<unknown> | undefined;
      let reset: Promise<unknown> | undefined;
      const before = await completionRetrySnapshot(db, fixture.campaignId);
      const [actorSession] = await actor.db.execute(sql`SELECT pg_backend_pid()::int AS pid`);
      const [holderSession] = await holder.db.execute(sql`SELECT pg_backend_pid()::int AS pid`);
      const [resetSession] = await resetter.db.execute(sql`SELECT pg_backend_pid()::int AS pid`);
      const blocking = holder.db.transaction(async (transaction) => {
        await acquireProgressiveAdmissionLock(transaction as unknown as DB);
        locked();
        await release;
      });
      try {
        await ready;
        retry = requeueProgressiveCompletionRetries(actor.db, {
          campaignId: fixture.campaignId, expectedCount: 1, unitIds: [fixture.leases[0].id],
        });
        void retry.catch(() => {});
        await waitForCompletionRetryBlock(Number(actorSession.pid), Number(holderSession.pid));
        reset = resetter.db.transaction(async (transaction) => {
          await transaction.execute(sql`SET LOCAL lock_timeout = '8s'`);
          await transaction.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR UPDATE`);
          await acquireProgressiveAdmissionLock(transaction as unknown as DB);
        });
        void reset.catch(() => {});
        await waitForCompletionRetryBlock(Number(resetSession.pid), Number(actorSession.pid));
        expect(await completionRetrySnapshot(db, fixture.campaignId)).toEqual(before);
        unlock();
        await blocking;
        expect(await retry).toEqual({ requeued: 1 });
        await reset;
        const after = await completionRetrySnapshot(db, fixture.campaignId);
        expect(after.attempts).toEqual(before.attempts);
        expect(after.jobs).toEqual(before.jobs);
      } finally {
        unlock();
        await Promise.allSettled([blocking, retry, reset]);
        await Promise.all([holder.sql.end(), actor.sql.end(), resetter.sql.end()]);
      }
    }, 120_000);

    it("locks the campaign before units and rolls back the entire exact set after a concurrent ownership change", async () => {
      const { fixture } = await stoppedCompletionRetryFixture(3, "precise evidence remains unresolved", [8, 10]);
      const holder = createClient({ url: targetUrl.toString(), max: 1 });
      const actor = createClient({ url: targetUrl.toString(), max: 1 });
      const [holderSession] = await holder.db.execute(sql`SELECT pg_backend_pid()::int AS pid`);
      const [actorSession] = await actor.db.execute(sql`SELECT pg_backend_pid()::int AS pid`);
      let unlock!: () => void;
      let locked!: () => void;
      const release = new Promise<void>((resolve) => { unlock = resolve; });
      const ready = new Promise<void>((resolve) => { locked = resolve; });
      let retry: Promise<unknown> | undefined;
      const blocking = holder.db.transaction(async (transaction) => {
        await transaction.execute(sql`SELECT id FROM sim_campaigns WHERE id = ${fixture.campaignId}::uuid FOR UPDATE`);
        locked();
        await release;
        await transaction.execute(sql`UPDATE progressive_cfd_units SET state = 'cancelled'
          WHERE id = ${fixture.leases[1].id}::uuid`);
      });
      try {
        await ready;
        retry = requeueProgressiveCompletionRetries(actor.db, {
          campaignId: fixture.campaignId, expectedCount: 2, unitIds: fixture.leases.map((unit) => unit.id),
        });
        void retry.catch(() => {});
        await waitForCompletionRetryBlock(Number(actorSession.pid), Number(holderSession.pid));
        // An independent transaction can still lock units while retry waits on its campaign.
        await db.transaction(async (transaction) => {
          await transaction.execute(sql`SELECT id FROM progressive_cfd_units
            WHERE id = ${fixture.leases[0].id}::uuid FOR UPDATE NOWAIT`);
        });
        const before = await completionRetrySnapshot(db, fixture.campaignId);
        unlock();
        await blocking;
        await expect(retry).rejects.toThrow("candidate count changed");
        const after = await completionRetrySnapshot(db, fixture.campaignId);
        expect(after).toEqual({ ...before, units: before.units.map((unit) => unit.id === fixture.leases[1].id
          ? { ...unit, state: "cancelled" } : unit) });
      } finally {
        unlock();
        await Promise.allSettled([blocking, retry]);
        await Promise.all([holder.sql.end(), actor.sql.end()]);
      }
    }, 120_000);

    it.each([
      { stage: 2, path: "terminal", reason: "terminal execution has no measured case evidence" },
      { stage: 3, path: "terminal", reason: "precise evidence remains unresolved" },
      { stage: 2, path: "manual", reason: "fast pass has no informative accepted evidence" },
      { stage: 3, path: "manual", reason: "precise evidence remains unresolved" },
      { stage: 2, path: "exact", reason: "fast pass has no informative accepted evidence" },
      { stage: 3, path: "exact", reason: "precise evidence remains unresolved" },
      { stage: 2, path: "legacy-marker", reason: "terminal execution has no measured case evidence" },
    ] as const)("commits a claimable third attempt without losing its reason ($stage/$path)", async ({ stage, path, reason }) => {
      const { fixture, lease, accepted, evidence } = await stoppedCompletionRetryFixture(stage, reason);
      const observer = createClient({ url: targetUrl.toString(), max: 1 });
      const readUnit = () => observer.db.execute(sql`
        SELECT unit.state, unit.attempts, unit.active_seconds, unit.active_budget_seconds,
          unit.recipe, unit.error, unit.lease_token, unit.lease_owner, unit.lease_until,
          work.state AS work_state
        FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
        WHERE unit.id = ${lease.id}::uuid`);
      const readProtected = () => observer.db.execute(sql`
        SELECT * FROM progressive_cfd_units WHERE id = ${accepted.id}::uuid`);
      const readHistory = () => observer.db.execute(sql`
        SELECT * FROM progressive_cfd_attempts WHERE unit_id = ${lease.id}::uuid
        ORDER BY started_at, token`);
      const readEvidence = () => observer.db.execute(sql`
        SELECT raw.*, classification.state AS classification, to_jsonb(cell) AS canonical
        FROM result_attempts raw JOIN result_classifications classification
          ON classification.result_attempt_id = raw.id
        JOIN results cell ON cell.id = raw.result_id
        WHERE raw.id = ${evidence}::uuid`);
      try {
        const [before] = await readUnit();
        expect(before).toMatchObject({ state: "gap", attempts: 2, active_seconds: 107, error: reason });
        expect(Number(before.active_seconds)).toBeLessThan(Number(before.active_budget_seconds));
        const history = await readHistory();
        expect(history).toHaveLength(2);
        expect(history.every((attempt) => attempt.outcome === "failed" && attempt.sim_job_id)).toBe(true);
        const stopped = await observer.db.execute(sql`
          SELECT stopped.sim_job_id FROM progressive_cfd_execution_stops stopped
          JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id = stopped.sim_job_id
          JOIN sim_jobs job ON job.id = attempt.sim_job_id AND job.engine_job_id = stopped.engine_job_id
          WHERE attempt.unit_id = ${lease.id}::uuid`);
        expect(stopped).toHaveLength(2);
        const protectedBefore = await readProtected();
        const evidenceBefore = await readEvidence();
        expect(evidenceBefore[0]).toMatchObject({
          aoa_deg: 0, classification: "accepted", status: "done", valid_for_polar: true,
          canonical: { status: "done", source: "solved", current_result_attempt_id: evidence },
        });

        if (path === "terminal" && stage === 2) {
          const reject = async (mutate: (connection: DB) => Promise<void>) => {
            const rollback = new Error("Restore completion retry guard fixture");
            await expect(db.transaction(async (transaction) => {
              const connection = transaction as unknown as DB;
              await mutate(connection);
              expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(0);
              throw rollback;
            })).rejects.toBe(rollback);
            expect(await readUnit()).toEqual([before]);
          };
          await reject(async (connection) => {
            await connection.execute(sql`UPDATE progressive_cfd_units
              SET active_seconds = active_budget_seconds WHERE id = ${lease.id}::uuid`);
          });
          await reject(async (connection) => {
            await connection.execute(sql`UPDATE progressive_cfd_units
              SET attempts = 4 WHERE id = ${lease.id}::uuid`);
          });
          await reject(async (connection) => {
            await connection.execute(sql`INSERT INTO progressive_cfd_attempts
              (token, unit_id, owner, lease_until, started_at, outcome, execution_recipe_id)
              SELECT ${randomUUID()}::uuid, unit_id, 'completion-retry-new-owner',
                clock_timestamp() + interval '10 minutes', clock_timestamp() + interval '1 second',
                'running', execution_recipe_id FROM progressive_cfd_attempts WHERE token = ${lease.token}::uuid`);
          });
          await reject(async (connection) => {
            const solverId = randomUUID();
            const promiseId = randomUUID();
            const [job] = await connection.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
            const payload = job.requestPayload as {
              engineRequest: typeof fixture.composed.request;
              progressive: unknown;
            };
            const envelope = sealProgressiveRemoteExecution({
              solverId, promiseId, request: payload.engineRequest,
              scope: payload.progressive,
            });
            await connection.execute(sql`INSERT INTO registered_remote_solvers
              (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
              VALUES (${solverId}::uuid, ${randomUUID()}, 'completion retry guard', 1, 1, 1)`);
            await connection.execute(sql`INSERT INTO sync_sweep_promises
              (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
              VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
                ${job.simulationPresetRevisionId}::uuid, 1, clock_timestamp() + interval '1 hour')`);
            await connection.execute(sql`INSERT INTO progressive_remote_dispatches
              (sim_job_id, promise_id, solver_id, cpu_slots, content_signature, envelope)
              VALUES (${job.id}::uuid, ${promiseId}::uuid, ${solverId}::uuid, 1,
                ${envelope.contentSignature}, ${JSON.stringify(envelope)}::jsonb)`);
          });
        }

        if (path === "legacy-marker") {
          await db.execute(sql`UPDATE progressive_cfd_units SET state = 'pending',
            error = 'Retrying after terminal execution without measurable case evidence'
            WHERE id = ${lease.id}::uuid`);
          expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
          expect((await readUnit())[0]).toMatchObject({ state: "gap", attempts: 2, error: reason });
        }
        if (path === "manual" || path === "exact")
          expect(await requeueProgressiveCompletionRetries(db, {
            campaignId: fixture.campaignId, expectedCount: 1,
            ...(path === "exact" ? { unitIds: [lease.id] } : {}),
          })).toEqual({ requeued: 1 });
        else
          expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
        expect((await readUnit())[0]).toMatchObject({
          ...before, state: "pending", work_state: "pending", error: reason,
          lease_token: null, lease_owner: null, lease_until: null,
        });
        expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
        expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
        expect((await readUnit())[0]).toMatchObject({ state: "pending", attempts: 2, error: reason });
        expect(await readHistory()).toEqual(history);
        const input = {
          owner: "completion-retry-normal-admission", leaseSeconds: 120,
          solverBudgetVersion: 2 as const, localTimeStepVersion: 1 as const,
          sameTarget: {
            generationId: lease.generationId, targetId: lease.targetId, recipe: lease.recipe,
            remainingActiveSeconds: lease.remainingActiveSeconds,
            recoveryParentJobId: lease.recoveryParentJobId ?? null,
          },
        };
        const claimed = await claimProgressiveCfdUnit(observer.db, input);
        expect(claimed).toMatchObject({
          id: lease.id, alpha: 8,
          remainingActiveSeconds: Number(before.active_budget_seconds) - 107,
        });
        const [after] = await readUnit();
        expect(after).toMatchObject({
          state: "leased", attempts: 3, active_seconds: 107,
          active_budget_seconds: before.active_budget_seconds, recipe: before.recipe,
          lease_token: claimed!.token, lease_owner: input.owner,
        });
        const claimedHistory = await readHistory();
        expect(claimedHistory).toHaveLength(3);
        expect(claimedHistory.filter((attempt) => attempt.token !== claimed!.token)).toEqual(history);
        expect(claimedHistory.find((attempt) => attempt.token === claimed!.token))
          .toMatchObject({ outcome: "running", sim_job_id: null });
        expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
        expect(await claimProgressiveCfdUnit(observer.db, input)).toBeNull();
        if (path === "manual" || path === "exact")
          await expect(requeueProgressiveCompletionRetries(db, {
            campaignId: fixture.campaignId, expectedCount: 1,
            ...(path === "exact" ? { unitIds: [lease.id] } : {}),
          })).rejects.toThrow("candidate count changed");
        expect(await readHistory()).toEqual(claimedHistory);
        expect(await readProtected()).toEqual(protectedBefore);
        expect(await readEvidence()).toEqual(evidenceBefore);
      } finally {
        await observer.sql.end();
      }
    }, 120_000);
  });

  it("recovers later terminal gaps through canonical admission after a saturated recovery prefix", async () => {
    const angles = Array.from({ length: 70 }, (_, index) =>
      Number((index / 10 - 3.5).toFixed(1)),
    );
    const fixture = await fitFixture(3, false, angles, angles.length);
    expect(fixture.leases).toHaveLength(70);
    const live = await fitFixture(3, false, [0]);
    const ordered = [...fixture.leases].sort((left, right) =>
      left.id.localeCompare(right.id),
    );
    const pending = ordered.slice(0, 65);
    const exhausted = ordered.slice(65, 66);
    const cleanup = ordered[66];
    const accepted = ordered[67];
    const eligible = ordered.slice(68);
    const failure = "terminal execution has no measured case evidence";
    const retry =
      "Retrying after terminal execution without measurable case evidence";
    const evidence = await fixture.save(20, "urans", accepted.alpha);
    await fixture.record([evidence]);
    await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,
          simulation_preset_revision_id,aoa_deg,classifier_version,state,reasons)
          SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,
            'terminal-selector-accepted-history','accepted','{}'
          FROM result_attempts WHERE id=${evidence}::uuid`);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db.execute(sql`UPDATE sim_jobs SET status='ingesting',engine_state='completed',
          "updatedAt"=clock_timestamp()-interval '20 minutes' WHERE id=${fixture.composed.jobId}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',error=${failure},
          finished_at=clock_timestamp() WHERE sim_job_id=${fixture.composed.jobId}::uuid`);
    const states = [
      ...pending.map((lease) => ({
        id: lease.id,
        state: "pending",
        exhausted: false,
      })),
      ...exhausted.map((lease) => ({
        id: lease.id,
        state: "gap",
        exhausted: true,
      })),
      { id: cleanup.id, state: "pending", exhausted: true },
      { id: accepted.id, state: "gap", exhausted: false },
      ...eligible.map((lease) => ({
        id: lease.id,
        state: "gap",
        exhausted: false,
      })),
    ];
    await db.execute(sql`UPDATE progressive_cfd_units unit SET state=fixture.state,
          error=CASE WHEN fixture.state='pending' THEN ${retry} ELSE ${failure} END,
          lease_token=NULL,lease_owner=NULL,lease_until=NULL,
          active_seconds=CASE WHEN fixture.exhausted THEN unit.active_budget_seconds ELSE unit.active_seconds END
          FROM jsonb_to_recordset(${JSON.stringify(states)}::jsonb)
            fixture(id uuid,state text,exhausted boolean) WHERE unit.id=fixture.id`);
    await db.execute(sql`UPDATE progressive_work SET state='gap',error=${failure}
          WHERE id=${fixture.leases[0].workId}::uuid`);
    const observer = createClient({ url: targetUrl.toString(), max: 1 });
    const immutable = async () => ({
      setups: await observer.db
        .execute(sql`SELECT * FROM progressive_generation_targets
            WHERE generation_id IN (${fixture.leases[0].generationId}::uuid,${live.leases[0].generationId}::uuid)
            ORDER BY generation_id,target_id`),
      numerical: await observer.db
        .execute(sql`SELECT unit.id,unit.recipe,unit.active_seconds,unit.active_budget_seconds
            FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
            WHERE work.generation_id IN (${fixture.leases[0].generationId}::uuid,${live.leases[0].generationId}::uuid)
            ORDER BY unit.id`),
      attempts: await observer.db
        .execute(sql`SELECT * FROM progressive_cfd_attempts
            WHERE sim_job_id IN (${fixture.composed.jobId}::uuid,${live.composed.jobId}::uuid) ORDER BY token`),
      jobs: await observer.db.execute(sql`SELECT * FROM sim_jobs
            WHERE id IN (${fixture.composed.jobId}::uuid,${live.composed.jobId}::uuid) ORDER BY id`),
      evidence: await observer.db
        .execute(sql`SELECT evidence.* FROM progressive_cfd_evidence evidence
            JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
            WHERE attempt.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY evidence.attempt_token`),
      raw: await observer.db.execute(
        sql`SELECT * FROM result_attempts WHERE id=${evidence}::uuid`,
      ),
      classifications: await observer.db
        .execute(sql`SELECT * FROM result_classifications
            WHERE result_attempt_id=${evidence}::uuid ORDER BY id`),
      stops: await observer.db
        .execute(sql`SELECT * FROM progressive_cfd_execution_stops
            WHERE sim_job_id=${fixture.composed.jobId}::uuid`),
      liveUnits: await observer.db
        .execute(sql`SELECT unit.* FROM progressive_cfd_units unit
            JOIN progressive_work work ON work.id=unit.work_id
            WHERE work.generation_id=${live.leases[0].generationId}::uuid ORDER BY unit.id`),
    });
    const protectedUnits = () =>
      observer.db.execute(sql`SELECT unit.* FROM progressive_cfd_units unit
          WHERE unit.id IN (${sql.join(
            [...pending, ...exhausted, accepted].map(
              (lease) => sql`${lease.id}::uuid`,
            ),
            sql`,`,
          )})
          ORDER BY unit.id`);
    const readRecovered = () =>
      observer.db
        .execute(sql`SELECT unit.id,unit.state,unit.error,unit.lease_token,unit.attempts,
          work.state AS work_state FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
          WHERE unit.id IN (${sql.join(
            eligible.map((lease) => sql`${lease.id}::uuid`),
            sql`,`,
          )}) ORDER BY unit.id`);
    try {
      const before = await immutable();
      const protectedBefore = await protectedUnits();
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(2);
      expect(
        (await readRecovered()).filter((unit) => unit.state === "pending"),
      ).toHaveLength(2);
      expect(await protectedUnits()).toEqual(protectedBefore);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      const recovered = await readRecovered();
      expect(recovered).toHaveLength(2);
      expect(
        recovered.every(
          (unit) =>
            unit.state === "pending" &&
            unit.error === retry &&
            unit.lease_token === null &&
            unit.attempts === 1 &&
            unit.work_state === "pending",
        ),
      ).toBe(true);
      expect(await protectedUnits()).toEqual(protectedBefore);
      expect(await immutable()).toEqual(before);
      expect(
        await observer.db.execute(
          sql`SELECT state,error FROM progressive_cfd_units WHERE id=${cleanup.id}::uuid`,
        ),
      ).toEqual([{ state: "gap", error: failure }]);
      const claims = await claimProgressiveCfdBatch(db, {
        owner: "terminal-selector-normal-admission",
        leaseSeconds: 120,
        maximumUnits: angles.length,
        solverBudgetVersion: 2,
        localTimeStepVersion: 1,
      });
      expect(claims.map((lease) => lease.id).sort()).toEqual(
        [...pending, ...eligible].map((lease) => lease.id).sort(),
      );
      expect(
        await observer.db
          .execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_attempts
            WHERE unit_id IN (${sql.join(
              eligible.map((lease) => sql`${lease.id}::uuid`),
              sql`,`,
            )})
              AND outcome='running' AND sim_job_id IS NULL`),
      ).toEqual([{ count: 2 }]);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      expect(await immutable()).toEqual(before);
    } finally {
      await observer.sql.end();
    }
  }, 120_000);

  it("requeues one ordinary retry for stopped terminal executions with no measurable evidence", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db.execute(sql`UPDATE sim_jobs SET status = 'ingesting', engine_state = 'completed',
      "updatedAt" = clock_timestamp() - interval '20 minutes'
      WHERE id = ${fixture.composed.jobId}::uuid`);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    expect(await db.execute(sql`SELECT state, lease_token FROM progressive_cfd_units WHERE id = ${lease.id}::uuid`))
      .toEqual([{ state: "pending", lease_token: null }]);
    expect(await db.execute(sql`SELECT outcome FROM progressive_cfd_attempts WHERE token = ${lease.token}::uuid`))
      .toEqual([{ outcome: "failed" }]);
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', sim_job_id = ${fixture.composed.jobId}::uuid,
        error = 'terminal execution has no measured case evidence'
      WHERE token = ${lease.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        attempts = 1, active_seconds = 0,
        error = 'terminal execution has no measured case evidence'
      WHERE id = ${lease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = 'terminal execution has no measured case evidence'
      WHERE id = ${lease.workId}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    const [unit] = await db.execute(sql`
      SELECT state,error FROM progressive_cfd_units WHERE id=${lease.id}::uuid
    `);
    const [work] = await db.execute(sql`
      SELECT state,error FROM progressive_work WHERE id=${lease.workId}::uuid
    `);
    expect(unit).toMatchObject({
      state: 'pending',
      error: 'Retrying after terminal execution without measurable case evidence',
    });
    expect(work).toMatchObject({ state: 'pending', error: null });

    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', attempts = 3, active_seconds = 0,
        error = 'terminal execution has no measured case evidence'
      WHERE id = ${lease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = 'terminal execution has no measured case evidence'
      WHERE id = ${lease.workId}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    const [attemptLimitUnit] = await db.execute(sql`
      SELECT state, attempts, active_seconds, error FROM progressive_cfd_units
      WHERE id = ${lease.id}::uuid
    `);
    expect(attemptLimitUnit).toMatchObject({
      state: 'pending',
      attempts: 3,
      active_seconds: 0,
      error: 'terminal execution has no measured case evidence',
    });

    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', attempts = 2, active_seconds = active_budget_seconds,
        error = 'terminal execution has no measured case evidence'
      WHERE id = ${lease.id}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [budgetUnit] = await db.execute(sql`
      SELECT state, attempts, active_seconds, active_budget_seconds FROM progressive_cfd_units
      WHERE id = ${lease.id}::uuid
    `);
    expect(budgetUnit).toMatchObject({
      state: 'gap',
      attempts: 2,
    });
    expect(Number(budgetUnit.active_seconds)).toBe(
      Number(budgetUnit.active_budget_seconds),
    );

    const attempts = await db.execute(sql`
      SELECT token, outcome, sim_job_id, error FROM progressive_cfd_attempts
      WHERE unit_id = ${lease.id}::uuid
    `);
    expect(attempts).toHaveLength(1);
    expect(attempts[0]).toMatchObject({
      token: lease.token,
      outcome: 'failed',
      sim_job_id: fixture.composed.jobId,
      error: 'terminal execution has no measured case evidence',
    });
  });

  it("reconciles a stranded terminal retry before normal admission", async () => {
    const fixture = await fitFixture(3, false, [-1, 0, 8], 3);
    expect(fixture.leases.map((lease) => lease.alpha).sort((left, right) => left - right))
      .toEqual([-1, 0, 8]);
    const retryable = fixture.leases.find((lease) => lease.alpha === -1)!;
    const accepted = fixture.leases.find((lease) => lease.alpha === 0)!;
    const stranded = fixture.leases.find((lease) => lease.alpha === 8)!;
    const evidence = await fixture.save(20, "urans", 0);
    await fixture.record([evidence]);
    await db.update(resultAttempts).set({
      status: "done", source: "solved", validForPolar: true, converged: true,
      cl: 0.1, cd: 0.02, cm: -0.01,
    }).where(eq(resultAttempts.id, evidence));
    await db.execute(sql`INSERT INTO result_classifications(result_attempt_id, airfoil_id,
      simulation_preset_revision_id, aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg,
        'stranded-retry-accepted-history', 'accepted', '{}'
      FROM result_attempts WHERE id = ${evidence}::uuid`);
    await db.execute(sql`UPDATE results cell SET status = 'done', source = 'solved',
      current_result_attempt_id = raw.id, regime = raw.regime, converged = raw.converged,
      cl = raw.cl, cd = raw.cd, cm = raw.cm
      FROM result_attempts raw WHERE raw.id = ${evidence}::uuid AND cell.id = raw.result_id`);
    await heartbeatProgressiveCfdUnit(db, stranded, {
      attemptActiveSeconds: 50, leaseSeconds: 120,
    });
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      await connection.update(simJobs).set({ status: "failed", engineState: "failed" })
        .where(eq(simJobs.id, fixture.composed.jobId));
      await releaseResultClaimsForJob(connection, fixture.composed.jobId, ["queued", "running"]);
    });
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', sim_job_id = ${fixture.composed.jobId}::uuid,
        finished_at = clock_timestamp(), error = 'terminal execution has no measured case evidence'
      WHERE token IN (${retryable.token}::uuid, ${accepted.token}::uuid, ${stranded.token}::uuid)
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = CASE WHEN id = ${stranded.id}::uuid THEN 'pending' ELSE 'gap' END,
        lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        error = 'terminal execution has no measured case evidence'
      WHERE id IN (${retryable.id}::uuid, ${accepted.id}::uuid, ${stranded.id}::uuid)
    `);
    const input = {
      owner: 'terminal-no-evidence-normal-claim',
      leaseSeconds: 120,
      solverBudgetVersion: 2 as const,
      localTimeStepVersion: 1 as const,
      sameTarget: {
        generationId: retryable.generationId,
        targetId: retryable.targetId,
        recipe: retryable.recipe,
        remainingActiveSeconds: retryable.remainingActiveSeconds,
        recoveryParentJobId: retryable.recoveryParentJobId ?? null,
      },
    };
    const second = await claimProgressiveCfdUnit(db, input);
    expect(second).toMatchObject({ id: stranded.id });
    const secondFixture = await cfdEvidenceFixture(undefined, 3, [], [8], false, {
      campaignId: fixture.campaignId, leases: [second!],
    });
    await heartbeatProgressiveCfdUnit(db, second!, {
      attemptActiveSeconds: 57, leaseSeconds: 120,
    });
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: secondFixture.composed.jobId,
      proof: executionStopProof(secondFixture.engineJobId),
    });
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      await connection.update(simJobs).set({ status: "failed", engineState: "failed" })
        .where(eq(simJobs.id, secondFixture.composed.jobId));
      await releaseResultClaimsForJob(connection, secondFixture.composed.jobId, ["queued", "running"]);
    });
    await db.execute(sql`
      UPDATE progressive_cfd_attempts SET outcome = 'failed', finished_at = clock_timestamp(),
        error = 'terminal execution has no measured case evidence'
      WHERE token = ${second!.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units SET state = 'pending',
        lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        error = 'Retrying after terminal execution without measurable case evidence'
      WHERE id = ${stranded.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = 'terminal execution has no measured case evidence'
      WHERE id = ${retryable.workId}::uuid
    `);
    const readHistory = () => db.execute(sql`
      SELECT * FROM progressive_cfd_attempts
      WHERE unit_id IN (${retryable.id}::uuid, ${accepted.id}::uuid, ${stranded.id}::uuid)
      ORDER BY started_at, token
    `);
    const history = await readHistory();
    expect(history.filter((attempt) => attempt.unit_id === stranded.id))
      .toHaveLength(2);
    const stopped = await db.execute(sql`
      SELECT stopped.sim_job_id FROM progressive_cfd_execution_stops stopped
      JOIN progressive_cfd_attempts attempt ON attempt.sim_job_id = stopped.sim_job_id
      JOIN sim_jobs job ON job.id = attempt.sim_job_id AND job.engine_job_id = stopped.engine_job_id
      WHERE attempt.unit_id = ${stranded.id}::uuid AND attempt.outcome = 'failed'
    `);
    expect(stopped).toHaveLength(2);
    const [allocation] = await db.execute(sql`
      SELECT active_seconds, active_budget_seconds, recipe FROM progressive_cfd_units
      WHERE id = ${stranded.id}::uuid
    `);
    expect(Number(allocation.active_seconds)).toBe(107);
    expect(Number(allocation.active_seconds)).toBeLessThan(Number(allocation.active_budget_seconds));
    const readProtected = async () => ({
      unit: await db.execute(sql`SELECT * FROM progressive_cfd_units WHERE id = ${accepted.id}::uuid`),
      attempt: await db.execute(sql`SELECT * FROM result_attempts WHERE id = ${evidence}::uuid`),
      canonical: await db.execute(sql`SELECT * FROM results
        WHERE id = (SELECT result_id FROM result_attempts WHERE id = ${evidence}::uuid)`),
      classification: await db.execute(sql`SELECT * FROM result_classifications WHERE result_attempt_id = ${evidence}::uuid`),
      evidence: await db.execute(sql`SELECT * FROM progressive_cfd_evidence WHERE attempt_token = ${accepted.token}::uuid`),
    });
    const protectedBefore = await readProtected();
    expect(protectedBefore.canonical[0]).toMatchObject({
      status: "done", source: "solved", current_result_attempt_id: evidence,
    });

    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    const rows = await db.execute(sql`
      SELECT id, state, attempts, error FROM progressive_cfd_units
      WHERE id IN (${retryable.id}::uuid, ${accepted.id}::uuid, ${stranded.id}::uuid)
      ORDER BY id
    `);
    expect(rows).toContainEqual({
      id: retryable.id,
      state: 'pending',
      attempts: 1,
      error: 'Retrying after terminal execution without measurable case evidence',
    });
    expect(rows).toContainEqual({
      id: stranded.id,
      state: 'gap',
      attempts: 2,
      error: 'terminal execution has no measured case evidence',
    });
    expect(rows).toContainEqual({
      id: accepted.id,
      state: 'gap',
      attempts: 1,
      error: 'terminal execution has no measured case evidence',
    });
    const [work] = await db.execute(sql`
      SELECT state, error FROM progressive_work WHERE id = ${retryable.workId}::uuid
    `);
    expect(work).toMatchObject({ state: 'pending', error: null });
    const [retryablePending] = await db.execute(sql`
      SELECT count(*)::int AS count FROM progressive_cfd_units
      WHERE id = ${stranded.id}::uuid AND state = 'pending'
    `);
    expect(retryablePending.count).toBe(0);

    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [strandedPending] = await db.execute(sql`
      SELECT state, attempts, error FROM progressive_cfd_units
      WHERE id = ${stranded.id}::uuid
    `);
    expect(strandedPending).toMatchObject({
      state: 'pending', attempts: 2,
      error: 'terminal execution has no measured case evidence',
    });
    expect(await readHistory()).toEqual(history);
    expect(await readProtected()).toEqual(protectedBefore);

    const claimed = await claimProgressiveCfdUnit(db, input);
    expect(claimed).toMatchObject({ id: retryable.id });
    const attempts = await db.execute(sql`
      SELECT outcome FROM progressive_cfd_attempts
      WHERE unit_id = ${retryable.id}::uuid ORDER BY started_at, token
    `);
    expect(attempts.map((attempt) => attempt.outcome)).toEqual(['failed', 'running']);

    const completion = await claimProgressiveCfdUnit(db, input);
    expect(completion).toMatchObject({
      id: stranded.id, alpha: 8,
      remainingActiveSeconds: Number(allocation.active_budget_seconds) - 107,
    });
    const claimedHistory = await readHistory();
    expect(claimedHistory).toHaveLength(history.length + 2);
    expect(claimedHistory.filter((attempt) =>
      attempt.token !== claimed!.token && attempt.token !== completion!.token,
    )).toEqual(history);
    expect(claimedHistory.filter((attempt) => attempt.unit_id === stranded.id)
      .map((attempt) => attempt.outcome)).toEqual(['failed', 'failed', 'running']);
    expect(claimedHistory.find((attempt) => attempt.token === completion!.token))
      .toMatchObject({ outcome: 'running', sim_job_id: null });
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    expect(await claimProgressiveCfdUnit(db, input)).toBeNull();
    expect(await readHistory()).toEqual(claimedHistory);
    expect(await readProtected()).toEqual(protectedBefore);
    const [strandedAfterReplay] = await db.execute(sql`
      SELECT state, attempts, active_seconds, active_budget_seconds, recipe, lease_token, error
      FROM progressive_cfd_units
      WHERE id = ${stranded.id}::uuid
    `);
    expect(strandedAfterReplay).toMatchObject({
      state: 'leased',
      attempts: 3,
      ...allocation,
      lease_token: completion!.token,
      error: 'terminal execution has no measured case evidence',
    });
  }, 120_000);

  it("reopens one bounded stale-HZ retry at the attempt ceiling", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    const reason =
      "Stale HZ remote execution released during disposable solver reset";
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', sim_job_id = ${fixture.composed.jobId}::uuid,
        error = ${reason}
      WHERE token = ${lease.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, attempts = 3, active_seconds = 0, error = ${reason}
      WHERE id = ${lease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = ${reason}
      WHERE id = ${lease.workId}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    const [reopened] = await db.execute(sql`
      SELECT state, attempts, error FROM progressive_cfd_units
      WHERE id = ${lease.id}::uuid
    `);
    expect(reopened).toMatchObject({
      state: 'pending',
      attempts: 3,
      error: reason,
    });
    const replay = await claimProgressiveCfdUnit(db, {
      owner: "stale-hz-ceiling-replay",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
      sameTarget: {
        generationId: lease.generationId,
        targetId: lease.targetId,
        recipe: lease.recipe,
        remainingActiveSeconds: lease.remainingActiveSeconds,
        recoveryParentJobId: lease.recoveryParentJobId ?? null,
      },
    });
    expect(replay).toMatchObject({ id: lease.id });
    const [history] = await db.execute(sql`
      SELECT count(*)::int AS count FROM progressive_cfd_attempts
      WHERE unit_id = ${lease.id}::uuid
    `);
    expect(history.count).toBe(2);
    const [claimed] = await db.execute(sql`
      SELECT attempts, state FROM progressive_cfd_units WHERE id = ${lease.id}::uuid
    `);
    expect(claimed).toMatchObject({ attempts: 4, state: 'leased' });
  });

  it("does not reopen an attempt-ceiling gap with accepted history", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    const evidence = await fixture.save(20, "rans", 0);
    await fixture.record([evidence]);
    await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id, airfoil_id,
        simulation_preset_revision_id, aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg,
        'bounded-recovery-accepted-history', 'accepted', '{}'
      FROM result_attempts WHERE id = ${evidence}::uuid
    `);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    const reason =
      "terminal execution has no measured case evidence";
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', error = ${reason}
      WHERE token = ${lease.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, attempts = 3, active_seconds = 0, error = ${reason}
      WHERE id = ${lease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = ${reason}
      WHERE id = ${lease.workId}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [unit] = await db.execute(sql`
      SELECT state, attempts, error FROM progressive_cfd_units
      WHERE id = ${lease.id}::uuid
    `);
    expect(unit).toMatchObject({ state: 'gap', attempts: 3, error: reason });
  });

  it("does not reopen an attempt-ceiling gap with unsettled ownership", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    const reason =
      "Stale HZ remote execution released during disposable solver reset";
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', error = ${reason}
      WHERE token = ${lease.token}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, attempts = 3, active_seconds = 0, error = ${reason}
      WHERE id = ${lease.id}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'gap', error = ${reason}
      WHERE id = ${lease.workId}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [unit] = await db.execute(sql`
      SELECT state, attempts, error FROM progressive_cfd_units
      WHERE id = ${lease.id}::uuid
    `);
    expect(unit).toMatchObject({ state: 'gap', attempts: 3, error: reason });
  });

  it.each(["paused", "cancelled"])(
    "recovers unbound bookkeeping without reactivating a %s campaign",
    async (status) => {
      const campaignId = await campaign();
      await materializeProgressiveCampaignScope(db, campaignId);
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(
        db,
        baseline,
        predictionFixture(baseline),
      );
      await initializeProgressiveCfdWork(db);
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "unbound-lifecycle",
        leaseSeconds: 120,
      });
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, campaignId));
      await db.execute(
        sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 second' WHERE work_id = ${leases[0].workId}`,
      );
      expect(await recoverUnboundProgressiveCfdLeases(db)).toEqual({
        retried: status === "paused" ? leases.length : 0,
        gaps: 0,
      });
      expect(
        await claimProgressiveCfdBatch(db, {
          owner: "stopped-cannot-reclaim",
          leaseSeconds: 120,
        }),
      ).toHaveLength(0);
      const [stored] = await db
        .select()
        .from(simCampaigns)
        .where(eq(simCampaigns.id, campaignId));
      expect(stored.status).toBe(status);
    },
  );

  async function finishedFixture(
    stage: 2 | 3 = 2,
    extraCondition = false,
    angles = [-2, 0, 2],
  ) {
    const fixture = await fitFixture(stage, extraCondition, angles);
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: fixture.campaignId,
      error: null,
    });
    const evidenceIds: string[] = [];
    for (const lease of fixture.leases) {
      for (const seconds of [30, 90]) {
        const evidenceId = await fixture.save(
          seconds,
          seconds === 30 ? "urans" : "rans",
          lease.alpha,
        );
        if (seconds === 30) {
          await fixture.record([evidenceId]);
          evidenceIds.push(evidenceId);
          continue;
        }
        await db
          .update(resultAttempts)
          .set({
            status: "done",
            validForPolar: true,
            evidencePayload: {
              solver_active_seconds: seconds,
              converged: true,
              cl: lease.alpha * 0.1 + 0.2,
              cd: 0.02,
              cm: -0.03,
            },
          })
          .where(eq(resultAttempts.id, evidenceId));
        await db.execute(sql`
          INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id, aoa_deg, classifier_version, state)
          SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-stage-transition', 'accepted'::result_classification_state
          FROM result_attempts WHERE id = ${evidenceId}
        `);
        await fixture.record([evidenceId]);
        evidenceIds.push(evidenceId);
      }
    }
    const lease = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(lease);
    const response = await fitUsingPython(request);
    await storeProgressivePolarFit(db, lease, request, response);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "done", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ complete: fixture.leases.length, waiting: 0 });
    return { ...fixture, evidenceIds };
  }

  it("admits one adaptive point from the current whole-curve model and one cumulative cost per execution", async () => {
    const fixture = await finishedFixture();
    const receipts = await Promise.all([
      advanceProgressiveCfdStages(db),
      advanceProgressiveCfdStages(db),
    ]);
    expect(
      receipts.reduce((total, receipt) => total + receipt.admitted, 0),
    ).toBe(1);
    const decisions = await db.execute(
      sql`SELECT * FROM progressive_cfd_stage_decisions WHERE work_id = ${fixture.leases[0].workId}`,
    );
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({
      kind: "adaptive",
      summary: {
        expectedActiveSeconds: 90,
        costPolicy: "observed_upper_median_same_target",
      },
    });
    expect(fixture.evidenceIds).toContain(decisions[0].cost_evidence_id);
    expect(decisions[0].model_id).toBeTruthy();
    const [unit] = await db.execute(
      sql`SELECT * FROM progressive_cfd_units WHERE work_id = ${fixture.leases[0].workId} AND purpose = 'adaptive'`,
    );
    expect(unit).toMatchObject({
      aoa_deg: decisions[0].candidate_alpha,
      active_budget_seconds: 900,
    });
    await expect(
      db.execute(
        sql`UPDATE progressive_cfd_stage_decisions SET reason = 'changed' WHERE work_id = ${fixture.leases[0].workId}`,
      ),
    ).rejects.toThrow("immutable");
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 0,
    });
  }, 120_000);

  it("waits for all initial profiles and conditions before spending adaptive compute", async () => {
    await finishedFixture(2, true);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 0,
      waiting: 0,
    });
  }, 120_000);

  it("opens the precise grid only after bounded fast work closes and preserves its immutable recipe", async () => {
    const fixture = await finishedFixture(2, false, [-2, 2]);
    expect(
      await claimProgressiveCfdBatch(db, {
        owner: "too-early-precise",
        leaseSeconds: 120,
      }),
    ).toHaveLength(0);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 1,
      campaignsCompleted: 0,
    });
    const [generation] = await db.execute(
      sql`SELECT stage, status FROM progressive_generations WHERE id = ${fixture.leases[0].generationId}`,
    );
    expect(generation).toMatchObject({ stage: 3, status: "active" });
    expect(await initializeProgressiveCfdWork(db)).toBe(2);
    const precise = await claimProgressiveCfdBatch(db, {
      owner: "precise-after-fast",
      leaseSeconds: 120,
    });
    expect(
      precise.map((lease) => lease.alpha).sort((left, right) => left - right),
    ).toEqual([-2, 2]);
    expect(
      precise.every(
        (lease) =>
          lease.stage === 3 &&
          lease.generationId === fixture.leases[0].generationId,
      ),
    ).toBe(true);
    const [decision] = await db.execute(
      sql`SELECT * FROM progressive_cfd_stage_decisions WHERE work_id = ${fixture.leases[0].workId}`,
    );
    expect(decision).toMatchObject({
      kind: "close_fast",
      reason: "angle_budget",
      candidate_alpha: null,
    });
  }, 120_000);

  it("waits for a refreshed fit without starving a different ready campaign, and advances past a terminal fitting gap", async () => {
    const waiting = await finishedFixture();
    await db.execute(
      sql`UPDATE progressive_polar_fit_work SET state = 'pending', model_id = NULL WHERE prediction_id = ${waiting.predictionId}`,
    );
    const ready = await finishedFixture();
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 1,
      closed: 0,
    });
    const decisions = await db.execute(
      sql`SELECT work_id FROM progressive_cfd_stage_decisions`,
    );
    expect(decisions.map((decision) => decision.work_id)).toEqual([
      ready.leases[0].workId,
    ]);
    await db.execute(
      sql`UPDATE progressive_polar_fit_work SET state = 'gap', error = 'isolated exhausted fit' WHERE prediction_id = ${waiting.predictionId}`,
    );
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 1,
    });
    const [work] = await db.execute(
      sql`SELECT state, error FROM progressive_work WHERE id = ${waiting.leases[0].workId}`,
    );
    expect(work).toMatchObject({
      state: "gap",
      error: "fast_model_unavailable_after_bounded_work",
    });
    const [generation] = await db.execute(
      sql`SELECT stage FROM progressive_generations WHERE id = ${waiting.leases[0].generationId}`,
    );
    expect(generation.stage).toBe(3);
  }, 120_000);

  it.each([false, true])("closes settled fast anchors without a NeuralFoil prior and opens precise work with one generation recount (cohorts: %s)", async (cohorts) => {
    const campaignId = await campaign("active", [32.173, 42.173, 62.173]);
    await materializeProgressiveCampaignScope(db, campaignId);
    if (cohorts) await adoptProgressiveSubsonicPriority(db, campaignId);
    const baseline = (await claim([1]))!;
    await failProgressiveWork(db, baseline, "geometry fit unavailable", false);
    for (let index = 0; index < 2; index += 1) {
      const remaining = (await claim([1]))!;
      expect(remaining.generationId).toBe(baseline.generationId);
      await failProgressiveWork(db, remaining, "geometry fit unavailable", false);
    }
    expect(await initializeProgressiveCfdWork(db)).toBe(6);
    await db.execute(sql`
      UPDATE progressive_cfd_units unit
      SET state = 'complete', lease_token = NULL, lease_owner = NULL, lease_until = NULL
      FROM progressive_work work
      WHERE unit.work_id = work.id AND work.generation_id = ${baseline.generationId}
    `);

    const recount = vi.spyOn(progressiveCampaigns, "advanceGeneration");
    let recounts: unknown[][];
    try {
      expect(await advanceProgressiveCfdStages(db)).toMatchObject({
        admitted: 0,
        closed: 3,
      });
      recounts = [...recount.mock.calls];
    } finally {
      recount.mockRestore();
    }
    const fast = await db.execute(sql`
      SELECT id, state, error FROM progressive_work
      WHERE generation_id = ${baseline.generationId} AND stage = 2
    `);
    expect(fast).toHaveLength(3);
    expect(fast.every((work) => work.state === "complete" && work.error === null)).toBe(true);
    const decisions = await db.execute(sql`
      SELECT reason FROM progressive_cfd_stage_decisions
      WHERE work_id IN (SELECT id FROM progressive_work WHERE generation_id = ${baseline.generationId} AND stage = 2)
    `);
    expect(decisions).toHaveLength(3);
    expect(decisions.every((decision) => decision.reason === "fast_prior_unavailable_after_initial_coverage")).toBe(true);
    const [generation] = await db.execute(sql`
      SELECT stage FROM progressive_generations WHERE id = ${baseline.generationId}
    `);
    expect(generation.stage).toBe(3);
    expect(await initializeProgressiveCfdWork(db)).toBe(9);
    expect(recounts).toHaveLength(1);
    expect(recounts[0][1]).toBe(baseline.generationId);
  }, 120_000);

  it("never advances evidence from a previous calculation epoch", async () => {
    const fixture = await finishedFixture();
    await rotateCalculationEpoch(db, "isolated stage transition epoch reset");
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 0,
      campaignsCompleted: 0,
    });
    const decisions = await db.execute(
      sql`SELECT work_id FROM progressive_cfd_stage_decisions WHERE work_id = ${fixture.leases[0].workId}`,
    );
    expect(decisions).toHaveLength(0);
  }, 120_000);

  it("does not close or refine a logically completed unit without physical stop proof", async () => {
    const fixture = await fitFixture();
    await db.execute(
      sql`UPDATE progressive_cfd_units SET state = 'complete', lease_token = NULL, lease_owner = NULL, lease_until = NULL WHERE work_id = ${fixture.leases[0].workId}`,
    );
    await db.execute(
      sql`UPDATE progressive_cfd_attempts SET outcome = 'complete' WHERE unit_id IN (SELECT id FROM progressive_cfd_units WHERE work_id = ${fixture.leases[0].workId})`,
    );
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      admitted: 0,
      closed: 0,
      waiting: 0,
    });
  });

  it.each(["active", "paused", "cancelled"])(
    "preserves %s campaign semantics when the exact precise grid is finished",
    async (status) => {
      const fixture = await finishedFixture(3);
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, fixture.campaignId));
      const receipt = await advanceProgressiveCfdStages(db);
      expect(receipt.closed).toBe(status === "cancelled" ? 0 : 1);
      const [generation] = await db.execute(
        sql`SELECT status FROM progressive_generations WHERE id = ${fixture.leases[0].generationId}`,
      );
      expect(generation.status).toBe(
        status === "cancelled" ? "active" : "complete",
      );
      const [stored] = await db
        .select()
        .from(simCampaigns)
        .where(eq(simCampaigns.id, fixture.campaignId));
      expect(stored.status).toBe(status === "active" ? "completed" : status);
      if (status === "active") expect(stored.completedAt).not.toBeNull();
    },
    120_000,
  );

  it("finishes a sealed generation with honest gaps and does not repeatedly finish an attention campaign", async () => {
    const fixture = await fitFixture(3);
    expect(await reconcileProgressiveGenerationRequest(db)).toMatchObject({
      campaignId: fixture.campaignId,
      error: null,
    });
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "cancelled", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await settleProgressiveCfdExecution(db, fixture.composed.jobId);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      closed: 1,
      campaignsCompleted: 1,
    });
    const [stored] = await db
      .select()
      .from(simCampaigns)
      .where(eq(simCampaigns.id, fixture.campaignId));
    expect(stored.status).toBe("attention");
    expect(stored.completedAt).toBeNull();
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      closed: 0,
      campaignsCompleted: 0,
    });
  });

  it("reconciles campaign completion after a pending profile-expansion request settles, even with no open CFD work", async () => {
    const fixture = await finishedFixture(3);
    await db.execute(
      sql`UPDATE progressive_scope_requests SET requested_version = requested_version + 1 WHERE campaign_id = ${fixture.campaignId}`,
    );
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      closed: 1,
      campaignsCompleted: 0,
    });
    await db.execute(
      sql`UPDATE progressive_scope_requests SET processed_version = requested_version WHERE campaign_id = ${fixture.campaignId}`,
    );
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({
      closed: 0,
      campaignsCompleted: 1,
    });
  }, 120_000);
});

describe("progressive live solver accounting", () => {
  it("marches unequal remaining allocations together and validates each exact case receipt", async () => {
    const scope = await cfdEvidenceFixture(
      32.173 + (sequence + 1) / 100,
      2,
      [],
      [-2, 0, 2],
      true,
    );
    expect(scope.leases).toHaveLength(2);
    expect(
      scope.composed.request.resources!.case_solver_budget_seconds,
    ).toBeUndefined();
    expect(scope.composed.request.expected_solver_budget_version).toBe(2);
    const allocations =
      scope.composed.request.resources!.case_solver_allocations!;
    expect(
      allocations.map((allocation) => allocation.limit_seconds).sort(),
    ).toEqual([780, 900]);
    expect(scope.composed.request.aoa.angles).toEqual(
      allocations.map((allocation) => allocation.aoa_deg),
    );
    expect(scope.composed.request.resources!.case_concurrency).toBe(1);
    expect(scope.composed.request.solver!.warm_start).toBe(true);
    const progress = {
      version: 1 as const,
      job_id: scope.engineJobId,
      observed_at: "2026-09-07T06:00:00.000001Z",
      cases: allocations.map((allocation) => ({
        ...allocation,
        solver_active_seconds: 3,
        solver_running: true,
      })),
    };
    expect(
      await recordProgressiveCfdRuntimeProgress(db, {
        simJobId: scope.composed.jobId,
        engineJobId: scope.engineJobId,
        progress,
      }),
    ).toMatchObject({ updated: 2 });
    const swapped = structuredClone(progress);
    swapped.observed_at = "2026-09-07T06:00:00.000002Z";
    swapped.cases[0].limit_seconds = allocations[1].limit_seconds;
    await expect(
      recordProgressiveCfdRuntimeProgress(db, {
        simJobId: scope.composed.jobId,
        engineJobId: scope.engineJobId,
        progress: swapped,
      }),
    ).rejects.toThrow("immutable physical case allocation");
    for (const allocation of allocations) {
      const evidence = await scope.save(4, "rans", allocation.aoa_deg, {
        solver_budget: {
          version: 1,
          scope: "physical_case_v1",
          limit_seconds: allocation.limit_seconds,
          exhausted: false,
        },
      });
      await scope.record([evidence]);
    }
    const units =
      await db.execute(sql`SELECT id, active_seconds, attempts FROM progressive_cfd_units
      WHERE id IN (${scope.leases[0].id}, ${scope.leases[1].id})`);
    expect(units.find((unit) => unit.id === scope.retriedUnitId)).toMatchObject(
      { active_seconds: 124, attempts: 2 },
    );
    expect(units.find((unit) => unit.id !== scope.retriedUnitId)).toMatchObject(
      { active_seconds: 4, attempts: 1 },
    );
  });

  async function fixture() {
    const scope = await fitFixture();
    const observation = (
      seconds: number,
      observedAt = "2026-09-07T00:00:00.000001Z",
    ) => ({
      version: 1 as const,
      job_id: scope.engineJobId,
      observed_at: observedAt,
      cases: [
        {
          chord: scope.execution.snapshot.referenceGeometry.referenceLengthM,
          speed: scope.execution.snapshot.flowState.speedMps,
          aoa_deg: scope.leases[0].alpha,
          solver_active_seconds: seconds,
          limit_seconds:
            scope.composed.request.resources!.case_solver_budget_seconds!,
          solver_running: true,
        },
      ],
    });
    const record = (progress: ReturnType<typeof observation>) =>
      recordProgressiveCfdRuntimeProgress(db, {
        simJobId: scope.composed.jobId,
        engineJobId: scope.engineJobId,
        progress,
      });
    return { ...scope, observation, recordRuntime: record };
  }

  it("accounts actual live seconds idempotently and combines final evidence without double counting", async () => {
    const scope = await fixture();
    expect(await scope.recordRuntime(scope.observation(30.25))).toEqual({
      updated: 1,
      replayed: 0,
      stale: 0,
    });
    expect(await scope.recordRuntime(scope.observation(30.25))).toEqual({
      updated: 0,
      replayed: 1,
      stale: 0,
    });
    expect(
      await scope.recordRuntime(
        scope.observation(60.5, "2026-09-07T00:00:00.000002Z"),
      ),
    ).toMatchObject({ updated: 1 });
    const [renewed] = await db.execute(sql`SELECT unit.lease_until AS unit_lease,
      attempt.lease_until AS attempt_lease FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id
      WHERE unit.id = ${scope.leases[0].id}`);
    expect(new Date(String(renewed.unit_lease)).getTime()).toBeGreaterThan(
      Date.now() + 60_000,
    );
    expect(new Date(String(renewed.attempt_lease)).getTime()).toBeGreaterThan(
      Date.now() + 60_000,
    );
    expect(await scope.recordRuntime(scope.observation(500))).toMatchObject({
      stale: 1,
    });
    await expect(
      scope.recordRuntime(scope.observation(61, "2026-09-07T00:00:00.000002Z")),
    ).rejects.toThrow("replay changed");
    await expect(
      scope.recordRuntime(scope.observation(50, "2026-09-07T00:00:01Z")),
    ).rejects.toThrow("time regressed");
    const [unit] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${scope.leases[0].id}`,
    );
    expect(unit.active_seconds).toBe(60.5);
    expect(
      await db.execute(
        sql`SELECT id FROM result_attempts WHERE sim_job_id = ${scope.composed.jobId}`,
      ),
    ).toHaveLength(0);
    const queued = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, scope.composed.jobId));
    for (const result of queued)
      expect(result).toMatchObject({
        status: "queued",
        cl: null,
        cd: null,
        cm: null,
      });
    await scope.record([await scope.save(70)]);
    const [combined] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${scope.leases[0].id}`,
    );
    expect(combined.active_seconds).toBe(70);
    expect(
      await scope.recordRuntime(scope.observation(72, "2026-09-07T00:00:02Z")),
    ).toMatchObject({ updated: 1 });
    await scope.record([await scope.save(72, "urans")]);
    const [final] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${scope.leases[0].id}`,
    );
    expect(final.active_seconds).toBe(72);
  });

  it.each([
    "duplicate",
    "speed",
    "chord",
    "alpha",
    "limit",
    "duration",
    "identity",
    "timezone",
  ])("rejects invalid live scope atomically (%s)", async (change) => {
    const scope = await fixture();
    const observation = scope.observation(30);
    if (change === "duplicate")
      observation.cases.push({ ...observation.cases[0] });
    if (change === "speed") observation.cases[0].speed += 0.1;
    if (change === "chord") observation.cases[0].chord += 0.1;
    if (change === "alpha") observation.cases[0].aoa_deg = 89;
    if (change === "limit") observation.cases[0].limit_seconds += 1;
    if (change === "duration") observation.cases[0].solver_active_seconds = NaN;
    if (change === "identity") observation.job_id = randomUUID();
    if (change === "timezone") observation.observed_at = "2026-09-07T00:00:00";
    await expect(scope.recordRuntime(observation)).rejects.toThrow();
    expect(
      await db.execute(
        sql`SELECT attempt_token FROM progressive_cfd_runtime_progress WHERE engine_job_id = ${scope.engineJobId}`,
      ),
    ).toHaveLength(0);
    const [unit] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${scope.leases[0].id}`,
    );
    expect(unit.active_seconds).toBe(0);
  });

  it("ingests live progress without a completed-case counter and preserves sibling execution at the guarded limit", async () => {
    const scope = await fixture();
    const engine = new EngineClient("http://unused.invalid");
    const progress = scope.observation(
      scope.composed.request.resources!.case_solver_budget_seconds!,
    );
    const status = vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: scope.engineJobId,
      state: "running",
      total_cases: scope.leases.length,
      completed_cases: 0,
      solver_budget_progress: progress,
    });
    const resultsCall = vi.spyOn(engine, "getResult");
    const cancel = vi.spyOn(engine, "cancelJob");
    try {
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, scope.composed.jobId));
      await reconcileProgressiveCfdJob(db, engine, job);
      expect(resultsCall).not.toHaveBeenCalled();
      expect(
        await reconcileProgressiveExecutions(db, engine, { jobIds: [job.id] }),
      ).toMatchObject({ inspected: 0 });
      expect(cancel).not.toHaveBeenCalled();
      const [unit] = await db.execute(
        sql`SELECT state, active_seconds FROM progressive_cfd_units WHERE id = ${scope.leases[0].id}`,
      );
      expect(unit).toMatchObject({
        state: "blocked",
        active_seconds: progress.cases[0].limit_seconds,
      });
      await expect(settleProgressiveCfdExecution(db, job.id)).rejects.toThrow(
        "no persisted stop acknowledgement",
      );
      await expect(
        acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId: job.id,
          proof: {
            ...executionStopProof(scope.engineJobId),
            fence: "cancel_marker",
            ownership_basis: "never_started_cancellation_fence",
          },
        }),
      ).rejects.toThrow("conflicts with stored solver attempts");
    } finally {
      status.mockRestore();
      resultsCall.mockRestore();
      cancel.mockRestore();
    }
  });

  it("progressive remote dispatch pins mixed terminal and active progress, then settles the final report without mutating obsolete history", async () => {
    const scope = await cfdEvidenceFixture();
    const first = scope.leases[0];
    const second = scope.leases[1];
    const limitSeconds =
      scope.composed.request.resources!.case_solver_budget_seconds!;
    const allocationFor = (lease: ProgressiveCfdLease) => ({
      chord: scope.execution.snapshot.referenceGeometry.referenceLengthM,
      speed: scope.execution.snapshot.flowState.speedMps,
      aoa_deg: lease.alpha,
      limit_seconds: limitSeconds,
    });
    const progress = (
      firstSeconds: number,
      secondSeconds: number,
      observedAt: string,
      solverRunning = true,
    ) => ({
      version: 1 as const,
      job_id: scope.engineJobId,
      observed_at: observedAt,
      cases: [
        {
          ...allocationFor(first),
          solver_active_seconds: firstSeconds,
          solver_running: solverRunning,
        },
        {
          ...allocationFor(second),
          solver_active_seconds: secondSeconds,
          solver_running: solverRunning,
        },
      ],
    });

    const solverId = randomUUID();
    const promiseId = randomUUID();
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, scope.composed.jobId));
    await db.execute(sql`
      INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
      VALUES (${solverId}::uuid, ${randomUUID()}, 'mixed runtime fixture', 96, 96, 96)
    `);
    await db.execute(sql`
      INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
      VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
        ${job.simulationPresetRevisionId}::uuid, ${scope.leases.length}, clock_timestamp() + interval '1 hour')
    `);
    for (const lease of scope.leases)
      await db.execute(sql`
        INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
        VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})
      `);
    const [previousSettings] = await db.execute(
      sql`SELECT enabled, remote_solver_enabled FROM sync_api_settings WHERE id = 1`,
    );
    const [previousAdmission] = await db.execute(
      sql`SELECT enabled, admission_fence_active, disk_admission_blocked FROM sweeper_state WHERE id = 1`,
    );
    try {
      await db.execute(sql`
        UPDATE sweeper_state SET enabled = true, admission_fence_active = false,
          disk_admission_blocked = false WHERE id = 1
      `);
      await db.execute(sql`
        UPDATE sync_api_settings SET enabled = true, remote_solver_enabled = false WHERE id = 1
      `);
      await db
        .update(simJobs)
        .set({ status: "pending", engineJobId: null, engineState: null })
        .where(eq(simJobs.id, job.id));
      const bound = await bindProgressiveRemoteDispatch(db, {
        simJobId: job.id,
        solverId,
        promiseId,
      });
      await db
        .update(simJobs)
        .set({ engineJobId: job.id, status: "running", engineState: "running" })
        .where(eq(simJobs.id, job.id));
      const wrongEngineId = randomUUID();
      const wrongEngineProgress = progress(
        1,
        1,
        "2026-09-07T07:00:00.000001Z",
      );
      wrongEngineProgress.job_id = wrongEngineId;
      await expect(
        recordProgressiveCfdRuntimeProgress(db, {
          simJobId: scope.composed.jobId,
          engineJobId: wrongEngineId,
          progress: wrongEngineProgress,
        }),
      ).rejects.toThrow("ownership");
      const wrongProgressIdentity = progress(
        1,
        1,
        "2026-09-07T07:00:00.000001Z",
      );
      wrongProgressIdentity.job_id = randomUUID();
      await expect(
        recordProgressiveCfdRuntimeProgress(db, {
          simJobId: scope.composed.jobId,
          engineJobId: scope.engineJobId,
          progress: wrongProgressIdentity,
        }),
      ).rejects.toThrow("Invalid exact-job solver budget observation");
      expect(
        await recordProgressiveCfdRuntimeProgress(db, {
          simJobId: scope.composed.jobId,
          engineJobId: scope.engineJobId,
          progress: progress(10, 5, "2026-09-07T07:00:00.000001Z"),
        }),
      ).toEqual({ updated: 2, replayed: 0, stale: 0 });
      const evidenceId = await scope.save(25, "rans", second.alpha);
      await db
        .update(resultAttempts)
        .set({
          status: "done",
          validForPolar: true,
          evidencePayload: {
            solver_active_seconds: 25,
            converged: true,
            cl: 0.2,
            cd: 0.02,
            cm: -0.03,
          },
        })
        .where(eq(resultAttempts.id, evidenceId));
      await db.execute(sql`
        INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id, aoa_deg, classifier_version, state)
        SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'mixed-runtime-settlement', 'accepted'::result_classification_state
        FROM result_attempts WHERE id = ${evidenceId}
      `);
      await scope.record([evidenceId]);
      await db.execute(sql`UPDATE progressive_cfd_attempts
        SET outcome = 'complete', finished_at = clock_timestamp()
        WHERE token = ${first.token}`);
      await db.execute(sql`UPDATE progressive_cfd_units
        SET state = 'complete', lease_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE id = ${first.id}`);
      const terminal: ProgressiveRemoteReport = {
        version: 1,
        solverId,
        promiseId,
        executionId: job.id,
        assignmentSignature: bound.envelope.contentSignature,
        sequence: 1,
        status: {
          job_id: job.id,
          state: "failed",
          total_cases: scope.leases.length,
          completed_cases: scope.leases.length,
          message: "mixed runtime terminal fixture",
          solver_budget_progress: progress(
            900,
            26,
            "2026-09-07T07:00:01.000001Z",
            false,
          ),
        },
        result: {
          job_id: job.id,
          state: "failed",
          polars: [],
        },
        stopProof: executionStopProof(job.id),
      };
      await storeProgressiveRemoteReport(db, {
        solverId,
        promiseId,
        executionId: job.id,
        report: terminal,
      });
      expect(await applyProgressiveRemoteProgress(db, job.id)).toMatchObject({
        kind: "applied",
        sequence: 1,
        stopped: true,
      });
      expect(
        await db.execute(sql`SELECT count(*)::int AS count
          FROM progressive_remote_progress_receipts WHERE sim_job_id = ${job.id}::uuid`),
      ).toEqual([{ count: 1 }]);
      const [afterProgress] = await db.execute(sql`
        SELECT unit.id, unit.state, unit.active_seconds, attempt.outcome, attempt.active_seconds AS attempt_seconds
        FROM progressive_cfd_units unit
        JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id
        WHERE attempt.sim_job_id = ${job.id}::uuid
        ORDER BY unit.ordinal
      `);
      expect(afterProgress).toMatchObject({
        id: first.id,
        state: "complete",
        active_seconds: 10,
        outcome: "complete",
        attempt_seconds: 10,
      });
      expect(
        await settleProgressiveRemoteJob(db, job.id),
      ).toMatchObject({ kind: "settled", counts: { complete: 1 } });
      const [afterSettlement] = await db.execute(sql`
        SELECT unit.id, unit.state, unit.active_seconds, attempt.outcome, attempt.active_seconds AS attempt_seconds
        FROM progressive_cfd_units unit
        JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id
        WHERE attempt.sim_job_id = ${job.id}::uuid AND unit.id = ${second.id}
      `);
      expect(afterSettlement).toMatchObject({
        id: second.id,
        state: "complete",
        active_seconds: 26,
        outcome: "complete",
        attempt_seconds: 26,
      });
      expect(
        await recordProgressiveCfdRuntimeProgress(db, {
          simJobId: job.id,
          engineJobId: job.id,
          progress: progress(900, 900, "2026-09-07T07:00:02.000001Z", false),
        }),
      ).toEqual({ updated: 0, replayed: 0, stale: 0 });
      const obsoleteWrongEngineId = randomUUID();
      const obsoleteWrongEngineProgress = progress(
        900,
        900,
        "2026-09-07T07:00:02.000001Z",
        false,
      );
      obsoleteWrongEngineProgress.job_id = obsoleteWrongEngineId;
      await expect(
        recordProgressiveCfdRuntimeProgress(db, {
          simJobId: job.id,
          engineJobId: obsoleteWrongEngineId,
          progress: obsoleteWrongEngineProgress,
        }),
      ).rejects.toThrow("ownership");
    } finally {
      await db.execute(
        sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`,
      );
      await db.execute(
        sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`,
      );
      await db.execute(
        sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`,
      );
      if (previousSettings)
        await db.execute(sql`
          UPDATE sync_api_settings SET enabled = ${previousSettings.enabled},
            remote_solver_enabled = ${previousSettings.remote_solver_enabled} WHERE id = 1
        `);
      if (previousAdmission)
        await db.execute(sql`
          UPDATE sweeper_state SET enabled = ${previousAdmission.enabled},
            admission_fence_active = ${previousAdmission.admission_fence_active},
            disk_admission_blocked = ${previousAdmission.disk_admission_blocked} WHERE id = 1
        `);
    }
  }, 120_000);
});

describe("progressive CPU admission", () => {
  it("indexes exact text promise identity without broadening legacy ownership", async () => {
    const campaignId = await campaign();
    const [condition] = await db
      .select()
      .from(simCampaignConditions)
      .where(eq(simCampaignConditions.campaignId, campaignId))
      .limit(1);
    const promiseIds: string[] = [];
    try {
      const inserted = await db.execute(sql`
        INSERT INTO sync_sweep_promises (airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        SELECT ${originalId}::uuid, ${condition.simulationPresetRevisionId}::uuid, 1, clock_timestamp() + interval '1 hour'
        FROM generate_series(1, 800) RETURNING id
      `);
      promiseIds.push(...inserted.map((row) => String(row.id)));
      await db.execute(sql`ANALYZE sync_sweep_promises`);
      const exact = promiseIds.find((id) => /[a-f]/.test(id))!;
      const [planned] = await db.execute(sql`EXPLAIN (ANALYZE, FORMAT JSON)
        SELECT id FROM sync_sweep_promises WHERE id::text = ${exact}`);
      const plan = (
        planned["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>
      )[0].Plan;
      expect(JSON.stringify(plan)).toContain(
        "sync_sweep_promises_text_identity_idx",
      );
      expect(plan["Actual Rows"]).toBe(1);
      for (const incorrect of [
        exact.toUpperCase(),
        `${exact} `,
        "not-a-uuid",
        null,
      ]) {
        expect(
          await db.execute(
            sql`SELECT id FROM sync_sweep_promises WHERE id::text = ${incorrect}`,
          ),
        ).toHaveLength(0);
      }
    } finally {
      if (promiseIds.length)
        await db.execute(sql`
        DELETE FROM sync_sweep_promises WHERE id IN (${sql.join(
          promiseIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )})
      `);
    }
  });

  async function ready(
    run: (scope: {
      campaignId: string;
      generationId: string;
      poolId: string;
    }) => Promise<void>,
    speeds = [32.173],
    stage: 2 | 3 = 2,
  ) {
    const campaignId = await campaign("active", speeds);
    await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const generation = await materializeProgressiveCampaignScope(
      db,
      campaignId,
    );
    const scope = { campaignId, generationId: generation!.id };
    for (let profile = 0; profile < 2 * speeds.length; profile += 1) {
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(
        db,
        baseline,
        predictionFixture(baseline),
      );
    }
    if (stage === 3) {
      for (let target = 0; target < 2 * speeds.length; target += 1) {
        const fast = (await claim([2]))!;
        expect(fast.generationId).toBe(generation!.id);
        await failProgressiveWork(
          db,
          fast,
          "Isolated capability fixture: preliminary work unavailable",
          false,
        );
      }
    }
    await initializeProgressiveCfdWork(db);
    const [pool] =
      await db.execute(sql`SELECT pool.id, pool.enabled FROM progressive_generation_targets target
      JOIN simulation_preset_revisions revision ON revision.id = target.revision_id
      JOIN solver_execution_pools pool ON pool.solver_implementation_id = revision.solver_implementation_id
      WHERE target.generation_id = ${scope.generationId} ORDER BY pool.id LIMIT 1`);
    const [state] = await db
      .select()
      .from(sweeperState)
      .where(eq(sweeperState.id, 1));
    await db
      .update(solverExecutionPools)
      .set({ enabled: true })
      .where(eq(solverExecutionPools.id, String(pool.id)));
    await db
      .update(sweeperState)
      .set({ enabled: true, cpuSlots: 2, maxConcurrentJobs: 2 })
      .where(eq(sweeperState.id, 1));
    try {
      await run({ ...scope, poolId: String(pool.id) });
    } finally {
      await db
        .update(solverExecutionPools)
        .set({ enabled: Boolean(pool.enabled) })
        .where(eq(solverExecutionPools.id, String(pool.id)));
      await db
        .update(sweeperState)
        .set({
          enabled: state.enabled,
          cpuSlots: state.cpuSlots,
          maxConcurrentJobs: state.maxConcurrentJobs,
          diskAdmissionBlocked: state.diskAdmissionBlocked,
        })
        .where(eq(sweeperState.id, 1));
    }
  }

  it.each(["local", "remote"] as const)(
    "defers owned result cells without blocking another target on the %s path",
    async (mode) => {
      await ready(
        (scope) => verifyProgressiveClaimDeferral(db, scope, mode),
        [32.1793],
      );
    },
  );

  it.each(["ingesting", "cancelled"])("numerical revision transition hands off only stopped remote archives (%s) and retains evidence through settlement", async (status) => {
    await ready(async (scope) => {
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "numerics-archive-handoff-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      const composed = await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, composed.jobId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
        VALUES(${solverId}::uuid,${randomUUID()},'isolated numerical handoff',96,96,96)`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${leases.length},clock_timestamp()+interval '1 hour')`);
      for (const lease of leases)
        await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
          VALUES(${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${lease.alpha})`);
      try {
        const bound = await bindProgressiveRemoteDispatch(db, {
          simJobId: job.id,
          solverId,
          promiseId,
        });
        const report: ProgressiveRemoteReport = {
          version: 1,
          solverId,
          promiseId,
          executionId: job.id,
          assignmentSignature: bound.envelope.contentSignature,
          sequence: 1,
          status: {
            job_id: job.id,
            state: "failed",
            total_cases: leases.length,
            completed_cases: 1,
          },
          result: {
            ...progressiveRemoteEvidenceResult(bound.envelope),
            state: "failed",
          },
          stopProof: executionStopProof(job.id),
        };
        await storeProgressiveRemoteReport(db, {
          solverId,
          promiseId,
          executionId: job.id,
          report,
        });
        const [campaignRow] = await db.execute(
          sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${scope.campaignId}::uuid`,
        );
        const plan = String(campaignRow.current_plan_revision_id);
        const handoff = { deferStoppedEvidence: true };
        await expect(
          adoptProgressiveNumerics2(db, scope.campaignId, plan, handoff),
        ).rejects.toThrow("Pause new solver admissions");
        await db.execute(
          sql`UPDATE sweeper_state SET enabled=false WHERE id=1`,
        );
        await expect(
          adoptProgressiveNumerics2(db, scope.campaignId, plan, handoff),
        ).rejects.toThrow("physically stopped and settled");
        await applyProgressiveRemoteProgress(db, job.id);
        if (status === "cancelled")
          await db.execute(sql`UPDATE sim_jobs SET status='cancelled' WHERE id=${job.id}::uuid`);
        await expect(
          adoptProgressiveNumerics2(db, scope.campaignId, plan),
        ).rejects.toThrow("physically stopped and settled");
        for (const mutation of [
          sql`UPDATE sim_jobs SET ingest_lease_expires_at=clock_timestamp()+interval '1 minute' WHERE id=${job.id}::uuid`,
          sql`UPDATE sim_jobs SET engine_state='running' WHERE id=${job.id}::uuid`,
          sql`DELETE FROM progressive_remote_progress_receipts WHERE sim_job_id=${job.id}::uuid`,
        ]) {
          const rollback = new Error("isolated handoff refusal rollback");
          await expect(
            db.transaction(async (transaction) => {
              await transaction.execute(mutation);
              await expect(
                adoptProgressiveNumerics2(
                  transaction as unknown as DB,
                  scope.campaignId,
                  plan,
                  handoff,
                ),
              ).rejects.toThrow("physically stopped and settled");
              throw rollback;
            }),
          ).rejects.toBe(rollback);
        }
        for (const mutation of [
          sql`UPDATE progressive_cfd_execution_stops SET engine_job_id=${randomUUID()} WHERE sim_job_id=${job.id}::uuid`,
          sql`UPDATE progressive_remote_report_inventories SET source_count=source_count+1 WHERE sim_job_id=${job.id}::uuid`,
        ]) await expect(db.execute(mutation)).rejects.toThrow("immutable");
        const before = await db.execute(
          sql`SELECT * FROM progressive_remote_reports WHERE sim_job_id=${job.id}::uuid`,
        );
        const adopted = await adoptProgressiveNumerics2(
          db,
          scope.campaignId,
          plan,
          handoff,
        );
        expect(adopted).toMatchObject({
          kind: "adopted",
          stoppedEvidenceHandoffJobs: 1,
        });
        expect(await settleProgressiveRemoteJob(db, job.id)).toMatchObject({
          kind: "settled",
          counts: { cancelled: leases.length, complete: 0 },
        });
        expect(
          await db.execute(
            sql`SELECT * FROM progressive_remote_reports WHERE sim_job_id=${job.id}::uuid`,
          ),
        ).toEqual(before);
        const [retired] =
          await db.execute(sql`SELECT job.status,job."ingestedAt" AS ingested,promise.status AS promise_status,
          (SELECT count(*)::int FROM result_attempts WHERE sim_job_id=job.id) AS fabricated
          FROM sim_jobs job JOIN sync_sweep_promises promise ON promise.id=${promiseId}::uuid WHERE job.id=${job.id}::uuid`);
        expect(retired).toEqual({
          status: "cancelled",
          ingested: null,
          promise_status: "cancelled",
          fabricated: 0,
        });
      } finally {
        await db.execute(
          sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`,
        );
      }
    });
  });

  it("delivers an exact physical case beside a retained terminal material diagnostic", async () => {
    await ready(async () => {
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "mixed-terminal-delivery-fixture",
        leaseSeconds: 120,
        maximumUnits: 2,
        solverBudgetVersion: 2,
      });
      const composed = await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      const [job] = await db.select().from(simJobs).where(eq(simJobs.id, composed.jobId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      try {
        await db.execute(sql`INSERT INTO registered_remote_solvers
          (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
          VALUES (${solverId}::uuid,${randomUUID()},'isolated mixed terminal worker',96,96,96)`);
        await db.execute(sql`INSERT INTO sync_sweep_promises
          (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
          VALUES (${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,
            ${job.simulationPresetRevisionId}::uuid,${leases.length},clock_timestamp()+interval '1 hour')`);
        for (const lease of leases)
          await db.execute(sql`INSERT INTO sync_sweep_promise_points
            (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
            VALUES (${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${lease.alpha})`);
        const { envelope } = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
        const { verifyMixedProgressiveRemoteDelivery } = await import("./progressive-remote-mixed-delivery-fixture");
        await verifyMixedProgressiveRemoteDelivery(db, envelope);
      } finally {
        await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid`);
        await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
        await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      }
    }, [32.1799]);
  }, 120_000);

  it.each([false, true, "mixed stopped owners", "missing physical siblings", "missing siblings in full URANS", "RANS labels on a transient request"] as const)("retains exact stopped failed attempts without canonical publication (prior raw: %s)", async (priorRaw) => {
    const mixed = priorRaw === "mixed stopped owners";
    const fullUrans = priorRaw === "missing siblings in full URANS";
    const nonsteady = priorRaw === "RANS labels on a transient request";
    const incomplete = priorRaw === "missing physical siblings" || fullUrans || nonsteady;
    const angles = incomplete ? [3, 4, 5, 6, 7, 8, 9, 10] : mixed ? [-5, -4, -3, -2, -1, 0, 1, 2] : [-4, -3, -2, -1, 0, 1, 2];
    const verify = async (priorRaw: boolean) => {
      const prepared = priorRaw ? await cfdEvidenceFixture(
        fullUrans ? 450.281 : incomplete ? 166.281 : mixed ? 32.1861 : 32.1803, 3, [], angles, false, undefined, {}, angles.length, true,
        false, 1, mixed || nonsteady ? { historicalTransient: true } : undefined,
      ) : null;
      const leases = prepared?.leases ?? await claimProgressiveCfdBatch(db, {
        owner: "stopped-failed-storage-fixture", leaseSeconds: 120,
        maximumUnits: priorRaw ? angles.length : 2, solverBudgetVersion: 2, localTimeStepVersion: 1,
      });
      expect(leases).toHaveLength(priorRaw ? angles.length : 2);
      const composed = prepared?.composed ?? await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1, meshRecoveryVersion: 3, solverBudgetVersion: 2,
      });
      const [job] = await db.select().from(simJobs).where(eq(simJobs.id, composed.jobId));
      const [admission] = await db.select({ enabled: sweeperState.enabled }).from(sweeperState).where(eq(sweeperState.id, 1));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      try {
        await db.execute(sql`INSERT INTO registered_remote_solvers
          (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
          VALUES (${solverId}::uuid,${randomUUID()},'isolated stopped failed worker',96,96,96)`);
        await db.update(sweeperState).set({ enabled: true }).where(eq(sweeperState.id, 1));
        await db.execute(sql`INSERT INTO sync_sweep_promises
          (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
          VALUES (${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,
            ${job.simulationPresetRevisionId}::uuid,${leases.length},clock_timestamp()+interval '1 hour')`);
        for (const lease of leases)
          await db.execute(sql`INSERT INTO sync_sweep_promise_points
            (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
            VALUES (${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${lease.alpha})`);
        const { envelope } = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
        const { verifyStoppedFailedProgressiveDelivery, verifyPriorRawStoppedProgressiveSettlement, verifyCancelledAcceptedPublication } = await import("./progressive-stopped-failed-delivery-fixture");
        if (!priorRaw) {
          const { verifyHistoricalRawArchive } = await import("../../../apps/api/test/historical-raw-archive-fixture");
          await verifyHistoricalRawArchive(db, envelope);
        }
        if (incomplete || mixed) await verifyCancelledAcceptedPublication(db, envelope,
          fullUrans ? "incomplete-urans" : nonsteady ? "nonsteady-rans" : incomplete ? "incomplete" : "mixed");
        else await (priorRaw ? verifyPriorRawStoppedProgressiveSettlement : verifyStoppedFailedProgressiveDelivery)(db, envelope);
      } finally {
        await db.update(sweeperState).set({ enabled: admission.enabled }).where(eq(sweeperState.id, 1));
        await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid`);
        await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
        await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      }
    };
    if (priorRaw) await verify(true);
    else await ready(() => verify(false), [32.1801]);
  }, 240_000);

  it("recovers terminal remote material failure ingestion without publishing CFD", async () => {
    await ready(async () => {
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "terminal-material-ingest-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      const composed = await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, composed.jobId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      try {
        await db.execute(sql`INSERT INTO registered_remote_solvers
          (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
          VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated terminal material worker', 96, 96, 96)`);
        await db.execute(sql`INSERT INTO sync_sweep_promises
          (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
          VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
            ${job.simulationPresetRevisionId}::uuid, ${leases.length}, clock_timestamp() + interval '1 hour')`);
        for (const lease of leases)
          await db.execute(sql`INSERT INTO sync_sweep_promise_points
            (promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
            VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid,
              ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})`);
        const { envelope } = await bindProgressiveRemoteDispatch(db, {
          simJobId: job.id,
          solverId,
          promiseId,
        });
        const report: ProgressiveRemoteReport = {
          version: 1,
          solverId,
          promiseId,
          executionId: job.id,
          assignmentSignature: envelope.contentSignature,
          sequence: 1,
          status: {
            job_id: job.id,
            state: "running",
            total_cases: leases.length,
            completed_cases: 1,
          },
          result: progressiveRemoteEvidenceResult(envelope),
          stopProof: null,
        };
        const { verifyTerminalRemoteMaterialFailureIngest } = await import(
          "./progressive-remote-inventory-fixture"
        );
        await verifyTerminalRemoteMaterialFailureIngest(db, report);
      } finally {
        await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid`);
        await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
        await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      }
    }, [32.1797]);
  }, 120_000);

  // This journey also clones the hub and worker databases and starts the
  // registered HTTP service to verify a genuine rejection and expiry fence.
  it("progressive remote dispatch pins one exact request and holds CPU through promise expiry until physical stop", async () => {
    await ready(async () => {
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "remote-dispatch-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      const composed = await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, composed.jobId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      const assignment = { simJobId: job.id, solverId, promiseId };
      await db.execute(sql`
        INSERT INTO registered_remote_solvers (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated remote worker', 96, 96, 96)
      `);
      await db.execute(sql`
        INSERT INTO sync_sweep_promises (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid,
          ${leases.length}, clock_timestamp() + interval '1 hour')
      `);
      for (const lease of leases)
        await db.execute(sql`
          INSERT INTO sync_sweep_promise_points (promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
          VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})
        `);
      try {
        await db.execute(
          sql`UPDATE sync_sweep_promise_points SET aoa_deg = aoa_deg + 0.125 WHERE promise_id = ${promiseId}::uuid`,
        );
        await expect(
          bindProgressiveRemoteDispatch(db, assignment),
        ).rejects.toThrow("angle list");
        await db.execute(
          sql`UPDATE sync_sweep_promise_points SET aoa_deg = aoa_deg - 0.125 WHERE promise_id = ${promiseId}::uuid`,
        );
        await db.execute(
          sql`UPDATE registered_remote_solvers SET cpu_capacity = 0 WHERE id = ${solverId}::uuid`,
        );
        await expect(
          bindProgressiveRemoteDispatch(db, assignment),
        ).rejects.toThrow("CPU reservation");
        await db.execute(
          sql`UPDATE registered_remote_solvers SET cpu_capacity = 96, max_active_polar_promises = 0 WHERE id = ${solverId}::uuid`,
        );
        await expect(
          bindProgressiveRemoteDispatch(db, assignment),
        ).rejects.toThrow("promise policy");
        await db.execute(
          sql`UPDATE registered_remote_solvers SET max_active_polar_promises = 96 WHERE id = ${solverId}::uuid`,
        );
        const payload = structuredClone(job.requestPayload) as {
          engineRequest: { resources: { case_solver_budget_seconds: number } };
          progressive: { units: Array<{ activeBudgetSeconds: number }> };
        };
        payload.engineRequest.resources.case_solver_budget_seconds -= 1;
        payload.progressive.units.forEach((unit) => {
          unit.activeBudgetSeconds -= 1;
        });
        await db
          .update(simJobs)
          .set({ requestPayload: payload })
          .where(eq(simJobs.id, job.id));
        await expect(
          bindProgressiveRemoteDispatch(db, assignment),
        ).rejects.toThrow("remaining allocation");
        await db
          .update(simJobs)
          .set({ requestPayload: job.requestPayload })
          .where(eq(simJobs.id, job.id));
        const bound = await bindProgressiveRemoteDispatch(db, assignment);
        expect(bound.replayed).toBe(false);
        expect(await clearHubWorkerPayloadFields(db)).toBe(0);
        expect(bound.envelope.request).toEqual(
          JSON.parse(JSON.stringify(composed.request)),
        );
        const [hubPayload] = await db.execute(sql`
          SELECT request_payload ? 'remoteSolver' AS remote_solver,
            request_payload ? 'remoteProgressiveExecution' AS remote_execution
          FROM sim_jobs WHERE id = ${job.id}::uuid
        `);
        expect(hubPayload).toEqual({
          remote_solver: false,
          remote_execution: false,
        });
        await db.execute(sql`
          UPDATE sim_jobs SET request_payload = request_payload ||
            '{"remoteSolver":true,"solverId":"fixture","syncPromiseId":"fixture","upstreamBaseUrl":"https://fixture.invalid/api/sync/v1","remoteProgressiveExecution":{}}'::jsonb
          WHERE id = ${job.id}::uuid
        `);
        expect(await clearHubWorkerPayloadFields(db)).toBe(0);
        const [retainedHubPayload] = await db.execute(sql`
          SELECT request_payload ? 'remoteSolver' AS remote_solver,
            request_payload ? 'remoteProgressiveExecution' AS remote_execution
          FROM sim_jobs WHERE id = ${job.id}::uuid
        `);
        expect(retainedHubPayload).toEqual({
          remote_solver: true,
          remote_execution: true,
        });
        const forecastRollback = new Error(
          "isolated disk attribution rollback",
        );
        await expect(
          db.transaction(async (transaction) => {
            const connection = transaction as unknown as DB;
            await connection.execute(
              sql`UPDATE sim_jobs SET status = 'running', engine_state = 'running' WHERE id = ${job.id}::uuid`,
            );
            const remote = await loadDiskAdmissionExposure(connection);
            await connection.execute(
              sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`,
            );
            const local = await loadDiskAdmissionExposure(connection);
            expect(local.activeLocalJobCount).toBe(
              remote.activeLocalJobCount + 1,
            );
            expect(local.activeLocalReservedBytes).toBeGreaterThan(
              remote.activeLocalReservedBytes,
            );
            throw forecastRollback;
          }),
        ).rejects.toBe(forecastRollback);
        await verifyExpiredProgressiveIntake(db, bound.envelope);
        const report: ProgressiveRemoteReport = {
          version: 1,
          solverId,
          promiseId,
          executionId: job.id,
          assignmentSignature: bound.envelope.contentSignature,
          sequence: 1,
          status: {
            job_id: job.id,
            state: "pending",
            total_cases: leases.length,
            completed_cases: 0,
          },
          result: null,
          stopProof: null,
        };
        const sender = { solverId, promiseId, executionId: job.id };
        await expect(
          storeProgressiveRemoteReport(db, {
            ...sender,
            solverId: randomUUID(),
            report,
          }),
        ).rejects.toThrow("sender");
        const receipts = await Promise.all([
          storeProgressiveRemoteReport(db, { ...sender, report }),
          storeProgressiveRemoteReport(db, { ...sender, report }),
        ]);
        expect(receipts.map((receipt) => receipt.replayed).sort()).toEqual([
          false,
          true,
        ]);
        expect(receipts[0].contentSignature).toBe(receipts[1].contentSignature);
        await expect(
          storeProgressiveRemoteReport(db, {
            ...sender,
            report: {
              ...report,
              status: { ...report.status, message: "changed replay" },
            },
          }),
        ).rejects.toThrow("immutable content");
        await expect(
          storeProgressiveRemoteReport(db, {
            ...sender,
            report: { ...report, sequence: 3 },
          }),
        ).rejects.toThrow("publication order");
        const reportedResult = progressiveRemoteEvidenceResult(bound.envelope);
        reportedResult.polars[0].attempts![0].force_history = {
          t: [0, 0.1, 0.2], cl: [0.32, 0.46, 0.4],
          cd: [0.032, 0.029, 0.03], cm: [0.001, 0.002, 0.001], samples: 3,
        };
        const running = {
          ...report,
          sequence: 2,
          result: reportedResult,
          status: {
            ...report.status,
            engine: reportedResult.engine,
            state: "running" as const,
            completed_cases: 1,
            solver_budget_progress: {
              version: 1 as const,
              job_id: job.id,
              observed_at: new Date().toISOString(),
              cases: [
                {
                  chord: bound.envelope.request.chord_lengths![0],
                  speed: bound.envelope.request.speeds![0],
                  aoa_deg: leases[0].alpha,
                  solver_active_seconds: 1,
                  limit_seconds: leases[0].remainingActiveSeconds,
                  solver_running: true,
                },
              ],
            },
          },
        };
        await verifyRepeatedProgress(db, bound.envelope, running, client.sql);
        await verifyProgressiveAcceptedArchiveReplay(
          db,
          bound.envelope,
          running,
          client.sql,
        );
        await storeProgressiveRemoteReport(db, { ...sender, report: running });
        await verifyProgressiveRemoteEvidenceSource(
          db,
          bound.envelope,
          running,
          client.sql,
        );
        const terminal = {
          ...running,
          sequence: 3,
          result: { ...running.result, state: "failed" as const },
          status: { ...running.status, state: "failed" as const },
          stopProof: executionStopProof(job.id),
        };
        await storeProgressiveRemoteReport(db, { ...sender, report: terminal });
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        const stopRollback = new Error(
          "isolated early-stop acknowledgement rollback",
        );
        await expect(
          db.transaction(async (transaction) => {
            const connection = transaction as unknown as DB;
            expect(
              await acknowledgeLatestProgressiveRemoteStop(connection, job.id),
            ).toBe(true);
            expect(
              await progressiveRemoteReservedSlots(connection, solverId),
            ).toBe(0);
            expect(
              await acknowledgeLatestProgressiveRemoteStop(connection, job.id),
            ).toBe(false);
            const [unchanged] = await connection.execute(sql`
            SELECT job.status, job."ingestedAt" AS ingested,
              (SELECT count(*)::integer FROM progressive_remote_progress_receipts receipt WHERE receipt.sim_job_id = job.id) AS progress
            FROM sim_jobs job WHERE id = ${job.id}::uuid
          `);
            expect(unchanged).toEqual({
              status: "pending",
              ingested: null,
              progress: 0,
            });
            for (const sequence of [1, 2]) {
              expect(
                await applyProgressiveRemoteProgress(connection, job.id),
              ).toMatchObject({ kind: "applied", sequence });
            }
            expect(
              await progressiveRemoteReservedSlots(connection, solverId),
            ).toBe(0);
            await connection.execute(
              sql`UPDATE sim_jobs SET engine_job_id = ${randomUUID()} WHERE id = ${job.id}::uuid`,
            );
            await expect(
              acknowledgeLatestProgressiveRemoteStop(connection, job.id),
            ).rejects.toThrow("immutable hub execution ownership");
            throw stopRollback;
          }),
        ).rejects.toBe(stopRollback);
        await expect(
          storeProgressiveRemoteReport(db, {
            ...sender,
            report: { ...running, sequence: 4 },
          }),
        ).rejects.toThrow("cannot resume");
        await expect(
          storeProgressiveRemoteReport(db, {
            ...sender,
            report: {
              ...terminal,
              sequence: 4,
              status: { ...terminal.status, completed_cases: 0 },
            },
          }),
        ).rejects.toThrow("completed cases");
        await expect(
          db.execute(
            sql`UPDATE progressive_remote_reports SET content_signature = ${"0".repeat(64)} WHERE sim_job_id = ${job.id}::uuid`,
          ),
        ).rejects.toThrow();
        const [storedReports] = await db.execute(
          sql`SELECT count(*)::integer AS count FROM progressive_remote_reports WHERE sim_job_id = ${job.id}::uuid`,
        );
        expect(storedReports.count).toBe(3);
        await verifyProgressiveWorkerJobMirror(
          db,
          bound.envelope,
          executionStopProof,
        );
        await verifyProgressiveWorkerJobMirror(
          db,
          bound.envelope,
          executionStopProof,
          "success",
          true,
        );
        await verifyProgressiveWorkerJobMirror(
          db,
          bound.envelope,
          executionStopProof,
          "never-authorized",
        );
        await verifyProgressiveWorkerReportDelivery(db, bound.envelope, [
          report,
          running,
          terminal,
        ]);
        expect(await bindProgressiveRemoteDispatch(db, assignment)).toEqual({
          ...bound,
          replayed: true,
        });
        await expect(
          bindProgressiveRemoteDispatch(db, {
            ...assignment,
            promiseId: randomUUID(),
          }),
        ).rejects.toThrow("stored assignment");
        await expect(
          db.execute(
            sql`UPDATE progressive_remote_dispatches SET cpu_slots = 2 WHERE sim_job_id = ${job.id}::uuid`,
          ),
        ).rejects.toThrow();
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        expect(await solverQueuePressure(db, { jobIds: [job.id] })).toBe(0);
        await db.execute(
          sql`UPDATE sync_sweep_promises SET status = 'expired', "expiresAt" = clock_timestamp() - interval '1 second' WHERE id = ${promiseId}::uuid`,
        );
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        await db.execute(
          sql`UPDATE sync_sweep_promises SET status = 'cancelled' WHERE id = ${promiseId}::uuid`,
        );
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        await db
          .update(simJobs)
          .set({
            status: "cancelled",
            engineJobId: job.id,
            engineState: "submission_cancel_pending",
          })
          .where(eq(simJobs.id, job.id));
        const wrongHost = new EngineClient("http://unused.invalid");
        const cancelLocal = vi.spyOn(wrongHost, "cancelJob");
        const pollLocal = vi.spyOn(wrongHost, "getJob");
        const stopLocal = vi.spyOn(wrongHost, "getExecutionStopProof");
        expect(
          await recoverProgressiveSubmissions(db, wrongHost, {
            jobIds: [job.id],
          }),
        ).toMatchObject({ inspected: 0 });
        expect(
          await reconcileProgressiveExecutions(db, wrongHost, {
            jobIds: [job.id],
          }),
        ).toMatchObject({ inspected: 0 });
        const [cancelledJob] = await db
          .select()
          .from(simJobs)
          .where(eq(simJobs.id, job.id));
        await reconcileProgressiveCfdJob(db, wrongHost, cancelledJob);
        expect(cancelLocal).not.toHaveBeenCalled();
        expect(pollLocal).not.toHaveBeenCalled();
        expect(stopLocal).not.toHaveBeenCalled();
        await db.execute(
          sql`UPDATE sim_jobs SET engine_job_id = ${randomUUID()} WHERE id = ${job.id}::uuid`,
        );
        await expect(
          applyProgressiveRemoteProgress(db, job.id),
        ).rejects.toThrow("immutable hub execution ownership");
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        await db.execute(
          sql`UPDATE sim_jobs SET engine_job_id = ${job.id} WHERE id = ${job.id}::uuid`,
        );
        await db.execute(
          sql`UPDATE sim_campaigns SET status = 'active' WHERE id = ${job.campaignId}::uuid`,
        );
        const drainRollback = new Error(
          "Restore isolated progressive report drain state",
        );
        await expect(
          db.transaction(async (transaction) => {
            const drained = await reconcileProgressiveRemoteProgress(
              transaction as unknown as DB,
              { jobIds: [job.id] },
            );
            expect(drained).toMatchObject({
              applied: 3,
              stopped: 1,
              errors: [],
            });
            throw drainRollback;
          }),
        ).rejects.toBe(drainRollback);
        for (const sequence of [1, 2])
          expect(
            await applyProgressiveRemoteProgress(db, job.id),
          ).toMatchObject({ kind: "applied", sequence });
        await db.execute(
          sql`UPDATE sim_campaigns SET status = 'cancelled' WHERE id = ${job.campaignId}::uuid`,
        );
        expect(await applyProgressiveRemoteProgress(db, job.id)).toMatchObject({
          kind: "applied",
          sequence: 3,
          stopped: true,
        });
        await verifyProgressiveRemoteReportInventory(db, terminal);
        const [projected] = await db.execute(sql`SELECT job.status,
          (SELECT count(*)::integer FROM progressive_remote_progress_receipts receipt WHERE receipt.sim_job_id = job.id) AS receipts,
          (SELECT count(*)::integer FROM result_attempts attempt WHERE attempt.sim_job_id = job.id) AS evidence,
          (SELECT sum(progress.active_seconds)::float FROM progressive_cfd_runtime_progress progress JOIN progressive_cfd_attempts attempt
            ON attempt.token = progress.attempt_token WHERE attempt.sim_job_id = job.id) AS active_seconds
          FROM sim_jobs job WHERE job.id = ${job.id}::uuid`);
        expect(projected).toEqual({
          status: "cancelled",
          receipts: 3,
          evidence: 0,
          active_seconds: 1,
        });
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(0);
        await db.execute(
          sql`UPDATE sim_jobs SET "ingestedAt" = clock_timestamp() WHERE id = ${job.id}::uuid`,
        );
        expect(await clearHubWorkerPayloadFields(db)).toBe(1);
        const [cleanedHubPayload] = await db.execute(sql`
          SELECT request_payload ? 'remoteSolver' AS remote_solver,
            request_payload ? 'remoteProgressiveExecution' AS remote_execution
          FROM sim_jobs WHERE id = ${job.id}::uuid
        `);
        expect(cleanedHubPayload).toEqual({
          remote_solver: false,
          remote_execution: false,
        });
      } finally {
        await db.execute(
          sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`,
        );
      }
    });
  }, 120_000);

  it("does not reserve remote CPU for an unstarted dispatch after its case lease expires", async () => {
    await ready(async () => {
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "remote-expired-admission-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      const composed = await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, composed.jobId));
      const solverId = randomUUID();
      const promiseId = randomUUID();
      await db.execute(sql`
        INSERT INTO registered_remote_solvers (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated expired remote worker', 96, 96, 96)
      `);
      await db.execute(sql`
        INSERT INTO sync_sweep_promises (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid,
          ${leases.length}, clock_timestamp() + interval '1 hour')
      `);
      for (const lease of leases)
        await db.execute(sql`
          INSERT INTO sync_sweep_promise_points (promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
          VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})
        `);
      try {
        await bindProgressiveRemoteDispatch(db, {
          simJobId: job.id,
          solverId,
          promiseId,
        });
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        expect(await progressiveRemoteAdmissionReservedSlots(db, solverId)).toBe(
          1,
        );
        await db.execute(sql`
          UPDATE sync_sweep_promises
          SET status = 'expired', "expiresAt" = clock_timestamp() - interval '1 second'
          WHERE id = ${promiseId}::uuid
        `);
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(1);
        expect(await progressiveRemoteAdmissionReservedSlots(db, solverId)).toBe(
          0,
        );
        const restoreBound = new Error("Restore physical reservation stop fixture");
        await expect(db.transaction(async transaction => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`UPDATE sim_jobs SET engine_job_id=${job.id},engine_state='running'
            WHERE id=${job.id}::uuid`);
          for (const promiseStatus of ["expired", "cancelled"]) {
            await connection.execute(sql`UPDATE sync_sweep_promises SET status=${promiseStatus}
              WHERE id=${promiseId}::uuid`);
            for (const status of ["running", "done", "failed", "cancelled"]) {
              await connection.execute(sql`UPDATE sim_jobs SET status=${status},
                engine_state=${status === "done" ? "completed" : status} WHERE id=${job.id}::uuid`);
              expect(await progressiveRemoteReservedSlots(connection, solverId)).toBe(1);
              expect(await progressiveRemoteAdmissionReservedSlots(connection, solverId)).toBe(0);
            }
          }
          await expect(acknowledgeProgressiveCfdExecutionStop(connection, {
            simJobId: job.id,
            proof: executionStopProof(randomUUID()),
          })).rejects.toThrow("does not belong");
          expect(await progressiveRemoteReservedSlots(connection, solverId)).toBe(1);
          await acknowledgeProgressiveCfdExecutionStop(connection, {
            simJobId: job.id,
            proof: executionStopProof(job.id),
          });
          expect(await progressiveRemoteReservedSlots(connection, solverId)).toBe(0);
          expect(await progressiveRemoteAdmissionReservedSlots(connection, solverId)).toBe(0);
          throw restoreBound;
        })).rejects.toBe(restoreBound);
        await db.execute(sql`
          UPDATE progressive_cfd_units
          SET lease_until = clock_timestamp() - interval '1 second'
          WHERE id IN (${sql.join(
            leases.map((lease) => sql`${lease.id}::uuid`),
            sql`, `,
          )})
        `);
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(0);
      } finally {
        await db.execute(
          sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`,
        );
      }
    });
  });

  it("prefers one complete registered short-work group at a vacancy and expires back to ordinary admission", async () => {
    await ready((scope) =>
      verifyRegisteredShortWork(
        db,
        scope.generationId,
        scope.poolId,
        targetUrl.toString(),
      ),
    );
  }, 90_000);

  it("progressive remote dispatch composes only after authenticated capabilities and rolls back incompatible work", async () => {
    await ready(async ({ generationId, poolId }) => {
      const solverId = randomUUID();
      const [settings] = await db.execute(
        sql`SELECT enabled FROM sync_api_settings WHERE id = 1`,
      );
      const [permission] = await db.execute(
        sql`SELECT * FROM sync_api_permissions WHERE data_type = 'sweeps'`,
      );
      const [pool] = await db
        .select()
        .from(solverExecutionPools)
        .where(eq(solverExecutionPools.id, poolId));
      const [generation] = await db.execute(sql`
        SELECT revision.snapshot FROM progressive_generation_targets target
        JOIN simulation_preset_revisions revision ON revision.id = target.revision_id
        WHERE target.generation_id = ${generationId}::uuid LIMIT 1
      `);
      const engine = (generation.snapshot as SimulationSetupSnapshot).engine!;
      const capability = {
        version: 1,
        solverBudgetVersion: 2,
        meshRecoveryVersion: 1,
        uransRecoveryVersion: 14,
        engine: {
          family: engine.family,
          distribution: engine.distribution,
          version: engine.releaseVersion,
          numerics_revision: engine.numericsRevision,
          adapter_contract_version: engine.adapterContractVersion,
        },
        executionPools: [pool.routingKey],
      };
      await db.execute(
        sql`UPDATE sync_api_settings SET enabled = true WHERE id = 1`,
      );
      await db.execute(sql`
        INSERT INTO sync_api_permissions (data_type, can_fetch, can_push) VALUES ('sweeps', true, false)
        ON CONFLICT (data_type) DO UPDATE SET can_fetch = true
      `);
      await db.execute(sql`
        INSERT INTO registered_remote_solvers (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises,
          auth_token_hash, credential_version, last_heartbeat_at, metadata)
        VALUES (${solverId}::uuid, ${`${PREFIX}-${solverId}`}, 'isolated admission worker', 96, 96, 96,
          ${"a".repeat(64)}, 1, clock_timestamp(), '{}'::jsonb)
      `);
      const attemptCount = async () => {
        const [row] = await db.execute(sql`
          SELECT count(*)::integer AS count FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
          JOIN progressive_work work ON work.id = unit.work_id WHERE work.generation_id = ${generationId}::uuid
        `);
        return Number(row.count);
      };
      try {
        expect(
          await prepareProgressiveRemoteDispatch(db, solverId),
        ).toMatchObject({ kind: "waiting" });
        expect(await attemptCount()).toBe(0);
        await db.execute(
          sql`UPDATE registered_remote_solvers SET metadata = ${JSON.stringify({ progressiveExecution: capability, progressiveExecutionObservedAt: new Date(Date.now() - 61000).toISOString() })}::jsonb WHERE id = ${solverId}::uuid`,
        );
        expect(
          await prepareProgressiveRemoteDispatch(db, solverId),
        ).toMatchObject({ kind: "waiting" });
        expect(await attemptCount()).toBe(0);
        await db.execute(
          sql`UPDATE registered_remote_solvers SET metadata = ${JSON.stringify({ progressiveExecution: { ...capability, executionPools: ["unavailable-pool"] }, progressiveExecutionObservedAt: new Date().toISOString() })}::jsonb WHERE id = ${solverId}::uuid`,
        );
        expect(
          await prepareProgressiveRemoteDispatch(db, solverId),
        ).toMatchObject({
          kind: "waiting",
          reason: expect.stringContaining("exact engine"),
        });
        expect(await attemptCount()).toBe(0);
        await db.execute(
          sql`UPDATE registered_remote_solvers SET metadata = ${JSON.stringify({ progressiveExecution: capability, progressiveExecutionObservedAt: new Date().toISOString() })}::jsonb WHERE id = ${solverId}::uuid`,
        );
        const [targets] =
          await db.execute(sql`SELECT count(*)::integer AS count FROM progressive_work
          WHERE generation_id = ${generationId}::uuid AND stage = 2 AND state = 'pending'`);
        async function observeFleet() {
          const execute = vi.spyOn(db, "execute");
          try {
            const receipt = await prepareProgressiveRemoteFleet(db);
            const pressureReads = execute.mock.calls.filter(([statement]) =>
              (typeof statement === "string" ? statement : new PgDialect().sqlToQuery(statement.getSQL()).sql)
                .includes("AS throttled")).length;
            return { receipt, pressureReads };
          } finally { execute.mockRestore(); }
        }
        expect(await observeFleet()).toMatchObject({
          pressureReads: 1,
          receipt: { prepared: targets.count, errors: [] },
        });
        const dispatches = await db.execute(
          sql`SELECT envelope FROM progressive_remote_dispatches WHERE solver_id = ${solverId}::uuid`,
        );
        expect(dispatches).toHaveLength(Number(targets.count));
        const [dispatch] = dispatches;
        expect(dispatch).toBeDefined();
        const prepared = {
          envelope:
            dispatch.envelope as unknown as ProgressiveRemoteExecutionEnvelope,
        };
        expect(prepared.envelope.scope.generationId).toBe(generationId);
        expect(prepared.envelope.scope.stage).toBe(2);
        expect(await attemptCount()).toBe(
          dispatches.reduce(
            (total, item) =>
              total +
              (item.envelope as unknown as ProgressiveRemoteExecutionEnvelope)
                .scope.units.length,
            0,
          ),
        );
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(
          Number(targets.count),
        );
        const [job] = await db
          .select()
          .from(simJobs)
          .where(eq(simJobs.id, prepared.envelope.scope.executionId));
        expect(job.status).toBe("pending");
        expect(job.engineJobId).toBeNull();
        const [promise] = await db
          .select()
          .from(syncSweepPromises)
          .where(eq(syncSweepPromises.id, prepared.envelope.promiseId));
        expect(promise.requestPayload).toMatchObject({
          solverId,
          progressiveExecutionId: prepared.envelope.scope.executionId,
          executionContract: "progressive-cfd-v1",
        });
        expect(await progressiveRemoteActivePromiseCount(db, solverId)).toBe(
          Number(targets.count),
        );
        // The ordinary dispatches above hold this worker's entire configured
        // budget. A saturated fleet must not walk historical report receipts.
        await db.execute(sql`UPDATE registered_remote_solvers SET cpu_budget=${Number(targets.count)}
          WHERE id=${solverId}::uuid`);
        expect(await observeFleet()).toMatchObject({
          pressureReads: 0,
          receipt: { prepared: 0, waitingReasons: [{ solverId, reason: "The worker has no unreserved CPU slots" }] },
        });
        const availableSolver = randomUUID();
        await db.execute(sql`INSERT INTO registered_remote_solvers
            (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,
             auth_token_hash,credential_version,last_heartbeat_at,metadata)
          SELECT ${availableSolver}::uuid,${`${PREFIX}-${availableSolver}`},instance_name,1,1,1,
            ${"b".repeat(64)},1,clock_timestamp(),metadata
          FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
        try {
          // The full worker cannot suppress the global gate for its free peer.
          const mixed = await observeFleet();
          expect(mixed.pressureReads).toBe(1);
          expect(mixed.receipt).toMatchObject({ prepared: 0, errors: [] });
          expect(mixed.receipt.waitingReasons.map((row) => row.solverId).sort())
            .toEqual([solverId, availableSolver].sort());
        } finally {
          await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${availableSolver}::uuid`);
        }
        await db.execute(sql`UPDATE registered_remote_solvers SET cpu_budget=96 WHERE id=${solverId}::uuid`);
        await verifyProgressiveRemoteStart(db, prepared.envelope);
        await db.execute(
          sql`UPDATE registered_remote_solvers SET last_heartbeat_at = clock_timestamp() - interval '3 minutes' WHERE id = ${solverId}::uuid`,
        );
        expect(
          await prepareProgressiveRemoteDispatch(db, solverId),
        ).toMatchObject({
          kind: "waiting",
          reason: expect.stringContaining("heartbeat"),
        });
        const neverStarted: ProgressiveRemoteReport = {
          version: 1,
          solverId,
          promiseId: prepared.envelope.promiseId,
          executionId: job.id,
          assignmentSignature: prepared.envelope.contentSignature,
          sequence: 1,
          status: {
            job_id: job.id,
            state: "cancelled",
            total_cases: 0,
            completed_cases: 0,
          },
          result: null,
          stopProof: {
            ...executionStopProof(job.id),
            ownership_basis: "never_started_cancellation_fence",
            fence: "cancel_marker",
          },
        };
        await storeProgressiveRemoteReport(db, {
          solverId,
          promiseId: prepared.envelope.promiseId,
          executionId: job.id,
          report: neverStarted,
        });
        const [expiredPromise] = await db.execute(sql`
          SELECT "expiresAt" FROM sync_sweep_promises WHERE id = ${prepared.envelope.promiseId}::uuid
        `);
        await db.execute(sql`
          UPDATE sync_sweep_promises SET "expiresAt" = ${promise.expiresAt.toISOString()}
          WHERE id = ${prepared.envelope.promiseId}::uuid
        `);
        expect(await progressiveRemoteActivePromiseCount(db, solverId)).toBe(
          Number(targets.count),
        );
        await db.execute(
          sql`UPDATE sim_jobs SET engine_job_id = id::text WHERE id = ${job.id}::uuid`,
        );
        await acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId: job.id,
          proof: neverStarted.stopProof!,
        });
        expect(await progressiveRemoteActivePromiseCount(db, solverId)).toBe(
          Number(targets.count) - 1,
        );
        const [unsettled] = await db.execute(sql`
          SELECT promise.status, job."ingestedAt" AS ingested FROM sync_sweep_promises promise
          JOIN sim_jobs job ON job.id = ${job.id}::uuid WHERE promise.id = ${prepared.envelope.promiseId}::uuid
        `);
        expect(unsettled).toEqual({ status: "active", ingested: null });
        const legacyPromise = randomUUID();
        await db.execute(sql`
          INSERT INTO sync_sweep_promises (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
          SELECT ${legacyPromise}::uuid, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt"
          FROM sync_sweep_promises WHERE id = ${prepared.envelope.promiseId}::uuid
        `);
        expect(await progressiveRemoteActivePromiseCount(db, solverId)).toBe(
          Number(targets.count),
        );
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE id = ${legacyPromise}::uuid`,
        );
        await db.execute(sql`
          UPDATE sync_sweep_promises SET "expiresAt" = ${new Date(expiredPromise.expiresAt as string | Date).toISOString()}
          WHERE id = ${prepared.envelope.promiseId}::uuid
        `);
        expect(await applyProgressiveRemoteProgress(db, job.id)).toMatchObject({
          kind: "applied",
          stopped: true,
          settled: {
            complete: 0,
            retry: prepared.envelope.scope.units.length,
            gaps: 0,
          },
        });
        expect(await progressiveRemoteReservedSlots(db, solverId)).toBe(
          Number(targets.count) - 1,
        );
        const [empty] = await db.execute(sql`SELECT
          (SELECT count(*)::integer FROM result_attempts WHERE sim_job_id = ${job.id}::uuid) AS evidence,
          (SELECT count(*)::integer FROM results WHERE sim_job_id = ${job.id}::uuid) AS claims,
          (SELECT sum(active_seconds)::float FROM progressive_cfd_attempts WHERE sim_job_id = ${job.id}::uuid) AS seconds`);
        expect(empty).toEqual({ evidence: 0, claims: 0, seconds: 0 });
      } finally {
        await db.execute(
          sql`DELETE FROM progressive_remote_dispatches WHERE solver_id = ${solverId}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM sync_sweep_promises WHERE registered_solver_id = ${solverId}::uuid`,
        );
        await db.execute(
          sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`,
        );
        if (settings)
          await db.execute(
            sql`UPDATE sync_api_settings SET enabled = ${settings.enabled} WHERE id = 1`,
          );
        if (permission)
          await db.execute(
            sql`UPDATE sync_api_permissions SET can_fetch = ${permission.can_fetch}, can_push = ${permission.can_push} WHERE data_type = 'sweeps'`,
          );
        else
          await db.execute(
            sql`DELETE FROM sync_api_permissions WHERE data_type = 'sweeps'`,
          );
      }
    });
  }, 60_000);

  it("holds all progressive CFD without spending attempts until budget enforcement is known", async () => {
    await ready(async ({ generationId }) => {
      const engine = new EngineClient("http://unused.invalid");
      const submit = vi.spyOn(engine, "submitPolar");
      for (const solverBudgetVersion of [undefined, null, 0, 1, 3])
        expect(
          await admitProgressiveCfdBatch(db, engine, {
            meshRecoveryVersion: 1,
            uransRecoveryVersion: 14,
            solverBudgetVersion,
          }),
        ).toEqual({ kind: "capability_wait", capability: "solver_budget_v2" });
      expect(submit).not.toHaveBeenCalled();
      const units =
        await db.execute(sql`SELECT unit.state, unit.attempts FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id = unit.work_id WHERE work.generation_id = ${generationId}`);
      expect(units.length).toBeGreaterThan(0);
      for (const unit of units)
        expect(unit).toMatchObject({ state: "pending", attempts: 0 });
    });
  });

  it("does not require a local campaign epoch for remote-worker admission", async () => {
    await expect(
      db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=1`);
        await connection.execute(sql`UPDATE calculation_epochs SET current=false WHERE current`);
        const engine = new EngineClient("http://unused.invalid");
        const submit = vi.spyOn(engine, "submitPolar");
        expect(await admitProgressiveCfdBatch(connection, engine, {
          meshRecoveryVersion: 1,
          solverBudgetVersion: 2,
        })).toEqual({ kind: "idle" });
        expect(submit).not.toHaveBeenCalled();
        throw new Error("remote admission rollback");
      }),
    ).rejects.toThrow("remote admission rollback");
  });

  it("retains transient cases without spending attempts until the exact engine contract is available", async () => {
    await ready(
      async ({ generationId }) => {
        const engine = new EngineClient("http://unused.invalid");
        const submit = vi.spyOn(engine, "submitPolar").mockImplementation(
          async (request) =>
            ({
              job_id: request.execution_id!,
              state: "pending",
              completed_cases: 0,
              total_cases: request.aoa.angles!.length,
            }) as never,
        );
        for (const uransRecoveryVersion of [undefined, null, 13, 15])
          expect(
            await admitProgressiveCfdBatch(db, engine, {
              solverBudgetVersion: 2,
              meshRecoveryVersion: 1,
              uransRecoveryVersion,
            }),
          ).toEqual({ kind: "idle" });
        expect(submit).not.toHaveBeenCalled();
        const waiting =
          await db.execute(sql`SELECT unit.attempts, unit.state, unit.recipe->'selection'->>'solver' AS family
        FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id WHERE work.generation_id = ${generationId}`);
        expect(waiting.length).toBeGreaterThan(0);
        for (const unit of waiting)
          expect(unit).toMatchObject({
            state: "pending",
            attempts: 0,
            family: "rhoCentralFoam",
          });
        expect(
          await admitProgressiveCfdBatch(db, engine, {
            solverBudgetVersion: 2,
            meshRecoveryVersion: 1,
            uransRecoveryVersion: 14,
          }),
        ).toMatchObject({ kind: "attempted", outcome: { kind: "submitted" } });
        expect(submit).toHaveBeenCalledTimes(1);
        expect(submit.mock.calls[0][0]).toMatchObject({
          expected_urans_recovery_version: 14,
          solver: {
            force_transient: true,
            flow_solver_family: "rhoCentralFoam",
          },
        });
      },
      [500],
      3,
    );
  });

  it("skips capability-blocked transient targets without starving compatible steady polars", async () => {
    await ready(
      async ({ generationId }) => {
        const engine = new EngineClient("http://unused.invalid");
        const submit = vi.spyOn(engine, "submitPolar").mockImplementation(
          async (request) =>
            ({
              job_id: request.execution_id!,
              state: "pending",
              completed_cases: 0,
              total_cases: request.aoa.angles!.length,
            }) as never,
        );
        expect(
          await admitProgressiveCfdBatch(db, engine, {
            solverBudgetVersion: 2,
            meshRecoveryVersion: 1,
            uransRecoveryVersion: null,
          }),
        ).toMatchObject({ kind: "attempted", outcome: { kind: "submitted" } });
        expect(submit.mock.calls[0][0].solver?.force_transient).toBe(false);
        const waiting =
          await db.execute(sql`SELECT unit.state, unit.attempts FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id = unit.work_id WHERE work.generation_id = ${generationId}
        AND unit.recipe->'selection'->>'solver' = 'rhoCentralFoam'`);
        expect(waiting.length).toBeGreaterThan(0);
        for (const unit of waiting)
          expect(unit).toMatchObject({ state: "pending", attempts: 0 });
      },
      [500, 32.173],
      3,
    );
  });

  it.each([undefined, null, 13, 15])(
    "admits local density steady work without URANS capability %s",
    async (uransRecoveryVersion) => {
      await ready(async () => {
        const engine = new EngineClient("http://unused.invalid");
        const submit = vi.spyOn(engine, "submitPolar").mockImplementation(
          async (request) =>
            ({
              job_id: request.execution_id!,
              state: "pending",
              completed_cases: 0,
              total_cases: request.aoa.angles!.length,
            }) as never,
        );
        expect(
          await admitProgressiveCfdBatch(db, engine, {
            solverBudgetVersion: 2,
            meshRecoveryVersion: 1,
            uransRecoveryVersion,
            localTimeStepVersion: 1,
          }),
        ).toMatchObject({ kind: "attempted", outcome: { kind: "submitted" } });
        expect(submit).toHaveBeenCalledTimes(1);
        expect(submit.mock.calls[0][0].solver).toMatchObject({
          flow_solver_family: "rhoCentralFoam",
          force_transient: false,
        });
        expect(
          submit.mock.calls[0][0].expected_urans_recovery_version,
        ).toBeUndefined();
      }, [500]);
    },
  );

  it("atomically fills available slots with distinct fast polars without admitting precise or legacy work", async () => {
    await ready(async ({ campaignId }) => {
      const engine = new EngineClient("http://unused.invalid");
      const submit = vi.spyOn(engine, "submitPolar").mockImplementation(
        async (request) =>
          ({
            job_id: request.execution_id!,
            state: "pending",
            completed_cases: 0,
            total_cases: request.aoa.angles!.length,
            engine: {
              ...request.expected_engine!,
              build_id: "isolated-progressive-admission",
              application_source_sha256: analysisContentHash({
                admission: PREFIX,
              }),
            },
          }) as never,
      );
      const admitted = await Promise.all([
        admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
          owner: "admission-a",
        }),
        admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
          owner: "admission-b",
        }),
      ]);
      expect(admitted).toHaveLength(2);
      expect(admitted.some((outcome) => outcome.kind === "attempted")).toBe(
        true,
      );
      if (admitted.some((outcome) => outcome.kind === "idle")) {
        const refill = await admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
          owner: "admission-refill",
        });
        expect(refill.kind).toBe("attempted");
        admitted.push(refill);
      }
      const submitted = admitted.filter(
        (outcome) => outcome.kind === "attempted",
      );
      expect(submitted).toHaveLength(2);
      for (const outcome of submitted)
        expect(outcome).toMatchObject({
          kind: "attempted",
          stage: 2,
          outcome: { kind: "submitted" },
        });
      expect(
        new Set(
          submitted.map(
            (outcome) => outcome.kind === "attempted" && outcome.jobId,
          ),
        ).size,
      ).toBe(2);
      expect(submit).toHaveBeenCalledTimes(2);
      expect(
        await admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
        }),
      ).toEqual({ kind: "idle" });
      const jobs = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.campaignId, campaignId));
      expect(jobs).toHaveLength(2);
      for (const job of jobs) {
        expect(job.status).toBe("submitted");
        expect(job.engineJobId).toBe(job.id);
        expect(job.requestPayload).toMatchObject({
          progressive: { executionContract: "progressive-cfd-v1", stage: 2 },
        });
      }
      expect(
        await solverQueuePressure(db, { jobIds: jobs.map((job) => job.id) }),
      ).toBe(2);
    });
  });

  it("does not claim finite attempts while paused, disk-blocked or without available CPU capacity", async () => {
    await ready(async ({ generationId }) => {
      const engine = new EngineClient("http://unused.invalid");
      const submit = vi.spyOn(engine, "submitPolar");
      for (const state of [
        { enabled: false, diskAdmissionBlocked: false },
        { enabled: true, diskAdmissionBlocked: true },
      ]) {
        await db.update(sweeperState).set(state).where(eq(sweeperState.id, 1));
        expect(
          await admitProgressiveCfdBatch(db, engine, {
            solverBudgetVersion: 2,
            meshRecoveryVersion: 1,
          }),
        ).toEqual({ kind: "idle" });
      }
      const units =
        await db.execute(sql`SELECT unit.state, unit.attempts FROM progressive_cfd_units unit JOIN progressive_work work
        ON work.id = unit.work_id WHERE work.generation_id = ${generationId}`);
      expect(units.length).toBeGreaterThan(0);
      for (const unit of units)
        expect(unit).toMatchObject({ state: "pending", attempts: 0 });
      expect(submit).not.toHaveBeenCalled();
    });
  });

  it("rolls back composition failures without spending a finite CFD attempt", async () => {
    await ready(async ({ generationId, poolId }) => {
      await db
        .update(solverExecutionPools)
        .set({ enabled: false })
        .where(eq(solverExecutionPools.id, poolId));
      const engine = new EngineClient("http://unused.invalid");
      await expect(
        admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
        }),
      ).rejects.toThrow("no enabled execution pool");
      const units =
        await db.execute(sql`SELECT unit.state, unit.attempts FROM progressive_cfd_units unit JOIN progressive_work work
        ON work.id = unit.work_id WHERE work.generation_id = ${generationId}`);
      for (const unit of units)
        expect(unit).toMatchObject({ state: "pending", attempts: 0 });
    });
  });

  it("retains timed-out dispatch capacity so the next polar cannot over-admit", async () => {
    await ready(async ({ campaignId }) => {
      await db
        .update(sweeperState)
        .set({ cpuSlots: 1, maxConcurrentJobs: 1 })
        .where(eq(sweeperState.id, 1));
      const engine = new EngineClient("http://unused.invalid");
      const submit = vi
        .spyOn(engine, "submitPolar")
        .mockRejectedValue(new Error("dispatch acknowledgement timed out"));
      expect(
        await admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
        }),
      ).toMatchObject({
        kind: "attempted",
        outcome: { kind: "submission_in_progress" },
      });
      expect(
        await admitProgressiveCfdBatch(db, engine, {
          solverBudgetVersion: 2,
          meshRecoveryVersion: 1,
        }),
      ).toEqual({ kind: "idle" });
      const jobs = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.campaignId, campaignId));
      expect(jobs).toHaveLength(1);
      expect(jobs[0]).toMatchObject({
        status: "pending",
        engineState: "submitting",
        engineJobId: null,
      });
      expect(submit).toHaveBeenCalledTimes(1);
    });
  });
});

describe("progressive submission recovery", () => {
  async function fixture() {
    const scope = await fitFixture();
    await db
      .update(simJobs)
      .set({
        status: "pending",
        engineJobId: null,
        engineState: "submitting",
        updatedAt: new Date(Date.now() - 120_000),
      })
      .where(eq(simJobs.id, scope.composed.jobId));
    await db.execute(sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 minute'
      WHERE id IN (${sql.join(
        scope.leases.map((lease) => sql`${lease.id}::uuid`),
        sql`, `,
      )})`);
    const proof = {
      ...executionStopProof(scope.engineJobId),
      fence: "cancel_marker" as const,
      ownership_basis: "never_started_cancellation_fence" as const,
    };
    const engine = {
      cancelJob: vi
        .fn()
        .mockResolvedValue({ job_id: scope.engineJobId, cancelled: true }),
      getExecutionStopProof: vi.fn().mockResolvedValue(proof),
    };
    const options = { jobIds: [scope.composed.jobId] };
    return { ...scope, proof, engine, options };
  }

  it("keeps obsolete bound submissions recoverable and fences the replacement target until they stop", async () => {
    const scope = await fixture();
    await db
      .update(simJobs)
      .set({ updatedAt: new Date() })
      .where(eq(simJobs.id, scope.composed.jobId));
    await db.execute(sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() + interval '5 minutes'
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id = ${scope.composed.jobId})`);
    await db
      .update(simCampaigns)
      .set({ status: "cancelled" })
      .where(eq(simCampaigns.id, scope.campaignId));
    await reconcileProgressiveGenerationRequest(db);
    const retained =
      await db.execute(sql`SELECT unit.state, attempt.outcome FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${scope.composed.jobId}`);
    expect(retained).toHaveLength(scope.leases.length);
    for (const unit of retained)
      expect(unit).toMatchObject({ state: "cancelled", outcome: "running" });
    scope.engine.getExecutionStopProof.mockResolvedValueOnce({
      ...scope.proof,
      execution_stopped: false,
    });
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ inspected: 1, waiting: 1, errors: [] });
    expect(
      await solverQueuePressure(db, { jobIds: scope.options.jobIds }),
    ).toBe(1);
    await db
      .update(simCampaigns)
      .set({ status: "active" })
      .where(eq(simCampaigns.id, scope.campaignId));
    const replacement = await reconcileProgressiveGenerationRequest(db);
    expect(replacement?.generationId).toBeTruthy();
    expect(replacement?.generationId).not.toBe(scope.leases[0].generationId);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    expect(await claimCfd()).toBeNull();
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ neverStarted: 1, errors: [] });
    expect(
      await solverQueuePressure(db, { jobIds: scope.options.jobIds }),
    ).toBe(0);
    const next = await claimCfd();
    expect(next?.generationId).toBe(replacement?.generationId);
    const [finished] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, scope.composed.jobId));
    expect(finished).toMatchObject({
      status: "cancelled",
      ingestedAt: expect.any(Date),
    });
    expect(
      await db.execute(
        sql`SELECT id FROM result_attempts WHERE sim_job_id = ${scope.composed.jobId}`,
      ),
    ).toHaveLength(0);
  });

  it("preserves ambiguous ownership across restart, then retries only after an exact no-start proof", async () => {
    const scope = await fixture();
    await resetOrphans(db, { jobIds: scope.options.jobIds });
    const [pending] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, scope.composed.jobId));
    expect(pending).toMatchObject({
      status: "pending",
      engineJobId: null,
      engineState: "submitting",
    });
    const claims = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, scope.composed.jobId));
    expect(claims).toHaveLength(scope.leases.length);
    scope.engine.getExecutionStopProof.mockResolvedValueOnce({
      ...scope.proof,
      execution_stopped: false,
    });
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ fenced: 1, waiting: 1, neverStarted: 0, errors: [] });
    const before =
      await db.execute(sql`SELECT unit.state FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt
      ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${scope.composed.jobId}`);
    expect(before.every((unit) => unit.state === "leased")).toBe(true);
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ neverStarted: 1, errors: [] });
    expect(scope.engine.cancelJob).toHaveBeenCalledWith(
      scope.engineJobId,
      expect.objectContaining({
        unregisteredExecution: {
          expected_engine: scope.composed.request.expected_engine,
          expected_execution_pool:
            scope.composed.request.expected_execution_pool,
        },
      }),
    );
    const after =
      await db.execute(sql`SELECT unit.state, unit.active_seconds, attempt.outcome FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${scope.composed.jobId}`);
    expect(after).toHaveLength(scope.leases.length);
    for (const unit of after)
      expect(unit).toMatchObject({
        state: "pending",
        active_seconds: 0,
        outcome: "cancelled",
      });
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ inspected: 0 });
    const evidence = await db.execute(
      sql`SELECT id FROM result_attempts WHERE sim_job_id = ${scope.composed.jobId}`,
    );
    expect(evidence).toHaveLength(0);
  });

  it("keeps started execution bound until its final evidence is ingested", async () => {
    const scope = await fixture();
    scope.engine.getExecutionStopProof.mockResolvedValue({
      ...scope.proof,
      ownership_basis: "recorded_execution_namespace",
    });
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ awaitingIngest: 1, neverStarted: 0, errors: [] });
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, scope.composed.jobId));
    expect(job).toMatchObject({
      status: "submitted",
      engineJobId: scope.engineJobId,
      ingestedAt: null,
    });
    expect(await settleProgressiveCfdExecution(db, job.id)).toMatchObject({
      waiting: 1,
      retry: 0,
    });
    expect(
      await db.select().from(results).where(eq(results.simJobId, job.id)),
    ).toHaveLength(scope.leases.length);
  });

  it("does not cancel a fresh submit and never converts missing or wrong ownership into a retry", async () => {
    const scope = await fixture();
    await db
      .update(simJobs)
      .set({ updatedAt: new Date() })
      .where(eq(simJobs.id, scope.composed.jobId));
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ inspected: 0 });
    expect(scope.engine.cancelJob).not.toHaveBeenCalled();
    await db
      .update(simJobs)
      .set({ status: "cancelled" })
      .where(eq(simJobs.id, scope.composed.jobId));
    scope.engine.cancelJob.mockResolvedValueOnce({
      job_id: randomUUID(),
      cancelled: true,
    });
    expect(
      (await recoverProgressiveSubmissions(db, scope.engine, scope.options))
        .errors,
    ).toHaveLength(1);
    expect(scope.engine.getExecutionStopProof).not.toHaveBeenCalled();
    scope.engine.getExecutionStopProof.mockResolvedValueOnce({
      ...scope.proof,
      job_id: randomUUID(),
    });
    expect(
      (await recoverProgressiveSubmissions(db, scope.engine, scope.options))
        .errors,
    ).toHaveLength(1);
    scope.engine.getExecutionStopProof.mockRejectedValueOnce(
      new Error("inventory unavailable"),
    );
    expect(
      (await recoverProgressiveSubmissions(db, scope.engine, scope.options))
        .errors,
    ).toHaveLength(1);
    const stops = await db.execute(
      sql`SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${scope.composed.jobId}`,
    );
    expect(stops).toHaveLength(0);
    const units =
      await db.execute(sql`SELECT unit.state FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt
      ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${scope.composed.jobId}`);
    expect(units.every((unit) => unit.state === "leased")).toBe(true);
  });

  it("rejects a no-start proof contradicted by retained solver attempts", async () => {
    const scope = await fixture();
    await scope.save(20);
    const recovered = await recoverProgressiveSubmissions(
      db,
      scope.engine,
      scope.options,
    );
    expect(recovered.neverStarted).toBe(0);
    expect(recovered.errors[0].error).toContain(
      "conflicts with stored solver attempts",
    );
    expect(
      await db.execute(
        sql`SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${scope.composed.jobId}`,
      ),
    ).toHaveLength(0);
  });

  it("bounds no-start retries and does not invent a measured CFD failure", async () => {
    const scope = await fixture();
    await db.execute(sql`UPDATE progressive_cfd_units SET attempts = 2 WHERE id IN (
      SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id = ${scope.composed.jobId})`);
    expect(
      await recoverProgressiveSubmissions(db, scope.engine, scope.options),
    ).toMatchObject({ neverStarted: 1, errors: [] });
    const units =
      await db.execute(sql`SELECT unit.state, unit.active_seconds, attempt.outcome FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${scope.composed.jobId}`);
    for (const unit of units)
      expect(unit).toMatchObject({
        state: "gap",
        active_seconds: 0,
        outcome: "cancelled",
      });
  });

  it("retains timed-out stable submissions instead of releasing results through the legacy failure path", async () => {
    const scope = await fixture();
    await db.execute(sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() + interval '2 minutes'
      WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id = ${scope.composed.jobId})`);
    await db.execute(sql`UPDATE sim_jobs SET engine_state = NULL, request_payload = jsonb_set(request_payload,
      '{progressive,executionContract}', '"progressive-cfd-v1"'::jsonb) WHERE id = ${scope.composed.jobId}`);
    await db
      .update(sweeperState)
      .set({ enabled: true, cpuSlots: 2, maxConcurrentJobs: 2 })
      .where(eq(sweeperState.id, 1));
    const engine = new EngineClient("http://unused.invalid");
    const submit = vi
      .spyOn(engine, "submitPolar")
      .mockRejectedValue(new Error("ETIMEDOUT after dispatch"));
    try {
      const input = {
        db,
        engine,
        jobId: scope.composed.jobId,
        campaignId: scope.campaignId,
        request: scope.composed.request,
        connectionErrorPrefix: "connection",
        submitErrorPrefix: "submit",
      };
      expect(await submitPendingJobWithLifecycleGuard(input)).toMatchObject({
        kind: "submission_in_progress",
      });
      expect(await submitPendingJobWithLifecycleGuard(input)).toMatchObject({
        kind: "submission_in_progress",
      });
      expect(submit).toHaveBeenCalledTimes(1);
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, scope.composed.jobId));
      expect(job).toMatchObject({
        status: "pending",
        engineJobId: null,
        engineState: "submitting",
      });
      expect(
        await db.select().from(results).where(eq(results.simJobId, job.id)),
      ).toHaveLength(scope.leases.length);
      await expect(
        submitPendingJobWithLifecycleGuard({
          ...input,
          request: { ...input.request, execution_id: randomUUID() },
        }),
      ).rejects.toThrow("immutable registered request");
    } finally {
      submit.mockRestore();
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
    }
  });
});

describe("progressive execution stop and settlement", () => {
  it.each(["2", "4", "invalid", undefined])(
    "keeps the v1 precise march at one lane and four default ranks under legacy concurrency %s",
    async (concurrency) => {
      const laneKey = "SWEEPER_PROGRESSIVE_PRECISE_CASE_CONCURRENCY";
      const rankKey = "SWEEPER_PROGRESSIVE_PRECISE_SOLVER_PROCESSES";
      const oldLane = process.env[laneKey];
      const oldRanks = process.env[rankKey];
      try {
        if (concurrency === undefined) delete process.env[laneKey];
        else process.env[laneKey] = concurrency;
        delete process.env[rankKey];
        const fixture = await cfdEvidenceFixture(
          33.197, 3, [], [-2, 0, 2], false, undefined, { chordM: 0.763198 },
          undefined, true, false, 96, { legacyPolicy: true },
        );
        expect(fixture.composed.request.resources).toMatchObject({
          solver_processes: 4, case_concurrency: 1, cpu_budget: 4,
        });
        expect(fixture.composed.request.solver).toMatchObject({
          warm_start: true, force_transient: true, urans_fidelity: "full",
        });
        expect(fixture.composed.request.aoa?.angles).toEqual([-2, 0, 2]);
        expect(await db.execute(sql`SELECT admission_cpu_slots,wave FROM sim_jobs
          WHERE id=${fixture.composed.jobId}::uuid`))
          .toEqual([{ admission_cpu_slots: 4, wave: 2 }]);
      } finally {
        if (oldLane === undefined) delete process.env[laneKey];
        else process.env[laneKey] = oldLane;
        if (oldRanks === undefined) delete process.env[rankKey];
        else process.env[rankKey] = oldRanks;
      }
    },
  );

  it("admits one exact saved-case FAST continuation and binds it to a new attempt", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    const resultAttemptId = await fixture.save(900, "urans", lease.alpha, {
      fidelity: "urans_precalc",
      force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
    });
    await db
      .update(resultAttempts)
      .set({
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        error: "URANS integration stopped by the wall-clock budget guard",
        qualityWarnings: ["stopped by the wall-clock budget guard"],
      })
      .where(eq(resultAttempts.id, resultAttemptId));
    await fixture.record([resultAttemptId]);
    await db.execute(sql`UPDATE progressive_cfd_attempts
      SET outcome = 'failed', active_seconds = 900, finished_at = clock_timestamp(),
        error = 'active compute budget exhausted'
      WHERE token = ${lease.token}`);
    await db.execute(sql`UPDATE progressive_cfd_units
      SET attempts = 2, active_seconds = 900, state = 'pending',
        lease_token = NULL, lease_owner = NULL, lease_until = NULL
      WHERE id = ${lease.id}`);
    await db.execute(sql`UPDATE progressive_work SET state = 'pending'
      WHERE id = ${lease.workId}`);
    const admitted = await admitProgressiveCfdBudgetExtension(db, {
      unitId: lease.id,
      attemptToken: lease.token,
    });
    expect(admitted).toBe(true);
    const claimed = await claimProgressiveCfdUnit(db, {
      owner: "fast-continuation-test",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
    });
    expect(claimed).toMatchObject({
      id: lease.id,
      remainingActiveSeconds: 900,
      budgetExtension: {
        sourceResultAttemptId: resultAttemptId,
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        extensionSeconds: 900,
      },
    });
    expect(
      await db.execute(
        sql`SELECT state, claim_attempt_token FROM progressive_cfd_budget_extensions WHERE unit_id = ${lease.id}`,
      ),
    ).toEqual([
      { state: "claimed", claim_attempt_token: claimed!.token },
    ]);
  });

  it.each([
    { minimumCriticalMach: undefined, overrunSeconds: 0 },
    { minimumCriticalMach: 0.8, overrunSeconds: 0 },
    { minimumCriticalMach: undefined, overrunSeconds: 1_800.25 },
    {
      minimumCriticalMach: undefined,
      overrunSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
    },
    {
      minimumCriticalMach: undefined,
      overrunSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds + 1,
    },
  ])("continues one bounded precise full-URANS case from settled wall-clock evidence or refuses an exhausted allowance (sonic margin $minimumCriticalMach, overrun $overrunSeconds s)", async ({ minimumCriticalMach, overrunSeconds }) => {
    const fixture = await cfdEvidenceFixture(
      33.187, 3, [], [-2, 0, 2], false, undefined, {}, 1, false, false, 1,
      { historicalTransient: true, minimumCriticalMach },
    );
    const lease = fixture.leases[0];
    const measuredSeconds =
      PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds + overrunSeconds;
    const remainingSeconds =
      PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds - overrunSeconds;
    const resultAttemptId = await fixture.save(
      measuredSeconds,
      "urans",
      lease.alpha,
      {
        fidelity: "urans_full",
        solver_budget: {
          version: 1,
          scope: "physical_case_v1",
          limit_seconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
          exhausted: true,
        },
        force_history: {
          t: [0, 1],
          cl: [0, 0],
          cd: [0.02, 0.02],
          cm: [0, 0],
        },
      },
    );
    await db
      .update(resultAttempts)
      .set({
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        error: "URANS integration stopped by the wall-clock budget guard",
        qualityWarnings: ["stopped by the wall-clock budget guard"],
      })
      .where(eq(resultAttempts.id, resultAttemptId));
    expect(await fixture.record([resultAttemptId])).toMatchObject({
      progressive: true,
      linked: 1,
      stopRequired: false,
    });
    await db.execute(sql`UPDATE progressive_cfd_units
      SET attempts = 2
      WHERE id = ${lease.id}`);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "failed", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));

    expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({
      complete: 0,
      retry: remainingSeconds > 0 ? 1 : 0,
      gaps: remainingSeconds > 0 ? 0 : 1,
    });
    expect(await db.execute(sql`SELECT unit.active_seconds AS unit_seconds,
      attempt.active_seconds AS attempt_seconds, receipt.solver_active_seconds AS evidence_seconds,
      unit.state, unit.error
      FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id AND attempt.token = ${lease.token}::uuid
      JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
      WHERE unit.id = ${lease.id}::uuid`)).toEqual([
      {
        unit_seconds: measuredSeconds,
        attempt_seconds: measuredSeconds,
        evidence_seconds: measuredSeconds,
        state: remainingSeconds > 0 ? "pending" : "gap",
        error: remainingSeconds > 0
          ? "bounded URANS budget continuation admitted"
          : "active compute budget exhausted",
      },
    ]);
    expect(
      await db.execute(sql`SELECT source_attempt_token, source_result_attempt_id, extension_seconds, state
        FROM progressive_cfd_budget_extensions WHERE unit_id = ${lease.id}`),
    ).toEqual([
      {
        source_attempt_token: lease.token,
        source_result_attempt_id: resultAttemptId,
        extension_seconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
        state: "pending",
      },
    ]);

    const continuationLease = await claimProgressiveCfdUnit(db, {
      owner: "precise-continuation-test",
      leaseSeconds: 120,
      checkpointContinuationsOnly: true,
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
    });
    if (remainingSeconds <= 0) {
      expect(continuationLease).toBeNull();
      expect(await admitProgressiveCfdBudgetExtension(db, {
        unitId: lease.id,
        attemptToken: lease.token,
      })).toBe(false);
      return;
    }
    expect(continuationLease).toMatchObject({
      id: lease.id,
      stage: 3,
      remainingActiveSeconds: remainingSeconds,
      budgetExtension: {
        sourceResultAttemptId: resultAttemptId,
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        extensionSeconds:
          PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
      },
    });

    const [pool] = await db
      .select()
      .from(solverExecutionPools)
      .where(
        eq(
          solverExecutionPools.solverImplementationId,
          fixture.execution.revision.solverImplementationId!,
        ),
      )
      .limit(1);
    const [priorAdmission] = await db
      .select({ enabled: sweeperState.enabled })
      .from(sweeperState)
      .where(eq(sweeperState.id, 1));
    await db
      .update(sweeperState)
      .set({ enabled: true })
      .where(eq(sweeperState.id, 1));
    await db
      .update(solverExecutionPools)
      .set({ enabled: true })
      .where(eq(solverExecutionPools.id, pool.id));
    let composed: Awaited<ReturnType<typeof composeProgressiveCfdJob>>;
    try {
      for (const [path, value, error] of [
        ["{engineRequest,solver,force_transient}", false, "physical-time URANS"],
        ["{engineRequest,solver,flow_solver_family}", "rhoCentralFoam", "solver differs"],
        ["{engineRequest,solver,urans_fidelity}", "precalc", "physical-time URANS"],
        ["{engineRequest,execution_id}", randomUUID(), "identity conflict"],
        ["{engineRequest,solver,n_iterations}", fixture.composed.request.solver!.n_iterations! + 1, "differs from its source request"],
      ] as const) {
        const rollback = new Error("restore historical continuation negative");
        await expect(db.transaction(async tx => {
          const connection = tx as unknown as DB;
          await connection.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
            ${path}::text[],${JSON.stringify(value)}::jsonb) WHERE id=${fixture.composed.jobId}::uuid`);
          await expect(composeProgressiveCfdJob(connection, [continuationLease!], {
            cpuSlots: 1, meshRecoveryVersion: 1, uransRecoveryVersion: 2,
            solverBudgetVersion: 2, localTimeStepVersion: 1,
          })).rejects.toThrow(error);
          throw rollback;
        })).rejects.toThrow(rollback);
      }
      composed = await composeProgressiveCfdJob(db, [continuationLease!], {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        uransRecoveryVersion: 2,
        solverBudgetVersion: 2,
        localTimeStepVersion: 1,
      });
      expect(await composeProgressiveCfdJob(db, [continuationLease!], {
        cpuSlots: 1, meshRecoveryVersion: 1, uransRecoveryVersion: 2,
        solverBudgetVersion: 2, localTimeStepVersion: 1,
      })).toEqual({ ...composed, replayed: true });
    } finally {
      await db
        .update(solverExecutionPools)
        .set({ enabled: pool.enabled })
        .where(eq(solverExecutionPools.id, pool.id));
      await db
        .update(sweeperState)
        .set({ enabled: priorAdmission?.enabled ?? false })
        .where(eq(sweeperState.id, 1));
    }
    expect(composed.request.continue_from).toEqual({
      engine_job_id: fixture.engineJobId,
      case_slug: "c0p1_u30/a0",
    });
    // The integer URANS job limit identifies the extension. The worker's
    // physical-case limit also deducts any fractional overrun on the source.
    expect(composed.request.budget_override_s).toBe(PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds);
    expect(composed.request.expected_solver_budget_version).toBe(2);
    expect(composed.request.aoa?.angles).toEqual([lease.alpha]);
    expect(composed.request.resources?.case_solver_budget_seconds).toBe(remainingSeconds);
    expect(composed.request.resources?.case_solver_allocations).toBeUndefined();
    expect(composed.request.expected_urans_recovery_version).toBe(2);
    expect(composed.request.solver).toEqual(fixture.composed.request.solver);
    const [continuedRecipe] = await db.execute(sql`SELECT executed.recipe, executed.execution_revision_id
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_execution_recipes executed ON executed.id=attempt.execution_recipe_id
      WHERE attempt.token=${continuationLease!.token}::uuid`);
    expect(continuedRecipe.recipe).toMatchObject({
      selection: { solver: fixture.composed.request.solver!.flow_solver_family },
      timeCoordinate: "physical_time_seconds",
    });
    expect(continuedRecipe.execution_revision_id).not.toBe(fixture.execution.revision.id);
    expect((await db.select().from(simulationPresetRevisions)
      .where(eq(simulationPresetRevisions.id, fixture.execution.revision.id)))[0].snapshot)
      .toEqual(fixture.execution.revision.snapshot);
    const [{ requestPayload, ...storedJob }] = await db
      .select({ parentJobId: simJobs.parentJobId, totalCases: simJobs.totalCases, requestPayload: simJobs.requestPayload })
      .from(simJobs)
      .where(eq(simJobs.id, composed.jobId));
    expect(storedJob).toEqual({
      parentJobId: fixture.engineJobId,
      totalCases: 1,
    });
    expect(requestPayload).toMatchObject({
      engineRequest: {
        budget_override_s: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds,
        resources: { case_solver_budget_seconds: remainingSeconds },
      },
      progressive: {
        continuation: { extensionSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds },
        units: [{ unitId: lease.id, token: continuationLease!.token, alpha: lease.alpha, activeBudgetSeconds: remainingSeconds }],
      },
    });
  }, 120_000);

  it("reopens only settled FAST budget gaps with matching immutable URANS evidence", async () => {
    const fixture = await fitFixture(2, false, [-1, 0, 1]);
    const eligible = fixture.leases[0];
    const noninformative = fixture.leases[1];
    const eligibleResult = await fixture.save(900, "urans", eligible.alpha, {
      fidelity: "urans_precalc",
      force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
    });
    const noninformativeResult = await fixture.save(
      900,
      "urans",
      noninformative.alpha,
      {
        fidelity: "urans_precalc",
        force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
      },
    );
    for (const [resultAttemptId, lease] of [
      [eligibleResult, eligible],
      [noninformativeResult, noninformative],
    ] as const) {
      await db
        .update(resultAttempts)
        .set({
          engineJobId: fixture.engineJobId,
          engineCaseSlug: `c0p1_u30/a${lease.alpha}`,
          error: "URANS integration stopped by the wall-clock budget guard",
          qualityWarnings: ["stopped by the wall-clock budget guard"],
        })
        .where(eq(resultAttempts.id, resultAttemptId));
    }
    await fixture.record([eligibleResult, noninformativeResult]);
    await addNeverStartedAttemptHistory(fixture, eligible);
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'failed', active_seconds = 900, finished_at = clock_timestamp(),
        error = 'active compute budget exhausted'
      WHERE token IN (${eligible.token}::uuid, ${noninformative.token}::uuid)
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET attempts = CASE WHEN id = ${eligible.id}::uuid THEN 3 ELSE 2 END,
        active_seconds = 900, lease_token = NULL,
        lease_owner = NULL, lease_until = NULL, state = CASE
          WHEN id = ${eligible.id}::uuid THEN 'gap'
          WHEN id = ${noninformative.id}::uuid THEN 'gap'
        END,
        error = CASE
          WHEN id = ${eligible.id}::uuid THEN 'active compute budget exhausted'
          WHEN id = ${noninformative.id}::uuid THEN 'fast pass has no informative accepted evidence'
        END
      WHERE id IN (${eligible.id}::uuid, ${noninformative.id}::uuid)
    `);
    await db.execute(sql`
      UPDATE progressive_work SET state = 'pending', error = NULL, completed_at = NULL
      WHERE id = ${eligible.workId}::uuid
    `);
    expect(
      await db.execute(sql`
        SELECT attempts, ${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary_attempts
        FROM progressive_cfd_units unit WHERE unit.id = ${eligible.id}::uuid
      `),
    ).toEqual([{ attempts: 3, ordinary_attempts: 2 }]);

    const recovered = await recoverProgressiveFastBudgetExtensions(db, {
      campaignId: fixture.campaignId,
      expectedCount: 1,
    });
    expect(recovered).toMatchObject({
      candidateCount: 1,
      reopenedUnitIds: [eligible.id],
      sourceAttemptTokens: [eligible.token],
      sourceResultAttemptIds: [eligibleResult],
    });
    expect(
      await db.execute(sql`
        SELECT id, state, error FROM progressive_cfd_units
        WHERE id IN (${eligible.id}::uuid, ${noninformative.id}::uuid)
        ORDER BY id
      `),
    ).toEqual([
      {
        id: eligible.id,
        state: "pending",
        error: "bounded URANS budget continuation admitted",
      },
      {
        id: noninformative.id,
        state: "gap",
        error: "fast pass has no informative accepted evidence",
      },
    ].sort((left, right) => left.id.localeCompare(right.id)));
    expect(
      await db.execute(sql`
        SELECT unit_id, source_attempt_token, source_result_attempt_id, state
        FROM progressive_cfd_budget_extensions
      `),
    ).toEqual([
      {
        unit_id: eligible.id,
        source_attempt_token: eligible.token,
        source_result_attempt_id: eligibleResult,
        state: "pending",
      },
    ]);
  });

  it("refuses FAST budget extension with three ordinary attempts", async () => {
    const fixture = await fitFixture(2, false, [0]);
    const lease = fixture.leases[0];
    const resultAttemptId = await fixture.save(900, "urans", lease.alpha, {
      fidelity: "urans_precalc",
      force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
    });
    await db
      .update(resultAttempts)
      .set({
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        error: "URANS integration stopped by the wall-clock budget guard",
        qualityWarnings: ["stopped by the wall-clock budget guard"],
      })
      .where(eq(resultAttempts.id, resultAttemptId));
    await fixture.record([resultAttemptId]);
    await db.execute(sql`UPDATE progressive_cfd_attempts
      SET outcome = 'failed', active_seconds = 900, finished_at = clock_timestamp(),
        error = 'active compute budget exhausted'
      WHERE token = ${lease.token}`);
    await db.execute(sql`UPDATE progressive_cfd_units
      SET attempts = 3, active_seconds = 900, state = 'gap',
        lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        error = 'active compute budget exhausted'
      WHERE id = ${lease.id}`);
    await db.execute(sql`UPDATE progressive_work SET state = 'pending', error = NULL,
      completed_at = NULL WHERE id = ${lease.workId}`);
    expect(
      await db.execute(sql`
        SELECT attempts, ${progressiveCfdOrdinaryAttemptCountSql()} AS ordinary_attempts
        FROM progressive_cfd_units unit WHERE unit.id = ${lease.id}::uuid
      `),
    ).toEqual([{ attempts: 3, ordinary_attempts: 3 }]);
    await expect(
      admitProgressiveCfdBudgetExtension(db, {
        unitId: lease.id,
        attemptToken: lease.token,
      }),
    ).resolves.toBe(false);
    await expect(
      recoverProgressiveFastBudgetExtensions(db, {
        campaignId: fixture.campaignId,
        expectedCount: 1,
      }),
    ).rejects.toThrow(
      "FAST budget recovery candidate count changed: expected 1, found 0",
    );
  });

  it("quarantines conflicting execution identities without touching the foreign engine job", async () => {
    const fixture = await fitFixture();
    const jobId = fixture.composed.jobId;
    const foreignId = randomUUID();
    await db
      .update(simJobs)
      .set({
        engineJobId: foreignId,
        status: "failed",
        engineState: "submission_identity_conflict",
      })
      .where(eq(simJobs.id, jobId));
    const engine = new EngineClient("http://unused.invalid");
    const getJob = vi.spyOn(engine, "getJob");
    const cancel = vi.spyOn(engine, "cancelJob");
    const proof = vi.spyOn(engine, "getExecutionStopProof");
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, jobId));
    await expect(reconcileProgressiveCfdJob(db, engine, job)).rejects.toThrow(
      "identity conflict",
    );
    const stopped = await reconcileProgressiveExecutions(db, engine, {
      jobIds: [jobId],
    });
    expect(stopped.errors[0].error).toContain("identity conflict");
    await expect(
      acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId: jobId,
        proof: executionStopProof(foreignId),
      }),
    ).rejects.toThrow("identity conflict");
    expect(getJob).not.toHaveBeenCalled();
    expect(cancel).not.toHaveBeenCalled();
    expect(proof).not.toHaveBeenCalled();
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(1);
  });

  it("rejects status and result payloads from another execution without inventing completion", async () => {
    const fixture = await fitFixture();
    const jobId = fixture.composed.jobId;
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, jobId));
    const engine = new EngineClient("http://unused.invalid");
    const status = vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: randomUUID(),
      state: "cancelled",
      completed_cases: 0,
      total_cases: fixture.leases.length,
    } as never);
    vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue(
      executionStopProof(fixture.engineJobId),
    );
    const result = vi.spyOn(engine, "getResult").mockResolvedValue({
      job_id: randomUUID(),
      state: "cancelled",
      polars: [],
    } as never);
    await expect(reconcileProgressiveCfdJob(db, engine, job)).rejects.toThrow(
      "status belongs to another",
    );
    expect(result).not.toHaveBeenCalled();
    status.mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "cancelled",
      completed_cases: 0,
      total_cases: fixture.leases.length,
    } as never);
    await expect(reconcileProgressiveCfdJob(db, engine, job)).rejects.toThrow(
      "result belongs to another",
    );
    const [waiting] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, jobId));
    expect(waiting.ingestedAt).toBeNull();
    expect(
      await db.execute(
        sql`SELECT id FROM result_attempts WHERE sim_job_id = ${jobId}`,
      ),
    ).toHaveLength(0);
  });

  it("reserves bound CPU slots across coarse terminal states until the exact execution stops", async () => {
    const fixture = await fitFixture();
    const jobId = fixture.composed.jobId;
    await db
      .update(simJobs)
      .set({ admissionCpuSlots: 3 })
      .where(eq(simJobs.id, jobId));
    for (const status of [
      "pending",
      "submitted",
      "running",
      "ingesting",
      "failed",
      "cancelled",
      "done",
    ] as const) {
      await db
        .update(simJobs)
        .set({ status, engineState: "cancelled" })
        .where(eq(simJobs.id, jobId));
      expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(3);
      const [aliased] = await db.execute(
        sql`SELECT ${solverCpuReservationSql("job")} AS reserved,
          job.id IN (${solverCpuReservedJobIdsSql()}) AS set_reserved FROM sim_jobs job WHERE job.id = ${jobId}`,
      );
      expect(aliased.reserved).toBe(true);
      expect(aliased.set_reserved).toBe(true);
    }
    await db.execute(
      sql`UPDATE progressive_cfd_attempts SET outcome = 'cancelled', finished_at = clock_timestamp() WHERE sim_job_id = ${jobId}`,
    );
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(3);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "ingesting", ingestedAt: null })
      .where(eq(simJobs.id, jobId));
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(0);
    const [releasedSet] = await db.execute(
      sql`SELECT ${jobId}::uuid IN (${solverCpuReservedJobIdsSql()}) AS reserved`,
    );
    expect(releasedSet.reserved).toBe(false);
    await db
      .update(simJobs)
      .set({ engineJobId: randomUUID() })
      .where(eq(simJobs.id, jobId));
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(3);
    const [foreignSet] = await db.execute(
      sql`SELECT ${jobId}::uuid IN (${solverCpuReservedJobIdsSql()}) AS reserved`,
    );
    expect(foreignSet.reserved).toBe(true);
  });

  it("preserves legacy reservation semantics for jobs without progressive bindings", async () => {
    const fixture = await fitFixture();
    const [source] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    const jobId = randomUUID();
    await db.insert(simJobs).values({
      ...source,
      id: jobId,
      engineJobId: randomUUID(),
      requestPayload: {},
      admissionCpuSlots: 2,
    });
    for (const [status, engineState, reserved] of [
      ["pending", null, 0],
      ["pending", "submitting", 2],
      ["submitted", "pending", 2],
      ["running", "running", 2],
      ["ingesting", "completed", 2],
      ["cancelled", "cancel_pending", 2],
      ["cancelled", "cancelled", 0],
      ["failed", "failed", 0],
      ["done", "completed", 0],
    ] as const) {
      await db
        .update(simJobs)
        .set({ status, engineState })
        .where(eq(simJobs.id, jobId));
      expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(reserved);
    }
  });

  it("keeps failed progressive jobs on exact reconciliation instead of legacy missing-job retries", async () => {
    const fixture = await fitFixture();
    const jobId = fixture.composed.jobId;
    await db
      .update(simJobs)
      .set({
        status: "failed",
        engineState: "missing",
        error: "engine job not found",
      })
      .where(eq(simJobs.id, jobId));
    const engine = new EngineClient("http://unused.invalid");
    vi.spyOn(engine, "getQueue").mockResolvedValue(null as never);
    vi.spyOn(engine, "getJobRuntimes").mockResolvedValue({ jobs: [] } as never);
    const getJob = vi
      .spyOn(engine, "getJob")
      .mockRejectedValue(new EngineError("engine job not found", 404));
    const getResult = vi
      .spyOn(engine, "getResult")
      .mockRejectedValue(new EngineError("result missing", 404));
    vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue({
      ...executionStopProof(fixture.engineJobId),
      execution_stopped: false,
    });
    const cancel = vi
      .spyOn(engine, "cancelJob")
      .mockResolvedValue({ job_id: fixture.engineJobId, cancelled: true });
    await reconcile(db, engine, {
      jobIds: [jobId],
      recoverFailedJobIds: [jobId],
    });
    expect(getJob).toHaveBeenCalled();
    expect(getResult).not.toHaveBeenCalled();
    expect(cancel).toHaveBeenCalledWith(fixture.engineJobId, expect.anything());
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, jobId));
    expect(job).toMatchObject({
      status: "failed",
      engineState: "missing",
      engineJobId: fixture.engineJobId,
      ingestedAt: null,
    });
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(1);
    expect(
      await db.select().from(results).where(eq(results.simJobId, jobId)),
    ).toHaveLength(fixture.leases.length);
  });

  it("ingests cancelled progressive work only after its exact physical stop and does not resurrect it", async () => {
    const fixture = await fitFixture();
    const jobId = fixture.composed.jobId;
    await db
      .update(simJobs)
      .set({ status: "cancelled", engineState: "cancelling" })
      .where(eq(simJobs.id, jobId));
    expect(await claimJobForIngest(db, jobId)).toBeNull();
    expect(
      await claimJobForIngest(db, jobId, { progressiveStopped: true }),
    ).toBeNull();
    const engine = new EngineClient("http://unused.invalid");
    vi.spyOn(engine, "getQueue").mockResolvedValue(null as never);
    vi.spyOn(engine, "getJobRuntimes").mockResolvedValue({ jobs: [] } as never);
    const getJob = vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "running",
      completed_cases: 0,
      total_cases: fixture.leases.length,
    } as never);
    const getResult = vi
      .spyOn(engine, "getResult")
      .mockRejectedValue(new EngineError("result missing", 404));
    const proof = vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue({
      ...executionStopProof(fixture.engineJobId),
      execution_stopped: false,
    });
    vi.spyOn(engine, "cancelJob").mockResolvedValue({
      job_id: fixture.engineJobId,
      cancelled: true,
    });
    const options = { jobIds: [jobId], skipFailedRecovery: true };
    await reconcile(db, engine, options);
    const [waiting] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, jobId));
    expect(waiting).toMatchObject({ status: "cancelled", ingestedAt: null });
    expect(getResult).not.toHaveBeenCalled();
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(1);
    getJob.mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "cancelled",
      completed_cases: 0,
      total_cases: fixture.leases.length,
    } as never);
    proof.mockResolvedValue(executionStopProof(fixture.engineJobId));
    await reconcile(db, engine, options);
    const [finished] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, jobId));
    expect(finished).toMatchObject({
      status: "cancelled",
      engineState: "cancelled",
    });
    expect(finished.ingestedAt).not.toBeNull();
    expect(await solverQueuePressure(db, { jobIds: [jobId] })).toBe(0);
    expect(
      await db.execute(
        sql`SELECT id FROM result_attempts WHERE sim_job_id = ${jobId}`,
      ),
    ).toHaveLength(0);
  });

  it("does not cancel sibling angles when the engine has exhausted an exact per-case guard", async () => {
    const fixture = await fitFixture();
    const limit =
      fixture.composed.request.resources!.case_solver_budget_seconds!;
    const attempt = await fixture.save(limit, "rans", fixture.leases[0].alpha, {
      solver_budget: {
        version: 1,
        scope: "physical_case_v1",
        limit_seconds: limit,
        exhausted: true,
      },
    });
    expect(await fixture.record([attempt])).toMatchObject({
      linked: 1,
      stopRequired: false,
    });
    expect(await fixture.record([attempt])).toMatchObject({
      linked: 0,
      stopRequired: false,
    });
    const engine = { cancelJob: vi.fn(), getExecutionStopProof: vi.fn() };
    expect(
      await reconcileProgressiveExecutions(db, engine, {
        jobIds: [fixture.composed.jobId],
      }),
    ).toMatchObject({ inspected: 0, errors: [] });
    expect(engine.cancelJob).not.toHaveBeenCalled();
    expect(engine.getExecutionStopProof).not.toHaveBeenCalled();
    const units =
      await db.execute(sql`SELECT unit.state, unit.aoa_deg FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id WHERE attempt.sim_job_id = ${fixture.composed.jobId}`);
    expect(
      units.some(
        (unit) =>
          unit.aoa_deg !== fixture.leases[0].alpha && unit.state === "leased",
      ),
    ).toBe(true);
    await expect(
      settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).rejects.toThrow("no persisted stop acknowledgement");
    await db.execute(
      sql`UPDATE sim_campaigns SET status = 'cancelled' WHERE id = ${fixture.campaignId}`,
    );
    engine.cancelJob.mockResolvedValue({
      job_id: fixture.engineJobId,
      cancelled: true,
    });
    engine.getExecutionStopProof.mockResolvedValue({
      ...executionStopProof(fixture.engineJobId),
      execution_stopped: false,
    });
    expect(
      await reconcileProgressiveExecutions(db, engine, {
        jobIds: [fixture.composed.jobId],
      }),
    ).toMatchObject({ inspected: 1, stopRequests: 1, waiting: 1, errors: [] });
  });

  it("reconciles budget stops without releasing work until an omitted material sibling has immutable exact zero-work proof", async () => {
    const { recoverUnusedProgressiveMaterialClaim: recover } = await import("../src/progressive-unused-material-claim");
    const { retryTerminalProgressiveNoEvidenceGaps: retry } = await import("../src/progressive-cfd-recovery");
    const { progressiveCfdMaterialDomainRecoveryAvailableSql: available,
      progressiveCfdMaterialPlanAllowsAttemptSql: allows } = await import("../src/progressive-attempt-budget");
    const { installProgressiveReportArchiveReader } = await import("../src/progressive-report-reader");
    const { readProgressiveReportArchiveText, reportTextIdentity, visitVerifiedSignedReportArchive } = await import("../src/progressive-report-archive");
    const { Readable } = await import("node:stream");
    const { gzipSync } = await import("node:zlib");
    const { crc32c } = await import("../../core/src/result-history-storage");
    const first = await cfdEvidenceFixture(166.03729, 3, [], [0, 2], false,
      undefined, { chordM: 0.837291 }, 2, true, true);
    expect(first.leases).toHaveLength(2);
    const solverId = randomUUID(), promiseIds: string[] = [];
    const [priorState] = await db.execute(sql`SELECT enabled,admission_fence_active,disk_admission_blocked FROM sweeper_state WHERE id=1`);
    const [priorSettings] = await db.execute(sql`SELECT enabled,remote_solver_enabled FROM sync_api_settings WHERE id=1`);
    const bind = async (fixture: typeof first) => {
      const promiseId = randomUUID();
      promiseIds.push(promiseId);
      const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
      await db.execute(sql`UPDATE sweeper_state SET enabled=true,admission_fence_active=false,disk_admission_blocked=false WHERE id=1`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES(${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,2,clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
        VALUES ${sql.join(fixture.leases.map(l => sql`(${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${l.alpha})`), sql`,`)}`);
      const { envelope } = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
      await db.update(simJobs).set({ status: "running", engineJobId: job.id }).where(eq(simJobs.id, job.id));
      return envelope;
    };
    const retire = async (promiseId: string) => {
      await db.execute(sql`UPDATE sync_sweep_promises SET status='cancelled' WHERE id=${promiseId}::uuid`);
      await db.execute(sql`UPDATE sync_sweep_promise_points SET status='cancelled' WHERE promise_id=${promiseId}::uuid`);
    };
    try {
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,last_heartbeat_at)
        VALUES(${solverId}::uuid,${randomUUID()},'unused material regression',96,96,96,clock_timestamp())`);
      await bind(first);
      for (const l of first.leases) await first.record([await first.save(20, "rans", l.alpha, { failure_disposition: "material_domain" })]);
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: first.composed.jobId,
        proof: { ...executionStopProof(first.engineJobId), ownership_basis: "recorded_execution_namespace" } });
      await db.update(simJobs).set({ status: "failed", engineState: "failed", ingestedAt: new Date() }).where(eq(simJobs.id, first.composed.jobId));
      await retire(promiseIds[0]);
      expect(await recordProgressiveCfdMaterialDomainRecoveryPlans(db, first.composed.jobId)).toBe(2);
      expect(await settleProgressiveCfdExecution(db, first.composed.jobId)).toMatchObject({ retry: 2 });
      const leases = await claimProgressiveCfdBatch(db, { owner: "unused-material-fallback", leaseSeconds: 120,
        solverBudgetVersion: 2, allowedSolverFamilies: ["rhoPimpleFoam"], remoteSolverId: solverId, maximumUnits: 2 });
      expect(leases).toHaveLength(2);
      const fallback = await cfdEvidenceFixture(undefined, 3, [], [0, 2], false,
        { campaignId: first.campaignId, leases }, {}, 2, true);
      const envelope = await bind(fallback);
      const target = leases.find(l => l.alpha === 2)!, exhausted = leases.find(l => l.alpha === 0)!;
      const allocation = envelope.scope.units.find(u => u.token === exhausted.token)!.activeBudgetSeconds;
      const result = progressiveRemoteEvidenceResult(envelope);
      result.state = "cancelled";
      const polar = result.polars[0];
      polar.reynolds = fallback.execution.snapshot.derived.reynolds;
      polar.mach = fallback.execution.snapshot.derived.mach;
      const point = { ...polar.attempts![0], aoa_deg: exhausted.alpha, case_slug: "exhausted-material-sibling",
        unsteady: true, fidelity: "urans_full" as const, solver_active_seconds: allocation + 0.5,
        solver_budget: { version: 1 as const, scope: "physical_case_v1" as const, limit_seconds: allocation, exhausted: true } };
      polar.attempts = [point];
      const progress = (seconds: number) => ({ version: 1 as const, job_id: fallback.engineJobId,
        observed_at: "2026-12-15T00:00:00.000001Z", cases: envelope.scope.units.map(u => ({
          chord: envelope.request.chord_lengths![0], speed: envelope.request.speeds![0], aoa_deg: u.alpha,
          solver_active_seconds: u.token === exhausted.token ? seconds : 0,
          limit_seconds: u.activeBudgetSeconds, solver_running: false,
        })) });
      const running: ProgressiveRemoteReport = { version: 1, solverId, promiseId: envelope.promiseId,
        executionId: fallback.engineJobId, assignmentSignature: envelope.contentSignature, sequence: 1,
        status: { job_id: fallback.engineJobId, state: "running", total_cases: 2, completed_cases: 0,
          solver_budget_progress: progress(0) }, result: null, stopProof: null };
      const terminal: ProgressiveRemoteReport = { ...running, sequence: 2,
        status: { ...running.status, state: "cancelled", completed_cases: 1, solver_budget_progress: progress(allocation + 0.5) }, result,
        stopProof: { ...executionStopProof(fallback.engineJobId), fence: "cancel_marker", ownership_basis: "recorded_execution_namespace" } };
      await storeProgressiveRemoteReport(db, { solverId, promiseId: envelope.promiseId, executionId: fallback.engineJobId, report: running });
      await storeProgressiveRemoteReport(db, { solverId, promiseId: envelope.promiseId, executionId: fallback.engineJobId, report: terminal });
      await recordProgressiveCfdRuntimeProgress(db, { simJobId: fallback.composed.jobId, engineJobId: fallback.engineJobId,
        progress: terminal.status.solver_budget_progress! });
      const projection = progressiveRemotePointProjection({ point, polar, envelope, report: terminal,
        contentSignature: resolveProgressiveReportedPoint(result, { alpha: point.aoa_deg, speed: polar.speed, chord: polar.chord,
          caseSlug: point.case_slug }).contentSignature });
      const [cell] = await db.select().from(results).where(and(eq(results.simJobId, fallback.composed.jobId), eq(results.aoaDeg, exhausted.alpha)));
      const [raw] = await db.insert(resultAttempts).values({ resultId: cell.id, airfoilId: cell.airfoilId, bcId: cell.bcId,
        simulationPresetRevisionId: cell.simulationPresetRevisionId, simJobId: fallback.composed.jobId, engineJobId: fallback.engineJobId,
        engineCaseSlug: point.case_slug, aoaDeg: point.aoa_deg, regime: projection.regime, status: projection.status,
        source: projection.source, validForPolar: false, unsteady: point.unsteady, evidencePayload: projection.evidencePayload }).returning();
      expect(await fallback.record([raw.id])).toMatchObject({ linked: 1 });
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fallback.composed.jobId, proof: terminal.stopProof! });
      await db.update(simJobs).set({ status: "cancelled", engineState: "cancelled", ingestedAt: new Date(), completedCases: 1 })
        .where(eq(simJobs.id, fallback.composed.jobId));
      await retire(envelope.promiseId);
      expect(await settleProgressiveCfdExecution(db, fallback.composed.jobId)).toMatchObject({ gaps: 2, retry: 0 });
      expect(await retry(db)).toBe(0);
      const chosen = { campaignId: first.campaignId, unitId: target.id, attemptToken: target.token,
        recoveryPlanId: target.recoveryPlanId!, executionId: fallback.composed.jobId, operator: "enrollment regression",
        reason: "Retry only the physically omitted sibling of the authenticated exhausted case" };
      const originalDb = db, rollback = new Error("rollback isolated unused material archive proof");
      await expect(originalDb.transaction(async transaction => {
        // Existing fixture helpers share this suite's connection. Restore it in
        // finally; the real catalog and all post-preview claims roll back.
        db = transaction as unknown as DB;
        try {
          // Only deliberately invalid replacements need writable copies. The
          // happy path, custody triggers, late publication and receipt use the
          // real tables for this one execution, all inside the rollback.
          const writableCopy = (tx: DB) => tx.execute(sql`CREATE TEMP TABLE progressive_remote_reports ON COMMIT DROP AS
            SELECT * FROM public.progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid`);
          const objects = new Map<string, Buffer>();
          const archiveRows = async (tx: DB, format: "jsonl" | "shared-result-v1" = "jsonl") => {
            const sources = await tx.execute<{ sequence: number; content_signature: string; text: string }>(sql`
              SELECT sequence,content_signature,public.resolve_progressive_report(to_jsonb(r))::text AS text
              FROM progressive_remote_reports r WHERE r.sim_job_id=${chosen.executionId}::uuid AND r.archive_bundle_id IS NULL ORDER BY sequence`);
            const roots: string[] = [];
            for (let offset = 0; offset < sources.length; offset += 128) {
              const members = sources.slice(offset, offset + 128).map(s => ({ ...s, ...reportTextIdentity(s.text) }));
              const bytes = gzipSync(members.map(m => JSON.stringify({ kind: "report", sourceKind: "remote",
                executionId: fallback.engineJobId, sequence: Number(m.sequence), contentSignature: m.content_signature,
                reportSha256: m.sha256, reportByteSize: m.byteSize }).slice(0, -1) + ',"report":' + m.text + '}\n').join(""));
              const bundleId = randomUUID(), objectKey = `unused-material/${bundleId}.jsonl.gz`;
              roots.push(bundleId);
              objects.set(objectKey, bytes);
              await tx.execute(sql`INSERT INTO public.progressive_report_archive_bundles
                (id,source_kind,sim_job_id,bucket,object_key,generation,stored_sha256,stored_byte_size,crc32c,
                  member_count,first_sequence,last_sequence,verified_at,archive_format)
                VALUES(${bundleId}::uuid,'remote',${fallback.composed.jobId}::uuid,'isolated-unused-material',${objectKey},'7',
                  ${createHash("sha256").update(bytes).digest("hex")},${bytes.length},${crc32c(bytes)},${members.length},
                  ${members[0].sequence},${members.at(-1)!.sequence},clock_timestamp(),${format})`);
              await tx.execute(sql`INSERT INTO public.progressive_report_archive_members
                (bundle_id,source_kind,sim_job_id,sequence,member_kind,content_signature,report_sha256,report_byte_size)
                VALUES ${sql.join(members.map(m => sql`(${bundleId}::uuid,'remote',${fallback.composed.jobId}::uuid,${m.sequence},'report',
                  ${m.content_signature},${m.sha256},${m.byteSize})`), sql`,`)}`);
              await tx.execute(sql`UPDATE progressive_remote_reports SET report=public.progressive_report_compact_header(report),
                archive_bundle_id=${bundleId}::uuid,archived_at=clock_timestamp(),result_payload_hash=NULL
                WHERE sim_job_id=${chosen.executionId}::uuid AND sequence IN (${sql.join(members.map(m => sql`${m.sequence}`), sql`,`)})`);
            }
            return roots;
          };
          const read = vi.fn(async (identity: Parameters<typeof readProgressiveReportArchiveText>[1]) =>
            readProgressiveReportArchiveText(Readable.from([objects.get(identity.objectKey)!]), identity));
          const visit = vi.fn(async (...[root, owner, visitor, signal]: Parameters<NonNullable<import("../src/progressive-report-reader").ProgressiveReportArchiveReader["visitRemoteJsonl"]>>) =>
            visitVerifiedSignedReportArchive("remote", Readable.from([objects.get(root.objectKey)!]), root, owner, visitor,
              { maxMembers: 5120, maxReportBytes: 8 * 1024 * 1024, maxDecodedBytes: 64 * 1024 * 1024 }, signal));
          installProgressiveReportArchiveReader({ read, visitRemoteJsonl: visit });
          const retained = () => db.execute(sql`SELECT
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.token) FROM progressive_cfd_attempts a WHERE a.unit_id=${target.id}::uuid) AS attempts,
            (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.result_attempt_id) FROM progressive_cfd_evidence e
              JOIN progressive_cfd_attempts a ON a.token=e.attempt_token WHERE a.sim_job_id=${fallback.composed.jobId}::uuid) AS evidence,
            (SELECT to_jsonb(r) FROM result_attempts r WHERE r.id=${raw.id}::uuid) AS raw,
            (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.id) FROM progressive_cfd_recovery_plans p WHERE p.unit_id=${target.id}::uuid) AS plans,
            (SELECT attempts FROM progressive_cfd_units WHERE id=${target.id}::uuid) AS attempt_count,
            (SELECT active_seconds FROM progressive_cfd_units WHERE id=${target.id}::uuid) AS active_seconds`);
          const before = await retained();
          let preview!: Awaited<ReturnType<typeof recover>>;
          const previewOnly = new Error("rollback preview catalog before independent proof variants");
          await expect(db.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await archiveRows(tx);
            preview = await recover(tx, chosen);
            expect(preview).toMatchObject({ outcome: "eligible", requeued: false });
            throw previewOnly;
          })).rejects.toBe(previewOnly);
          expect(read).not.toHaveBeenCalled();
          expect(visit).toHaveBeenCalledTimes(1);
          expect(await retained()).toEqual(before);
          const otherFormat = new Error("rollback unsupported archive catalog");
          await expect(db.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await archiveRows(tx, "shared-result-v1");
            await expect(recover(tx, chosen)).rejects.toThrow("unsupported report archive format");
            await expect(recover(tx, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow("unsupported report archive format");
            expect(visit).toHaveBeenCalledTimes(1);
            throw otherFormat;
          })).rejects.toBe(otherFormat);
          const rejectReport = async (label: string, change: (r: ProgressiveRemoteReport) => void, sequence = 2,
            expected?: string) => {
            const refused = new Error(label);
            await expect(db.transaction(async rawTx => {
              const tx = rawTx as unknown as DB;
              await writableCopy(tx);
              const altered = structuredClone(sequence === 2 ? terminal : running);
              change(altered);
              for (const report of [sequence === 1 ? altered : running, sequence === 2 ? altered : terminal])
                await tx.execute(sql`UPDATE progressive_remote_reports SET report=${JSON.stringify(report)}::jsonb,
                  content_signature=${analysisContentHash(report)},archive_bundle_id=NULL,archived_at=NULL,result_payload_hash=NULL WHERE sequence=${report.sequence}`);
              await archiveRows(tx);
              await expect(recover(tx, chosen), `${label}: preview`).rejects.toThrow(expected);
              await expect(recover(tx, chosen, { apply: true, manifest: preview.manifest }), `${label}: apply`).rejects.toThrow(expected);
              expect(await tx.execute(sql`SELECT id FROM progressive_unused_material_claims WHERE unit_id=${target.id}::uuid`)).toEqual([]);
              throw refused;
            })).rejects.toBe(refused);
          };
          for (const seconds of [0.000000001, 1.41, 163])
            await rejectReport(`signed ${seconds}s despite zero database runtime`, r => {
              r.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)!.solver_active_seconds = seconds;
            }, 2, "signed target accounting must be exact zero seconds and literal false");
          await rejectReport("earlier signed positive runtime contradicts terminal zero", r => {
            r.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)!.solver_active_seconds = 0.000000001;
          }, 1, "signed target accounting must be exact zero seconds and literal false");
          await rejectReport("literal false required", r => {
            (r.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)! as unknown as Record<string, unknown>).solver_running = "false";
          });
          await rejectReport("numeric zero required", r => {
            (r.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)! as unknown as Record<string, unknown>).solver_active_seconds = "0";
          });
          await rejectReport("missing positive target entry", r => {
            r.status.solver_budget_progress!.cases = r.status.solver_budget_progress!.cases.filter(c => c.aoa_deg !== target.alpha);
          });
          await rejectReport("duplicate target entry", r => {
            r.status.solver_budget_progress!.cases.push(r.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)!);
          });
          await rejectReport("reported attempt for target", r => { r.result!.polars[0].attempts!.push({ ...point, aoa_deg: target.alpha, solver_active_seconds: 0 }); });
          await rejectReport("different stop namespace", r => { r.stopProof!.ownership_basis = "never_started_cancellation_fence"; });
          const rejectState = async (label: string, mutation: SQL) => {
            const refused = new Error(label);
            await expect(db.transaction(async rawTx => {
              const tx = rawTx as unknown as DB;
              await archiveRows(tx);
              await tx.execute(mutation);
              await expect(recover(tx, chosen), `${label}: preview`).rejects.toThrow();
              await expect(recover(tx, chosen, { apply: true, manifest: preview.manifest }), `${label}: apply`).rejects.toThrow();
              throw refused;
            })).rejects.toBe(refused);
          };
          await rejectState("historical promise active", sql`UPDATE sync_sweep_promises SET status='active' WHERE id=${promiseIds[0]}::uuid`);
          await rejectState("historical promise point active", sql`UPDATE sync_sweep_promise_points SET status='active' WHERE promise_id=${promiseIds[0]}::uuid`);
          await rejectState("target acquired a lease", sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,
            lease_owner='newer-owner',lease_until=clock_timestamp()+interval '1 minute' WHERE id=${target.id}::uuid`);
          await rejectState("fast stage unsettled", sql`UPDATE progressive_cfd_units SET state='pending' WHERE work_id IN
            (SELECT id FROM progressive_work WHERE generation_id=${envelope.scope.generationId}::uuid AND stage=2)`);
          await rejectState("time budget exhausted", sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${target.id}::uuid`);
          await rejectState("claim count drift", sql`UPDATE progressive_cfd_units SET attempts=3 WHERE id=${target.id}::uuid`);
          await rejectState("foreign raw guard job", sql`UPDATE result_attempts SET engine_job_id=${randomUUID()} WHERE id=${raw.id}::uuid`);
          await rejectState("missing exhausted guard", sql`WITH removed AS (
            DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${raw.id}::uuid RETURNING *
          ) INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds,created_at,budget_guard_exhausted)
            SELECT attempt_token,result_attempt_id,evidence_signature,solver_active_seconds,created_at,false FROM removed`);
          // A semantically valid new pin still requires a new preview.
          const drift = new Error("rollback changed report pin");
          await expect(db.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await writableCopy(tx);
            const altered = { ...terminal, status: { ...terminal.status, message: "same zero work, new signed bytes" } };
            for (const report of [running, altered]) await tx.execute(sql`UPDATE progressive_remote_reports SET report=${JSON.stringify(report)}::jsonb,
              content_signature=${analysisContentHash(report)},archive_bundle_id=NULL,archived_at=NULL,result_payload_hash=NULL WHERE sequence=${report.sequence}`);
            await archiveRows(tx);
            expect(await recover(tx, chosen)).toMatchObject({ outcome: "eligible" });
            await expect(recover(tx, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow("preview pins changed");
            throw drift;
          })).rejects.toBe(drift);
          // Reproduce the measured largest history: 4345 reports across 34
          // roots, with a member near 6,462,700 bytes and about 53 MiB in all.
          // Report variants and immutable catalog rows roll back together.
          const large = new Error("rollback production-sized report history");
          await expect(db.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await tx.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid`);
            const final = { ...terminal, sequence: 4345 };
            for (let offset = 1; offset <= 4345; offset += 128) {
              const rows = Array.from({ length: Math.min(128, 4346 - offset) }, (_, i) => {
                const sequence = offset + i;
                const report = sequence === 4345 ? final : { ...running, sequence, status: { ...running.status,
                  message: "x".repeat(sequence === 4344 ? 6_461_600 : 10_000) } };
                return sql`(${fallback.composed.jobId}::uuid,${sequence},${analysisContentHash(report)},${JSON.stringify(report)}::jsonb)`;
              });
              await tx.execute(sql`INSERT INTO progressive_remote_reports(sim_job_id,sequence,content_signature,report) VALUES ${sql.join(rows, sql`,`)}`);
            }
            const roots = await archiveRows(tx);
            expect(roots).toHaveLength(34);
            const count = visit.mock.calls.length;
            const maximum = await recover(tx, chosen);
            expect(visit.mock.calls.length - count).toBe(34);
            expect(read).not.toHaveBeenCalled();
            expect(maximum.manifest.source.history).toMatchObject({ reportCount: 4345, bundleCount: 34 });
            expect(Buffer.byteLength(JSON.stringify(maximum.manifest))).toBeLessThan(12_000);
            for (const [label, lost, reason] of [
              ["first report", sql`sequence=1`, "contiguous from sequence 1"],
              ["intermediate report", sql`sequence=173`, "contiguous from sequence 1"],
              ["whole intermediate group", sql`sequence BETWEEN 129 AND 256`, "contiguous from sequence 1"],
              ["last report", sql`sequence=4345`, "independent archive high watermark"],
              ["whole final group", sql`sequence>=4225`, "independent archive high watermark"],
            ] as const) {
              const missing = new Error(label);
              await expect(tx.transaction(async child => {
                const incomplete = child as unknown as DB;
                await incomplete.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid AND ${lost}`);
                await expect(recover(incomplete, chosen), label).rejects.toThrow(reason);
                await expect(recover(incomplete, chosen, { apply: true, manifest: maximum.manifest }), label).rejects.toThrow(reason);
                throw missing;
              })).rejects.toBe(missing);
            }
            expect(visit.mock.calls.length - count).toBe(34);
            expect(await recover(tx, chosen, { apply: true, manifest: maximum.manifest })).toMatchObject({ outcome: "recorded" });
            expect(visit.mock.calls.length - count).toBe(68);
            expect(await tx.execute(sql`SELECT octet_length(proof::text)<16000 AS compact FROM progressive_unused_material_claims
              WHERE unit_id=${target.id}::uuid`)).toEqual([{ compact: true }]);
            throw large;
          })).rejects.toBe(large);
          const changedPin = new Error("rollback post-read archive pin drift");
          await expect(db.transaction(async rawTx => {
            const tx = rawTx as unknown as DB;
            await writableCopy(tx);
            await archiveRows(tx);
            const reviewed = await recover(tx, chosen);
            let changed = false;
            installProgressiveReportArchiveReader({ read, visitRemoteJsonl: async (...args) => {
              await visit(...args);
              if (!changed) {
                changed = true;
                await tx.execute(sql`UPDATE progressive_remote_reports SET archived_at=archived_at+interval '1 microsecond' WHERE sequence=1`);
              }
            } });
            try {
              await expect(recover(tx, chosen, { apply: true, manifest: reviewed.manifest })).rejects.toThrow("pins changed before apply");
              expect(await tx.execute(sql`SELECT id FROM progressive_unused_material_claims WHERE unit_id=${target.id}::uuid`)).toEqual([]);
            } finally { installProgressiveReportArchiveReader({ read, visitRemoteJsonl: visit }); }
            throw changedPin;
          })).rejects.toBe(changedPin);
          await archiveRows(db);
          preview = await recover(db, chosen);
          installProgressiveReportArchiveReader(null);
          await expect(recover(db, chosen)).rejects.toThrow("reader is not installed");
          await expect(recover(db, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow("reader is not installed");
          installProgressiveReportArchiveReader({ read, visitRemoteJsonl: async (root, owner, visitor, signal) => {
            const bytes = objects.get(root.objectKey)!;
            return visitVerifiedSignedReportArchive("remote", Readable.from([bytes.subarray(0, bytes.length - 1)]), root, owner, visitor, {}, signal);
          } });
          await expect(recover(db, chosen)).rejects.toThrow();
          await expect(recover(db, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow();
          installProgressiveReportArchiveReader({ read, visitRemoteJsonl: visit });
          const isolated = async (label: string, run: () => Promise<void>) => {
            const parent = db, done = new Error(label);
            await expect(parent.transaction(async nested => {
              db = nested as unknown as DB;
              try { await run(); throw done; } finally { db = parent; }
            })).rejects.toBe(done);
          };
          const lateReport = async () => {
            // A stopped sender can publish the same final result and counters
            // with a changed, non-running budget observation.
            const report = structuredClone(terminal);
            report.sequence = 3;
            report.status.solver_budget_progress!.observed_at = "2026-12-15T00:00:01.000001Z";
            report.status.solver_budget_progress!.cases.find(c => c.aoa_deg === target.alpha)!.solver_active_seconds = 1e-9;
            expect(await storeProgressiveRemoteReport(db, { solverId, promiseId: envelope.promiseId,
              executionId: chosen.executionId, report })).toMatchObject({ sequence: 3, replayed: false });
          };
          const lateRaw = async () => { await fallback.save(1e-9, "urans", target.alpha); };
          const missingPrefix = async () => {
            await db.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid AND sequence=1`);
          };
          const applyPreview = () => recover(db, chosen, { apply: true, manifest: preview.manifest });
          await isolated("signed positive after preview", async () => {
            await lateReport();
            await expect(applyPreview()).rejects.toThrow("only fully archived JSONL");
            await archiveRows(db);
            await expect(recover(db, chosen)).rejects.toThrow("signed target accounting");
            await expect(applyPreview()).rejects.toThrow("signed target accounting");
            // Removing the entire new group leaves an apparently valid 1..2
            // ending in a cancelled report. Its immutable root still names 3.
            await db.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid AND sequence=3`);
            await expect(recover(db, chosen)).rejects.toThrow("independent archive high watermark");
            await expect(applyPreview()).rejects.toThrow("independent archive high watermark");
            expect(await db.execute(sql`SELECT id FROM progressive_unused_material_claims WHERE unit_id=${target.id}::uuid`)).toEqual([]);
          });
          await isolated("target evidence after preview", async () => {
            await lateRaw();
            await expect(applyPreview()).rejects.toThrow("evidence, duplicate angle or newer work");
          });
          // Real row contention must refuse without writing a receipt. The
          // blocker is a separate connection, with no scheduler/test double.
          await originalDb.transaction(async blocker => {
            await blocker.execute(sql`SELECT id FROM sim_campaigns WHERE id=${chosen.campaignId}::uuid FOR UPDATE`);
            await expect(recover(db, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow();
          });
          expect(await retained()).toEqual(before);
          const applied = await recover(db, chosen, { apply: true, manifest: preview.manifest });
          expect(applied).toMatchObject({ outcome: "recorded", requeued: false });
          expect(await retained()).toEqual(before);
          expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${target.id}::uuid`)).toEqual([{ state: "gap" }]);
          await expect(recover(db, chosen)).rejects.toThrow("replay is forbidden");
          await expect(recover(db, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow("replay is forbidden");
          const expectPermission = async (expected: boolean, settlingToken?: string) => {
            const settling = settlingToken ? "attempt" : undefined;
            expect(await db.execute(sql`SELECT ${available("unit", settling)} AS available, ${allows("unit", settling)} AS allowed
              FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
              WHERE unit.id=${target.id}::uuid AND attempt.token=${settlingToken ?? target.token}::uuid`))
              .toEqual([{ available: expected, allowed: expected }]);
          };
          const contradictions = [
            ["new signed positive", lateReport], ["late raw target", lateRaw], ["lost initial report", missingPrefix],
          ] as const;
          await expectPermission(true);
          await isolated("removed positive suffix cannot revive an earlier permit", async () => {
            await lateReport();
            await archiveRows(db);
            await db.execute(sql`DELETE FROM progressive_remote_reports WHERE sim_job_id=${chosen.executionId}::uuid AND sequence=3`);
            await expectPermission(false);
            await expectPermission(false, target.token);
            expect(await retry(db)).toBe(0);
          });
          for (const [label, change] of contradictions) await isolated(`after permit: ${label}`, async () => {
            await change();
            await expectPermission(false);
            await expectPermission(false, target.token);
            expect(await retry(db)).toBe(0);
            expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${target.id}::uuid`)).toEqual([{ state: "gap" }]);
          });
          for (const change of [
            sql`UPDATE progressive_cfd_runtime_progress SET active_seconds=1e-9 WHERE attempt_token=${target.token}::uuid`,
            sql`UPDATE progressive_cfd_runtime_progress SET solver_running=true WHERE attempt_token=${target.token}::uuid`,
            sql`UPDATE progressive_cfd_runtime_progress SET observed_at=observed_at+interval '1 microsecond' WHERE attempt_token=${target.token}::uuid`,
            sql`UPDATE progressive_cfd_runtime_progress SET observation=jsonb_set(observation,'{case,solver_active_seconds}','0.000000001')
              WHERE attempt_token=${target.token}::uuid`,
            sql`DELETE FROM progressive_cfd_runtime_progress WHERE attempt_token=${target.token}::uuid`,
            sql`UPDATE progressive_cfd_attempts SET active_seconds=1e-9 WHERE token=${target.token}::uuid`,
          ]) await isolated("original runtime or attempt changed after permit", async () => {
            await db.execute(change);
            await expectPermission(false);
            await expectPermission(false, target.token);
          });
          expect(await retry(db)).toBe(1);
          await expect(recover(db, chosen, { apply: true, manifest: preview.manifest })).rejects.toThrow();
          const claims = { owner: "real-recovered-material-admission", leaseSeconds: 120, solverBudgetVersion: 2,
            allowedSolverFamilies: ["rhoPimpleFoam"] as const, remoteSolverId: solverId, requireSweeperEnabled: true };
          await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
          expect(await claimProgressiveCfdBatch(db, claims)).toEqual([]);
          await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
          for (const [label, change] of contradictions) await isolated(`after requeue: ${label}`, async () => {
            await change();
            await expectPermission(false);
            expect(await claimProgressiveCfdBatch(db, claims)).toEqual([]);
            expect(await db.execute(sql`SELECT attempts,lease_token FROM progressive_cfd_units WHERE id=${target.id}::uuid`))
              .toEqual([{ attempts: 2, lease_token: null }]);
          });
          await isolated("positive publication between eligibility and claim insertion", async () => {
            await expectPermission(true);
            const token = randomUUID();
            await db.execute(sql`INSERT INTO progressive_cfd_attempts (token,unit_id,owner,lease_until)
              VALUES(${token}::uuid,${target.id}::uuid,'interleaved-admission',clock_timestamp()+interval '1 minute')`);
            await lateReport();
            await expect(db.transaction(async tx => {
              await tx.execute(sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
                VALUES(${token}::uuid,${chosen.recoveryPlanId}::uuid)`);
            })).rejects.toThrow("proof changed before admission");
          });
          const next = await claimProgressiveCfdBatch(db, claims);
          expect(next).toHaveLength(1);
          expect(next[0]).toMatchObject({ id: target.id, recoveryPlanId: chosen.recoveryPlanId,
            recoveryParentJobId: first.composed.jobId, remainingActiveSeconds: 43180 });
          expect(await db.execute(sql`SELECT ${available()} AS value FROM progressive_cfd_units unit WHERE unit.id=${target.id}::uuid`)).toEqual([{ value: false }]);
          expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_recovery_claims WHERE recovery_plan_id=${chosen.recoveryPlanId}::uuid`)).toEqual([{ count: 2 }]);
          await isolated("late history before settlement of a never-started replacement", async () => {
            const replacement = await cfdEvidenceFixture(undefined, 3, [], [target.alpha], false,
              { campaignId: first.campaignId, leases: next }, {}, 1, true);
            const jobId = replacement.composed.jobId;
            expect(await claimSimJobCancellation(db, jobId, "cancel before submission")).toMatchObject({ kind: "cancelled" });
            await db.update(simJobs).set({ engineJobId: jobId, ingestedAt: new Date() }).where(eq(simJobs.id, jobId));
            await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: jobId, proof: {
              ...executionStopProof(jobId), fence: "cancel_marker", ownership_basis: "never_started_cancellation_fence",
            } });
            await expectPermission(true, next[0].token);
            for (const [label, change] of contradictions) await isolated(`settling: ${label}`, async () => {
              await change();
              await expectPermission(false, next[0].token);
              expect(await settleProgressiveCfdExecution(db, jobId)).toMatchObject({ gaps: 1, retry: 0 });
              expect(await claimProgressiveCfdBatch(db, claims)).toEqual([]);
            });
          });
          // Even another zero-work failure does not forgive the new token.
          await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp(),error='terminal execution has no measured case evidence'
            WHERE token=${next[0].token}::uuid`);
          await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL,
            error='terminal execution has no measured case evidence' WHERE id=${target.id}::uuid`);
          expect(await retry(db)).toBe(0);
          expect(await claimProgressiveCfdBatch(db, claims)).toEqual([]);
          const immutable = new Error("rollback immutable receipt probe");
          for (const command of [sql`UPDATE progressive_unused_material_claims SET reason='rewritten' WHERE unit_id=${target.id}::uuid`,
            sql`DELETE FROM progressive_unused_material_claims WHERE unit_id=${target.id}::uuid`])
            await expect(db.transaction(async tx => {
              await expect(tx.execute(command)).rejects.toThrow("immutable");
              throw immutable;
            })).rejects.toBe(immutable);
          throw rollback;
        } finally {
          installProgressiveReportArchiveReader(null);
          db = originalDb;
        }
      })).rejects.toBe(rollback);
    } finally {
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE solver_id=${solverId}::uuid`);
      for (const id of promiseIds) await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${id}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=${priorSettings.enabled},remote_solver_enabled=${priorSettings.remote_solver_enabled} WHERE id=1`);
      await db.execute(sql`UPDATE sweeper_state SET enabled=${priorState.enabled},admission_fence_active=${priorState.admission_fence_active},
        disk_admission_blocked=${priorState.disk_admission_blocked} WHERE id=1`);
    }
  }, 120_000);

  it.each([2, 3] as const)("reconciles budget stops without releasing work for remote stage %s siblings after authenticated case exhaustion", async (stage) => {
    const fixture = await cfdEvidenceFixture(
      32.173 + (sequence + 1) / 100, stage, [], [-5, -4, -3], true,
    );
    expect(fixture.leases.length).toBeGreaterThan(1);
    const exhausted = fixture.leases.find((unit) => unit.id === fixture.retriedUnitId)!;
    expect(exhausted).toBeDefined();
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
    const [settings] = await db.execute(sql`SELECT enabled, remote_solver_enabled FROM sync_api_settings WHERE id = 1`);
    const permissions = await db.execute(sql`SELECT data_type, can_fetch, can_push FROM sync_api_permissions WHERE data_type IN ('sweeps', 'polars')`);
    const [state] = await db.execute(sql`SELECT enabled, admission_fence_active, disk_admission_blocked FROM sweeper_state WHERE id = 1`);
    const solverId = randomUUID();
    const promiseId = randomUUID();
    try {
      await db.update(simJobs).set({ status: "pending", engineJobId: null }).where(eq(simJobs.id, job.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled = true, admission_fence_active = false, disk_admission_blocked = false WHERE id = 1`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled = true, remote_solver_enabled = false WHERE id = 1`);
      await db.execute(sql`INSERT INTO sync_api_permissions(data_type, can_fetch, can_push) VALUES ('sweeps', true, false), ('polars', false, true)
        ON CONFLICT (data_type) DO UPDATE SET can_fetch = EXCLUDED.can_fetch, can_push = EXCLUDED.can_push`);
      await db.execute(sql`INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises, last_heartbeat_at)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated guarded continuation worker', 96, 96, 96, clock_timestamp())`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid,
          ${fixture.leases.length}, clock_timestamp() + interval '72 hours')`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
        VALUES ${sql.join(fixture.leases.map((unit) => sql`(${promiseId}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, ${unit.alpha})`), sql`, `)}`);
      const { envelope } = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
      const input = { executionId: job.id, solverId, contentSignature: envelope.contentSignature };
      expect(await authorizeProgressiveRemoteStart(db, input)).toMatchObject({ kind: "authorized" });
      await db.update(simJobs).set({ status: "running", engineJobId: job.id }).where(eq(simJobs.id, job.id));
      const allocation = envelope.scope.units.find((unit) => unit.token === exhausted.token)!.activeBudgetSeconds;
      expect(allocation).toBe((stage === 2 ? 900 : 43200) - 120);
      const seconds = allocation + 0.5;
      const progress = (running: boolean, observedAt: string) => ({
        version: 1 as const, job_id: job.id, observed_at: observedAt,
        cases: [{ chord: envelope.request.chord_lengths![0], speed: envelope.request.speeds![0], aoa_deg: exhausted.alpha,
          solver_active_seconds: seconds, limit_seconds: allocation, solver_running: running }],
      });
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });
      await recordProgressiveCfdRuntimeProgress(db, { simJobId: job.id, engineJobId: job.id,
        progress: progress(true, "2026-09-07T06:00:00.000001Z") });
      // A still-running solver beyond its cap is not a stopped-case guard.
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "stop" });
      await recordProgressiveCfdRuntimeProgress(db, { simJobId: job.id, engineJobId: job.id,
        progress: progress(false, "2026-09-07T06:00:00.000002Z") });
      expect(await db.execute(sql`SELECT state, lease_token, lease_owner, lease_until, active_seconds
        FROM progressive_cfd_units WHERE id = ${exhausted.id}::uuid`)).toEqual([
        { state: "blocked", lease_token: null, lease_owner: null, lease_until: null, active_seconds: seconds + 120 },
      ]);
      expect(await db.execute(sql`SELECT result_attempt_id FROM progressive_cfd_evidence WHERE attempt_token = ${exhausted.token}::uuid`)).toEqual([]);
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });

      const rejectChange = async (label: string, change: SQL, restore: SQL) => {
        await db.execute(change);
        try { expect(await readProgressiveRemoteContinuation(db, input), label).toMatchObject({ kind: "stop" }); }
        finally { await db.execute(restore); }
        expect(await readProgressiveRemoteContinuation(db, input), `${label} restored`).toMatchObject({ kind: "continue" });
      };
      const [runtime] = await db.execute(sql`SELECT observation_signature FROM progressive_cfd_runtime_progress WHERE attempt_token = ${exhausted.token}::uuid`);
      await rejectChange("unsigned runtime", sql`UPDATE progressive_cfd_runtime_progress SET observation_signature = ${"0".repeat(64)}
        WHERE attempt_token = ${exhausted.token}::uuid`, sql`UPDATE progressive_cfd_runtime_progress SET observation_signature = ${runtime.observation_signature}
        WHERE attempt_token = ${exhausted.token}::uuid`);
      await rejectChange("foreign runtime job", sql`UPDATE progressive_cfd_runtime_progress SET engine_job_id = ${randomUUID()}
        WHERE attempt_token = ${exhausted.token}::uuid`, sql`UPDATE progressive_cfd_runtime_progress SET engine_job_id = ${job.id}
        WHERE attempt_token = ${exhausted.token}::uuid`);
      await rejectChange("changed runtime allocation", sql`UPDATE progressive_cfd_runtime_progress SET limit_seconds = ${allocation + 1}
        WHERE attempt_token = ${exhausted.token}::uuid`, sql`UPDATE progressive_cfd_runtime_progress SET limit_seconds = ${allocation}
        WHERE attempt_token = ${exhausted.token}::uuid`);

      const evidenceId = await fixture.save(seconds, "urans", exhausted.alpha, {
        solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: allocation, exhausted: true },
      });
      expect(await fixture.record([evidenceId])).toMatchObject({ linked: 1, stopRequired: false });
      await db.execute(sql`DELETE FROM progressive_cfd_runtime_progress WHERE attempt_token = ${exhausted.token}::uuid`);
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });
      const [receipt] = await db.execute(sql`SELECT evidence_signature FROM progressive_cfd_evidence WHERE result_attempt_id = ${evidenceId}::uuid`);
      // Receipts are immutable. Replace only this disposable fixture's row to
      // exercise missing/foreign proof without disabling its update protection.
      const replaceReceipt = (guard: boolean, signature = String(receipt.evidence_signature), token = exhausted.token) => sql`
        WITH removed AS (DELETE FROM progressive_cfd_evidence WHERE result_attempt_id = ${evidenceId}::uuid RETURNING *)
        INSERT INTO progressive_cfd_evidence(attempt_token, result_attempt_id, evidence_signature,
          solver_active_seconds, created_at, budget_guard_exhausted)
        SELECT ${token}::uuid, result_attempt_id, ${signature}, solver_active_seconds, created_at, ${guard} FROM removed
      `;
      await rejectChange("missing exhausted guard", replaceReceipt(false), replaceReceipt(true));
      await rejectChange("changed evidence signature", replaceReceipt(true, "0".repeat(64)), replaceReceipt(true));
      await rejectChange("different attempt proof", replaceReceipt(true, String(receipt.evidence_signature),
        fixture.leases.find((unit) => unit.id !== exhausted.id)!.token), replaceReceipt(true));
      await rejectChange("foreign evidence job", sql`UPDATE result_attempts SET engine_job_id = ${randomUUID()} WHERE id = ${evidenceId}::uuid`,
        sql`UPDATE result_attempts SET engine_job_id = ${job.id} WHERE id = ${evidenceId}::uuid`);
      for (const [label, change, restore] of [
        ["residual lease token", sql`lease_token = ${randomUUID()}::uuid`, sql`lease_token = NULL`],
        ["residual lease owner", sql`lease_owner = 'foreign-owner'`, sql`lease_owner = NULL`],
        ["residual lease expiry", sql`lease_until = clock_timestamp()`, sql`lease_until = NULL`],
        ["not exhausted", sql`active_seconds = ${seconds + 119}`, sql`active_seconds = ${seconds + 120}`],
        ["different unit state", sql`state = 'gap'`, sql`state = 'blocked'`],
      ] as const)
        await rejectChange(label, sql`UPDATE progressive_cfd_units SET ${change} WHERE id = ${exhausted.id}::uuid`,
          sql`UPDATE progressive_cfd_units SET ${restore} WHERE id = ${exhausted.id}::uuid`);
      await rejectChange("no owned sibling", sql`UPDATE progressive_cfd_units SET lease_owner = 'foreign-owner'
        WHERE lease_token IN (${sql.join(fixture.leases.filter((unit) => unit.id !== exhausted.id).map((unit) => sql`${unit.token}::uuid`), sql`, `)})`,
        sql`UPDATE progressive_cfd_units unit SET lease_owner = attempt.owner FROM progressive_cfd_attempts attempt
          WHERE attempt.sim_job_id = ${job.id}::uuid AND unit.lease_token = attempt.token`);
      await rejectChange("changed campaign authority", sql`UPDATE sim_campaigns SET status = 'cancelled' WHERE id = ${fixture.campaignId}::uuid`,
        sql`UPDATE sim_campaigns SET status = 'active' WHERE id = ${fixture.campaignId}::uuid`);
      await rejectChange("changed promise authority", sql`UPDATE sync_sweep_promises SET registered_solver_id = NULL WHERE id = ${promiseId}::uuid`,
        sql`UPDATE sync_sweep_promises SET registered_solver_id = ${solverId}::uuid WHERE id = ${promiseId}::uuid`);
      const newerToken = randomUUID();
      await rejectChange("newer case attempt", sql`INSERT INTO progressive_cfd_attempts(token, unit_id, owner, started_at,
        lease_until, outcome, execution_recipe_id)
        SELECT ${newerToken}::uuid, unit_id, owner, started_at + interval '1 second', lease_until, 'failed', execution_recipe_id
        FROM progressive_cfd_attempts WHERE token = ${exhausted.token}::uuid`,
        sql`DELETE FROM progressive_cfd_attempts WHERE token = ${newerToken}::uuid`);
      await db.execute(sql`INSERT INTO progressive_cfd_budget_extensions(unit_id, source_attempt_token, source_result_attempt_id,
        source_evidence_signature, source_engine_job_id, source_engine_case_slug, extension_seconds, policy_version)
        VALUES (${exhausted.id}::uuid, ${exhausted.token}::uuid, ${evidenceId}::uuid, ${receipt.evidence_signature},
          ${job.id}, 'isolated-guarded-case', ${stage === 2 ? 900 : 43200}, 'isolated-continuation-budget-check')`);
      try {
        // A base-budget guard cannot excuse a block below the effective extended cap.
        expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "stop" });
      } finally {
        await db.execute(sql`DELETE FROM progressive_cfd_budget_extensions WHERE unit_id = ${exhausted.id}::uuid`);
      }
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });
      expect(await db.execute(sql`SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${job.id}::uuid`)).toEqual([]);
      expect(await db.execute(sql`SELECT result_attempt_id, solver_active_seconds FROM progressive_cfd_evidence
        WHERE attempt_token = ${exhausted.token}::uuid`)).toEqual([{ result_attempt_id: evidenceId, solver_active_seconds: seconds }]);
    } finally {
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`);
      for (const dataType of ["sweeps", "polars"]) {
        const permission = permissions.find((row) => row.data_type === dataType);
        if (permission) await db.execute(sql`UPDATE sync_api_permissions SET can_fetch = ${permission.can_fetch}, can_push = ${permission.can_push}
          WHERE data_type = ${dataType}`);
        else await db.execute(sql`DELETE FROM sync_api_permissions WHERE data_type = ${dataType}`);
      }
      await db.execute(sql`UPDATE sync_api_settings SET enabled = ${settings.enabled}, remote_solver_enabled = ${settings.remote_solver_enabled} WHERE id = 1`);
      await db.execute(sql`UPDATE sweeper_state SET enabled = ${state.enabled}, admission_fence_active = ${state.admission_fence_active},
        disk_admission_blocked = ${state.disk_admission_blocked} WHERE id = 1`);
    }
  }, 120_000);

  it.each([
    { version: 2 },
    { scope: "whole_job" },
    { limit_seconds: 1 },
    { limit_seconds: "900" },
    { exhausted: false },
    { exhausted: "true" },
  ])(
    "rejects mismatched case-budget acknowledgement %j without suppressing cancellation",
    async (change) => {
      const fixture = await fitFixture();
      const limit =
        fixture.composed.request.resources!.case_solver_budget_seconds!;
      const attempt = await fixture.save(
        limit,
        "rans",
        fixture.leases[0].alpha,
        {
          solver_budget: {
            version: 1,
            scope: "physical_case_v1",
            limit_seconds: limit,
            exhausted: true,
            ...change,
          },
        },
      );
      await expect(fixture.record([attempt])).rejects.toThrow(
        "measured immutable case allocation",
      );
      expect(
        await db.execute(
          sql`SELECT result_attempt_id FROM progressive_cfd_evidence WHERE result_attempt_id = ${attempt}`,
        ),
      ).toHaveLength(0);
    },
  );

  it.each([2, 3] as const)("ingests native NUL failure diagnostics losslessly without losing earlier attempts or accepting coefficients (stage %s)", async stage => {
    const fixture = await fitFixture(stage, false, [-2, 2]);
    const initialUnits = await db.execute(sql`SELECT unit.id,unit.active_budget_seconds FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
      WHERE attempt.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY unit.aoa_deg`);
    const engine = new EngineClient("http://unused.invalid");
    const runtime = {
      ...fixture.composed.request.expected_engine!,
      build_id: `native-nul-${sequence}`,
      application_source_sha256: analysisContentHash({ fixture: PREFIX, sequence }),
    };
    const first = {
      aoa_deg: -2, solver_active_seconds: 5, cl: null, cd: null, cm: null,
      converged: false, unsteady: false, first_order_fallback: false,
      fidelity: "rans" as const, images: {}, evidence_artifacts: [],
      failure_disposition: "infrastructure" as const,
      error: "InfrastructureError: earlier stored failure",
    };
    const diagnostic = "InfrastructureError: MPI failed; literal \\u0000; λ\n\u0000";
    const second = { ...first, aoa_deg: 2, solver_active_seconds: 7, error: diagnostic };
    const polar = {
      speed: fixture.execution.snapshot.flowState.speedMps,
      chord: fixture.execution.snapshot.referenceGeometry.referenceLengthM,
      reynolds: fixture.execution.snapshot.flowState.density *
        fixture.execution.snapshot.flowState.speedMps *
        fixture.execution.snapshot.referenceGeometry.referenceLengthM /
        fixture.execution.snapshot.flowState.dynamicViscosity,
      points: [first], attempts: [first],
    };
    const result: JobResult = {
      job_id: fixture.engineJobId, state: "running", engine: runtime,
      mesh_recovery_version: 1, polars: [polar],
    };
    const getJob = vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: fixture.engineJobId, state: "running", total_cases: 2, completed_cases: 1,
    } as never);
    const getResult = vi.spyOn(engine, "getResult").mockResolvedValue(result);
    vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue(executionStopProof(fixture.engineJobId));
    const load = async () => (await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId)))[0];
    await reconcileProgressiveCfdJob(db, engine, await load());
    const [prior] = await db.select().from(resultAttempts).where(eq(resultAttempts.simJobId, fixture.composed.jobId));
    expect(prior).toMatchObject({ aoaDeg: -2, status: "failed", validForPolar: false });
    const priorBytes = JSON.stringify(prior);
    const final: JobResult = { ...result, state: "failed", polars: [{ ...polar,
      points: [first, second], attempts: [first, second],
    }] };
    const originalBytes = JSON.stringify(final);
    getJob.mockResolvedValue({ job_id: fixture.engineJobId, state: "failed",
      total_cases: 2, completed_cases: 1, message: "All cases failed" } as never);
    getResult.mockResolvedValue(final);
    await reconcileProgressiveCfdJob(db, engine, await load());
    expect(await load()).toMatchObject({ status: "failed", engineState: "failed", ingestedAt: expect.any(Date) });
    expect(JSON.stringify(final)).toBe(originalBytes);
    expect(second.error).toBe(diagnostic);
    const saved = await db.select().from(resultAttempts).where(eq(resultAttempts.simJobId, fixture.composed.jobId));
    expect(saved).toHaveLength(2); // points + attempts replay the same immutable identities.
    expect(JSON.stringify(saved.find(row => row.id === prior.id))).toBe(priorBytes);
    const encoded = saved.find(row => row.aoaDeg === 2)!;
    expect(encoded).toMatchObject({ status: "failed", validForPolar: false, cl: null, cd: null, cm: null,
      error: diagnostic.replaceAll("\u0000", "\\u0000") });
    const payload = encoded.evidencePayload as Record<string, unknown>;
    const forensic = payload.native_failure_diagnostic as {
      sourcePayloadSha256: string; sourceError: { base64: string; byteSize: number; sha256: string };
    };
    const bytes = Buffer.from(forensic.sourceError.base64, "base64");
    expect(bytes.equals(Buffer.from(diagnostic, "utf8"))).toBe(true);
    expect(forensic.sourceError.byteSize).toBe(bytes.length);
    expect(forensic.sourceError.sha256).toBe(createHash("sha256").update(bytes).digest("hex"));
    const { native_failure_diagnostic: _, ...storedPoint } = payload;
    expect(analysisContentHash({ ...storedPoint, error: bytes.toString("utf8") })).toBe(forensic.sourcePayloadSha256);
    expect(payload.failure_disposition).toBe("infrastructure");
    const [custody] = await db.execute(sql`SELECT evidence_signature FROM progressive_cfd_evidence
      WHERE result_attempt_id=${encoded.id}::uuid`);
    expect(custody.evidence_signature).toBe(analysisContentHash(payload));
    const cells = await db.select().from(results).where(eq(results.simJobId, fixture.composed.jobId));
    expect(cells.every(row => row.currentResultAttemptId === null && row.cl === null && row.cd === null && row.cm === null)).toBe(true);
    expect(await activeReconcileCandidates(db, [fixture.composed.jobId])).toEqual([]);
    const settled = await reconcileProgressiveExecutions(db, engine, { jobIds: [fixture.composed.jobId] });
    expect(settled.errors).toEqual([]);
    expect(settled.complete).toBe(0);
    expect(settled.retry + settled.gaps + settled.waiting).toBe(2);
    if (stage === 3) expect(settled.waiting).toBe(0);
    const units = await db.execute(sql`SELECT unit.id,unit.state,unit.active_seconds,unit.active_budget_seconds,
      unit.lease_token,attempt.active_seconds AS attempt_seconds,attempt.outcome
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
      WHERE attempt.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY unit.aoa_deg`);
    expect(units.map(row => Number(row.attempt_seconds))).toEqual([5, 7]);
    expect(units.map(row => ({ id: row.id, active_budget_seconds: row.active_budget_seconds }))).toEqual([...initialUnits]);
    expect(units.every(row => Number(row.active_seconds) < Number(row.active_budget_seconds))).toBe(true);
    expect(units.every(row => row.state !== "complete" && row.outcome !== "complete")).toBe(true);
    // FAST fitting may legitimately remain outstanding; never bypass it to
    // manufacture settlement. Precise failures release through the normal gate.
    if (stage === 3) expect(units.every(row => row.lease_token === null && row.outcome === "failed")).toBe(true);
  });

  it("polls long-unpolled and incremental jobs despite more than 64 repeating terminal failures", async () => {
    // Exercise the real LIMIT/order query against an isolated metadata table;
    // no solver evidence, canonical jobs or campaign fixtures are fabricated.
    await db.transaction(async raw => {
      const tx = raw as unknown as DB;
      await tx.execute(sql`CREATE TEMP TABLE sim_jobs (LIKE public.sim_jobs INCLUDING DEFAULTS) ON COMMIT DROP`);
      const old = new Date(Date.now() - 3_600_000);
      const recent = new Date(Date.now() - 60_000);
      const poison = Array.from({ length: 72 }, () => randomUUID());
      const live = Array.from({ length: 4 }, () => randomUUID());
      await tx.insert(simJobs).values([...poison, ...live].map((id, i) => ({
        id, airfoilId: originalId, bcIds: [], referenceChordM: 1,
        engineJobId: id, totalCases: i < poison.length ? 2 : 64, completedCases: 0,
        status: i < poison.length ? "ingesting" as const : "running" as const,
        engineState: i < poison.length ? "failed" : "running",
        requestPayload: { progressive: { stage: 2, executionId: id } },
        submittedAt: old, createdAt: old, updatedAt: new Date(),
        polledAt: i < poison.length ? recent : (i % 2 ? null : old),
        ingestLeaseExpiresAt: i < poison.length ? old : null,
      })));
      const queue = { queue_depth: 0, active: [], reserved: [], scheduled: [],
        active_count: live.length, reserved_count: 0, scheduled_count: 0,
        job_ids: live, duplicates: {}, redelivered: [],
      };
      const visits = new Map<string, number>();
      for (let pass = 0; pass < 20; pass++) {
        const candidates = await activeReconcileCandidates(tx);
        expect(candidates).toHaveLength(64);
        const selected = prioritizeActiveReconcileJobs(candidates, queue, 8);
        expect(selected).toHaveLength(8);
        if (pass === 0) expect(selected.slice(0, 4).map(row => row.id).sort()).toEqual([...live].sort());
        for (const job of selected) {
          const before = job.updatedAt;
          const failed = new Error("repeat poison failure");
          const poll = pollActiveReconcileJob(tx, job.id, async () => {
            visits.set(job.id, (visits.get(job.id) ?? 0) + 1);
            if (poison.includes(job.id)) throw failed;
            await tx.execute(sql`UPDATE sim_jobs SET completed_cases=completed_cases+1 WHERE id=${job.id}::uuid`);
          });
          if (poison.includes(job.id)) await expect(poll).rejects.toBe(failed);
          else await poll;
          const [after] = await tx.select().from(simJobs).where(eq(simJobs.id, job.id));
          expect(after.updatedAt).toEqual(before); // legacy null-lease grace is not renewed.
        }
      }
      expect(poison.every(id => (visits.get(id) ?? 0) >= 1)).toBe(true);
      expect(live.every(id => (visits.get(id) ?? 0) >= 2)).toBe(true);
      const progressed = await tx.select().from(simJobs).where(inArray(simJobs.id, live));
      expect(progressed.every(row => row.completedCases >= 2)).toBe(true);
      expect(await activeReconcileCandidates(tx, [])).toEqual([]);
      expect(await activeReconcileCandidates(tx, [...poison, ...live])).toHaveLength(76);
    });
  });

  it("ingests cancelled final attempt histories only after physical stop without inventing omitted angles or legacy retries", async () => {
    const fixture = await fitFixture();
    const engine = new EngineClient("http://unused.invalid");
    vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "cancelled",
      total_cases: fixture.leases.length,
      completed_cases: 1,
    });
    const proof = vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue({
      ...executionStopProof(fixture.engineJobId),
      execution_stopped: false,
    });
    const result = vi.spyOn(engine, "getResult").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "cancelled",
      mesh_recovery_version: 1,
      engine: {
        ...fixture.composed.request.expected_engine!,
        build_id: `isolated-progressive-tail-${sequence}`,
        application_source_sha256: analysisContentHash({
          fixture: PREFIX,
          sequence,
        }),
      },
      polars: [
        {
          speed: fixture.execution.snapshot.flowState.speedMps,
          chord: fixture.execution.snapshot.referenceGeometry.referenceLengthM,
          reynolds:
            (fixture.execution.snapshot.flowState.density *
              fixture.execution.snapshot.flowState.speedMps *
              fixture.execution.snapshot.referenceGeometry.referenceLengthM) /
            fixture.execution.snapshot.flowState.dynamicViscosity,
          points: [],
          attempts: [
            {
              aoa_deg: fixture.leases[0].alpha,
              solver_active_seconds: 60,
              converged: false,
              unsteady: false,
              first_order_fallback: false,
              images: {},
              failure_disposition: "infrastructure",
              error: "isolated interrupted solver fixture",
            },
          ],
        },
      ],
    });
    const load = async () =>
      (
        await db
          .select()
          .from(simJobs)
          .where(eq(simJobs.id, fixture.composed.jobId))
      )[0];
    await reconcileProgressiveCfdJob(db, engine, await load());
    expect(result).not.toHaveBeenCalled();
    expect((await load()).ingestedAt).toBeNull();
    proof.mockResolvedValue(executionStopProof(fixture.engineJobId));
    result.mockRejectedValueOnce(
      new Error("isolated temporary result transport failure"),
    );
    await expect(
      reconcileProgressiveCfdJob(db, engine, await load()),
    ).rejects.toThrow("transport failure");
    expect((await load()).ingestedAt).toBeNull();
    await reconcileProgressiveCfdJob(db, engine, await load());
    const finished = await load();
    expect(finished.status).toBe("cancelled");
    expect(finished.ingestedAt).toBeInstanceOf(Date);
    const attempts = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.simJobId, finished.id));
    expect(attempts).toHaveLength(1);
    expect(attempts[0]).toMatchObject({
      aoaDeg: fixture.leases[0].alpha,
      validForPolar: false,
    });
    expect(attempts[0].evidencePayload).toMatchObject({
      solver_active_seconds: 60,
    });
    expect(
      await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.campaignId, fixture.campaignId)),
    ).toHaveLength(1);
  });

  it("finalizes a cancelled progressive job when the engine has no result snapshot", async () => {
    const fixture = await fitFixture();
    const diagnosticAttempt = await fixture.save(0, "rans", 0, {
      failure_disposition: "hard_solver",
    });
    await fixture.record([diagnosticAttempt]);
    const engine = new EngineClient("http://unused.invalid");
    vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "cancelled",
      total_cases: fixture.leases.length,
      completed_cases: 0,
    });
    vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue(
      executionStopProof(fixture.engineJobId),
    );
    vi.spyOn(engine, "getResult").mockRejectedValue(
      new EngineError("Result not ready (state=cancelled)", 409),
    );

    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    await reconcileProgressiveCfdJob(db, engine, job);

    const [finished] = await db
      .select({
        status: simJobs.status,
        engineState: simJobs.engineState,
        ingestedAt: simJobs.ingestedAt,
      })
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(finished).toMatchObject({
      status: "cancelled",
      engineState: "cancelled",
    });
    expect(finished.ingestedAt).toBeInstanceOf(Date);
    const [recoveryPlan] = await db.execute(sql`
      SELECT reason, scope, ordinal
      FROM progressive_cfd_recovery_plans
      WHERE parent_job_id = ${fixture.composed.jobId}::uuid
    `);
    expect(recoveryPlan).toMatchObject({
      reason: "hard_solver",
      scope: "targeted",
      ordinal: 1,
    });
  });

  it("reconciles budget stops without releasing work before physical proof and terminal ingestion", async () => {
    const fixture = await fitFixture();
    const options = { jobIds: [fixture.composed.jobId] };
    const cancelJob = vi.fn(async (jobId: string) => ({
      job_id: jobId,
      cancelled: true,
    }));
    const getExecutionStopProof = vi.fn(async () => ({
      ...executionStopProof(fixture.engineJobId),
      execution_stopped: false,
    }));
    const engine = { cancelJob, getExecutionStopProof };
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({ inspected: 0 });
    expect(cancelJob).not.toHaveBeenCalled();
    await fixture.record([await fixture.save(900)]);
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({
      inspected: 1,
      stopRequests: 1,
      acknowledged: 0,
      waiting: 1,
      gaps: 0,
      errors: [],
    });
    const [running] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(running.status).toBe("running");
    getExecutionStopProof.mockImplementation(async () =>
      executionStopProof(fixture.engineJobId),
    );
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({
      inspected: 1,
      acknowledged: 1,
      waiting: 1,
      gaps: 0,
      errors: [],
    });
    await db
      .update(simJobs)
      .set({ status: "cancelled" })
      .where(eq(simJobs.id, fixture.composed.jobId));
    const calls = getExecutionStopProof.mock.calls.length;
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({ waiting: 1, gaps: 0 });
    const fit = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(fit);
    await storeProgressivePolarFit(
      db,
      fit,
      request,
      await fitUsingPython(request),
    );
    await db
      .update(simJobs)
      .set({ ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({
      inspected: 1,
      stopRequests: 0,
      gaps: fixture.leases.length,
      waiting: 0,
      errors: [],
    });
    expect(getExecutionStopProof).toHaveBeenCalledTimes(calls);
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({ inspected: 0 });
  }, 120_000);

  it("verifies natural terminal stops without cancellation and rejects wrong-job proofs", async () => {
    const fixture = await cfdEvidenceFixture();
    await db
      .update(simJobs)
      .set({ status: "failed" })
      .where(eq(simJobs.id, fixture.composed.jobId));
    const cancelJob = vi.fn();
    const getExecutionStopProof = vi.fn(async () =>
      executionStopProof(randomUUID()),
    );
    const options = { jobIds: [fixture.composed.jobId] };
    const engine = { cancelJob, getExecutionStopProof };
    const rejected = await reconcileProgressiveExecutions(db, engine, options);
    expect(rejected.errors).toHaveLength(1);
    expect(rejected.errors[0].error).toContain("another engine job");
    expect(rejected.acknowledged).toBe(0);
    expect(cancelJob).not.toHaveBeenCalled();
    getExecutionStopProof.mockImplementation(async () =>
      executionStopProof(fixture.engineJobId),
    );
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({ acknowledged: 1, waiting: 1, gaps: 0 });
    await db
      .update(simJobs)
      .set({ ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(
      await reconcileProgressiveExecutions(db, engine, options),
    ).toMatchObject({
      inspected: 1,
      acknowledged: 0,
      gaps: fixture.leases.length,
      errors: [],
    });
    expect(cancelJob).not.toHaveBeenCalled();
  });

  it("settles terminal progressive work from an exact durable stop proof", async () => {
    const fixture = await fitFixture();
    const proof = {
      ...executionStopProof(fixture.engineJobId),
      fence: "cancel_marker" as const,
      ownership_basis: "recorded_execution_namespace" as const,
    };
    await db
      .update(simJobs)
      .set({
        status: "ingesting",
        engineState: "cancelled",
        updatedAt: new Date(Date.now() - 20 * 60_000),
      })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await db.execute(sql`
      INSERT INTO progressive_cfd_execution_stops
        (sim_job_id, engine_job_id, epoch_id, proof, proof_signature, observed_at)
      VALUES
        (${fixture.composed.jobId}, ${fixture.engineJobId}, ${fixture.leases[0].epochId},
         ${JSON.stringify(proof)}::jsonb, ${analysisContentHash(proof)}, clock_timestamp())
    `);
    const engine = {
      getJob: vi.fn().mockResolvedValue({
        job_id: fixture.engineJobId,
        state: "cancelled",
        completed_cases: 0,
        total_cases: fixture.leases.length,
      }),
      getExecutionStopProof: vi
        .fn()
        .mockRejectedValue(new Error("stop endpoint unavailable")),
      getResult: vi
        .fn()
        .mockRejectedValue(new EngineError("result missing", 404)),
    };
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));

    await reconcileProgressiveCfdJob(db, engine as never, job);

    const [finished] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(finished).toMatchObject({
      status: "cancelled",
      engineState: "cancelled",
      ingestedAt: expect.any(Date),
    });
    expect(engine.getExecutionStopProof).not.toHaveBeenCalled();
  });

  it("does not poll the engine for a stop proof after every attempt is terminal", async () => {
    const fixture = await fitFixture();
    await db
      .update(simJobs)
      .set({ status: "cancelled", engineState: "cancelled" })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await db.execute(sql`
      UPDATE progressive_cfd_attempts
      SET outcome = 'cancelled', finished_at = clock_timestamp()
      WHERE sim_job_id = ${fixture.composed.jobId}::uuid
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units unit
      SET state = 'gap', lease_token = NULL, lease_owner = NULL, lease_until = NULL
      FROM progressive_cfd_attempts attempt
      WHERE attempt.unit_id = unit.id
        AND attempt.sim_job_id = ${fixture.composed.jobId}::uuid
    `);
    const engine = { cancelJob: vi.fn(), getExecutionStopProof: vi.fn() };
    expect(
      await reconcileProgressiveExecutions(db, engine, {
        jobIds: [fixture.composed.jobId],
      }),
    ).toMatchObject({ inspected: 0, errors: [] });
    expect(engine.cancelJob).not.toHaveBeenCalled();
    expect(engine.getExecutionStopProof).not.toHaveBeenCalled();
  });

  it.each(["estimate", "accepted", "exclude", "superseded"] as const)(
    "requires accepted evidence rather than a fitted curve to complete precise work (%s)",
    async (mode) => {
      const fixture = await fitFixture(3);
      const evidence = await fixture.save(60);
      await db
        .update(resultAttempts)
        .set({
          status: mode === "estimate" ? "failed" : "done",
          validForPolar: mode !== "estimate",
          evidencePayload: {
            solver_active_seconds: 60,
            converged: true,
            cl: 0.7,
            cd: 0.025,
            cm: -0.03,
          },
        })
        .where(eq(resultAttempts.id, evidence));
      if (mode !== "estimate")
        await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id, aoa_deg, classifier_version, state)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-precise-settlement',
        ${mode === "superseded" ? "superseded_by_urans" : "accepted"}::result_classification_state
      FROM result_attempts WHERE id = ${evidence}
    `);
      if (mode === "exclude")
        await db.execute(sql`
      INSERT INTO result_review_verdicts(result_id, verdict, reviewer)
      SELECT result_id, 'exclude', 'isolated-precise-settlement' FROM result_attempts WHERE id = ${evidence}
    `);
      await fixture.record([evidence]);
      const lease = (await fixture.acquire())!;
      const request = buildProgressiveFitRequest(lease);
      const response = await fitUsingPython(request);
      if (mode === "estimate")
        expect(response.estimate.best_method).toBe("openfoam_precise");
      await storeProgressivePolarFit(db, lease, request, response);
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId: fixture.composed.jobId,
        proof: executionStopProof(fixture.engineJobId),
      });
      await db
        .update(simJobs)
        .set({ status: "done", ingestedAt: new Date() })
        .where(eq(simJobs.id, fixture.composed.jobId));
      const complete = mode === "accepted" ? 1 : 0;
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject({
        complete,
        gaps: fixture.leases.length - complete,
        retry: 0,
        waiting: 0,
      });
    },
    120_000,
  );

  it.each([
    "fresh",
    "recover",
    "exhausted",
    "started",
    "advanced",
    "obsolete",
    "superseded",
  ])(
    "keeps never-started retry accounting attempt-local: %s",
    async (mode) => {
      const fixture = await fitFixture();
      const simJobId = fixture.composed.jobId;
      const recovering = [
        "recover",
        "advanced",
        "obsolete",
        "superseded",
      ].includes(mode);
      await db.execute(sql`
        INSERT INTO progressive_cfd_attempts(token,unit_id,owner,started_at,lease_until,outcome,active_seconds,finished_at)
        SELECT gen_random_uuid(),unit_id,'earlier-physical-attempt',started_at-interval '1 minute',
          lease_until,'failed',60,started_at FROM progressive_cfd_attempts WHERE sim_job_id=${simJobId}
      `);
      await db.execute(sql`UPDATE progressive_cfd_units SET attempts=2,
        active_seconds=CASE WHEN ${mode === "exhausted"} THEN active_budget_seconds ELSE 60 END
        WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${simJobId})`);
      if (mode === "started")
        await db.execute(
          sql`UPDATE progressive_cfd_attempts SET active_seconds=1 WHERE sim_job_id=${simJobId}`,
        );
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId,
        proof: {
          ...executionStopProof(fixture.engineJobId),
          fence: "cancel_marker",
          ownership_basis: "never_started_cancellation_fence",
        },
      });
      await db
        .update(simJobs)
        .set({ status: "cancelled", ingestedAt: new Date() })
        .where(eq(simJobs.id, simJobId));
      if (recovering) {
        await db.execute(
          sql`UPDATE progressive_cfd_attempts SET outcome='failed' WHERE sim_job_id=${simJobId}`,
        );
        await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
          WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${simJobId})`);
        await db.execute(sql`UPDATE progressive_work SET state='gap',completed_at=clock_timestamp()
          WHERE id IN (SELECT work_id FROM progressive_cfd_units WHERE id IN
            (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${simJobId}))`);
      }
      if (mode === "advanced")
        await db.execute(
          sql`UPDATE progressive_generations SET stage=3 WHERE id=${fixture.leases[0].generationId}`,
        );
      if (mode === "obsolete")
        await db.execute(
          sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${fixture.leases[0].campaignId}`,
        );
      if (mode === "superseded")
        await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,started_at,lease_until,outcome)
          SELECT gen_random_uuid(),unit_id,'newer-attempt',started_at+interval '1 second',lease_until,'failed'
          FROM progressive_cfd_attempts WHERE sim_job_id=${simJobId}`);
      const retry = ["fresh", "recover"].includes(mode);
      const rejected = ["advanced", "obsolete", "superseded"].includes(mode);
      expect(
        await settleProgressiveCfdExecution(db, simJobId, {
          recoverNeverStarted: recovering,
        }),
      ).toMatchObject({
        complete: 0,
        retry: retry ? fixture.leases.length : 0,
        gaps: !retry && !rejected ? fixture.leases.length : 0,
        waiting: 0,
      });
      const rows =
        await db.execute(sql`SELECT unit.active_seconds,unit.active_budget_seconds,unit.state,
        attempt.outcome,work.state AS work_state FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id WHERE attempt.sim_job_id=${simJobId}`);
      for (const row of rows) {
        expect(Number(row.active_seconds)).toBe(
          mode === "exhausted" ? Number(row.active_budget_seconds) : 60,
        );
        expect(row.state).toBe(retry ? "pending" : "gap");
        expect(row.outcome).toBe(
          rejected || mode === "started" ? "failed" : "cancelled",
        );
        if (retry) expect(row.work_state).toBe("pending");
      }
      expect(
        await settleProgressiveCfdExecution(db, simJobId, {
          recoverNeverStarted: true,
        }),
      ).toMatchObject({
        retry: 0,
        gaps: 0,
        waiting: 0,
      });
      if (retry) {
        const claim = await claimProgressiveCfdUnit(db, {
          owner: "after-maintenance",
          leaseSeconds: 120,
        });
        expect(claim).not.toBeNull();
        expect(fixture.leases.map((lease) => lease.id)).toContain(claim!.id);
        expect(claim!.remainingActiveSeconds).toBe(
          Number(rows[0].active_budget_seconds) - 60,
        );
      }
    },
    120_000,
  );

  it("requires a persisted exact physical stop, retains it immutably, and waits for terminal ingestion", async () => {
    const fixture = await fitFixture();
    const simJobId = fixture.composed.jobId;
    await expect(settleProgressiveCfdExecution(db, simJobId)).rejects.toThrow(
      "no persisted stop acknowledgement",
    );
    const proof = executionStopProof(fixture.engineJobId);
    for (const invalid of [
      { execution_stopped: false },
      { producer_stopped: false },
      { namespace_verified: false },
      { remaining: [12345] },
      { fence: null },
      { ownership_basis: "unknown" },
      {
        ownership_basis: "never_started_cancellation_fence",
        fence: "terminal_result",
      },
      { observed_at: "unknown" },
      { error: "inventory unavailable" },
    ])
      await expect(
        acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId,
          proof: { ...proof, ...invalid },
        }),
      ).rejects.toThrow("verified execution-stop proof");
    await expect(
      acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId,
        proof: { ...proof, job_id: randomUUID() },
      }),
    ).rejects.toThrow("this progressive engine job");
    expect(
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId, proof }),
    ).toMatchObject({ replayed: false });
    expect(
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId,
        proof: { ...proof, observed_at: new Date().toISOString() },
      }),
    ).toMatchObject({ replayed: true });
    await expect(
      db.execute(
        sql`UPDATE progressive_cfd_execution_stops SET observed_at = clock_timestamp() WHERE sim_job_id = ${simJobId}`,
      ),
    ).rejects.toThrow("immutable");
    expect(await settleProgressiveCfdExecution(db, simJobId)).toEqual({
      complete: 0,
      retry: 0,
      gaps: 0,
      cancelled: 0,
      waiting: 1,
    });
    const [stored] = await db.execute(
      sql`SELECT proof_signature FROM progressive_cfd_execution_stops WHERE sim_job_id = ${simJobId}`,
    );
    expect(stored.proof_signature).toBe(analysisContentHash(proof));
    await db
      .update(simJobs)
      .set({ status: "failed" })
      .where(eq(simJobs.id, simJobId));
    expect(await settleProgressiveCfdExecution(db, simJobId)).toMatchObject({
      waiting: 1,
      gaps: 0,
    });
    await db
      .update(simJobs)
      .set({ ingestedAt: new Date() })
      .where(eq(simJobs.id, simJobId));
    expect(await settleProgressiveCfdExecution(db, simJobId)).toMatchObject({
      complete: 0,
      gaps: fixture.leases.length,
      waiting: 0,
    });
    expect(await settleProgressiveCfdExecution(db, simJobId)).toEqual({
      complete: 0,
      retry: 0,
      gaps: 0,
      cancelled: 0,
      waiting: 0,
    });
  });

  it.each([
    [2, false, "accepted", true],
    [2, true, "needs_urans", false],
    [3, false, "accepted", false],
  ] as const)("excludes ambiguous RANS forces from fits and settlement before reclassification (%s/%s/%s)", async (stage, history, state, certificate) => {
    const fixture = await ambiguousRansFitFixture(stage);
    const evidence = await fixture.save(60);
    const iterations = Array.from({ length: 200 }, (_, index) => 801 + index);
    const steadyHistory = {
      iterations, window: { start_iter: 801, end_iter: 1000 },
      cl: iterations.map(() => 0.7), cd: iterations.map(() => 0.025), cm: iterations.map(() => -0.03),
    };
    const payload = {
      solver_active_seconds: 60, fidelity: "rans", unsteady: false,
      converged: true, first_order_fallback: true, cl: 0.7, cd: 0.025, cm: -0.03,
      ...(certificate ? { rans_hold_certificate: { end_iteration: 1000 } } : {}),
      ...(history ? { steady_history: steadyHistory } : {}),
      evidence_artifacts: ["coefficient.dat", "coefficient_0.dat"].map((name) => ({
        kind: "force_coefficients",
        path: `a1/evidence/openfoam/postProcessing/forceCoeffs1/0/${name}`,
      })),
    };
    await db.update(resultAttempts).set({
      status: "done", validForPolar: true, converged: true, unsteady: false,
      firstOrderFallback: true, evidencePayload: payload,
    }).where(eq(resultAttempts.id, evidence));
    await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
        aoa_deg,classifier_version,state,reasons)
      SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,'before-force-provenance-guard',
        ${state}::result_classification_state,'{}' FROM result_attempts WHERE id=${evidence}::uuid
    `);
    await fixture.record([evidence]);
    const immutable = () => db.execute(sql`
      SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt,to_jsonb(classification) AS classification
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      JOIN result_classifications classification ON classification.result_attempt_id=raw.id
      WHERE raw.id=${evidence}::uuid
    `);
    const before = await immutable();
    const lease = (await fixture.acquire())!;
    expect(lease.source.evidence[0].payload).toEqual(payload);
    const request = buildProgressiveFitRequest(lease);
    expect(request.histories).toEqual([]);
    expect(request.observations).toHaveLength(1);
    expect(request.observations[0]).toMatchObject({
      attempt_id: evidence, eligible: false, coefficients: null, standard_error: null,
      exclusion_reason: "ambiguous-rans-force-generation",
    });
    const response = await fitUsingPython(request);
    expect(response.estimate.best_method).toBe("neuralfoil");
    expect(response.estimate.contributors).toEqual([]);

    // Both point and history deliveries must be revalidated against the raw source.
    const forged = structuredClone(request);
    forged.observations[0] = {
      ...forged.observations[0], eligible: true, exclusion_reason: null,
      coefficients: [0.7, 0.025, -0.03], standard_error: [0.02, 0.002, 0.003],
    };
    await expect(storeProgressivePolarFit(db, lease, forged, response)).rejects.toThrow("eligibility");
    if (history) {
      const forgedHistory = structuredClone(request);
      forgedHistory.observations = [];
      forgedHistory.histories = [{
        observation: { ...forged.observations[0], coefficients: null, standard_error: null },
        artifact_sha256: analysisContentHash(steadyHistory), coordinate_kind: "iteration",
        coordinate: iterations, coefficients: iterations.map((): ProgressiveCoefficientVector => [0.7, 0.025, -0.03]),
        informative_start: 801, correlation_time: null, correlation_evidence_id: null,
      }];
      await expect(storeProgressivePolarFit(db, lease, forgedHistory, response)).rejects.toThrow("eligibility");
    }
    await storeProgressivePolarFit(db, lease, request, response);

    if (history) {
      // Reconstruct an immutable model made before this guard. Settlement must
      // not trust its contributor even while the old classification remains.
      const legacy = fittingRequest(lease);
      const legacyResponse = await fitUsingPython(legacy);
      expect(legacyResponse.estimate.contributors).toHaveLength(1);
      const id = analysisContentHash({ source: lease.source.signature, request: legacy, response: legacyResponse });
      await db.execute(sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
        VALUES(${id},${lease.predictionId},${lease.source.signature},
          ${JSON.stringify({ kind: "progressive-fit-replay-manifest-v1", ...legacy })}::jsonb,${JSON.stringify(legacyResponse)}::jsonb)`);
      await db.execute(sql`INSERT INTO progressive_polar_geometry_verifications(model_id,policy_version,source_geometry_compatible)
        VALUES(${id},1,true)`);
      await db.execute(sql`INSERT INTO progressive_polar_model_evidence(model_id,attempt_token,result_attempt_id)
        VALUES(${id},${lease.source.evidence[0].attemptToken}::uuid,${evidence}::uuid)`);
      await db.execute(sql`UPDATE progressive_polar_fit_work SET state='ready',model_id=${id}
        WHERE prediction_id=${lease.predictionId}`);
    }
    const continuation = structuredClone(lease);
    (continuation.source.evidence[0].payload.evidence_artifacts as typeof payload.evidence_artifacts).push({
      kind: "force_coefficients", path: "a1/evidence/openfoam/postProcessing/forceCoeffs1/800/coefficient.dat",
    });
    const continued = buildProgressiveFitRequest(continuation);
    expect(history ? continued.histories[0].observation.eligible : continued.observations[0].eligible).toBe(true);

    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId, proof: executionStopProof(fixture.engineJobId),
    });
    await db.update(simJobs).set({ status: "done", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({
      complete: 0, gaps: 1, retry: 0, waiting: 0,
    });
    expect(await db.execute(sql`SELECT state,error FROM progressive_cfd_units WHERE id=${fixture.leases[0].id}::uuid`))
      .toEqual([{ state: "gap", error: "ambiguous-rans-force-generation" }]);
    expect(await immutable()).toEqual(before);
  }, 120_000);

  it("settles an informative fast anchor without promoting it to accepted CFD", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(60);
    await db
      .update(resultAttempts)
      .set({
        evidencePayload: {
          solver_active_seconds: 60,
          converged: true,
          cl: 0.7,
          cd: 0.025,
          cm: -0.03,
        },
      })
      .where(eq(resultAttempts.id, evidence));
    await fixture.record([evidence]);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "done", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ complete: 0, waiting: 1 });
    const lease = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(lease);
    await storeProgressivePolarFit(
      db,
      lease,
      request,
      await fitUsingPython(request),
    );
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ complete: 1, waiting: 0 });
    const [raw] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.id, evidence));
    expect(raw.validForPolar).toBe(false);
    expect(raw.status).toBe("failed");
    expect(raw.evidencePayload).toMatchObject({
      cl: 0.7,
      solver_active_seconds: 60,
    });
    const [unit] = await db.execute(
      sql`SELECT state, active_seconds FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}`,
    );
    expect(unit).toMatchObject({ state: "complete", active_seconds: 60 });
  }, 120_000);

  it.each([
    ["infrastructure", 30, 1],
    ["infrastructure", 900, 0],
    ["hard_solver", 30, 0],
    ["deterministic_mesh", 30, 0],
  ])(
    "only retries diagnosed infrastructure failures within measured budget (%s, %s)",
    async (failure, duration, retry) => {
      const fixture = await fitFixture();
      const evidence = await fixture.save(duration);
      await db
        .update(resultAttempts)
        .set({
          evidencePayload: {
            solver_active_seconds: duration,
            failure_disposition: failure,
            error: "isolated failed execution",
          },
        })
        .where(eq(resultAttempts.id, evidence));
      await fixture.record([evidence]);
      const lease = (await fixture.acquire())!;
      const request = buildProgressiveFitRequest(lease);
      await storeProgressivePolarFit(
        db,
        lease,
        request,
        await fitUsingPython(request),
      );
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId: fixture.composed.jobId,
        proof: executionStopProof(fixture.engineJobId),
      });
      await db
        .update(simJobs)
        .set({ status: "failed", ingestedAt: new Date() })
        .where(eq(simJobs.id, fixture.composed.jobId));
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject({ retry, complete: 0, waiting: 0 });
      const replacement = await claimProgressiveCfdUnit(db, {
        owner: "bounded-infrastructure-retry",
        leaseSeconds: 120,
      });
      if (retry) {
        expect(replacement).toMatchObject({
          id: fixture.leases[0].id,
          remainingActiveSeconds: 870,
        });
        expect(replacement!.token).not.toBe(fixture.leases[0].token);
        for (const exhausted of [false, true]) {
          if (exhausted)
            await heartbeatProgressiveCfdUnit(db, replacement!, {
              attemptActiveSeconds: replacement!.remainingActiveSeconds,
              leaseSeconds: 120,
            });
          const currentOwnership = () => db.execute(sql`
            SELECT to_jsonb(unit) AS unit, to_jsonb(attempt) AS attempt
            FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
            WHERE unit.id=${replacement!.id} AND attempt.token=${replacement!.token}
          `);
          const beforeReplay = await currentOwnership();
          expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toEqual({
            complete: 0, retry: 0, gaps: 0, cancelled: 0, waiting: 0,
          });
          expect(await currentOwnership()).toEqual(beforeReplay);
        }
      } else expect(replacement).toBeNull();
    },
    120_000,
  );

  it("can acknowledge obsolete execution without resurrecting cancelled campaign work", async () => {
    const fixture = await fitFixture();
    await db
      .update(simCampaigns)
      .set({ status: "cancelled" })
      .where(eq(simCampaigns.id, fixture.campaignId));
    await db
      .update(simJobs)
      .set({ status: "cancelled" })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: {
        ...executionStopProof(fixture.engineJobId),
        fence: "cancel_marker",
      },
    });
    await settleProgressiveCfdExecution(db, fixture.composed.jobId);
    const rows = await db.execute(
      sql`SELECT state FROM progressive_cfd_units WHERE id IN (${sql.join(
        fixture.leases.map((lease) => sql`${lease.id}::uuid`),
        sql`, `,
      )})`,
    );
    expect(rows.every((row) => row.state === "cancelled")).toBe(true);
    expect(
      await claimProgressiveCfdUnit(db, {
        owner: "obsolete-job",
        leaseSeconds: 120,
      }),
    ).toBeNull();
  });
});

describe("bounded progressive numerical recovery", () => {
  it("rotates late precise rhoPimple pages past refused duplicate histories and wraps with exact timestamps", async () => {
    const fixtures = [];
    for (const speed of [166.1951, 177.1952]) {
      const fixture = await cfdEvidenceFixture(speed, 3, [], [0, 1], false, undefined, { chordM: speed / 100 }, 2,
        undefined, undefined, undefined, { historicalTransient: true });
      const evidence = await Promise.all([0, 1].map(alpha => fixture.save(20, "urans", alpha, {
        failure_disposition: "hard_solver", fidelity: "urans_full",
      })));
      await fixture.record(evidence);
      await stopped(fixture);
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({ gaps: 2 });
      fixtures.push(fixture);
    }
    const [head, tail] = fixtures;
    await db.transaction(async transaction => {
      const connection = transaction as unknown as DB;
      // Fan out scheduling rows only, in transaction-local tables. Scientific
      // evidence stays in public unchanged. The extra histories deliberately
      // fail recovery authority; both real jobs retain their exact receipts.
      for (const table of ["sim_jobs", "progressive_cfd_units", "progressive_cfd_attempts", "progressive_cfd_evidence"])
        await connection.execute(sql`CREATE TEMP TABLE ${sql.identifier(table)} ON COMMIT DROP AS SELECT * FROM public.${sql.identifier(table)}`);
      await connection.execute(sql`CREATE TEMP TABLE late_rho_page ON COMMIT DROP AS
        SELECT n,gen_random_uuid() AS job_id FROM generate_series(1,32) n`);
      await connection.execute(sql`CREATE TEMP TABLE late_rho_units ON COMMIT DROP AS
        SELECT page.*,attempt.unit_id AS source_unit,attempt.token AS source_token,
          gen_random_uuid() AS unit_id,gen_random_uuid() AS token
        FROM late_rho_page page CROSS JOIN public.progressive_cfd_attempts attempt
        WHERE attempt.sim_job_id=${head.composed.jobId}::uuid`);
      await connection.execute(sql`INSERT INTO sim_jobs
        SELECT (jsonb_populate_record(NULL::pg_temp.sim_jobs,to_jsonb(job)||jsonb_build_object(
          'id',page.job_id,'updatedAt',timestamptz '2000-01-01 00:00:00.123456+00'+((page.n-1)/2)*interval '1 microsecond',
          'ingestedAt',timestamptz '2000-01-01'))).*
        FROM late_rho_page page CROSS JOIN public.sim_jobs job WHERE job.id=${head.composed.jobId}::uuid`);
      await connection.execute(sql`INSERT INTO progressive_cfd_units
        SELECT (jsonb_populate_record(NULL::pg_temp.progressive_cfd_units,to_jsonb(unit)||jsonb_build_object(
          'id',page.unit_id,'active_seconds',unit.active_budget_seconds))).*
        FROM late_rho_units page JOIN public.progressive_cfd_units unit ON unit.id=page.source_unit`);
      await connection.execute(sql`INSERT INTO progressive_cfd_attempts
        SELECT (jsonb_populate_record(NULL::pg_temp.progressive_cfd_attempts,to_jsonb(attempt)||jsonb_build_object(
          'token',page.token,'unit_id',page.unit_id,'sim_job_id',page.job_id))).*
        FROM late_rho_units page JOIN public.progressive_cfd_attempts attempt ON attempt.token=page.source_token`);
      await connection.execute(sql`INSERT INTO progressive_cfd_evidence
        SELECT (jsonb_populate_record(NULL::pg_temp.progressive_cfd_evidence,to_jsonb(receipt)||jsonb_build_object('attempt_token',page.token))).*
        FROM late_rho_units page JOIN public.progressive_cfd_evidence receipt ON receipt.attempt_token=page.source_token`);
      await connection.execute(sql`UPDATE sim_jobs SET "ingestedAt"=timestamptz '2000-01-01',
        "updatedAt"=CASE WHEN id=${head.composed.jobId}::uuid THEN timestamptz '2000-01-01 00:00:00.123455+00'
          ELSE timestamptz '2000-01-01 00:00:00.123472+00' END
        WHERE id IN (${head.composed.jobId}::uuid,${tail.composed.jobId}::uuid)`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds
        WHERE id IN (${head.leases[0].id}::uuid,${head.leases[1].id}::uuid)`);
      const ordered = await connection.execute(sql`SELECT id,"updatedAt"::text AS stamp FROM sim_jobs
        WHERE id IN (SELECT job_id FROM late_rho_page) OR id IN (${head.composed.jobId}::uuid,${tail.composed.jobId}::uuid)
        ORDER BY "updatedAt",id`);
      expect(ordered).toHaveLength(34);
      expect(ordered[0].id).toBe(head.composed.jobId);
      expect(ordered.at(-1)?.id).toBe(tail.composed.jobId);
      // Every timestamp is in the same millisecond; pairs also share the same
      // microsecond, so both native timestamp precision and the UUID tie matter.
      expect(ordered.every(row => String(row.stamp).includes(".1234"))).toBe(true);
      const pages: string[][] = [];
      const execute = connection.execute.bind(connection);
      const dialect = new PgDialect();
      const observed = vi.spyOn(connection, "execute").mockImplementation((async (query: SQL) => {
        const rows = await execute(query);
        if (dialect.sqlToQuery(query).sql.includes("SELECT DISTINCT job.id"))
          pages.push(rows.map(row => String(row.id)));
        return rows;
      }) as typeof connection.execute);
      const science = () => execute(sql`SELECT raw.*,receipt.evidence_signature FROM public.result_attempts raw
        JOIN public.progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        WHERE raw.sim_job_id IN (${head.composed.jobId}::uuid,${tail.composed.jobId}::uuid) ORDER BY raw.id`);
      const before = await science();
      try {
        expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(0);
        expect(pages).toEqual([ordered.slice(0,32).map(row => row.id)]);
        // A refused oldest job becomes eligible while the next page is due.
        // It must wait for wrap instead of displacing the untouched tail.
        await execute(sql`UPDATE progressive_cfd_units SET active_seconds=20
          WHERE id IN (${head.leases[0].id}::uuid,${head.leases[1].id}::uuid)`);
        expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(2);
        expect(pages[1]).toEqual(ordered.slice(32).map(row => row.id));
        expect(await execute(sql`SELECT DISTINCT parent_job_id FROM progressive_cfd_recovery_plans
          WHERE parent_job_id IN (${head.composed.jobId}::uuid,${tail.composed.jobId}::uuid)`)).toEqual([{ parent_job_id:tail.composed.jobId }]);
        expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(2);
        expect(pages[2]).toEqual(ordered.slice(0,32).map(row => row.id));
        expect(pages.every(page => page.length<=32 && new Set(page).size===page.length)).toBe(true);
        expect(await execute(sql`SELECT parent_job_id,count(*)::int AS count FROM progressive_cfd_recovery_plans
          WHERE parent_job_id IN (${head.composed.jobId}::uuid,${tail.composed.jobId}::uuid)
          GROUP BY parent_job_id ORDER BY parent_job_id`)).toEqual([head,tail].map(fixture => ({ parent_job_id:fixture.composed.jobId,count:2 }))
            .sort((left,right) => left.parent_job_id.localeCompare(right.parent_job_id)));
        expect(await recoverTerminalProgressiveNoEvidenceGaps(connection)).toBe(0);
        expect(await science()).toEqual(before);
      } finally { observed.mockRestore(); }
    });
  }, 120_000);

  it("recovers late precise rhoPimple diagnostics after settlement through maintenance claim and dispatch", async () => {
    const angles = [0, 1, 2, 3, 4, 5, 6, 7];
    const fixture = await cfdEvidenceFixture(
      166.1947,
      3,
      [],
      angles,
      false,
      undefined,
      { chordM: 1.1947 },
      8,
      undefined,
      undefined,
      undefined,
      { historicalTransient: true },
    );
    expect(fixture.composed.request.solver?.flow_solver_family).toBe(
      "rhoPimpleFoam",
    );
    const ids = await Promise.all(
      angles.map((alpha) =>
        fixture.save(20, "urans", alpha, {
          failure_disposition: "hard_solver",
          fidelity: "urans_full",
        }),
      ),
    );
    await fixture.record(ids);
    await stopped(fixture);
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ retry: 0, gaps: 8 });
    await db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp()-interval '6 minutes'
      WHERE id=${fixture.composed.jobId}::uuid`);
    await db.execute(sql`UPDATE progressive_work SET state='gap',error='precise evidence remains unresolved',completed_at=clock_timestamp()
      WHERE id=${fixture.leases[0].workId}::uuid`);
    const history = () =>
      db.execute(sql`SELECT raw.*, evidence.evidence_signature
      FROM result_attempts raw JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      WHERE raw.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY raw.id`);
    const before = await history();
    await expect(
      recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
    ).rejects.toThrow("settled progressive CFD execution scope");
    const concurrent = await Promise.all([
      recoverTerminalProgressiveNoEvidenceGaps(db),
      recoverTerminalProgressiveNoEvidenceGaps(db),
    ]);
    expect(concurrent.reduce((sum, count) => sum + count, 0)).toBe(8);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const plans =
      await db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans
      WHERE parent_job_id=${fixture.composed.jobId}::uuid ORDER BY unit_id`);
    expect(plans).toHaveLength(8);
    for (const plan of plans)
      expect(plan).toMatchObject({
        ordinal: 1,
        reason: "hard_solver",
        scope: "targeted",
        diagnostic_attempt_id: expect.any(String),
        recipe: {
          uransFidelity: "full",
          selection: {
            solver: "rhoPimpleFoam",
            reason: "bounded_hard_solver_recovery",
          },
        },
      });
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "late-precise-diagnostic-recovery",
      leaseSeconds: 120,
      maximumUnits: 8,
      solverBudgetVersion: 2,
      allowedSolverFamilies: ["rhoPimpleFoam"],
    });
    expect(leases.map((lease) => lease.alpha)).toEqual(angles);
    for (const lease of leases)
      expect(lease).toMatchObject({
        recoveryPlanId: expect.any(String),
        recoveryParentJobId: fixture.composed.jobId,
        remainingActiveSeconds: 43_180,
      });
    const dispatched = await composeRecovery(leases);
    expect(dispatched.request.aoa.angles).toEqual(angles);
    expect(dispatched.request.solver).toMatchObject({
      flow_solver_family: "rhoPimpleFoam",
      force_transient: true,
      urans_fidelity: "full",
      momentum_scheme: "upwind",
      transient_max_courant: 0.2,
    });
    expect(dispatched.request.mesh).toEqual(fixture.composed.request.mesh);
    for (const key of [
      "airfoil",
      "speeds",
      "chord_lengths",
      "fluid",
      "flow_state",
      "roughness",
    ] as const)
      expect(dispatched.request[key]).toEqual(fixture.composed.request[key]);
    const solverId = randomUUID();
    const promiseId = randomUUID();
    const [admission] = await db
      .select({ enabled: sweeperState.enabled })
      .from(sweeperState)
      .where(eq(sweeperState.id, 1));
    try {
      await db.execute(sql`INSERT INTO registered_remote_solvers
        (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
        VALUES (${solverId}::uuid,${randomUUID()},'late precise recovery worker',96,96,96)`);
      await db.execute(sql`INSERT INTO sync_sweep_promises
        (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        SELECT ${promiseId}::uuid,${solverId}::uuid,airfoil_id,simulation_preset_revision_id,8,clock_timestamp()+interval '1 hour'
        FROM sim_jobs WHERE id=${dispatched.jobId}::uuid`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
        SELECT ${promiseId}::uuid,airfoil_id,simulation_preset_revision_id,aoa_deg FROM results WHERE sim_job_id=${dispatched.jobId}::uuid`);
      await db
        .update(sweeperState)
        .set({ enabled: true })
        .where(eq(sweeperState.id, 1));
      const { envelope } = await bindProgressiveRemoteDispatch(db, {
        simJobId: dispatched.jobId,
        solverId,
        promiseId,
      });
      expect(envelope.request).toEqual(dispatched.request);
      expect(envelope.scope.tokens).toEqual(leases.map((lease) => lease.token));
      expect(
        await db.execute(sql`SELECT sim_job_id,solver_id,promise_id FROM progressive_remote_dispatches
        WHERE sim_job_id=${dispatched.jobId}::uuid`),
      ).toEqual([
        {
          sim_job_id: dispatched.jobId,
          solver_id: solverId,
          promise_id: promiseId,
        },
      ]);
    } finally {
      await db
        .update(sweeperState)
        .set({ enabled: admission.enabled })
        .where(eq(sweeperState.id, 1));
      await db.execute(
        sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${dispatched.jobId}::uuid`,
      );
      await db.execute(
        sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`,
      );
      await db.execute(
        sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`,
      );
    }
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    expect(await history()).toEqual(before);
    expect(
      await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_recovery_claims
      WHERE recovery_plan_id IN (SELECT id FROM progressive_cfd_recovery_plans
        WHERE parent_job_id=${fixture.composed.jobId}::uuid)`),
    ).toEqual([{ count: 8 }]);
  }, 120_000);

  it("keeps late precise rhoPimple recovery scoped to eligible authentic unowned attempts", async () => {
    const fixture = await cfdEvidenceFixture(
      166.1948,
      3,
      [],
      [0, 1],
      false,
      undefined,
      { chordM: 1.1948 },
      2,
      undefined,
      undefined,
      undefined,
      { historicalTransient: true },
    );
    const ids = await Promise.all(
      [0, 1].map((alpha) =>
        fixture.save(20, "urans", alpha, {
          failure_disposition: "hard_solver",
          fidelity: "urans_full",
        }),
      ),
    );
    await fixture.record(ids);
    await stopped(fixture);
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ gaps: 2 });
    await db.execute(sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp()-interval '6 minutes'
      WHERE id=${fixture.composed.jobId}::uuid`);
    const unit = fixture.leases[0];
    const rawId = ids[0];
    const protectedRows = async (connection: DB) => ({
      scientific:
        await connection.execute(sql`SELECT raw.*,to_jsonb(cell.*) AS cell
        FROM result_attempts raw JOIN results cell ON cell.id=raw.result_id
        WHERE raw.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY raw.id`),
      attempts: await connection.execute(
        sql`SELECT * FROM progressive_cfd_attempts WHERE sim_job_id=${fixture.composed.jobId}::uuid ORDER BY token`,
      ),
      receipts:
        await connection.execute(sql`SELECT receipt.* FROM progressive_cfd_evidence receipt
        JOIN result_attempts raw ON raw.id=receipt.result_attempt_id WHERE raw.sim_job_id=${fixture.composed.jobId}::uuid ORDER BY raw.id`),
      stopped: await connection.execute(
        sql`SELECT * FROM progressive_cfd_execution_stops WHERE sim_job_id=${fixture.composed.jobId}::uuid`,
      ),
      reviews:
        await connection.execute(sql`SELECT * FROM result_review_verdicts WHERE result_id IN
        (SELECT result_id FROM result_attempts WHERE sim_job_id=${fixture.composed.jobId}::uuid) ORDER BY id`),
      classifications:
        await connection.execute(sql`SELECT * FROM result_classifications WHERE result_attempt_id IN
        (SELECT id FROM result_attempts WHERE sim_job_id=${fixture.composed.jobId}::uuid) ORDER BY id`),
    });
    async function guard(
      label: string,
      change: (connection: DB) => Promise<unknown>,
      recovered = 1,
    ) {
      const rollback = new Error(`restore late diagnostic guard: ${label}`);
      await expect(
        db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          await change(connection);
          const before = await protectedRows(connection);
          const [held] = await connection.execute(
            sql`SELECT * FROM progressive_cfd_units WHERE id=${unit.id}::uuid`,
          );
          expect(
            await recoverTerminalProgressiveNoEvidenceGaps(connection),
            label,
          ).toBe(recovered);
          expect(await protectedRows(connection), label).toEqual(before);
          expect(
            await connection.execute(
              sql`SELECT * FROM progressive_cfd_units WHERE id=${unit.id}::uuid`,
            ),
            label,
          ).toEqual([held]);
          expect(
            await recoverTerminalProgressiveNoEvidenceGaps(connection),
            label,
          ).toBe(0);
          throw rollback;
        }),
      ).rejects.toBe(rollback);
    }
    await guard("active owner", (connection) =>
      connection.execute(sql`UPDATE progressive_cfd_units
      SET state='leased',lease_token=${randomUUID()}::uuid,lease_owner='another-owner',lease_until=clock_timestamp()+interval '1 minute'
      WHERE id=${unit.id}::uuid`),
    );
    await guard("newer attempt", (connection) =>
      connection.execute(sql`INSERT INTO progressive_cfd_attempts
      (token,unit_id,owner,execution_recipe_id,started_at,lease_until,outcome,finished_at)
      SELECT ${randomUUID()}::uuid,unit_id,owner,execution_recipe_id,started_at+interval '1 second',
        lease_until+interval '1 second','failed',clock_timestamp() FROM progressive_cfd_attempts WHERE token=${unit.token}::uuid`),
    );
    await guard("accepted classification", (connection) =>
      connection.execute(sql`INSERT INTO result_classifications
      (result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,classifier_version,state,reasons)
      SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,'late-diagnostic-guard','accepted','{}'
      FROM result_attempts WHERE id=${rawId}::uuid`),
    );
    for (const verdict of ["exclude", "defer"])
      await guard(`review ${verdict}`, (connection) =>
        connection.execute(sql`
      INSERT INTO result_review_verdicts(result_id,verdict,reviewer)
      SELECT result_id,${verdict},'late-diagnostic-guard' FROM result_attempts WHERE id=${rawId}::uuid`),
      );
    await guard("spent budget", (connection) =>
      connection.execute(
        sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${unit.id}::uuid`,
      ),
    );
    await guard("attempt ceiling", (connection) =>
      connection.execute(
        sql`UPDATE progressive_cfd_units SET attempts=3 WHERE id=${unit.id}::uuid`,
      ),
    );
    await guard("retry delay", (connection) =>
      connection.execute(
        sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${unit.id}::uuid`,
      ),
    );
    await expect(
      db.execute(
        sql`UPDATE progressive_cfd_units SET policy_version='obsolete-policy' WHERE id=${unit.id}::uuid`,
      ),
    ).rejects.toThrow("CFD unit scope and numerical recipe are immutable");
    await guard(
      "unfinished FAST target",
      (connection) =>
        connection.execute(sql`UPDATE progressive_cfd_units SET state='pending'
      WHERE work_id IN (SELECT id FROM progressive_work WHERE generation_id=${unit.generationId}::uuid AND stage=2)`),
      0,
    );
    for (const claimed of [false, true])
      await guard(`existing plan claimed=${claimed}`, async (connection) => {
        const [plan] =
          await connection.execute(sql`INSERT INTO progressive_cfd_recovery_plans
        (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
        SELECT ${unit.id}::uuid,1,${unit.token}::uuid,${fixture.composed.jobId}::uuid,raw.id,receipt.evidence_signature,
          'targeted','hard_solver',${JSON.stringify(progressiveUnsteadyRecipe({ ...unit.recipe, selection: { ...(unit.recipe.selection as Record<string, unknown>), solver: "rhoPimpleFoam" } }, "hard_solver"))}::jsonb
        FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        WHERE raw.id=${rawId}::uuid RETURNING id`);
        if (claimed)
          await connection.execute(
            sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id) VALUES (${unit.token}::uuid,${plan.id})`,
          );
      });
    await guard(
      "missing stop",
      (connection) =>
        connection.execute(
          sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${fixture.composed.jobId}::uuid`,
        ),
      0,
    );
    await guard(
      "missing ingestion",
      (connection) =>
        connection.execute(
          sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${fixture.composed.jobId}::uuid`,
        ),
      0,
    );
    await guard(
      "active ingestion",
      (connection) =>
        connection.execute(sql`UPDATE sim_jobs SET ingest_lease_token=${randomUUID()}::uuid,
      ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${fixture.composed.jobId}::uuid`),
      0,
    );
    await guard(
      "foreign execution",
      (connection) =>
        connection.execute(
          sql`UPDATE sim_jobs SET engine_job_id=${randomUUID()} WHERE id=${fixture.composed.jobId}::uuid`,
        ),
      0,
    );
    await guard(
      "changed scope",
      (connection) =>
        connection.execute(sql`UPDATE sim_jobs SET request_payload=jsonb_set(request_payload,
      '{progressive,epochId}',to_jsonb(${randomUUID()}::text)) WHERE id=${fixture.composed.jobId}::uuid`),
      0,
    );
    await guard(
      "obsolete generation",
      (connection) =>
        connection.execute(
          sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${unit.generationId}::uuid`,
        ),
      0,
    );
    await guard(
      "changed stop digest",
      async (connection) => {
        const [stop] = await connection.execute(
          sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${fixture.composed.jobId}::uuid RETURNING *`,
        );
        await connection.execute(sql`INSERT INTO progressive_cfd_execution_stops SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_execution_stops,
        ${JSON.stringify({ ...stop, proof_signature: "0".repeat(64) })}::jsonb)`);
      },
      0,
    );
    await guard(
      "changed evidence digest",
      async (connection) => {
        const [receipt] = await connection.execute(
          sql`DELETE FROM progressive_cfd_evidence WHERE result_attempt_id=${rawId}::uuid RETURNING *`,
        );
        await connection.execute(sql`INSERT INTO progressive_cfd_evidence SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_evidence,
        ${JSON.stringify({ ...receipt, evidence_signature: "0".repeat(64) })}::jsonb)`);
      },
      0,
    );
    expect(
      await db.execute(
        sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${fixture.composed.jobId}::uuid`,
      ),
    ).toEqual([]);
  }, 120_000);

  it.each(["infrastructure", "deterministic_mesh", "material_domain"])(
    "does not admit late precise rhoPimple %s diagnostics as hard-solver recovery",
    async (disposition) => {
      const fixture = await cfdEvidenceFixture(
        166.1949,
        3,
        [],
        [0],
        false,
        undefined,
        { chordM: 1.1949 },
        1,
        undefined,
        undefined,
        undefined,
        { historicalTransient: true },
      );
      const id = await fixture.save(20, "urans", 0, {
        failure_disposition: disposition,
        fidelity: "urans_full",
      });
      await fixture.record([id]);
      await stopped(fixture);
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject(
        disposition === "infrastructure"
          ? { retry: 1, gaps: 0 }
          : { retry: 0, gaps: 1 },
      );
      await db.execute(
        sql`UPDATE sim_jobs SET "ingestedAt"=clock_timestamp()-interval '6 minutes' WHERE id=${fixture.composed.jobId}::uuid`,
      );
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      expect(
        await db.execute(
          sql`SELECT * FROM progressive_cfd_recovery_plans WHERE parent_job_id=${fixture.composed.jobId}::uuid`,
        ),
      ).toEqual([]);
      expect(
        await db.execute(
          sql`SELECT state,active_seconds FROM progressive_cfd_units WHERE id=${fixture.leases[0].id}::uuid`,
        ),
      ).toEqual([
        {
          state: disposition === "infrastructure" ? "pending" : "gap",
          active_seconds: 20,
        },
      ]);
      expect(
        await db.select().from(resultAttempts).where(eq(resultAttempts.id, id)),
      ).toMatchObject([{ status: "failed", validForPolar: false }]);
    },
    120_000,
  );

  async function withFreshDiagnosticExecution(
    speed: number,
    angles: number[],
    verify: (envelope: Awaited<ReturnType<typeof bindProgressiveRemoteDispatch>>["envelope"]) => Promise<void>,
  ) {
    const fixture = await cfdEvidenceFixture(speed, 2, [], angles, false, undefined, { chordM: 1.19402 }, angles.length, true);
    expect(fixture.leases.map((unit) => unit.alpha).sort((a, b) => a - b)).toEqual(angles);
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
    const [admission] = await db.select({ enabled: sweeperState.enabled }).from(sweeperState).where(eq(sweeperState.id, 1));
    const solverId = randomUUID();
    const promiseId = randomUUID();
    try {
      await db.execute(sql`INSERT INTO registered_remote_solvers
        (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
        VALUES (${solverId}::uuid,${randomUUID()},'isolated diagnostic recovery worker',96,96,96)`);
      await db.update(sweeperState).set({ enabled: true }).where(eq(sweeperState.id, 1));
      await db.execute(sql`INSERT INTO sync_sweep_promises
        (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES (${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid,${angles.length},clock_timestamp()+interval '1 hour')`);
      for (const alpha of angles) await db.execute(sql`INSERT INTO sync_sweep_promise_points
        (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
        VALUES (${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${alpha})`);
      const { envelope } = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
      expect(envelope.request.solver?.rans_failure_policy).toBe("abort_for_precalc");
      expect(await db.execute(sql`SELECT sequence FROM progressive_remote_reports WHERE sim_job_id=${job.id}::uuid`)).toHaveLength(0);
      await verify(envelope);
    } finally {
      await db.update(sweeperState).set({ enabled: admission.enabled }).where(eq(sweeperState.id, 1));
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${job.id}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
    }
  }

  it.each([
    { angles: [-4, 4], triggerAoaDeg: 4, earlyState: null, speed: 34.1941 },
    { angles: [-4, 4], triggerAoaDeg: 4, earlyState: "gap" as const, speed: 34.1942 },
    { angles: [-5, 0], triggerAoaDeg: 0, earlyState: "gap" as const, speed: 34.1943 },
    { angles: [0, 9], triggerAoaDeg: 0, earlyState: "pending" as const, speed: 34.1944 },
    { angles: [-5, 5], triggerAoaDeg: 5, earlyState: "gap" as const, speed: 34.1945 },
  ])("recovers an all-diagnostic original sweep at $triggerAoaDeg degrees after early settlement $earlyState", async ({ angles, triggerAoaDeg, earlyState, speed }) => {
    const { verifyDiagnosticOnlyPromotionRecovery } = await import("./progressive-stopped-failed-delivery-fixture");
    await withFreshDiagnosticExecution(speed, angles, (envelope) =>
      verifyDiagnosticOnlyPromotionRecovery(db, envelope, triggerAoaDeg, earlyState));
  }, 240_000);

  it.each(["inline","jsonl","shared-result-v1"] as const)("recovers an authenticated mixed RANS promotion from a fresh stage-2 execution (archived=%s)", async (format) => {
    const { verifyDiagnosticMixedPromotionRecovery } = await import("./progressive-stopped-failed-delivery-fixture");
    await withFreshDiagnosticExecution(format==="shared-result-v1"?34.19462:format==="jsonl"?34.19461:34.1946, [0, 1], (envelope) =>
      verifyDiagnosticMixedPromotionRecovery(db, envelope, { archivedEarlyReport:format!=="inline",sharedAnchors:format==="shared-result-v1" }));
  }, 240_000);

  it("composes a sequential stage-2 marched multi-AoA remote execution", async () => {
    vi.stubEnv("SWEEPER_PROGRESSIVE_FAST_SOLVER_PROCESSES", "2");
    vi.stubEnv("SWEEPER_PROGRESSIVE_FAST_CASE_CONCURRENCY", "2");
    const angles = [0, 2];
    const solverId = randomUUID();
    const promiseId = randomUUID();
    let jobId: string | null = null;
    let admissionEnabled: boolean | null = null;
    let poolId: string | null = null;
    let poolEnabled: boolean | null = null;
    try {
      const fixture = await cfdEvidenceFixture(
        500.1947,
        2,
        [],
        angles,
        false,
        undefined,
        { chordM: 1.19403 },
        angles.length,
        true,
        false,
        4,
      );
      expect(fixture.leases.map((lease) => lease.alpha).sort((a, b) => a - b)).toEqual(
        angles,
      );
      const [job] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, fixture.composed.jobId));
      jobId = job.id;
      const [admission] = await db
        .select({ enabled: sweeperState.enabled })
        .from(sweeperState)
        .where(eq(sweeperState.id, 1));
      admissionEnabled = admission.enabled;
      const [pool] = await db
        .select({ id: solverExecutionPools.id, enabled: solverExecutionPools.enabled })
        .from(solverExecutionPools)
        .where(eq(solverExecutionPools.solverImplementationId, fixture.execution.revision.solverImplementationId))
        .limit(1);
      poolId = pool.id;
      poolEnabled = pool.enabled;
      await db
        .update(solverExecutionPools)
        .set({ enabled: true })
        .where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`
        INSERT INTO registered_remote_solvers
          (id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises)
        VALUES
          (${solverId}::uuid, ${randomUUID()}, 'isolated marched worker', 4, 4, 8)
      `);
      await db.update(sweeperState).set({ enabled: true }).where(eq(sweeperState.id, 1));
      await db.execute(sql`
        INSERT INTO sync_sweep_promises
          (id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES
          (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
           ${job.simulationPresetRevisionId}::uuid, ${angles.length},
           clock_timestamp() + interval '1 hour')
      `);
      for (const alpha of angles)
        await db.execute(sql`
          INSERT INTO sync_sweep_promise_points
            (promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
          VALUES
            (${promiseId}::uuid, ${job.airfoilId}::uuid,
             ${job.simulationPresetRevisionId}::uuid, ${alpha})
        `);

      const { envelope } = await bindProgressiveRemoteDispatch(db, {
        simJobId: job.id,
        solverId,
        promiseId,
      });
      expect(envelope.request.aoa?.angles).toEqual(angles);
      expect(envelope.request.solver).toMatchObject({
        force_transient: true,
        urans_fidelity: "precalc",
        warm_start: true,
      });
      expect(envelope.request.resources).toMatchObject({
        case_concurrency: 1,
        solver_processes: 2,
        cpu_budget: 2,
      });
      expect(envelope.scope.units).toHaveLength(angles.length);
      const [dispatch] = await db.execute(sql`
        SELECT cpu_slots FROM progressive_remote_dispatches
        WHERE sim_job_id = ${job.id}::uuid
      `);
      expect(dispatch.cpu_slots).toBe(2);

      await verifyProgressiveWorkerJobMirror(
        db,
        envelope,
        executionStopProof,
        "timeout",
        false,
        2,
      );
    } finally {
      if (admissionEnabled != null)
        await db.update(sweeperState).set({ enabled: admissionEnabled }).where(eq(sweeperState.id, 1));
      if (poolId != null && poolEnabled != null)
        await db.update(solverExecutionPools).set({ enabled: poolEnabled }).where(eq(solverExecutionPools.id, poolId));
      if (jobId)
        await db.execute(sql`
          DELETE FROM progressive_remote_dispatches
          WHERE sim_job_id = ${jobId}::uuid
        `);
      await db.execute(sql`
        DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid
      `);
      await db.execute(sql`
        DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid
      `);
      vi.unstubAllEnvs();
    }
  }, 240_000);

  async function composeRecovery(
    leases: Awaited<ReturnType<typeof claimProgressiveCfdBatch>>,
  ) {
    const execution = await materializeProgressiveCfdExecution(db, leases[0]);
    const [pool] = await db
      .select()
      .from(solverExecutionPools)
      .where(
        eq(
          solverExecutionPools.solverImplementationId,
          execution.revision.solverImplementationId,
        ),
      )
      .limit(1);
    await db
      .update(solverExecutionPools)
      .set({ enabled: true })
      .where(eq(solverExecutionPools.id, pool.id));
    await db
      .update(sweeperState)
      .set({ enabled: true })
      .where(eq(sweeperState.id, 1));
    try {
      return await composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      });
    } finally {
      await db
        .update(solverExecutionPools)
        .set({ enabled: pool.enabled })
        .where(eq(solverExecutionPools.id, pool.id));
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
    }
  }

  it("reclaims the same immutable recovery plan after a never-started cancellation", async () => {
    const fixture = await cfdEvidenceFixture(33.719, 2, [], [0]);
    const evidence = await fixture.save(70, "rans", 0, {
      failure_disposition: "hard_solver",
    });
    await fixture.record([evidence]);
    await stopped(fixture);
    expect(
      await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
    ).toBe(1);
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ retry: 1 });
    const planned = await claimProgressiveCfdBatch(db, {
      owner: "unstarted-recovery-plan",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
    });
    expect(planned).toHaveLength(1);
    expect(planned[0].recoveryPlanId).toBeTruthy();
    const [originalPlan] = await db.execute(sql`
      SELECT * FROM progressive_cfd_recovery_plans WHERE id = ${planned[0].recoveryPlanId}
    `);
    const [originalClaim] = await db.execute(sql`
      SELECT * FROM progressive_cfd_recovery_claims WHERE attempt_token = ${planned[0].token}
    `);
    async function cancelBeforeStarting(leases: typeof planned) {
      const job = await composeRecovery(leases);
      expect(
        await claimSimJobCancellation(
          db,
          job.jobId,
          "isolated recovery maintenance",
        ),
      ).toMatchObject({ kind: "cancelled" });
      await db
        .update(simJobs)
        .set({
          engineJobId: job.request.execution_id!,
          ingestedAt: new Date(),
        })
        .where(eq(simJobs.id, job.jobId));
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId: job.jobId,
        proof: {
          ...executionStopProof(job.request.execution_id!),
          fence: "cancel_marker",
          ownership_basis: "never_started_cancellation_fence",
        },
      });
      return settleProgressiveCfdExecution(db, job.jobId);
    }
    expect(await cancelBeforeStarting(planned)).toMatchObject({ retry: 1 });
    const concurrent = await Promise.all(
      ["first", "second"].map((owner) =>
        claimProgressiveCfdBatch(db, {
          owner: `recovery-retry-${owner}`,
          leaseSeconds: 120,
          solverBudgetVersion: 2,
        }),
      ),
    );
    const retried = concurrent.flat();
    expect(retried).toHaveLength(1);
    expect(retried[0]).toMatchObject({
      id: planned[0].id,
      recoveryPlanId: planned[0].recoveryPlanId,
      recoveryParentJobId: fixture.composed.jobId,
      recipe: planned[0].recipe,
      remainingActiveSeconds: 830,
    });
    expect(retried[0].token).not.toBe(planned[0].token);
    const claims = await db.execute(sql`
      SELECT * FROM progressive_cfd_recovery_claims WHERE recovery_plan_id = ${planned[0].recoveryPlanId}
    `);
    expect(claims).toHaveLength(2);
    expect(claims).toContainEqual(originalClaim);
    expect(
      await db.execute(
        sql`SELECT * FROM progressive_cfd_recovery_plans WHERE id = ${planned[0].recoveryPlanId}`,
      ),
    ).toEqual([originalPlan]);
    await expect(
      db.execute(sql`UPDATE progressive_cfd_recovery_claims SET recovery_plan_id = recovery_plan_id
      WHERE attempt_token = ${planned[0].token}`),
    ).rejects.toThrow();
    await expect(
      db.execute(sql`INSERT INTO progressive_cfd_recovery_claims(attempt_token,recovery_plan_id)
      VALUES(${retried[0].token},${retried[0].recoveryPlanId})`),
    ).rejects.toThrow();
    expect(await cancelBeforeStarting(retried)).toMatchObject({
      retry: 0,
      gaps: 1,
    });
    expect(await claimCfd()).toBeNull();
    const [unit] = await db.execute(sql`
      SELECT attempts,active_seconds,active_budget_seconds FROM progressive_cfd_units WHERE id = ${planned[0].id}
    `);
    expect(unit).toEqual({
      attempts: 3,
      active_seconds: 70,
      active_budget_seconds: 900,
    });
    const retained = await db.execute(sql`
      SELECT evidence.result_attempt_id FROM progressive_cfd_evidence evidence
      JOIN progressive_cfd_attempts attempt ON attempt.token = evidence.attempt_token WHERE attempt.unit_id = ${planned[0].id}
    `);
    expect(retained).toEqual([{ result_attempt_id: evidence }]);
  }, 120_000);

  it("caps repeated never-started submissions independently of physical attempts", async () => {
    const scope = await fitFixture();
    expect(
      await claimSimJobCancellation(
        db,
        scope.composed.jobId,
        "isolated maintenance stop",
      ),
    ).toMatchObject({ kind: "cancelled" });
    await db
      .update(simJobs)
      .set({ status: "cancelled", ingestedAt: new Date() })
      .where(eq(simJobs.id, scope.composed.jobId));
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: scope.composed.jobId,
      proof: {
        ...executionStopProof(scope.engineJobId),
        fence: "cancel_marker",
        ownership_basis: "never_started_cancellation_fence",
      },
    });
    expect(
      await settleProgressiveCfdExecution(db, scope.composed.jobId),
    ).toMatchObject({ retry: scope.leases.length });
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "second-unstarted-submission",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
    });
    expect(leases).toHaveLength(scope.leases.length);
    const next = await composeRecovery(leases);
    await db
      .update(simJobs)
      .set({
        engineJobId: next.request.execution_id!,
        status: "cancelled",
        ingestedAt: new Date(),
      })
      .where(eq(simJobs.id, next.jobId));
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: next.jobId,
      proof: {
        ...executionStopProof(next.request.execution_id!),
        fence: "cancel_marker",
        ownership_basis: "never_started_cancellation_fence",
      },
    });
    expect(await settleProgressiveCfdExecution(db, next.jobId)).toMatchObject({
      retry: 0,
      gaps: leases.length,
    });
    expect(await claimCfd()).toBeNull();
    const attempts =
      await db.execute(sql`SELECT active_seconds,outcome FROM progressive_cfd_attempts
      WHERE sim_job_id IN (${scope.composed.jobId},${next.jobId})`);
    expect(attempts).toHaveLength(2 * leases.length);
    expect(
      attempts.every(
        (attempt) =>
          attempt.active_seconds === 0 && attempt.outcome === "cancelled",
      ),
    ).toBe(true);
  }, 120_000);

  async function stopped(
    fixture: Awaited<ReturnType<typeof cfdEvidenceFixture>>,
  ) {
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ status: "failed", ingestedAt: new Date() })
      .where(eq(simJobs.id, fixture.composed.jobId));
  }

  it.each([0, 5])(
    "conserves the exact original sweep after a hard RANS failure at %s degrees",
    async (triggerAlpha) => {
      const angles = [-2, 0, 5, 8];
      const fixture = await cfdEvidenceFixture(32.619, 3, [42.619], angles, false, undefined, {}, undefined, false, true);
      const originals = fixture.leases.map((lease) =>
        structuredClone(lease.recipe),
      );
      const attemptedAoas = triggerAlpha === 0 ? [0] : [0, 5];
      const ids = [];
      for (const alpha of attemptedAoas) {
        const evidence = await fixture.save(
          12,
          "rans",
          alpha,
          alpha === triggerAlpha
            ? { failure_disposition: "hard_solver" }
            : { converged: true },
        );
        ids.push(evidence);
        if (alpha !== triggerAlpha) {
          await db
            .update(resultAttempts)
            .set({ status: "done", validForPolar: true })
            .where(eq(resultAttempts.id, evidence));
          await db.execute(sql`
          INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
            aoa_deg, classifier_version, state, reasons)
          SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-recovery-test', 'accepted', '{}'
          FROM result_attempts WHERE id = ${evidence}
        `);
        }
      }
      await fixture.record(ids);
      const promotion = {
        revisionId: fixture.execution.revision.id,
        triggerResultAttemptId: ids.at(-1)!,
        triggerAoaDeg: triggerAlpha,
        attemptedAoas,
        intentionallyOmittedAoas: angles.filter(
          (alpha) => !attemptedAoas.includes(alpha),
        ),
      };
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId, [
          promotion,
        ]),
      ).rejects.toThrow("physically stopped");
      await stopped(fixture);
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId, [
          promotion,
        ]),
      ).resolves.toBe(4);
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId, [
          promotion,
        ]),
      ).resolves.toBe(0);
      const plans = await db.execute(sql`
      SELECT plan.*, unit.recipe AS original_recipe FROM progressive_cfd_recovery_plans plan
      JOIN progressive_cfd_units unit ON unit.id = plan.unit_id WHERE plan.parent_job_id = ${fixture.composed.jobId}
      ORDER BY unit.aoa_deg
    `);
      expect(plans).toHaveLength(4);
      for (const [index, plan] of plans.entries()) {
        expect(plan.original_recipe).toEqual(originals[index]);
        expect(plan).toMatchObject({
          scope: "original_sweep",
          diagnostic_attempt_id: ids.at(-1),
          diagnostic_point_content_signature: null,
        });
        expect(plan.recipe).toMatchObject({
          mesh: originals[index].mesh,
          selection: { solver: "rhoPimpleFoam", pressureKind: "absolute" },
        });
      }
      await expect(
        db.execute(
          sql`UPDATE progressive_cfd_recovery_plans SET reason = 'needs_urans' WHERE id = ${plans[0].id}`,
        ),
      ).rejects.toThrow();
      for (const scenario of ["neither", "both", "missing-receipt", "diagnostic-targeted"]) {
        const invalid = { ...plans[0],
          diagnostic_attempt_id: scenario === "both" ? ids.at(-1) : null,
          diagnostic_point_content_signature: scenario === "neither" ? null : "0".repeat(64),
          ...(scenario === "diagnostic-targeted" ? { scope: "targeted" } : {}),
        };
        await expect(db.transaction(async (transaction) => {
          await transaction.execute(sql`DELETE FROM progressive_cfd_recovery_plans WHERE id=${plans[0].id}::uuid`);
          await transaction.execute(sql`INSERT INTO progressive_cfd_recovery_plans
            SELECT * FROM jsonb_populate_record(NULL::progressive_cfd_recovery_plans,${JSON.stringify(invalid)}::jsonb)`);
        })).rejects.toThrow(scenario === "missing-receipt" ? "progressive_cfd_recovery_plans_diagnostic_source_fk"
          : scenario === "diagnostic-targeted" ? "progressive_cfd_recovery_plans_diagnostic_receipt_check"
          : "progressive_cfd_recovery_plans_diagnostic_source_check");
      }
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject({ retry: 4, complete: 0, gaps: 0 });
      const replacements = await claimProgressiveCfdBatch(db, {
        owner: "bounded-numerical-recovery",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
        allowedSolverFamilies: ["rhoPimpleFoam"],
      });
      expect(replacements.map((lease) => lease.alpha)).toEqual(angles);
      expect(
        replacements.every(
          (lease) =>
            lease.recoveryParentJobId === fixture.composed.jobId &&
            lease.recoveryPlanId,
        ),
      ).toBe(true);
      for (const lease of replacements)
        expect(lease.remainingActiveSeconds).toBe(
          43_200 - (attemptedAoas.includes(lease.alpha) ? 12 : 0),
        );
      const recovered = await materializeProgressiveCfdExecution(
        db,
        replacements[0],
      );
      expect(recovered.snapshot.solver.flowSolverFamily).toBe("rhoPimpleFoam");
      expect(recovered.snapshot.mesh).toEqual(fixture.execution.snapshot.mesh);
      await expect(
        materializeProgressiveCfdExecution(db, {
          ...replacements[0],
          recoveryPlanId: randomUUID(),
        }),
      ).rejects.toThrow("sealed scope");
      const [remaining] = await db.execute(sql`
      SELECT count(*)::int AS count FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_units unit ON unit.id = plan.unit_id
      WHERE unit.work_id <> ${fixture.leases[0].workId}
    `);
      expect(remaining.count).toBe(0);
      const retained = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simJobId, fixture.composed.jobId));
      expect(retained).toHaveLength(attemptedAoas.length);
    },
    120_000,
  );

  it.each([false, true])(
    "verifies only accepted preliminary sweep recovery within the original time allocation (cancel first=%s)",
    async (cancelFirst) => {
      const fixture = await cfdEvidenceFixture(33.119, 3, [], [0, 5], false, undefined, {}, undefined, false, true);
      const failure = await fixture.save(10, "rans", 5, {
        failure_disposition: "hard_solver",
      });
      const acceptedRans = await fixture.save(10, "rans", 0, {
        converged: true,
      });
      await db
        .update(resultAttempts)
        .set({ status: "done", validForPolar: true })
        .where(eq(resultAttempts.id, acceptedRans));
      await db.execute(sql`
      UPDATE results SET current_result_attempt_id = ${acceptedRans} WHERE id = (SELECT result_id FROM result_attempts WHERE id = ${acceptedRans})
    `);
      await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
        aoa_deg, classifier_version, regime, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-recovery-test', regime, 'accepted', '{}'
      FROM result_attempts WHERE id = ${acceptedRans}
    `);
      await db.execute(sql`
      INSERT INTO result_classifications(result_id, airfoil_id, simulation_preset_revision_id,
        aoa_deg, classifier_version, regime, state, reasons)
      SELECT result_id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-recovery-test', regime, 'accepted', '{}'
      FROM result_attempts WHERE id = ${acceptedRans}
    `);
      await fixture.record([acceptedRans, failure]);
      await stopped(fixture);
      await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId, [
        {
          revisionId: fixture.execution.revision.id,
          triggerResultAttemptId: failure,
          triggerAoaDeg: 5,
          attemptedAoas: [0, 5],
          intentionallyOmittedAoas: [],
        },
      ]);
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject({ retry: 2 });
      const preliminaryLeases = await claimProgressiveCfdBatch(db, {
        owner: "preliminary-recovery",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      const preliminary = await composeRecovery(preliminaryLeases);
      expect(preliminary.request.solver).toMatchObject({
        flow_solver_family: "rhoPimpleFoam",
        urans_fidelity: "precalc",
        warm_start: true,
      });
      expect(preliminary.request.aoa.angles).toEqual([0, 5]);
      expect(preliminary.request.urans_precalc_mesh).toEqual(
        preliminary.request.mesh,
      );
      expect(preliminary.request.urans_mesh).toEqual(preliminary.request.mesh);
      const [preliminaryJob] = await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, preliminary.jobId));
      expect(preliminaryJob.parentJobId).toBe(fixture.composed.jobId);

      async function finish(job: typeof preliminary, duration: number) {
        await db
          .update(simJobs)
          .set({ engineJobId: job.jobId, status: "running" })
          .where(eq(simJobs.id, job.jobId));
        const cells = await db
          .select()
          .from(results)
          .where(eq(results.simJobId, job.jobId));
        const evidenceIds = [];
        for (const cell of cells) {
          const accepted = cell.aoaDeg === 0;
          const [raw] = await db
            .insert(resultAttempts)
            .values({
              resultId: cell.id,
              airfoilId: cell.airfoilId,
              bcId: cell.bcId,
              simulationPresetRevisionId: cell.simulationPresetRevisionId,
              simJobId: job.jobId,
              engineJobId: job.jobId,
              aoaDeg: cell.aoaDeg,
              regime: "urans",
              status: accepted ? "done" : "failed",
              source: "queued",
              validForPolar: accepted,
              evidencePayload: {
                solver_active_seconds: duration,
                fidelity:
                  job.request.solver?.urans_fidelity === "precalc"
                    ? "urans_precalc"
                    : "urans_full",
              },
            })
            .returning();
          evidenceIds.push(raw.id);
          if (accepted)
            await db.execute(sql`
          INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
            aoa_deg, classifier_version, state, reasons)
          SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-recovery-test', 'accepted', '{}'
          FROM result_attempts WHERE id = ${raw.id}
        `);
        }
        await recordProgressiveCfdEvidence(db, {
          simJobId: job.jobId,
          engineJobId: job.jobId,
          resultAttemptIds: evidenceIds,
        });
        await acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId: job.jobId,
          proof: executionStopProof(job.jobId),
        });
        await db
          .update(simJobs)
          .set({ status: "done", ingestedAt: new Date() })
          .where(eq(simJobs.id, job.jobId));
        return evidenceIds;
      }
      await finish(preliminary, 100);
      expect(
        await recordProgressiveCfdRecoveryPlans(db, preliminary.jobId),
      ).toBe(1);
      expect(
        await recordProgressiveCfdRecoveryPlans(db, preliminary.jobId),
      ).toBe(0);
      expect(
        await settleProgressiveCfdExecution(db, preliminary.jobId),
      ).toMatchObject({ retry: 1, gaps: 1, complete: 0 });
      let verificationLeases = await claimProgressiveCfdBatch(db, {
        owner: "precise-verification",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      expect(verificationLeases).toHaveLength(1);
      expect(verificationLeases[0]).toMatchObject({
        alpha: 0,
        remainingActiveSeconds: 43_090,
        recoveryParentJobId: preliminary.jobId,
      });
      if (cancelFirst) {
        const allocated = verificationLeases[0];
        const unstarted = await composeRecovery(verificationLeases);
        await claimSimJobCancellation(
          db,
          unstarted.jobId,
          "isolated precise maintenance stop",
        );
        await db
          .update(simJobs)
          .set({ engineJobId: unstarted.jobId, ingestedAt: new Date() })
          .where(eq(simJobs.id, unstarted.jobId));
        await acknowledgeProgressiveCfdExecutionStop(db, {
          simJobId: unstarted.jobId,
          proof: {
            ...executionStopProof(unstarted.jobId),
            fence: "cancel_marker",
            ownership_basis: "never_started_cancellation_fence",
          },
        });
        expect(
          await settleProgressiveCfdExecution(db, unstarted.jobId),
        ).toMatchObject({ retry: 1, gaps: 0 });
        verificationLeases = await claimProgressiveCfdBatch(db, {
          owner: "precise-verification-retry",
          leaseSeconds: 120,
          solverBudgetVersion: 2,
        });
        expect(verificationLeases).toHaveLength(1);
        expect(verificationLeases[0]).toMatchObject({
          id: allocated.id,
          recoveryPlanId: allocated.recoveryPlanId,
          recoveryParentJobId: preliminary.jobId,
          recipe: allocated.recipe,
          remainingActiveSeconds: 43_090,
        });
        expect(verificationLeases[0].token).not.toBe(allocated.token);
        const [claimCount] =
          await db.execute(sql`SELECT count(*)::integer AS count FROM progressive_cfd_recovery_claims
        WHERE recovery_plan_id = ${allocated.recoveryPlanId}`);
        expect(claimCount.count).toBe(2);
      }
      const verification = await composeRecovery(verificationLeases);
      expect(verification.request.solver?.urans_fidelity).toBe("full");
      expect(verification.request.mesh).toEqual(preliminary.request.mesh);
      await finish(verification, 50);
      expect(
        await recordProgressiveCfdRecoveryPlans(db, verification.jobId),
      ).toBe(0);
      expect(
        await settleProgressiveCfdExecution(db, verification.jobId),
      ).toMatchObject({ complete: 1, retry: 0 });
      const [unit] = await db.execute(
        sql`SELECT attempts, active_seconds, active_budget_seconds, state FROM progressive_cfd_units WHERE id = ${verificationLeases[0].id}`,
      );
      expect(unit).toEqual({
        attempts: cancelFirst ? 4 : 3,
        active_seconds: 160,
        active_budget_seconds: 43_200,
        state: "complete",
      });
      expect(
        await claimProgressiveCfdBatch(db, {
          owner: "no-fourth-attempt",
          leaseSeconds: 120,
        }),
      ).toEqual([]);
      const [preliminaryRaw] = await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.simJobId, preliminary.jobId),
            eq(resultAttempts.aoaDeg, 0),
          ),
        );
      const [verifiedRaw] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.simJobId, verification.jobId));
      expect(
        await progressiveParentRevisionIds(
          db,
          originalId,
          verifiedRaw.simulationPresetRevisionId!,
        ),
      ).toEqual([preliminaryRaw.simulationPresetRevisionId]);
      expect(
        await progressiveParentRevisionIds(
          db,
          originalId,
          preliminaryRaw.simulationPresetRevisionId!,
        ),
      ).toEqual([fixture.execution.revision.id]);
      expect(
        await progressiveParentRevisionIds(
          db,
          randomUUID(),
          verifiedRaw.simulationPresetRevisionId!,
        ),
      ).toEqual([]);
      await supersedeProgressivePriorEvidence(
        db,
        randomUUID(),
        fixture.execution.revision.id,
      );
      const classes = () =>
        db.execute(sql`
      SELECT state, superseded_by_result_id FROM result_classifications
      WHERE result_attempt_id = ${acceptedRans} OR result_id = (SELECT result_id FROM result_attempts WHERE id = ${acceptedRans})
    `);
      expect((await classes()).every((row) => row.state === "accepted")).toBe(
        true,
      );
      await supersedeProgressivePriorEvidence(
        db,
        originalId,
        preliminaryRaw.simulationPresetRevisionId!,
      );
      await supersedeProgressivePriorEvidence(
        db,
        originalId,
        fixture.execution.revision.id,
      );
      const superseded = await classes();
      expect(superseded).toHaveLength(2);
      expect(
        superseded.every(
          (row) =>
            row.state === "superseded_by_urans" &&
            row.superseded_by_result_id === verifiedRaw.resultId,
        ),
      ).toBe(true);
      const [retainedRans] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, acceptedRans));
      expect(retainedRans).toMatchObject({
        status: "done",
        validForPolar: true,
      });
      await db.execute(
        sql`INSERT INTO result_review_verdicts(result_id, verdict, reviewer) VALUES (${verifiedRaw.resultId}, 'exclude', 'isolated-recovery-test')`,
      );
      await db.execute(
        sql`UPDATE result_classifications SET state = 'accepted', superseded_by_result_id = NULL WHERE result_attempt_id = ${preliminaryRaw.id}`,
      );
      await supersedeProgressivePriorEvidence(
        db,
        originalId,
        preliminaryRaw.simulationPresetRevisionId!,
      );
      await supersedeProgressivePriorEvidence(
        db,
        originalId,
        fixture.execution.revision.id,
      );
      expect(
        (await classes()).every(
          (row) => row.superseded_by_result_id === preliminaryRaw.resultId,
        ),
      ).toBe(true);
    },
    120_000,
  );

  it.each([-2, 6])(
    "keeps hard failure outside the promotion interval targeted at %s degrees",
    async (alpha) => {
      const fixture = await cfdEvidenceFixture(32.719, 3, [], [-2, 0, 6]);
      const evidence = await fixture.save(20, "rans", alpha, {
        failure_disposition: "hard_solver",
      });
      await fixture.record([evidence]);
      await stopped(fixture);
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
      ).resolves.toBe(1);
      const plans = await db.execute(sql`
      SELECT unit.aoa_deg, plan.scope FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_units unit ON unit.id = plan.unit_id
      WHERE plan.parent_job_id = ${fixture.composed.jobId}
    `);
      expect(plans).toEqual([{ aoa_deg: alpha, scope: "targeted" }]);
      expect(
        await settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).toMatchObject({ retry: 1, gaps: 2 });
    },
    120_000,
  );

  it("keeps explicit single-angle and needs-URANS evidence targeted", async () => {
    const fixture = await cfdEvidenceFixture(32.819, 3, [], [0]);
    const evidence = await fixture.save(20, "rans", 0);
    await fixture.record([evidence]);
    await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
        aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-recovery-test', 'needs_urans', '{}'
      FROM result_attempts WHERE id = ${evidence}
    `);
    await stopped(fixture);
    await expect(
      recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId, [
        {
          revisionId: fixture.execution.revision.id,
          triggerResultAttemptId: evidence,
          triggerAoaDeg: 0,
          attemptedAoas: [0],
          intentionallyOmittedAoas: [],
        },
      ]),
    ).rejects.toThrow("original RANS promotion scope");
    await expect(
      recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
    ).resolves.toBe(1);
    const [plan] = await db.execute(
      sql`SELECT scope, reason FROM progressive_cfd_recovery_plans WHERE parent_job_id = ${fixture.composed.jobId}`,
    );
    expect(plan).toEqual({ scope: "targeted", reason: "needs_urans" });
  }, 120_000);

  it.each([false, true])(
    "progressive remote dispatch retains recovery on its original execution owner (remote=%s)",
    async (remote) => {
      const fixture = await cfdEvidenceFixture(
        remote ? 33.319 : 33.219,
        3,
        [],
        [0],
      );
      const evidence = await fixture.save(20, "rans", 0);
      await fixture.record([evidence]);
      await db.execute(sql`INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
      aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-owner-recovery-test', 'needs_urans', '{}'
      FROM result_attempts WHERE id = ${evidence}`);
      const solverId = randomUUID();
      const promiseId = randomUUID();
      try {
        if (remote) {
          const [job] = await db
            .select()
            .from(simJobs)
            .where(eq(simJobs.id, fixture.composed.jobId));
          const envelope = sealProgressiveRemoteExecution({
            solverId,
            promiseId,
            request: job.requestPayload!
              .engineRequest as typeof fixture.composed.request,
            scope: job.requestPayload!.progressive,
          });
          await db.execute(sql`INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget)
          VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated recovery owner', 96, 96)`);
          await db.execute(sql`INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
          VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, 1, clock_timestamp() + interval '1 hour')`);
          await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id, solver_id, promise_id, cpu_slots, content_signature, envelope)
          VALUES (${job.id}::uuid, ${solverId}::uuid, ${promiseId}::uuid, 1, ${envelope.contentSignature}, ${JSON.stringify(envelope)}::jsonb)`);
        }
        await stopped(fixture);
        expect(
          await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
        ).toBe(1);
        expect(
          await settleProgressiveCfdExecution(db, fixture.composed.jobId),
        ).toMatchObject({ retry: 1 });
        const request = {
          owner: "isolated-affinity-recovery",
          leaseSeconds: 120,
          solverBudgetVersion: 2,
        };
        expect(
          await claimProgressiveCfdBatch(db, {
            ...request,
            remoteSolverId: randomUUID(),
          }),
        ).toEqual([]);
        if (remote)
          expect(await claimProgressiveCfdBatch(db, request)).toEqual([]);
        const [untouched] = await db.execute(
          sql`SELECT state, attempts FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}::uuid`,
        );
        expect(untouched).toEqual({ state: "pending", attempts: 1 });
        const recovery = await claimProgressiveCfdBatch(db, {
          ...request,
          ...(remote ? { remoteSolverId: solverId } : {}),
        });
        expect(recovery).toHaveLength(1);
        expect(recovery[0].recoveryParentJobId).toBe(fixture.composed.jobId);
      } finally {
        if (remote) {
          await db.execute(
            sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${fixture.composed.jobId}::uuid`,
          );
          await db.execute(
            sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`,
          );
          await db.execute(
            sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`,
          );
        }
      }
    },
    120_000,
  );

  it("transfers a terminal stopped local recovery parent to the remote solver", async () => {
    const fixture = await cfdEvidenceFixture(33.419, 3, [], [0]);
    const evidence = await fixture.save(20, "rans", 0);
    await fixture.record([evidence]);
    await db.execute(sql`INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
      aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-terminal-transfer-test', 'needs_urans', '{}'
      FROM result_attempts WHERE id = ${evidence}`);
    const solverId = randomUUID();
    try {
      await db.execute(sql`INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated terminal transfer owner', 96, 96)`);
      await stopped(fixture);
      await db.execute(sql`UPDATE sim_jobs SET status='done', engine_job_id=id::text
        WHERE id=${fixture.composed.jobId}::uuid`);
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
      ).resolves.toBe(1);
      await expect(
        settleProgressiveCfdExecution(db, fixture.composed.jobId),
      ).resolves.toMatchObject({ retry: 1 });
      const recovery = await claimProgressiveCfdBatch(db, {
        owner: "isolated-terminal-transfer",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
        remoteSolverId: solverId,
      });
      expect(recovery).toHaveLength(1);
      expect(recovery[0].recoveryParentJobId).toBe(fixture.composed.jobId);
    } finally {
      await db.execute(
        sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`,
      );
    }
  }, 120_000);

  it.each(["infrastructure", "deterministic_mesh", "material_domain"])(
    "does not convert %s into an unsteady diagnosis",
    async (failure) => {
      const fixture = await cfdEvidenceFixture(32.919, 3, [], [0]);
      const evidence = await fixture.save(20, "rans", 0, {
        failure_disposition: failure,
      });
      await fixture.record([evidence]);
      await stopped(fixture);
      await expect(
        recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
      ).resolves.toBe(0);
    },
    120_000,
  );

  it.each([
    { stage: 2, second: false, gate: null },
    { stage: 2, second: true, gate: null },
    { stage: 3, second: false, gate: null },
    { stage: 3, second: false, gate: "saved checkpoint" },
    { stage: 3, second: true, gate: null },
    { stage: 3, second: true, gate: "attempt cap" },
    { stage: 3, second: true, gate: "budget" },
  ] as const)("admits one exact rhoPimpleFoam fallback for a material-domain failure ($stage/$second/$gate)", async ({ stage, second, gate }) => {
    let fixture = await cfdEvidenceFixture(166, stage, [], [0], false, undefined, {}, undefined, false, stage === 3);
    if (second) {
      await heartbeatProgressiveCfdUnit(db, fixture.leases[0], { attemptActiveSeconds: 20, leaseSeconds: 120 });
      await stopped(fixture);
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId))
        .toMatchObject({ retry: 0, gaps: 1, complete: 0 });
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "material-domain-second-rans", leaseSeconds: 120,
        solverBudgetVersion: 2, allowedSolverFamilies: ["rhoSimpleFoam"],
      });
      expect(leases).toHaveLength(1);
      fixture = await cfdEvidenceFixture(166, stage, [], [0], false,
        { campaignId: fixture.campaignId, leases }, {}, undefined, false, stage === 3);
    }
    const evidence = await fixture.save(20, "rans", 0, {
      failure_disposition: "material_domain",
    });
    await fixture.record([evidence]);
    await stopped(fixture);
    expect(
      await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
    ).toBe(0);
    expect(
      await recordProgressiveCfdMaterialDomainRecoveryPlans(
        db,
        fixture.composed.jobId,
      ),
    ).toBe(1);
    expect(
      await recordProgressiveCfdMaterialDomainRecoveryPlans(
        db,
        fixture.composed.jobId,
      ),
    ).toBe(0);
    const [plan] = await db.execute(sql`
      SELECT plan.scope, plan.reason, plan.diagnostic_attempt_id, plan.recipe,
        unit.aoa_deg
      FROM progressive_cfd_recovery_plans plan
      JOIN progressive_cfd_units unit ON unit.id = plan.unit_id
      WHERE plan.parent_job_id = ${fixture.composed.jobId}
    `);
    expect(plan).toMatchObject({
      scope: "targeted",
      reason: "material_domain",
      diagnostic_attempt_id: evidence,
      aoa_deg: 0,
      recipe: {
        uransFidelity: stage === 3 ? "full" : "precalc",
        solver: {
          momentumScheme: "upwind",
          transientMaxCourant: 0.2,
        },
        selection: {
          solver: "rhoPimpleFoam",
          reason: "bounded_material_domain_recovery",
        },
      },
    });
    const readImmutable = () => db.execute(sql`
      SELECT to_jsonb(plan) AS plan, to_jsonb(raw) AS raw, to_jsonb(receipt) AS receipt,
        to_jsonb(executed) AS execution_recipe, unit.recipe, unit.active_budget_seconds
      FROM progressive_cfd_recovery_plans plan
      JOIN progressive_cfd_units unit ON unit.id = plan.unit_id
      JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id = plan.diagnostic_attempt_id
      JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
      JOIN progressive_cfd_attempts attempt ON attempt.token = receipt.attempt_token
      JOIN progressive_cfd_execution_recipes executed ON executed.id = attempt.execution_recipe_id
      WHERE plan.parent_job_id = ${fixture.composed.jobId}::uuid`);
    const immutable = await readImmutable();
    const history = await db.execute(sql`SELECT * FROM progressive_cfd_attempts
      WHERE unit_id = ${fixture.leases[0].id}::uuid AND token <> ${fixture.leases[0].token}::uuid ORDER BY token`);
    if (gate === "attempt cap" || gate === "budget") {
      await db.execute(sql`UPDATE progressive_cfd_units
        SET ${gate === "attempt cap" ? sql`attempts = 4` : sql`active_seconds = active_budget_seconds`}
        WHERE id = ${fixture.leases[0].id}::uuid`);
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId))
        .toMatchObject({ retry: 0, complete: 0, gaps: 1 });
      expect(await claimProgressiveCfdBatch(db, {
        owner: "material-domain-exhausted", leaseSeconds: 120,
        solverBudgetVersion: 2, allowedSolverFamilies: ["rhoPimpleFoam"],
      })).toEqual([]);
      expect(await readImmutable()).toEqual(immutable);
      return;
    }
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ retry: 1, complete: 0, gaps: 0 });
    const [replacement] = await claimProgressiveCfdBatch(db, {
      owner: "bounded-material-domain-recovery",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      allowedSolverFamilies: ["rhoPimpleFoam"],
    });
    expect(replacement).toMatchObject({
      alpha: 0,
      recoveryParentJobId: fixture.composed.jobId,
      recoveryPlanId: expect.any(String),
      recipe: {
        uransFidelity: stage === 3 ? "full" : "precalc",
        solver: {
          momentumScheme: "upwind",
          transientMaxCourant: 0.2,
        },
        selection: { solver: "rhoPimpleFoam" },
      },
    });
    const [unit] = await db.execute(sql`SELECT state, attempts, active_seconds, active_budget_seconds
      FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}::uuid`);
    expect(unit).toMatchObject({ state: "leased", attempts: second ? 3 : 2, active_seconds: second ? 40 : 20 });
    expect(replacement.remainingActiveSeconds).toBe(Number(unit.active_budget_seconds) - Number(unit.active_seconds));
    expect(await readImmutable()).toEqual(immutable);
    expect(await db.execute(sql`SELECT * FROM progressive_cfd_attempts
      WHERE unit_id = ${fixture.leases[0].id}::uuid AND token NOT IN (
        ${fixture.leases[0].token}::uuid, ${replacement.token}::uuid) ORDER BY token`)).toEqual(history);
    const fallback = await cfdEvidenceFixture(166, stage, [], [0], false, {
      campaignId: fixture.campaignId, leases: [replacement],
    });
    if (gate === "saved checkpoint") {
      const source = await fallback.save(replacement.remainingActiveSeconds, "urans", 0, {
        fidelity: "urans_full",
        force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
      });
      await db.update(resultAttempts).set({
        engineCaseSlug: "c1_u166/a0",
        error: "URANS integration stopped by the wall-clock budget guard",
        qualityWarnings: ["stopped by the wall-clock budget guard"],
      }).where(eq(resultAttempts.id, source));
      await fallback.record([source]);
      await stopped(fallback);
      await expect(settleProgressiveCfdExecution(db, fallback.composed.jobId))
        .resolves.toMatchObject({ retry: 1, complete: 0, gaps: 0 });
      expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
      const [continued] = await claimProgressiveCfdBatch(db, {
        owner: "material-checkpoint-continuation", leaseSeconds: 120,
        solverBudgetVersion: 2, allowedSolverFamilies: ["rhoPimpleFoam"],
        preferredWorkId: replacement.workId,
      });
      expect(continued).toMatchObject({
        id: replacement.id,
        recoveryPlanId: replacement.recoveryPlanId,
        budgetExtension: { sourceResultAttemptId: source, engineJobId: fallback.engineJobId, engineCaseSlug: "c1_u166/a0" },
      });
      const resumed = await cfdEvidenceFixture(166, stage, [], [0], false, {
        campaignId: fixture.campaignId, leases: [continued],
      });
      expect(resumed.composed.request.continue_from).toEqual({
        engine_job_id: fallback.engineJobId, case_slug: "c1_u166/a0",
      });
      expect(resumed.composed.request.solver).toEqual(fallback.composed.request.solver);
      expect(resumed.execution.recipeId).toBe(fallback.execution.recipeId);
      expect(await readImmutable()).toEqual(immutable);
      return;
    }
    await heartbeatProgressiveCfdUnit(db, replacement, { attemptActiveSeconds: 60, leaseSeconds: 120 });
    await stopped(fallback);
    await expect(settleProgressiveCfdExecution(db, fallback.composed.jobId))
      .resolves.toMatchObject({ retry: 0, gaps: 1 });
    // A material fallback which physically ran can stop before producing
    // a result row. Generic no-evidence recovery must not run it from scratch.
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    if (stage === 2 && !second) {
      const sibling = await campaign("active", [166.531], [0]);
      await verifySpentMaterialPages(db, targetUrl.toString(), fixture.campaignId, sibling, replacement.id, replacement.token);
    }
    const historicalPending = new Error("roll back historical pending fixture");
    await expect(db.transaction(async tx => {
      const c = tx as unknown as DB;
      await c.execute(sql`UPDATE progressive_work SET state='pending' WHERE id=${replacement.workId}::uuid`);
      await c.execute(sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${replacement.id}::uuid`);
      expect(await claimProgressiveCfdBatch(c, {
        owner: "material-original-consumed", leaseSeconds: 120,
        solverBudgetVersion: 2, allowedSolverFamilies: ["rhoPimpleFoam"],
        preferredWorkId: replacement.workId,
      })).toEqual([]);
      const state = async () => (await c.execute(sql`SELECT state, error FROM progressive_cfd_units
        WHERE id=${replacement.id}::uuid`))[0];
      const evidenceHistory = () => c.execute(sql`
        SELECT to_jsonb(a) AS attempt, to_jsonb(receipt) AS receipt, to_jsonb(stop) AS stop
        FROM progressive_cfd_attempts a LEFT JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=a.token
        LEFT JOIN progressive_cfd_execution_stops stop ON stop.sim_job_id=a.sim_job_id
        WHERE a.unit_id=${replacement.id}::uuid ORDER BY a.token, receipt.result_attempt_id`);
      const beforeClosing = await evidenceHistory();
      const [original] = await c.execute(sql`SELECT "ingestedAt"::text AS finished FROM sim_jobs
        WHERE id=${fallback.composed.jobId}::uuid`);
      await c.execute(sql`UPDATE sim_jobs SET "ingestedAt"=NULL WHERE id=${fallback.composed.jobId}::uuid`);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(c)).toBe(0);
      expect((await state()).state).toBe("pending");
      await c.execute(sql`UPDATE sim_jobs SET "ingestedAt"=${original.finished}::timestamptz
        WHERE id=${fallback.composed.jobId}::uuid`);
      const unstopped = new Error("roll back missing physical stop fixture");
      await expect(c.transaction(async held => {
        await held.execute(sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${fallback.composed.jobId}::uuid`);
        expect(await recoverTerminalProgressiveNoEvidenceGaps(held as unknown as DB)).toBe(0);
        expect((await state()).state).toBe("pending");
        throw unstopped;
      })).rejects.toBe(unstopped);
      const lateEvidence = new Error("roll back unreceipted evidence fixture");
      await expect(c.transaction(async late => {
        const evidence = await late.execute(sql`
          INSERT INTO result_attempts (result_id, airfoil_id, bc_id, simulation_preset_revision_id,
            sim_job_id, engine_job_id, aoa_deg, regime, status, source, converged, valid_for_polar, cl, cd)
          SELECT cell.id,cell.airfoil_id,cell.bc_id,cell.simulation_preset_revision_id,
            cell.sim_job_id,${fallback.engineJobId},cell.aoa_deg,'urans','done','solved',true,true,0.25,0.02
          FROM results cell WHERE cell.sim_job_id=${fallback.composed.jobId}::uuid AND cell.aoa_deg=${replacement.alpha}
          RETURNING id`);
        expect(evidence).toHaveLength(1);
        expect(await recoverTerminalProgressiveNoEvidenceGaps(late as unknown as DB)).toBe(0);
        const [held] = await late.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${replacement.id}::uuid`);
        expect(held.state).toBe("pending");
        throw lateEvidence;
      })).rejects.toBe(lateEvidence);
      expect(await recoverTerminalProgressiveNoEvidenceGaps(c)).toBe(0);
      expect(await state()).toMatchObject({ state: "gap", error: "terminal execution has no measured case evidence" });
      expect(await recoverTerminalProgressiveNoEvidenceGaps(c)).toBe(0);
      expect(await evidenceHistory()).toEqual(beforeClosing);
      throw historicalPending;
    })).rejects.toBe(historicalPending);
    expect(await readImmutable()).toEqual(immutable);
  }, 120_000);

  it("reopens an evidence-bearing material-domain gap for its existing precise recovery plan", async () => {
    const fixture = await cfdEvidenceFixture(166, 3, [], [0]);
    const evidence = await fixture.save(20, "rans", 0, {
      failure_disposition: "material_domain",
    });
    await fixture.record([evidence]);
    // Add two earlier stopped, zero-work histories so the current diagnostic
    // is the real third-attempt shape found in production. These rows carry
    // only terminal ownership history; they contain no solver evidence.
    const [currentJob] = await db.execute(sql`
      SELECT airfoil_id,bc_ids,reference_chord_m,campaign_id,simulation_preset_revision_id,
        request_payload FROM sim_jobs WHERE id=${fixture.composed.jobId}::uuid
    `);
    for (const offset of [2, 1]) {
      const priorJobId = randomUUID();
      const priorToken = randomUUID();
      const proof = executionStopProof(priorJobId);
      await db.execute(sql`
        INSERT INTO sim_jobs
          (id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,campaign_id,
           simulation_preset_revision_id,status,engine_state,request_payload,
           "ingestedAt","finishedAt")
        VALUES (${priorJobId}::uuid,${priorJobId},${currentJob.airfoil_id},
          ${JSON.stringify(currentJob.bc_ids)}::jsonb,${currentJob.reference_chord_m},${currentJob.campaign_id},
          ${currentJob.simulation_preset_revision_id},'cancelled'::sim_job_status,
          'cancelled',${JSON.stringify(currentJob.request_payload)}::jsonb,
          clock_timestamp(),clock_timestamp())
      `);
      await db.execute(sql`
        INSERT INTO progressive_cfd_attempts
          (token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,
           outcome,active_seconds,finished_at,error)
        SELECT ${priorToken}::uuid,unit_id,owner,execution_recipe_id,
          ${priorJobId}::uuid,started_at-${offset} * interval '1 second',
          started_at-${offset} * interval '1 second','cancelled',0,
          started_at-${offset} * interval '1 second','never-started fixture history'
        FROM progressive_cfd_attempts WHERE token=${fixture.leases[0].token}::uuid
      `);
      await db.execute(sql`
        INSERT INTO progressive_cfd_execution_stops
          (sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
        VALUES (${priorJobId}::uuid,${priorJobId},${fixture.leases[0].epochId}::uuid,
          ${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())
      `);
    }
    await stopped(fixture);

    // Let ordinary settlement record the unresolved precise gap first. The
    // material-domain recovery plan is created by the later diagnostic path,
    // which is the production ordering that previously stranded this state.
    await expect(settleProgressiveCfdExecution(db, fixture.composed.jobId))
      .resolves.toMatchObject({ retry: 0, gaps: 1 });
    expect(
      await recordProgressiveCfdMaterialDomainRecoveryPlans(
        db,
        fixture.composed.jobId,
      ),
    ).toBe(1);
    // Reproduce the production shape: the latest stopped RANS attempt is the
    // third recorded attempt, while the exact material plan remains unclaimed.
    await db.execute(sql`
      UPDATE progressive_cfd_units SET attempts = 4
      WHERE id=${fixture.leases[0].id}::uuid
    `);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    await db.execute(sql`
      UPDATE progressive_cfd_units SET attempts = 3
      WHERE id=${fixture.leases[0].id}::uuid
    `);

    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [unit] = await db.execute(sql`
      SELECT state,error FROM progressive_cfd_units
      WHERE id=${fixture.leases[0].id}::uuid
    `);
    expect(unit).toMatchObject({
      state: "pending",
      error: "precise evidence remains unresolved",
    });
    expect(
      await db.execute(sql`
        SELECT count(*)::int AS count FROM progressive_cfd_evidence
        WHERE attempt_token=${fixture.leases[0].token}::uuid
      `),
    ).toEqual([{ count: 1 }]);
    const [claim] = await claimProgressiveCfdBatch(db, {
      owner: "material-domain-evidence-bearing-gap",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      allowedSolverFamilies: ["rhoPimpleFoam"],
    });
    expect(claim).toMatchObject({
      id: fixture.leases[0].id,
      recoveryPlanId: expect.any(String),
      recipe: { selection: { solver: "rhoPimpleFoam" } },
    });
  }, 120_000);

  it("reopens an attempt-two material-domain gap without exceeding the bounded retry", async () => {
    const fixture = await cfdEvidenceFixture(166.5, 3, [], [0]);
    const evidence = await fixture.save(20, "rans", 0, {
      failure_disposition: "material_domain",
    });
    await fixture.record([evidence]);
    const [currentJob] = await db.execute(sql`
      SELECT airfoil_id,bc_ids,reference_chord_m,campaign_id,simulation_preset_revision_id,
        request_payload FROM sim_jobs WHERE id=${fixture.composed.jobId}::uuid
    `);
    const priorJobId = randomUUID();
    const priorToken = randomUUID();
    const proof = executionStopProof(priorJobId);
    await db.execute(sql`
      INSERT INTO sim_jobs
        (id,engine_job_id,airfoil_id,bc_ids,reference_chord_m,campaign_id,
         simulation_preset_revision_id,status,engine_state,request_payload,
         "ingestedAt","finishedAt")
      VALUES (${priorJobId}::uuid,${priorJobId},${currentJob.airfoil_id},
        ${JSON.stringify(currentJob.bc_ids)}::jsonb,${currentJob.reference_chord_m},${currentJob.campaign_id},
        ${currentJob.simulation_preset_revision_id},'cancelled'::sim_job_status,
        'cancelled',${JSON.stringify(currentJob.request_payload)}::jsonb,
        clock_timestamp(),clock_timestamp())
    `);
    await db.execute(sql`
      INSERT INTO progressive_cfd_attempts
        (token,unit_id,owner,execution_recipe_id,sim_job_id,started_at,lease_until,
         outcome,active_seconds,finished_at,error)
      SELECT ${priorToken}::uuid,unit_id,owner,execution_recipe_id,
        ${priorJobId}::uuid,started_at-interval '1 second',started_at-interval '1 second',
        'cancelled',0,started_at-interval '1 second','never-started fixture history'
      FROM progressive_cfd_attempts WHERE token=${fixture.leases[0].token}::uuid
    `);
    await db.execute(sql`
      INSERT INTO progressive_cfd_execution_stops
        (sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
      VALUES (${priorJobId}::uuid,${priorJobId},${fixture.leases[0].epochId}::uuid,
        ${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},clock_timestamp())
    `);
    await stopped(fixture);
    await db.execute(sql`
      UPDATE progressive_cfd_units SET attempts=2
      WHERE id=${fixture.leases[0].id}::uuid
    `);
    await expect(settleProgressiveCfdExecution(db, fixture.composed.jobId))
      .resolves.toMatchObject({ retry: 0, gaps: 1 });
    expect(await recordProgressiveCfdMaterialDomainRecoveryPlans(db, fixture.composed.jobId)).toBe(1);
    const [shape] = await db.execute(sql`
      SELECT unit.attempts,(SELECT count(*)::int FROM progressive_cfd_attempts history WHERE history.unit_id=unit.id) AS history
      FROM progressive_cfd_units unit WHERE unit.id=${fixture.leases[0].id}::uuid
    `);
    expect(shape).toEqual({ attempts: 2, history: 2 });
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(1);
    expect(await recoverTerminalProgressiveNoEvidenceGaps(db)).toBe(0);
    const [claim] = await claimProgressiveCfdBatch(db, {
      owner: "material-domain-attempt-two",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      allowedSolverFamilies: ["rhoPimpleFoam"],
    });
    expect(claim).toMatchObject({
      id: fixture.leases[0].id,
      recipe: { selection: { solver: "rhoPimpleFoam" } },
    });
  }, 120_000);

  it("does not create a material fallback for another solver family", () => {
    expect(
      progressiveMaterialDomainRecipe(
        { selection: { solver: "rhoCentralFoam" } },
        2,
      ),
    ).toBeNull();
    expect(
      progressiveMaterialDomainRecipe(
        { selection: { solver: "rhoPimpleFoam" } },
        3,
      ),
    ).toBeNull();
  });

  it("does not enlarge exhausted compute allocations for numerical recovery", async () => {
    const fixture = await cfdEvidenceFixture(33.019, 3, [], [0]);
    const evidence = await fixture.save(43_200, "rans", 0, {
      failure_disposition: "hard_solver",
    });
    await fixture.record([evidence]);
    await stopped(fixture);
    expect(
      await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId),
    ).toBe(1);
    expect(
      await settleProgressiveCfdExecution(db, fixture.composed.jobId),
    ).toMatchObject({ retry: 0, gaps: 1 });
    expect(
      await claimProgressiveCfdUnit(db, {
        owner: "exhausted-numerical-recovery",
        leaseSeconds: 120,
      }),
    ).toBeNull();
  }, 120_000);

  it("preserves pressure and mesh meaning when selecting unsteady numerical variants", () => {
    for (const [steady, transient, pressure] of [
      ["simpleFoam", "pimpleFoam", "kinematic"],
      ["rhoSimpleFoam", "rhoPimpleFoam", "absolute"],
    ]) {
      const base = {
        selection: { solver: steady, pressureKind: pressure },
        mesh: { cells: 100 },
        solver: { tolerance: 1e-6 },
      };
      const original = structuredClone(base);
      const local = {
        ...base,
        timeCoordinate: "local_pseudo_time_iterations",
        selection: { solver: "rhoCentralFoam", pressureKind: "absolute" },
      };
      const recovered = progressiveUnsteadyRecipe(local, "needs_urans");
      expect(recovered).toMatchObject({
        timeCoordinate: "physical_time_seconds",
        selection: {
          solver: "rhoCentralFoam",
          reason: "bounded_needs_urans_recovery",
        },
      });
      expect(local.timeCoordinate).toBe("local_pseudo_time_iterations");
      expect(progressiveUnsteadyRecipe(recovered!, "hard_solver")).toBeNull();
      expect(progressiveUnsteadyRecipe(base, "hard_solver")).toMatchObject({
        selection: { solver: transient, pressureKind: pressure },
        mesh: base.mesh,
        solver: base.solver,
      });
      expect(base).toEqual(original);
    }
    for (const family of ["pimpleFoam", "rhoCentralFoam"])
      expect(
        progressiveUnsteadyRecipe(
          { selection: { solver: family } },
          "hard_solver",
        ),
      ).toBeNull();
    expect(
      progressiveUnsteadyRecipe(
        { selection: { solver: "rhoPimpleFoam", pressureKind: "absolute" } },
        "hard_solver",
      ),
    ).toMatchObject({
      selection: {
        solver: "rhoPimpleFoam",
        reason: "bounded_hard_solver_recovery",
      },
      solver: { momentumScheme: "upwind", transientMaxCourant: 0.2 },
    });
  });

  it("persists an engine promotion through terminal ingestion before admitting its original replacement scope", async () => {
    const fixture = await cfdEvidenceFixture(33.219, 3, [], [-2, 0, 5], false, undefined, {}, undefined, false, true);
    const engine = new EngineClient("http://unused.invalid");
    vi.spyOn(engine, "getJob").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "completed",
      total_cases: 3,
      completed_cases: 1,
    });
    vi.spyOn(engine, "getExecutionStopProof").mockResolvedValue(
      executionStopProof(fixture.engineJobId),
    );
    vi.spyOn(engine, "getResult").mockResolvedValue({
      job_id: fixture.engineJobId,
      state: "completed",
      mesh_recovery_version: 1,
      engine: {
        ...fixture.composed.request.expected_engine!,
        build_id: `isolated-progressive-promotion-${sequence}`,
        application_source_sha256: analysisContentHash({
          fixture: PREFIX,
          sequence,
        }),
      },
      polars: [
        {
          speed: fixture.execution.snapshot.flowState.speedMps,
          chord: fixture.execution.snapshot.referenceGeometry.referenceLengthM,
          reynolds: fixture.execution.snapshot.derived.reynolds!,
          points: [],
          attempts: [
            {
              aoa_deg: 0,
              solver_active_seconds: 12,
              converged: false,
              unsteady: false,
              first_order_fallback: false,
              images: {},
              failure_disposition: "hard_solver",
              error: "isolated structured RANS failure",
            },
          ],
          rans_precalc_promotion: {
            trigger_aoa_deg: 0,
            failure_disposition: "hard_solver",
            attempted_aoas: [0],
            intentionally_omitted_aoas: [-2, 5],
          },
        },
      ],
    });
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    await reconcileProgressiveCfdJob(db, engine, job);
    const [finished] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, job.id));
    expect(finished.ingestedAt).toBeInstanceOf(Date);
    const evidence = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.simJobId, job.id));
    expect(evidence).toHaveLength(1);
    expect(evidence[0]).toMatchObject({ aoaDeg: 0, validForPolar: false });
    const plans = await db.execute(
      sql`SELECT diagnostic_attempt_id, scope FROM progressive_cfd_recovery_plans WHERE parent_job_id = ${job.id}`,
    );
    expect(plans).toHaveLength(3);
    expect(
      plans.every(
        (plan) =>
          plan.scope === "original_sweep" &&
          plan.diagnostic_attempt_id === evidence[0].id,
      ),
    ).toBe(true);
    expect(await settleProgressiveCfdExecution(db, job.id)).toMatchObject({
      retry: 3,
      complete: 0,
      gaps: 0,
    });
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "ingested-promotion",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
    });
    expect(leases.map((lease) => lease.alpha)).toEqual([-2, 0, 5]);
    const replacement = await composeRecovery(leases);
    expect(replacement.request.aoa.angles).toEqual([-2, 0, 5]);
    expect(replacement.request.solver?.urans_fidelity).toBe("precalc");
    expect(
      await db
        .select()
        .from(simJobs)
        .where(eq(simJobs.campaignId, fixture.campaignId)),
    ).toHaveLength(2);
  }, 120_000);
});

describe("persistent progressive polar cache", () => {
  it("publishes recent CFD histories before old empty fits without starving oldest-first work", async () => {
    const preliminary = await fitFixture();
    const superseded = await fitFixture();
    const supersededEvidence = await superseded.save(20);
    await superseded.record([supersededEvidence]);
    await db.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${superseded.leases[0].generationId}::uuid`);
    await db.execute(sql`UPDATE progressive_polar_fit_work SET updated_at=clock_timestamp()-interval '2 days'
      WHERE prediction_id=${superseded.predictionId}`);
    const refined = await fitFixture();
    const evidence = await refined.save(40,"rans",refined.leases[0].alpha,{
      mesh_recovery_version:3,converged:false,
      steady_history:{iterations:[100,101,102,103,104],cl:[0.2,0.21,0.22,0.21,0.2],
        cd:[0.02,0.021,0.02,0.021,0.02],cm:[-0.03,-0.031,-0.03,-0.031,-0.03],window:{start_iter:100,end_iter:104}},
    });
    await refined.record([evidence]);
    await db.execute(sql`UPDATE progressive_polar_fit_work SET updated_at=clock_timestamp()-interval '1 day'
      WHERE prediction_id=${preliminary.predictionId}`);
    const original = await db.select().from(resultAttempts).where(eq(resultAttempts.id,evidence));
    const engine = new EngineClient("http://unused.invalid");
    const order: string[] = [];
    const fitting = vi.spyOn(engine,"fitProgressivePolar").mockImplementation(async request => {
      order.push(request.prior.prediction_id);
      return fitUsingPython(request);
    });
    const abort = new AbortController();
    const timeout = setTimeout(()=>abort.abort(),30000);
    let stored = 0;
    try {
      await db.update(sweeperState).set({enabled:true}).where(eq(sweeperState.id,1));
      await runProgressiveBaselineService(db,client.sql,engine,abort.signal,receipt=>{
        if(receipt.component==="progressive-fitting" && receipt.stored===1 && ++stored===3) abort.abort();
      });
      expect(order).toEqual([refined.predictionId,superseded.predictionId,preliminary.predictionId]);
      const [current] = await db.execute(sql`SELECT model.request,model.response FROM progressive_polar_fit_work work
        JOIN progressive_polar_models model ON model.id=work.model_id
        WHERE work.prediction_id=${refined.predictionId} AND work.state='ready'`);
      expect((current.request as ProgressivePolarFitRequest).histories).toHaveLength(1);
      expect((current.response as ProgressivePolarFitResponse).estimate.contributors).toHaveLength(1);
      const publicCurves = await publicProgressivePolars(db,originalId,refined.leases[0].revisionId);
      expect(publicCurves.find(curve=>curve.targetId===refined.leases[0].targetId)?.curves.some(curve=>curve.method==="openfoam_fast")).toBe(true);
      expect(await db.select().from(resultAttempts).where(eq(resultAttempts.id,evidence))).toEqual(original);
    } finally {
      abort.abort();clearTimeout(timeout);fitting.mockRestore();
      await db.update(sweeperState).set({enabled:false}).where(eq(sweeperState.id,1));
    }
  },120000);

  it("falls back to preliminary-only fitting when the CFD lane has no evidence", async () => {
    const fixture = await fitFixture();
    const engine = new EngineClient("http://unused.invalid");
    const fitting = vi.spyOn(engine,"fitProgressivePolar").mockImplementation(fitUsingPython);
    const abort = new AbortController();
    const timeout = setTimeout(()=>abort.abort(),30000);
    let stored = 0;
    try {
      await db.update(sweeperState).set({enabled:true}).where(eq(sweeperState.id,1));
      await runProgressiveBaselineService(db,client.sql,engine,abort.signal,receipt=>{
        if(receipt.component==="progressive-fitting" && receipt.stored===1){stored++;abort.abort();}
      });
      expect(stored).toBe(1);
      expect(fitting).toHaveBeenCalledTimes(1);
      expect(fitting.mock.calls[0][0].prior.prediction_id).toBe(fixture.predictionId);
      expect(fitting.mock.calls[0][0].observations).toEqual([]);
    } finally {
      abort.abort();clearTimeout(timeout);fitting.mockRestore();
      await db.update(sweeperState).set({enabled:false}).where(eq(sweeperState.id,1));
    }
  },120000);
  it.each([2, 3])(
    "requires source-preserving CFD on a finite trailing edge (mesh version %s)",
    async (meshVersion) => {
      const finitePoints = points.map((point, index) => ({
        ...point,
        y: index === 0 ? 0.005 : index === points.length - 1 ? -0.005 : point.y,
      }));
      await db
        .update(airfoils)
        .set({ points: finitePoints })
        .where(eq(airfoils.id, originalId));
      try {
        const fixture = await fitFixture();
        const evidence = await fixture.save(40);
        await db
          .update(resultAttempts)
          .set({
            evidencePayload: {
              solver_active_seconds: 40,
              cl: 0.7,
              cd: 0.025,
              cm: -0.03,
              converged: true,
              mesh_recovery_version: meshVersion,
            },
          })
          .where(eq(resultAttempts.id, evidence));
        await fixture.record([evidence]);
        const lease = (await fixture.acquire())!;
        const request = buildProgressiveFitRequest(lease);
        expect(request.observations).toHaveLength(1);
        expect(request.observations[0].eligible).toBe(meshVersion >= 3);
        if (meshVersion < 3) {
          expect(request.observations[0].exclusion_reason).toBe(
            "unverified_source_geometry",
          );
          const forged = structuredClone(request);
          Object.assign(forged.observations[0], {
            eligible: true,
            exclusion_reason: null,
            coefficients: [0.7, 0.025, -0.03],
            standard_error: [0.03, 0.00075, 0.005],
          });
          const forgedResponse = await fitUsingPython(forged);
          await expect(
            storeProgressivePolarFit(db, lease, forged, forgedResponse),
          ).rejects.toThrow("overstates its evidence eligibility");
        }
        const response = await fitUsingPython(request);
        const modelId = await storeProgressivePolarFit(
          db,
          lease,
          request,
          response,
        );
        expect(response.estimate.contributors).toHaveLength(
          meshVersion >= 3 ? 1 : 0,
        );
        const [model] = await db.execute(
          sql`SELECT source_geometry_compatible FROM progressive_polar_geometry_verifications WHERE model_id=${modelId} AND policy_version=1`,
        );
        expect(model.source_geometry_compatible).toBe(true);
        const [retained] = await db.execute(
          sql`SELECT evidence_payload FROM result_attempts WHERE id=${evidence}`,
        );
        expect(retained.evidence_payload).toMatchObject({
          cl: 0.7,
          mesh_recovery_version: meshVersion,
        });
        const geometryEvidence = [
          {
            attemptId: evidence,
            source: "solved",
            meshRecoveryVersion: meshVersion,
          },
        ];
        expect(
          (
            await solverGeometryCompatibility(
              db,
              originalId,
              finitePoints,
              geometryEvidence,
            )
          ).get(evidence),
        ).toBe(meshVersion >= 3);
        expect(
          (
            await solverGeometryCompatibility(
              db,
              originalId,
              points,
              geometryEvidence,
            )
          ).get(evidence),
        ).toBe(meshVersion >= 3);
        if (meshVersion < 3) {
          const curve = (
            await publicProgressivePolars(
              db,
              originalId,
              fixture.leases[0].revisionId,
            )
          ).find((polar) => polar.targetId === lease.source.targetId)!;
          expect(curve.explanation.exclusions).toContainEqual({
            observationId: request.observations[0].observation_id,
            reason: "unverified_source_geometry",
          });
          expect(curve.curves.map((item) => item.method)).not.toContain(
            "openfoam_fast",
          );
        }
      } finally {
        await db
          .update(airfoils)
          .set({ points })
          .where(eq(airfoils.id, originalId));
      }
    },
    120_000,
  );

  it("fits a NeuralFoil-only preliminary polar before CFD evidence exists", async () => {
    const fixture = await fitFixture();
    const engine = new EngineClient("http://unused.invalid");
    const fitting = vi
      .spyOn(engine, "fitProgressivePolar")
      .mockImplementation(fitUsingPython);
    await db
      .update(sweeperState)
      .set({ enabled: true })
      .where(eq(sweeperState.id, 1));
    try {
      expect(
        await runProgressiveFitBatch(db, engine, "preliminary-fitting", {
          requireCfdEvidence: false,
          requireSweeperEnabled: true,
        }),
      ).toMatchObject({ claimed: 1, stored: 1, errors: [] });
      expect(fitting).toHaveBeenCalledTimes(1);
      const [stored] = await db.execute(
        sql`SELECT state FROM progressive_polar_fit_work WHERE prediction_id = ${fixture.predictionId}`,
      );
      expect(stored.state).toBe("ready");
    } finally {
      fitting.mockRestore();
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
    }
  }, 120_000);

  it("automatically fits notified CFD receipts while respecting the global stop gate", async () => {
    const fixture = await fitFixture();
    const engine = new EngineClient("http://unused.invalid");
    const fitting = vi
      .spyOn(engine, "fitProgressivePolar")
      .mockImplementation(fitUsingPython);
    const predictions = vi
      .spyOn(engine, "predictNeuralFoil")
      .mockRejectedValue(new Error("No baseline is missing"));
    const abort = new AbortController();
    const timeout = setTimeout(() => abort.abort(), 30_000);
    try {
      expect(
        await runProgressiveFitBatch(db, engine, "stopped-fitting"),
      ).toMatchObject({ claimed: 0 });
      await db
        .update(sweeperState)
        .set({ enabled: true })
        .where(eq(sweeperState.id, 1));
      expect(
        await runProgressiveFitBatch(db, engine, "no-cfd-fitting"),
      ).toMatchObject({ claimed: 0 });
      const evidence = await fixture.save(60);
      await db
        .update(resultAttempts)
        .set({
          evidencePayload: {
            solver_active_seconds: 60,
            converged: true,
            cl: 0.7,
            cd: 0.025,
            cm: -0.03,
          },
        })
        .where(eq(resultAttempts.id, evidence));
      await fixture.record([evidence]);
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
      expect(
        await runProgressiveFitBatch(db, engine, "stopped-with-cfd"),
      ).toMatchObject({ claimed: 0 });
      expect(fitting).not.toHaveBeenCalled();
      await db
        .update(sweeperState)
        .set({ enabled: true })
        .where(eq(sweeperState.id, 1));
      const receipts: Record<string, unknown>[] = [];
      await runProgressiveBaselineService(
        db,
        client.sql,
        engine,
        abort.signal,
        (receipt) => {
          receipts.push(receipt);
          if (receipt.component === "progressive-fitting") abort.abort();
        },
      );
      expect(receipts).toContainEqual({
        component: "progressive-fitting",
        claimed: 1,
        stored: 1,
        errors: [],
      });
      expect(fitting).toHaveBeenCalledTimes(1);
      expect(predictions).not.toHaveBeenCalled();
      expect(
        await runProgressiveFitBatch(db, engine, "unchanged-fitting"),
      ).toMatchObject({ claimed: 0 });
      expect(
        await invalidateProgressiveFitPolicy(db, PROGRESSIVE_FIT_POLICY_ID),
      ).toBe(0);
      const readyModels = await db.execute(sql`SELECT work.prediction_id,work.source_version
        FROM progressive_polar_fit_work work JOIN neuralfoil_predictions prediction ON prediction.id=work.prediction_id
        JOIN calculation_epochs epoch ON epoch.id=prediction.epoch_id AND epoch.current
        JOIN progressive_polar_models model ON model.id=work.model_id
        WHERE work.state='ready' AND model.response->'estimate'->>'policy_id'=${PROGRESSIVE_FIT_POLICY_ID}`);
      expect(readyModels.map(row => row.prediction_id)).toContain(fixture.predictionId);
      expect(
        await invalidateProgressiveFitPolicy(db, "isolated-revised-fit-policy"),
      ).toBe(readyModels.length);
      for (const model of readyModels) {
        const [invalidated] = await db.execute(sql`SELECT state,model_id,source_version FROM progressive_polar_fit_work
          WHERE prediction_id=${model.prediction_id}::text`);
        expect(invalidated).toMatchObject({state:"pending",model_id:null});
        expect(Number(invalidated.source_version)).toBe(Number(model.source_version)+1);
      }
      expect((await fixture.acquire())!.source.evidence).toHaveLength(1);
    } finally {
      clearTimeout(timeout);
      abort.abort();
      fitting.mockRestore();
      predictions.mockRestore();
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
    }
  }, 120_000);

  it("reduces actual unconverged histories after producer windowing without losing the source origin", async () => {
    const fixture = await fitFixture();
    const evidenceIds: string[] = [];
    for (const unit of fixture.leases.slice(0, 2)) {
      const evidenceId = await fixture.save(70, "urans", unit.alpha);
      evidenceIds.push(evidenceId);
      const history = JSON.parse(
        execFileSync(
          process.env.XFOILFOAM_PYTHON ?? process.env.PYTHON ?? "python3",
          [resolve(ROOT, "tests/windowed_force_history_fixture.py")],
          {
            cwd: ROOT,
            env: pythonFixtureEnvironment(),
            encoding: "utf8",
            timeout: 20_000,
            input: JSON.stringify({ offset: 203, alpha: unit.alpha }),
          },
        ),
      );
      expect(history.t[0]).toBeCloseTo(history.window_start, 10);
      expect(history.source_start_time).toBe(203);
      await db
        .update(resultAttempts)
        .set({
          evidencePayload: {
            fixture_kind: "synthetic-producer-window-contract",
            solver_active_seconds: 70,
            unsteady: true,
            converged: false,
            force_history: history,
          },
        })
        .where(eq(resultAttempts.id, evidenceId));
    }
    await fixture.record(evidenceIds);
    const lease = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(lease);
    expect(request.histories).toHaveLength(2);
    const response = await fitUsingPython(request);
    expect(
      new Set(response.estimate.contributors.map((row) => row.attempt_id)),
    ).toEqual(new Set(evidenceIds));
    for (const origin of [1e9, "203"]) {
      const invalid = structuredClone(lease);
      for (const evidence of invalid.source.evidence)
        (
          evidence.payload.force_history as Record<string, unknown>
        ).source_start_time = origin;
      expect(buildProgressiveFitRequest(invalid).histories).toHaveLength(0);
    }
    for (const offset of [-500, 500]) {
      const shifted = structuredClone(lease);
      for (const evidence of shifted.source.evidence) {
        const history = evidence.payload.force_history as {
          t: number[];
          source_start_time: number;
          window_start: number;
          window_end: number;
        };
        history.t = history.t.map((value) => value + offset);
        history.source_start_time += offset;
        history.window_start += offset;
        history.window_end += offset;
      }
      expect(buildProgressiveFitRequest(shifted).histories).toHaveLength(2);
    }
    const negative = structuredClone(lease);
    for (const evidence of negative.source.evidence)
      (evidence.payload.force_history as { cd: number[] }).cd[0] = -0.01;
    expect(buildProgressiveFitRequest(negative).histories).toHaveLength(0);
    const transit =
      lease.source.physical.reference.referenceLengthM /
      lease.source.physical.flow.speedMps;
    const partialStartup = structuredClone(lease);
    for (const evidence of partialStartup.source.evidence) {
      const history = evidence.payload.force_history as {
        t: number[];
        source_start_time: number;
        window_start: number;
        window_end: number;
      };
      history.source_start_time = 203;
      history.t = history.t.map(
        (_, index) =>
          203 + (0.6 + (0.9 * index) / (history.t.length - 1)) * transit,
      );
      history.window_start = history.t[0];
      history.window_end = history.t.at(-1)!;
    }
    const suffixRequest = buildProgressiveFitRequest(partialStartup);
    expect(suffixRequest.histories).toHaveLength(2);
    for (const history of suffixRequest.histories)
      expect(history.informative_start).toBeCloseTo(203 + transit, 10);
    const suffixResponse = await fitUsingPython(suffixRequest);
    expect(
      new Set(
        suffixResponse.estimate.contributors.map((row) => row.attempt_id),
      ),
    ).toEqual(new Set(evidenceIds));
    for (const origin of [undefined, null]) {
      const unknown = structuredClone(partialStartup);
      for (const evidence of unknown.source.evidence)
        (
          evidence.payload.force_history as Record<string, unknown>
        ).source_start_time = origin;
      expect(buildProgressiveFitRequest(unknown).histories).toHaveLength(0);
    }
    const startup = structuredClone(partialStartup);
    for (const evidence of startup.source.evidence) {
      const history = evidence.payload.force_history as {
        source_start_time: number;
        window_start: number;
        t: number[];
        window_end: number;
      };
      history.t = history.t.map(
        (_, index) => 203 + (0.5 * transit * index) / (history.t.length - 1),
      );
      history.window_start = history.t[0];
      history.window_end = history.t.at(-1)!;
    }
    expect(buildProgressiveFitRequest(startup).histories).toHaveLength(0);
  }, 30_000);

  it("reduces actual unconverged histories and excludes earlier lineage evidence without inventing points", async () => {
    const fixture = await fitFixture();
    const ids: string[] = [];
    for (const seconds of [60, 70]) {
      const unsteady = seconds === 70;
      const evidence = await fixture.save(seconds, unsteady ? "urans" : "rans");
      ids.push(evidence);
      const coordinate = Array.from({ length: seconds * 2 + 1 }, (_, index) =>
        unsteady ? index / 10 : index,
      );
      await db
        .update(resultAttempts)
        .set({
          evidencePayload: {
            solver_active_seconds: seconds,
            unsteady,
            converged: false,
            error:
              "Convergence not established; no floating point exception detected",
            [unsteady ? "force_history" : "steady_history"]: {
              ...(unsteady
                ? { t: coordinate, window_start: 2 }
                : { iterations: coordinate, window: { start_iter: 2 } }),
              cl: coordinate.map((time) => 0.7 + 0.03 * Math.sin(time)),
              cd: coordinate.map(() => 0.025),
              cm: coordinate.map(() => -0.03),
            },
          },
        })
        .where(eq(resultAttempts.id, evidence));
    }
    await fixture.record(ids);
    const lease = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(lease);
    expect(request.histories).toHaveLength(1);
    expect(request.histories[0]).toMatchObject({
      informative_start: 2,
      correlation_time: null,
      correlation_evidence_id: null,
    });
    expect(request.observations).toHaveLength(1);
    expect(request.observations[0]).toMatchObject({
      eligible: false,
      coefficients: null,
      exclusion_reason: "overlapping_lineage_evidence",
    });
    const response = await fitUsingPython(request);
    expect(response.estimate.contributors).toHaveLength(3);
    expect(
      response.estimate.contributors.every(
        (row) => row.numerical_convergence === "unconverged",
      ),
    ).toBe(true);
    const startup = structuredClone(lease);
    const unsteadySource = startup.source.evidence.find(
      (source) => source.payload.unsteady === true,
    )!;
    unsteadySource.classification = null;
    const history = unsteadySource.payload.force_history as {
      t: number[];
      window_start: number;
    };
    const transit =
      startup.source.physical.reference.referenceLengthM /
      startup.source.physical.flow.speedMps;
    history.t = history.t.map((time) => (time * transit) / 1400);
    history.window_start *= transit / 1400;
    const excludedStartup = buildProgressiveFitRequest(startup);
    expect(excludedStartup.observations).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          attempt_id: unsteadySource.resultAttemptId,
          eligible: false,
          exclusion_reason: "startup_only_history",
        }),
      ]),
    );
    history.t = history.t.map((time) => time + 203);
    history.window_start += 203;
    expect(buildProgressiveFitRequest(startup).observations).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          attempt_id: unsteadySource.resultAttemptId,
          eligible: false,
          exclusion_reason: "startup_only_history",
        }),
      ]),
    );
    expect(
      excludedStartup.histories.every(
        (item) => item.coordinate_kind === "iteration",
      ),
    ).toBe(true);
    unsteadySource.classification = {
      state: "accepted",
      reasons: [],
      version: "isolated-accepted-unsteady-fixture",
    };
    expect(
      buildProgressiveFitRequest(startup).histories.some(
        (item) =>
          item.observation.attempt_id === unsteadySource.resultAttemptId,
      ),
    ).toBe(true);
    unsteadySource.classification = null;
    startup.source.physical.flow.speedMps = 0;
    expect(buildProgressiveFitRequest(startup).observations).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          attempt_id: unsteadySource.resultAttemptId,
          eligible: false,
          exclusion_reason: "missing_physical_history_scale",
        }),
      ]),
    );
    await storeProgressivePolarFit(db, lease, request, response);
    const [reducer] = await db.execute(sql`
      INSERT INTO result_reducer_versions(reducer_key, reducer_version, build_id, policy_sha256)
      VALUES ('isolated-progressive-history', '1', ${PREFIX}, ${analysisContentHash({ fixture: PREFIX })}) RETURNING id
    `);
    const current = request.histories[0].observation;
    const [interpretation] = await db.execute(sql`
      INSERT INTO result_interpretations(result_id, result_attempt_id, reducer_version_id, source,
        input_evidence_signature, state, regime, continuation_reason, max_iat_seconds,
        uncertainty_basis, effective_blocks)
      VALUES (${current.result_id}, ${current.attempt_id}, ${reducer.id}, 'engine_reported',
        'isolated-stored-history-interpretation', 'continuation_required', 'broadband_stationary',
        'additional bounded blocks required', 0.5, 'paired_blocks', 2) RETURNING id
    `);
    const interpreted = (await fixture.acquire())!;
    const interpretedRequest = buildProgressiveFitRequest(interpreted);
    expect(interpretedRequest.histories[0]).toMatchObject({
      correlation_time: 0.5,
      correlation_evidence_id: interpretation.id,
    });
    const interpretedResponse = await fitUsingPython(interpretedRequest);
    const inventedCorrelation = structuredClone(interpretedRequest);
    inventedCorrelation.histories[0].correlation_time = 0.7;
    await expect(
      storeProgressivePolarFit(
        db,
        interpreted,
        inventedCorrelation,
        interpretedResponse,
      ),
    ).rejects.toThrow("matching stored interpretation");
    await storeProgressivePolarFit(
      db,
      interpreted,
      interpretedRequest,
      interpretedResponse,
    );
    for (const source of lease.source.evidence)
      source.payload.failure_disposition = "material_domain";
    const clamped = buildProgressiveFitRequest(lease);
    expect(clamped.histories).toEqual([]);
    expect(
      clamped.observations.every(
        (row) =>
          !row.eligible && row.exclusion_reason === "failure_material_domain",
      ),
    ).toBe(true);
    for (const source of lease.source.evidence) {
      delete source.payload.failure_disposition;
      source.payload.error = "FOAM FATAL ERROR: solver diverged";
    }
    const rejected = buildProgressiveFitRequest(lease);
    expect(rejected.histories).toEqual([]);
    expect(
      rejected.observations.every(
        (row) =>
          !row.eligible &&
          row.exclusion_reason === "divergent_or_fatal_solver_evidence",
      ),
    ).toBe(true);
  }, 120_000);

  it("constructs a working whole-curve fit from real stored coefficients and invalidates it on review changes", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(60);
    await db
      .update(resultAttempts)
      .set({
        evidencePayload: {
          solver_active_seconds: 60,
          converged: true,
          cl: 0.7,
          cd: 0.025,
          cm: -0.03,
        },
      })
      .where(eq(resultAttempts.id, evidence));
    await fixture.record([evidence]);
    const lease = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(lease);
    expect(request.policy.policy_id).toBe(PROGRESSIVE_FIT_POLICY_ID);
    expect(request.policy.calibration_status).toBe("unvalidated");
    expect(request.observations[0]).toMatchObject({
      coefficients: [0.7, 0.025, -0.03],
      eligible: true,
    });
    const response = await fitUsingPython(request);
    expect(response.estimate.best_method).toBe("openfoam_fast");
    const publishedId = await storeProgressivePolarFit(
      db,
      lease,
      request,
      response,
    );
    await invalidateProgressiveFitPolicy(db, "isolated-pending-review-policy");
    const [refreshing] = await db.execute(
      sql`SELECT policy_refresh_model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`,
    );
    expect(refreshing.policy_refresh_model_id).toBe(publishedId);
    const [review] = await db.execute(sql`
      INSERT INTO result_review_verdicts(result_id, verdict, reviewer)
      VALUES (${lease.source.evidence[0].resultId}, 'exclude', 'isolated-progressive-test') RETURNING id
    `);
    const [invalidated] = await db.execute(
      sql`SELECT model_id, policy_refresh_model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`,
    );
    expect(invalidated).toMatchObject({
      model_id: null,
      policy_refresh_model_id: null,
    });
    const excludedLease = (await fixture.acquire())!;
    expect(excludedLease.source.signature).not.toBe(lease.source.signature);
    expect(excludedLease.source.evidence[0].review?.verdict).toBe("exclude");
    const excludedRequest = buildProgressiveFitRequest(excludedLease);
    expect(excludedRequest.observations[0]).toMatchObject({
      eligible: false,
      coefficients: null,
      exclusion_reason: "review_exclude",
    });
    const excludedResponse = await fitUsingPython(excludedRequest);
    expect(excludedResponse.estimate.best_method).toBe("neuralfoil");
    await expect(
      storeProgressivePolarFit(
        db,
        excludedLease,
        {
          ...excludedRequest,
          observations: request.observations,
        },
        excludedResponse,
      ),
    ).rejects.toThrow("eligibility");
    await db.execute(
      sql`UPDATE result_review_verdicts SET note = 'A note is not a changed verdict' WHERE id = ${review.id}`,
    );
    await storeProgressivePolarFit(
      db,
      excludedLease,
      excludedRequest,
      excludedResponse,
    );
    expect(await fixture.acquire()).toBeNull();
    await db.execute(
      sql`UPDATE result_review_verdicts SET "revokedAt" = clock_timestamp() WHERE id = ${review.id}`,
    );
    const restored = (await fixture.acquire())!;
    expect(restored.source.evidence[0].review).toBeNull();
    expect(buildProgressiveFitRequest(restored).observations[0].eligible).toBe(
      true,
    );
  }, 120_000);

  it("invalidates changed classification meaning, not refresh timestamps", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(60);
    await fixture.record([evidence]);
    const oldLease = (await fixture.acquire())!;
    const [classification] = await db.execute(sql`
      INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
        aoa_deg, classifier_version, state, reasons)
      SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-progressive-test', 'needs_urans', '{}'
      FROM result_attempts WHERE id = ${evidence} RETURNING id
    `);
    expect(
      await failProgressivePolarFit(db, oldLease, "stale classification"),
    ).toBe(false);
    const lease = (await fixture.acquire())!;
    expect(lease.source.evidence[0].classification?.state).toBe("needs_urans");
    const request = buildProgressiveFitRequest(lease);
    const response = await fitUsingPython(request);
    await db.execute(
      sql`UPDATE result_classifications SET "updatedAt" = clock_timestamp() WHERE id = ${classification.id}`,
    );
    await storeProgressivePolarFit(db, lease, request, response);
    expect(await fixture.acquire()).toBeNull();
    await invalidateProgressiveFitPolicy(
      db,
      "isolated-pending-classification-policy",
    );
    await db.execute(
      sql`UPDATE result_classifications SET state = 'superseded_by_urans' WHERE id = ${classification.id}`,
    );
    const [invalidated] = await db.execute(
      sql`SELECT model_id, policy_refresh_model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`,
    );
    expect(invalidated).toMatchObject({
      model_id: null,
      policy_refresh_model_id: null,
    });
    const superseded = (await fixture.acquire())!;
    expect(
      buildProgressiveFitRequest(superseded).observations[0].exclusion_reason,
    ).toBe("superseded_by_urans");
    await db.execute(
      sql`DELETE FROM result_classifications WHERE id = ${classification.id}`,
    );
    expect(
      await failProgressivePolarFit(db, superseded, "deleted classification"),
    ).toBe(false);
    expect(
      (await fixture.acquire())!.source.evidence[0].classification,
    ).toBeNull();
  }, 120_000);

  it("publishes a real fitted curve, retains its prior and exposes exact contributor ids without minting solved points", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(40);
    await db
      .update(resultAttempts)
      .set({
        evidencePayload: {
          solver_active_seconds: 40,
          cl: 0.12,
          cd: 0.025,
          cm: -0.035,
          converged: true,
        },
      })
      .where(eq(resultAttempts.id, evidence));
    await fixture.record([evidence]);
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    const response = await fitUsingPython(request);
    const id = await storeProgressivePolarFit(db, lease, request, response);
    expect(await storeProgressivePolarFit(db, lease, request, response)).toBe(
      id,
    );
    const curves = await publicProgressivePolars(
      db,
      originalId,
      fixture.leases[0].revisionId,
    );
    const curve = curves.find((row) => row.targetId === lease.source.targetId)!;
    expect(curve.kind).toBe("estimate");
    expect(curve.conditionKey).toBe(
      progressiveComparisonConditionKey(lease.source.physical),
    );
    expect(curve.curves.map((row) => row.method).sort()).toEqual([
      "composite",
      "neuralfoil",
      "openfoam_fast",
    ]);
    expect(curve.explanation.contributors?.[0].attemptId).toBe(evidence);
    expect(curve.explanation.contributors?.[0].alpha).toBe(
      lease.source.evidence[0].alpha,
    );
    const baseline = curve.curves.find((row) => row.method === "neuralfoil")!;
    const combined = curve.curves.find((row) => row.method === "composite")!;
    expect(combined.metrics?.liftMaximum).toBe(
      Math.max(...combined.samples.map((sample) => sample.cl)),
    );
    expect(combined.metrics?.liftMaximum).toBeGreaterThan(
      baseline.metrics!.liftMaximum,
    );
    expect(combined.metrics?.alphaMinimum).toBe(combined.samples[0].alpha);
    expect(combined.metrics?.alphaMaximum).toBe(combined.samples.at(-1)!.alpha);
    expect(
      combined.samples.every(
        (row, index) => row.cl > baseline.samples[index].cl,
      ),
    ).toBe(true);
    expect(combined.samples.every((row) => row.lower!.cd > 0)).toBe(true);
    const cells = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, fixture.composed.jobId));
    expect(
      cells.every(
        (row) => row.currentResultAttemptId === null && row.status === "queued",
      ),
    ).toBe(true);
    await expect(
      db.execute(
        sql`UPDATE progressive_polar_models SET source_signature = ${"0".repeat(64)} WHERE id = ${id}`,
      ),
    ).rejects.toThrow("immutable");
    await fixture.record([evidence]);
    expect(await fixture.acquire()).toBeNull();
  }, 120_000);

  it("invalidates an in-flight fit when new CFD arrives and records excluded attempts without fabricated coefficients", async () => {
    const fixture = await fitFixture();
    const oldLease = (await fixture.acquire())!;
    const oldRequest = fittingRequest(oldLease);
    const oldResponse = await fitUsingPython(oldRequest);
    await fixture.record([await fixture.save(50)]);
    await expect(
      storeProgressivePolarFit(db, oldLease, oldRequest, oldResponse),
    ).rejects.toThrow("Obsolete or expired");
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    expect(request.observations[0].coefficients).toBeNull();
    const response = await fitUsingPython(request);
    await storeProgressivePolarFit(db, lease, request, response);
    expect(response.estimate.contributors).toEqual([]);
    expect(response.estimate.excluded).toHaveLength(1);
    const [work] = await db.execute(
      sql`SELECT state, model_id FROM progressive_polar_fit_work WHERE prediction_id = ${fixture.predictionId}`,
    );
    expect(work.state).toBe("ready");
    expect(work.model_id).toBeTruthy();
  }, 120_000);

  it("invalidates selected models on receipt removal and does not suppress deletion of raw attempts", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(20);
    await fixture.record([evidence]);
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    await storeProgressivePolarFit(
      db,
      lease,
      request,
      await fitUsingPython(request),
    );
    await db.delete(resultAttempts).where(eq(resultAttempts.id, evidence));
    expect(
      await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, evidence)),
    ).toEqual([]);
    const [work] = await db.execute(
      sql`SELECT state, model_id FROM progressive_polar_fit_work WHERE prediction_id = ${fixture.predictionId}`,
    );
    expect(work).toMatchObject({ state: "pending", model_id: null });
    const refreshed = (await fixture.acquire())!;
    expect(refreshed.source.evidence).toEqual([]);
  }, 120_000);

  it("rejects changed prior coefficients, response ownership and invented fidelity", async () => {
    const fixture = await fitFixture();
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    const response = await fitUsingPython(request);
    const changed = structuredClone(request);
    changed.prior.coefficients[0][0] += 1;
    await expect(
      storeProgressivePolarFit(db, lease, changed, response),
    ).rejects.toThrow("stored NeuralFoil");
    await expect(
      storeProgressivePolarFit(db, lease, request, {
        ...response,
        epoch_id: randomUUID(),
      }),
    ).rejects.toThrow("exact request");
    await expect(
      storeProgressivePolarFit(db, lease, request, {
        ...response,
        estimate: { ...response.estimate, best_method: "openfoam_precise" },
      }),
    ).rejects.toThrow("contributing methods");
    await rotateCalculationEpoch(db, "isolated fit epoch reset");
    await expect(
      storeProgressivePolarFit(db, lease, request, response),
    ).rejects.toThrow("Obsolete fitted polar calculation epoch");
  }, 120_000);

  it("keeps the same-evidence published curve visible through policy refresh and replaces it atomically", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(40);
    await db
      .update(resultAttempts)
      .set({
        evidencePayload: {
          solver_active_seconds: 40,
          cl: 0.4,
          cd: 0.03,
          cm: -0.02,
          converged: true,
        },
      })
      .where(eq(resultAttempts.id, evidence));
    await fixture.record([evidence]);
    const original = (await fixture.acquire())!;
    const request = buildProgressiveFitRequest(original);
    const response = await fitUsingPython(request);
    const modelId = await storeProgressivePolarFit(
      db,
      original,
      request,
      response,
    );
    const readCurve = async () =>
      (
        await publicProgressivePolars(
          db,
          originalId,
          fixture.leases[0].revisionId,
        )
      ).find((polar) => polar.targetId === original.source.targetId);
    const published = await readCurve();
    expect(published?.modelId).toBe(modelId);
    expect(
      await invalidateProgressiveFitPolicy(db, request.policy.policy_id),
    ).toBeGreaterThanOrEqual(0);
    expect(
      await invalidateProgressiveFitPolicy(db, "isolated-policy-replacement"),
    ).toBeGreaterThanOrEqual(1);
    expect(await readCurve()).toEqual(published);
    const superseded = (await fixture.acquire())!;
    expect(
      await invalidateProgressiveFitPolicy(db, "isolated-policy-replacement"),
    ).toBe(0);
    expect(
      await invalidateProgressiveFitPolicy(
        db,
        "isolated-policy-replacement-next",
      ),
    ).toBeGreaterThanOrEqual(1);
    expect(
      await failProgressivePolarFit(
        db,
        superseded,
        "late superseded policy failure",
      ),
    ).toBe(false);
    const replacement = (await fixture.acquire())!;
    expect(await readCurve()).toEqual(published);
    expect(replacement.source.signature).toBe(original.source.signature);
    expect(replacement.sourceVersion).toBeGreaterThan(original.sourceVersion);
    const nextRequest = buildProgressiveFitRequest(replacement);
    const wrongResponse = await fitUsingPython(nextRequest);
    await expect(
      storeProgressivePolarFit(db, replacement, nextRequest, wrongResponse),
    ).rejects.toThrow("requested refresh policy");
    expect(await readCurve()).toEqual(published);
    nextRequest.policy = {
      ...nextRequest.policy,
      policy_id: "isolated-policy-replacement-next",
      correlation_length_deg: 2.5,
    };
    const nextResponse = await fitUsingPython(nextRequest);
    const nextModelId = await storeProgressivePolarFit(
      db,
      replacement,
      nextRequest,
      nextResponse,
    );
    expect(nextModelId).not.toBe(modelId);
    expect((await readCurve())?.modelId).toBe(nextModelId);
    const [ready] = await db.execute(
      sql`SELECT state, model_id, policy_refresh_model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`,
    );
    expect(ready).toMatchObject({
      state: "ready",
      model_id: nextModelId,
      policy_refresh_model_id: null,
    });
    await invalidateProgressiveFitPolicy(db, "isolated-next-policy");
    await db.execute(
      sql`DELETE FROM progressive_polar_model_evidence WHERE model_id=${nextModelId}`,
    );
    expect((await readCurve())?.kind).toBe("prediction");
    const [invalidated] = await db.execute(
      sql`SELECT policy_refresh_model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`,
    );
    expect(invalidated.policy_refresh_model_id).toBeNull();
  }, 120_000);

  it("caps fit retries and prevents a stale worker from failing its replacement", async () => {
    const fixture = await fitFixture();
    const oldLease = (await fixture.acquire())!;
    await db.execute(
      sql`UPDATE progressive_polar_fit_work SET lease_until = clock_timestamp() - interval '1 second' WHERE prediction_id = ${fixture.predictionId}`,
    );
    const replacement = (await fixture.acquire())!;
    expect(await failProgressivePolarFit(db, oldLease, "late response")).toBe(
      false,
    );
    expect(
      await failProgressivePolarFit(db, replacement, "temporary fit failure"),
    ).toBe(true);
    const third = (await fixture.acquire())!;
    expect(await failProgressivePolarFit(db, third, "third fit failure")).toBe(
      true,
    );
    expect(await fixture.acquire()).toBeNull();
    const [work] = await db.execute(
      sql`SELECT state, attempts FROM progressive_polar_fit_work WHERE prediction_id = ${fixture.predictionId}`,
    );
    expect(work).toMatchObject({ state: "gap", attempts: 3 });
  });

  it("quarantines a mismatched source receipt without repeatedly claiming it", async () => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(60);
    await fixture.record([evidence]);
    await db
      .update(resultAttempts)
      .set({ evidencePayload: { solver_active_seconds: 61 } })
      .where(eq(resultAttempts.id, evidence));
    expect(await fixture.acquire()).toBeNull();
    const [work] = await db.execute(
      sql`SELECT state, error FROM progressive_polar_fit_work WHERE prediction_id = ${fixture.predictionId}`,
    );
    expect(work).toMatchObject({
      state: "gap",
      error: expect.stringContaining("immutable evidence receipt"),
    });
    expect(await fixture.acquire()).toBeNull();
  });

  it.each([false, true])("fits exact stored unsteady samples without duplicating raw histories in the model cache (lineage guard %s)", async (lineageGuard) => {
    const fixture = await fitFixture();
    const evidence = await fixture.save(60);
    const coordinate = Array.from({ length: 161 }, (_, index) => index / 20);
    const forceHistory = {
      t: coordinate,
      cl: coordinate.map((time) => 0.2 + 0.04 * Math.sin(2 * Math.PI * time)),
      cd: coordinate.map(
        (time) => 0.025 + 0.002 * Math.cos(2 * Math.PI * time),
      ),
      cm: coordinate.map(
        (time) => -0.03 + 0.001 * Math.sin(2 * Math.PI * time),
      ),
    };
    await db
      .update(resultAttempts)
      .set({
        evidencePayload: {
          solver_active_seconds: 60,
          unsteady: true,
          converged: false,
          force_history: forceHistory,
        },
      })
      .where(eq(resultAttempts.id, evidence));
    await fixture.record([evidence]);
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    const observation = {
      ...request.observations[0],
      eligible: true,
      exclusion_reason: null,
      statistical_certification: "informative_uncertified",
    };
    request.observations = [];
    request.histories = [
      {
        observation,
        artifact_sha256: analysisContentHash(forceHistory),
        coordinate_kind: "physical_time",
        coordinate,
        coefficients: coordinate.map((_, index) => [
          forceHistory.cl[index],
          forceHistory.cd[index],
          forceHistory.cm[index],
        ]),
        informative_start: 2,
        correlation_time: null,
        correlation_evidence_id: null,
      },
    ];
    request.history_policy = {
      block_duration: 2,
      minimum_samples: 4,
      noise_floor: [0.01, 0.001, 0.002],
    };
    if (lineageGuard) {
      request.policy.lineage_conflict_probability = 0.01;
      request.policy.policy_id = "isolated-group-conflict-policy";
    }
    const response = await fitUsingPython(request);
    expect(response.estimate.contributors).toHaveLength(3);
    const originalAttempts = await db.select().from(resultAttempts).where(eq(resultAttempts.id, evidence));
    if (lineageGuard) {
      expect(response.estimate.version).toBe("progressive-polar-gp-v4");
      expect(response.estimate.conflict_diagnostics?.groups).toHaveLength(1);
      for (const change of ["missing", "foreign", "cutoff", "dimension", "variance", "grouping", "probability"]) {
        const tampered = structuredClone(response);
        const diagnostic = tampered.estimate.conflict_diagnostics!;
        if (change === "missing") delete tampered.estimate.conflict_diagnostics;
        if (change === "foreign") diagnostic.groups[0].observation_ids[0] = "foreign-window";
        if (change === "cutoff") diagnostic.groups[0].coefficients[0].mean_cutoff += 1;
        if (change === "dimension") diagnostic.groups[0].coefficients[0].mean_dimension += 1;
        if (change === "variance") diagnostic.groups[0].coefficients[0].shared_variance += 1;
        if (change === "grouping") diagnostic.groups[0].lineage_id = "foreign-lineage";
        if (change === "probability") diagnostic.model_family_tail_probability = 0.05;
        await expect(storeProgressivePolarFit(db, lease, request, tampered)).rejects.toThrow("conflict diagnostics");
      }
    }
    const changed = structuredClone(request);
    changed.histories[0].coefficients[0][0] += 1;
    await expect(
      storeProgressivePolarFit(db, lease, changed, response),
    ).rejects.toThrow("immutable source");
    await expect(
      storeProgressivePolarFit(
        db,
        lease,
        { ...request, histories: [] },
        response,
      ),
    ).rejects.toThrow("every source attempt");
    const id = await storeProgressivePolarFit(db, lease, request, response);
    const [stored] = await db.execute(
      sql`SELECT request,response FROM progressive_polar_models WHERE id = ${id}`,
    );
    const manifest = stored.request as {
      kind: string;
      histories: Array<Record<string, unknown>>;
    };
    expect(manifest.kind).toBe("progressive-fit-replay-manifest-v1");
    expect(manifest.histories[0].sample_count).toBe(161);
    expect(manifest.histories[0]).not.toHaveProperty("coordinate");
    expect(manifest.histories[0]).not.toHaveProperty("coefficients");
    expect(stored.response).toEqual(response);
    expect(await db.select().from(resultAttempts).where(eq(resultAttempts.id, evidence))).toEqual(originalAttempts);
  }, 120_000);
});

describe("progressive CFD evidence accounting", () => {
  const recoveryMediumIds: string[] = [];
  afterAll(async () => {
    if (recoveryMediumIds.length)
      await db.delete(mediums).where(inArray(mediums.id, recoveryMediumIds));
  });
  async function retainStorageRecoveryArchive(
    connection: DB,
    delivery: Parameters<typeof recordProgressiveRemoteEvidenceReceipt>[1],
  ) {
    const [attempt] = await connection
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.id, delivery.resultAttemptId));
    const [solver] = await connection.execute(
      sql`SELECT instance_id FROM registered_remote_solvers WHERE id=${delivery.solverId}::uuid`,
    );
    const [point] =
      await connection.execute(sql`SELECT id FROM sync_sweep_promise_points
            WHERE promise_id=${delivery.promiseId}::uuid AND aoa_deg=${delivery.aoaDeg}`);
    const uploadId = randomUUID();
    const identity = {
      bucket: "isolated-storage-recovery",
      objectKey: `solver-evidence/v1/sha256/cc/${"c".repeat(64)}.tar.zst`,
      generation: "9007199254740993123",
      crc32c: "ImIEBA==",
      storedSha256: "c".repeat(64),
      storedByteSize: 500,
      tarSha256: "d".repeat(64),
      tarByteSize: 1500,
      manifestSha256: progressiveArchiveManifestSha256,
      manifestByteSize: progressiveArchiveManifestBytes.byteLength,
      zstdLevel: 3,
      bundledFileCount: 1,
      verifiedAt: new Date(),
    };
    const owner = {
      resultId: attempt.resultId!,
      resultAttemptId: attempt.id,
      airfoilId: attempt.airfoilId,
      simJobId: attempt.simJobId,
      engineJobId: attempt.engineJobId,
      engineCaseSlug: attempt.engineCaseSlug,
      methodKey: attempt.methodKey,
      solverImplementationId: attempt.solverImplementationId,
      solverRuntimeBuildId: attempt.solverRuntimeBuildId,
      aoaDeg: attempt.aoaDeg,
    };
    await connection.execute(sql`UPDATE sync_sweep_promises SET source_instance_id=${solver.instance_id},
            request_payload=coalesce(request_payload, '{}'::jsonb) || ${JSON.stringify({ solverId: delivery.solverId })}::jsonb
            WHERE id=${delivery.promiseId}::uuid`);
    await connection.insert(syncBrokeredEvidenceUploads).values({
      ...identity,
      id: uploadId,
      idempotencyKey: randomUUID(),
      state: "verified",
      promiseId: delivery.promiseId,
      promisePointId: String(point.id),
      solverId: delivery.solverId,
      sourceInstanceId: String(solver.instance_id),
      remoteResultId: delivery.remoteResultId,
      remoteResultAttemptId: delivery.remoteResultAttemptId,
      aoaDeg: delivery.aoaDeg,
      engineJobId: delivery.engineJobId,
      engineCaseSlug: delivery.engineCaseSlug,
    });
    const [bundle] = await connection
      .insert(solverEvidenceArtifacts)
      .values({
        ...owner,
        kind: "engine_bundle",
        storageKey: identity.objectKey,
        mimeType: "application/zstd",
        sha256: identity.storedSha256,
        byteSize: identity.storedByteSize,
        metadata: {
          ...identity,
          remoteEvidenceUploadId: uploadId,
          storageBackend: "gcs",
        },
      })
      .returning();
    const [manifest] = await connection
      .insert(solverEvidenceArtifacts)
      .values({
        ...owner,
        kind: "manifest",
        storageKey: `${identity.objectKey}.manifest`,
        mimeType: "application/json",
        sha256: identity.manifestSha256,
        byteSize: identity.manifestByteSize,
      })
      .returning();
    await connection
      .update(syncBrokeredEvidenceUploads)
      .set({
        state: "bound",
        boundAt: new Date(),
        canonicalResultId: attempt.resultId,
        canonicalResultAttemptId: attempt.id,
        canonicalArtifactId: bundle.id,
      })
      .where(eq(syncBrokeredEvidenceUploads.id, uploadId));
    await registerVerifiedBrokeredEvidenceArchive(connection, {
      resultId: attempt.resultId!,
      resultAttemptId: attempt.id,
      sourceArtifactId: bundle.id,
      manifestArtifactId: manifest.id,
      evidenceBase: "isolated-case",
      identity,
      memberSet: progressiveArchiveMembers,
    });
    expect(
      await readProgressiveEvidenceCustodyReceipt(connection, delivery, uploadId),
    ).toMatchObject({ canonical: { resultAttemptId: attempt.id } });
  }

  async function prepareStorageRecoveryProbeFixture(
    connection: DB,
    fixture: Awaited<ReturnType<typeof cfdEvidenceFixture>>,
    solverId: string,
    steadyHistory?: SteadyHistory,
    bindArchive: typeof retainStorageRecoveryArchive = retainStorageRecoveryArchive,
  ) {
    const lease = fixture.leases[0];
    const [job] = await connection
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, fixture.composed.jobId));
    const promiseId = randomUUID();
    await connection.execute(sql`
        UPDATE sim_jobs SET status='pending', engine_job_id=NULL, engine_state=NULL
        WHERE id=${job.id}::uuid
      `);
    await connection.execute(sql`
        INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id,
          simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, ${fixture.leases.length}, clock_timestamp()+interval '1 hour')
      `);
    await connection.execute(sql`
        INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id,
          simulation_preset_revision_id, aoa_deg)
        SELECT ${promiseId}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, alpha
        FROM unnest(ARRAY[${sql.join(fixture.leases.map(unit => sql`${unit.alpha}`), sql`,`)}]::double precision[]) alpha
      `);
    const bound = await bindProgressiveRemoteDispatch(connection, {
      simJobId: job.id,
      solverId,
      promiseId,
    });
    const result = progressiveRemoteEvidenceResult(bound.envelope);
    result.state = "completed";
    const polar = result.polars[0];
    polar.reynolds = fixture.execution.snapshot.derived.reynolds;
    polar.mach = fixture.execution.snapshot.derived.mach;
    const point = polar.attempts![0];
    if (steadyHistory) {
      point.steady_history = steadyHistory;
      point.fidelity = "rans";
      result.mesh_recovery_version = 3;
    }
    point.error = null;
    delete point.failure_disposition;
    point.evidence_artifacts = [
      {
        kind: "manifest",
        path: "evidence_manifest.json",
        mime_type: "application/json",
        sha256: progressiveArchiveManifestSha256,
        byte_size: progressiveArchiveManifestBytes.byteLength,
      },
    ];
    const report: ProgressiveRemoteReport = {
      version: 1,
      solverId,
      promiseId,
      executionId: job.id,
      assignmentSignature: bound.envelope.contentSignature,
      sequence: 1,
      status: {
        job_id: job.id,
        state: "completed",
        total_cases: fixture.leases.length,
        completed_cases: 1,
        engine: result.engine,
      },
      result,
      stopProof: { ...executionStopProof(job.id), ...(steadyHistory && { ownership_basis: "recorded_execution_namespace" as const }) },
    };
    const reported = await storeProgressiveRemoteReport(connection, {
      solverId,
      promiseId,
      executionId: job.id,
      report,
    });
    const source = resolveProgressiveReportedPoint(result, {
      alpha: lease.alpha,
      speed: polar.speed,
      chord: polar.chord,
      caseSlug: "isolated-reported-case",
    });
    const projection = progressiveRemotePointProjection({
      ...source,
      envelope: bound.envelope,
      report,
    });
    const [cell] = await connection.execute(sql`
        SELECT id, bc_id FROM results
        WHERE sim_job_id=${job.id}::uuid AND aoa_deg=${lease.alpha}
      `);
    const [attempt] = await connection
      .insert(resultAttempts)
      .values({
        resultId: String(cell.id),
        airfoilId: job.airfoilId,
        bcId: String(cell.bc_id),
        simulationPresetRevisionId: job.simulationPresetRevisionId,
        simJobId: job.id,
        engineJobId: job.id,
        engineCaseSlug: projection.engineCaseSlug,
        aoaDeg: projection.aoaDeg,
        status: projection.status,
        source: projection.source,
        regime: projection.regime,
        cl: projection.cl,
        cd: projection.cd,
        cm: projection.cm,
        clCd: projection.clCd,
        clStd: projection.clStd,
        cdStd: projection.cdStd,
        cmStd: projection.cmStd,
        stalled: projection.stalled,
        unsteady: projection.unsteady,
        converged: projection.converged,
        finalResidual: projection.finalResidual,
        iterations: projection.iterations,
        yPlusAvg: projection.yPlusAvg,
        yPlusMax: projection.yPlusMax,
        nCells: projection.nCells,
        firstOrderFallback: projection.firstOrderFallback,
        strouhal: projection.strouhal,
        error: projection.error,
        qualityWarnings: projection.qualityWarnings,
        methodKey: projection.methodKey,
        evidencePayload: projection.evidencePayload,
        validForPolar: false,
      })
      .returning();
    // Exercise the job classifier before a stored classification exists.
    if (!steadyHistory) await connection.execute(sql`
        INSERT INTO result_classifications(result_attempt_id, airfoil_id,
          simulation_preset_revision_id, aoa_deg, classifier_version, state, reasons)
        VALUES (${attempt.id}::uuid, ${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid, ${lease.alpha},
          'storage-probe-fixture', 'rejected', '{}')
      `);
    await connection.execute(sql`
        UPDATE sim_jobs SET status=${steadyHistory ? "cancelled" : "done"}::sim_job_status, engine_job_id=id::text, engine_state='completed',
          "ingestedAt"=clock_timestamp(), "finishedAt"=clock_timestamp(),
          ingest_lease_token=NULL, ingest_lease_expires_at=NULL
        WHERE id=${job.id}::uuid
      `);
    await acknowledgeProgressiveCfdExecutionStop(connection, {
      simJobId: job.id,
      proof: report.stopProof!,
    });
    await connection.execute(sql`
        UPDATE progressive_cfd_attempts SET outcome='failed', finished_at=clock_timestamp()
        WHERE sim_job_id=${job.id}::uuid
      `);
    await connection.execute(sql`
        UPDATE progressive_cfd_units SET state='gap', lease_token=NULL, lease_owner=NULL,
          lease_until=NULL WHERE id IN (SELECT unit_id FROM progressive_cfd_attempts WHERE sim_job_id=${job.id}::uuid)
      `);
    await connection.execute(sql`
        UPDATE sync_sweep_promises SET status=${steadyHistory ? "cancelled" : "expired"}::sync_promise_status, "expiresAt"=clock_timestamp()-interval '1 second'
        WHERE id=${promiseId}::uuid
      `);
    const delivery = {
      solverId,
      promiseId,
      engineJobId: job.id,
      aoaDeg: lease.alpha,
      engineCaseSlug: "isolated-reported-case",
      progressiveEvidence: {
        sequence: 1,
        reportContentSignature: reported.contentSignature,
        pointContentSignature: source.contentSignature,
      },
      remoteResultId: randomUUID(),
      remoteResultAttemptId: randomUUID(),
      resultAttemptId: attempt.id,
    };
    await recordProgressiveRemoteEvidenceReceipt(connection, {
      ...delivery,
      storageOnly: true,
    });
    await bindArchive(connection, delivery);
    return { jobId: job.id, promiseId, resultAttemptId: attempt.id, delivery };
  }

  async function withHistoryDatabaseCopy<T>(run: (connection: DB) => Promise<T>): Promise<T> {
    // Retained broker and report ownership is intentionally immutable. Exercise
    // real committed transactions and recovery in a disposable database copy.
    const copy = `stopped_history_${randomUUID().replaceAll("-", "")}`;
    await client.sql.end();
    try {
      await admin.unsafe(`CREATE DATABASE "${copy}" TEMPLATE "${DATABASE}"`);
      const url = new URL(targetUrl);
      url.pathname = `/${copy}`;
      const owned = createClient({ url: url.toString(), max: 4 });
      try {
        return await run(owned.db);
      } finally {
        await owned.sql.end();
      }
    } finally {
      await admin.unsafe(`DROP DATABASE IF EXISTS "${copy}"`);
      client = createClient({ url: targetUrl.toString(), max: 4 });
      db = client.db;
    }
  }

  it("shortens and replays a stopped progressive stage-3 history with the same fit and source bytes", async () => {
    const fixture = await cfdEvidenceFixture(33.732, 3, [], [0, 2], false, undefined, {}, 2, true, true);
    await withHistoryDatabaseCopy(async (connection) => {
      const { verifyStoppedAttemptHistory, stoppedHistoryFixture } = await import("./progressive-stopped-history-fixture");
      const solverId = randomUUID();
      await connection.execute(sql`UPDATE sweeper_state SET enabled=true,admission_fence_active=false,disk_admission_blocked=false WHERE id=1`);
      await connection.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
        VALUES (${solverId}::uuid,${randomUUID()},'stopped history fixture',96,96,96,${analysisContentHash(randomUUID())})`);
      const { delivery } = await prepareStorageRecoveryProbeFixture(connection, fixture, solverId, stoppedHistoryFixture());
      await verifyStoppedAttemptHistory(connection, delivery, fixture.leases[0], fitUsingPython);
    });
  }, 120_000);

  it("publishes the exact pointerless URANS cycle history after verified offload", async () => {
    const angles = [0, 2, 4];
    const fixture = await cfdEvidenceFixture(34.347, 3, [], angles, false, undefined, {}, 3,
      false, false, 1, { legacyPolicy: true, minimumCriticalMach: 0.8 });
    expect(fixture.leases[0].recipe.selection).toMatchObject({ solver: "pimpleFoam" });
    const { verifyUransAttemptPublication } = await import("./urans-attempt-publication-fixture");
    await withHistoryDatabaseCopy(db => verifyUransAttemptPublication(db, fixture.composed.jobId, angles));
  }, 120_000);

  it("shortens current and historical receipt-bearing RANS histories with identical fit and replay", async () => {
    const fixture = await cfdEvidenceFixture(33.741, 2, [], [0, 2], false, undefined, {}, 2);
    const { verifyReceiptBearingHistory } = await import("./attempt-receipt-source-fixture");
    await withHistoryDatabaseCopy((connection) => verifyReceiptBearingHistory(connection, fixture, fitUsingPython));
    await withHistoryDatabaseCopy((connection) => verifyReceiptBearingHistory(connection, fixture, fitUsingPython, true));
  }, 120_000);

  it("replays a signed remote point after its receipt-bearing RANS history moves to storage", async () => {
    const fixture = await cfdEvidenceFixture(33.749, 2, [], [0, 2], false, undefined, {}, 2, true);
    const priorRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
    try {
      for (const shortReceipt of [false, true]) await withHistoryDatabaseCopy(async (connection) => {
        const { stoppedHistoryFixture } = await import("./progressive-stopped-history-fixture");
        const { bindReceiptBearingSignedArchive, verifyReceiptBearingSignedTransition } = await import("./receipt-bearing-signed-replay-fixture");
        const solverId = randomUUID();
        await connection.execute(sql`UPDATE sweeper_state SET enabled=true,admission_fence_active=false,disk_admission_blocked=false WHERE id=1`);
        await connection.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
          VALUES (${solverId}::uuid,${randomUUID()},'signed history fixture',96,96,96,${analysisContentHash(randomUUID())})`);
        const { delivery } = await prepareStorageRecoveryProbeFixture(
          connection, fixture, solverId, stoppedHistoryFixture(shortReceipt ? 14 : 1500), bindReceiptBearingSignedArchive,
        );
        const [campaignRow] = await connection.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${fixture.campaignId}::uuid`);
        const lease = fixture.leases[0]!;
        const recovery = await recoverProgressiveStorageOnlyEvidence(connection, {
          campaignId: fixture.campaignId, epochId: lease.epochId, generationId: lease.generationId,
          planRevisionId: String(campaignRow.current_plan_revision_id), stage: 2,
        }, { limit: 1 });
        expect(recovery).toMatchObject({ selected: 1, linked: 1, errors: 0 });
        await verifyReceiptBearingSignedTransition(connection, delivery, shortReceipt);
      });
    } finally {
      if (priorRole === undefined) delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
      else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = priorRole;
    }
  }, 120_000);

  it.each([
    "accepted",
    "rejected",
    "missing-manifest",
    "first-missing-manifest",
    "wrong-reynolds",
    "wrong-mach",
    "wrong-speed",
    "wrong-chord",
  ] as const)(
    "republishes current-scope storage-only evidence append-only and remains idempotent (%s)",
    async (scientificState) => {
      const sample =
        scientificState === "rejected"
          ? {
              speed: 1021.025,
              chord: 2,
              reynolds: 139240439.53000966,
              integerReynolds: 139240440,
            }
          : {
              speed: 166,
              chord: 0.05,
              reynolds: 565948.7515482384,
              integerReynolds: 565949,
            };
      const [sampleMedium] = await db
        .insert(mediums)
        .values({
          slug: `${PREFIX}-storage-physical-${scientificState}`,
          name: "Storage recovery physical fixture",
          phase: "gas",
          density: 1.2250159925164,
          viscosityModel: "constant",
          constantDynamicViscosity: 0.000017965642136449674,
          dynamicViscosity: 0.000017965642136449674,
          kinematicViscosity: 0.000014665638853861052,
          speedOfSound: 1021.025 / 2.999995562302545,
        })
        .returning();
      recoveryMediumIds.push(sampleMedium.id);
      const fixture = await cfdEvidenceFixture(
        sample.speed,
        2,
        [],
        [0, 2],
        false,
        undefined,
        { mediumId: sampleMedium.id, chordM: sample.chord },
      );
      const rollback = new Error("rollback isolated storage recovery fixture");
      await db
        .transaction(async (transaction) => {
          const db = transaction as unknown as DB;
          const lease = fixture.leases[0];
          const [job] = await db
            .select()
            .from(simJobs)
            .where(eq(simJobs.id, fixture.composed.jobId));
          const [campaignRow] = await db.execute(
            sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id = ${fixture.campaignId}::uuid`,
          );
          const solverId = randomUUID();
          const promiseId = randomUUID();
          const [admission] = await db.execute(
            sql`SELECT enabled, admission_fence_active, disk_admission_blocked FROM sweeper_state WHERE id=1`,
          );
          const [syncRole] = await db.execute(
            sql`SELECT id, remote_solver_enabled FROM sync_api_settings LIMIT 1`,
          );
          const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
          try {
            process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
            await db.execute(
              sql`UPDATE sweeper_state SET enabled=true, admission_fence_active=false, disk_admission_blocked=false WHERE id=1`,
            );
            await db.execute(
              sql`UPDATE sync_api_settings SET remote_solver_enabled=false WHERE id=${syncRole.id}`,
            );
            await db.execute(
              sql`UPDATE sim_jobs SET status='pending', engine_job_id=NULL, engine_state=NULL WHERE id=${job.id}::uuid`,
            );
            await db.execute(sql`
              INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises, auth_token_hash)
              VALUES (${solverId}::uuid, ${randomUUID()}, 'storage recovery fixture', 96, 96, 96, ${analysisContentHash(randomUUID())})
            `);
            await db.execute(sql`
              INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
              VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid,
                ${job.simulationPresetRevisionId}::uuid, ${fixture.leases.length}, clock_timestamp() + interval '1 hour')
            `);
            await db.execute(sql`
              INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
              VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})
            `);
            for (const sibling of fixture.leases.slice(1))
              await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
                VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${sibling.alpha})`);
            const bound = await bindProgressiveRemoteDispatch(db, {
              simJobId: job.id,
              solverId,
              promiseId,
            });
            const baseResult = progressiveRemoteEvidenceResult(
              bound.envelope,
            ) as any;
            const basePolar = baseResult.polars[0];
            const basePoint = basePolar.attempts[0];
            const {
              error: _error,
              failure_disposition: _failure,
              ...point
            } = basePoint;
            const physical = fixture.execution.snapshot;
            expect(physical.flowState.speedMps).toBe(sample.speed);
            expect(physical.referenceGeometry.referenceLengthM).toBe(
              sample.chord,
            );
            expect(physical.derived.reynolds).toBe(sample.integerReynolds);
            const result = {
              ...baseResult,
              state: "completed",
              polars: [
                {
                  ...basePolar,
                  speed: physical.flowState.speedMps,
                  chord: physical.referenceGeometry.referenceLengthM,
                  reynolds:
                    scientificState === "wrong-reynolds"
                      ? sample.reynolds + 1
                      : sample.reynolds,
                  mach:
                    scientificState === "wrong-mach"
                      ? physical.derived.mach! + 0.01
                      : null,
                  attempts: fixture.leases.map((selected) => ({
                    ...point,
                    aoa_deg: selected.alpha,
                    converged: scientificState === "accepted",
                    error: null,
                    evidence_artifacts:
                      scientificState === "missing-manifest" ||
                      (scientificState === "first-missing-manifest" &&
                        selected.alpha === fixture.leases[0].alpha)
                        ? []
                        : [
                            {
                              kind: "manifest",
                              path: "evidence_manifest.json",
                              mime_type: "application/json",
                              sha256: progressiveArchiveManifestSha256,
                              byte_size:
                                progressiveArchiveManifestBytes.byteLength,
                            },
                          ],
                  })),
                },
              ],
            };
            const report: ProgressiveRemoteReport = {
              version: 1,
              solverId,
              promiseId,
              executionId: job.id,
              assignmentSignature: bound.envelope.contentSignature,
              sequence: scientificState === "first-missing-manifest" ? 2 : 1,
              status: {
                job_id: job.id,
                state: "completed",
                total_cases: fixture.leases.length,
                completed_cases: fixture.leases.length,
                engine: result.engine,
              },
              result,
              stopProof: executionStopProof(job.id),
            };
            if (
              scientificState === "wrong-speed" ||
              scientificState === "wrong-chord"
            ) {
              const changed = structuredClone(report);
              const coordinate =
                scientificState === "wrong-speed" ? "speed" : "chord";
              changed.result!.polars[0][coordinate] += 1;
              await expect(
                storeProgressiveRemoteReport(db, {
                  solverId,
                  promiseId,
                  executionId: job.id,
                  report: changed,
                }),
              ).rejects.toThrow("Remote result changes the assigned polar scope");
              expect(
                await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_evidence evidence
                  JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
                  WHERE attempt.sim_job_id=${job.id}::uuid`),
              ).toEqual([{ count: 0 }]);
              throw rollback;
            }
            if (scientificState === "first-missing-manifest") {
              await storeProgressiveRemoteReport(db, {
                solverId,
                promiseId,
                executionId: job.id,
                report: {
                  ...report,
                  sequence: 1,
                  status: {
                    ...report.status,
                    state: "running",
                    completed_cases: 1,
                  },
                  result: {
                    ...result,
                    state: "running",
                    polars: [
                      {
                        ...result.polars[0],
                        attempts: [result.polars[0].attempts[0]],
                      },
                    ],
                  },
                  stopProof: null,
                },
              });
            }
            await storeProgressiveRemoteReport(db, {
              solverId,
              promiseId,
              executionId: job.id,
              report,
            });
            const stored = [];
            for (const selected of fixture.leases) {
              const source = resolveProgressiveReportedPoint(result, {
                alpha: selected.alpha,
                speed: physical.flowState.speedMps,
                chord: physical.referenceGeometry.referenceLengthM,
                caseSlug: "isolated-reported-case",
              });
              const projection = progressiveRemotePointProjection({
                ...source,
                envelope: bound.envelope,
                report,
              });
              const [cell] = await db.execute(
                sql`SELECT id, bc_id FROM results WHERE sim_job_id = ${job.id}::uuid AND aoa_deg = ${selected.alpha}`,
              );
              await db.execute(sql`
              UPDATE results SET status='done', source='solved', regime='rans',
                      reynolds=NULL, speed=NULL, chord=NULL, mach=NULL,
                cl=${projection.cl}, cd=${projection.cd}, cm=${projection.cm},
                cl_cd=${projection.clCd}, converged=${projection.converged}
              WHERE id=${cell.id}::uuid
            `);
              const [attempt] = await db
                .insert(resultAttempts)
                .values({
                  resultId: String(cell.id),
                  airfoilId: String(job.airfoilId),
                  bcId: String(cell.bc_id),
                  simulationPresetRevisionId: String(
                    job.simulationPresetRevisionId,
                  ),
                  simJobId: job.id,
                  engineJobId: job.id,
                  engineCaseSlug: projection.engineCaseSlug,
                  aoaDeg: projection.aoaDeg,
                  status: projection.status,
                  source: projection.source,
                  regime: projection.regime,
                  cl: projection.cl,
                  cd: projection.cd,
                  cm: projection.cm,
                  clCd: projection.clCd,
                  clStd: projection.clStd,
                  cdStd: projection.cdStd,
                  cmStd: projection.cmStd,
                  stalled: projection.stalled,
                  unsteady: projection.unsteady,
                  converged: projection.converged,
                  finalResidual: projection.finalResidual,
                  iterations: projection.iterations,
                  yPlusAvg: projection.yPlusAvg,
                  yPlusMax: projection.yPlusMax,
                  nCells: projection.nCells,
                  firstOrderFallback: projection.firstOrderFallback,
                  strouhal: projection.strouhal,
                  error: projection.error,
                  qualityWarnings: projection.qualityWarnings,
                  methodKey: projection.methodKey,
                  evidencePayload: projection.evidencePayload,
                  validForPolar: scientificState === "accepted",
                })
                .returning();
              await db.execute(sql`
              INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id,
                aoa_deg, classifier_version, state, reasons)
              VALUES (${attempt.id}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid,
                ${projection.aoaDeg}, 'storage-recovery-fixture', ${scientificState === "accepted" ? "accepted" : "rejected"}::result_classification_state, '{}')
            `);
              stored.push({ selected, source, projection, attempt });
            }
            await db.execute(sql`
              UPDATE sim_jobs SET status='done', engine_job_id=id::text, engine_state='completed',
                "ingestedAt"=clock_timestamp(), "finishedAt"=clock_timestamp(),
                ingest_lease_token=NULL, ingest_lease_expires_at=NULL
              WHERE id=${job.id}::uuid
            `);
            await acknowledgeProgressiveCfdExecutionStop(db, {
              simJobId: job.id,
              proof: report.stopProof!,
            });
            await db.execute(sql`
              UPDATE progressive_cfd_attempts SET outcome='failed', finished_at=clock_timestamp()
              WHERE sim_job_id=${job.id}::uuid
            `);
            await db.execute(sql`
              UPDATE progressive_cfd_units SET state='gap', lease_token=NULL, lease_owner=NULL, lease_until=NULL
              WHERE work_id=(SELECT work_id FROM progressive_cfd_units WHERE id=${lease.id}::uuid)
            `);
            await db.execute(sql`
              UPDATE sync_sweep_promises SET status='expired', "expiresAt"=clock_timestamp()-interval '1 second'
              WHERE id=${promiseId}::uuid
            `);
            for (const { selected, source, attempt } of stored) {
              const sequence =
                scientificState === "first-missing-manifest" &&
                selected.alpha === fixture.leases[0].alpha
                  ? 1
                  : report.sequence;
              const delivery = {
                solverId,
                promiseId,
                engineJobId: job.id,
                aoaDeg: selected.alpha,
                engineCaseSlug: "isolated-reported-case",
                progressiveEvidence: {
                  sequence,
                  reportContentSignature: (
                    await db.execute(
                      sql`SELECT content_signature FROM progressive_remote_reports WHERE sim_job_id=${job.id}::uuid AND sequence=${sequence}`,
                    )
                  )[0].content_signature as string,
                  pointContentSignature: source.contentSignature,
                },
                remoteResultId: randomUUID(),
                remoteResultAttemptId: randomUUID(),
              };
              await recordProgressiveRemoteEvidenceReceipt(db, {
                ...delivery,
                resultAttemptId: attempt.id,
                storageOnly: true,
              });
            }
            const { attempt, projection } = stored[0];
            const scope = {
              campaignId: fixture.campaignId,
              epochId: lease.epochId,
              generationId: lease.generationId,
              planRevisionId: String(campaignRow.current_plan_revision_id),
              stage: 2 as const,
            };
            const withoutCustody = await recoverProgressiveStorageOnlyEvidence(
              db,
              scope,
            );
            expect(withoutCustody).toMatchObject({
              selected: 0,
              linked: 0,
              settlementWaiting: 0,
              errors: 0,
            });
            if (scientificState === "first-missing-manifest") {
              const ordered = await db.execute(sql`
                SELECT result_attempt_id
                FROM progressive_remote_evidence_receipts
                WHERE sim_job_id=${job.id}::uuid
                ORDER BY sim_job_id, sequence, point_content_signature
              `);
              expect(ordered).toHaveLength(2);
              const later = stored.find(
                (item) => item.attempt.id === ordered[1].result_attempt_id,
              )!;
              expect(later.source.point.evidence_artifacts).toHaveLength(1);
              expect(
                stored.find(
                  (item) => item.attempt.id === ordered[0].result_attempt_id,
                )!.source.point.evidence_artifacts,
              ).toEqual([]);
              const originalReceipts = await db.execute(sql`
                SELECT * FROM progressive_remote_evidence_receipts
                WHERE sim_job_id=${job.id}::uuid
                ORDER BY sequence, point_content_signature
              `);
              const originalAttempts = await db.execute(sql`
                SELECT * FROM result_attempts
                WHERE sim_job_id=${job.id}::uuid
                ORDER BY id
              `);
              const originalCells = await db.execute(sql`
                SELECT id, current_result_attempt_id, current_result_interpretation_id,
                  current_canonical_selection_id, speed, chord, mach, reynolds
                FROM results WHERE sim_job_id=${job.id}::uuid ORDER BY id
              `);
              const [laterReceipt] = await db.execute(sql`
                SELECT remote_result_id, remote_result_attempt_id
                FROM progressive_remote_evidence_receipts
                WHERE result_attempt_id=${later.attempt.id}::uuid
              `);
              const [reportRow] = await db.execute(sql`
                SELECT content_signature
                FROM progressive_remote_reports
                WHERE sim_job_id=${job.id}::uuid AND sequence=${report.sequence}
              `);
              await retainStorageRecoveryArchive(db, {
                solverId,
                promiseId,
                engineJobId: job.id,
                aoaDeg: later.selected.alpha,
                engineCaseSlug: "isolated-reported-case",
                progressiveEvidence: {
                  sequence: report.sequence,
                  reportContentSignature: String(reportRow.content_signature),
                  pointContentSignature: later.source.contentSignature,
                },
                remoteResultId: String(laterReceipt.remote_result_id),
                remoteResultAttemptId: String(
                  laterReceipt.remote_result_attempt_id,
                ),
                resultAttemptId: later.attempt.id,
              });
              const recovered = await recoverProgressiveStorageOnlyEvidence(
                db,
                scope,
                { limit: 1 },
              );
              expect(recovered).toMatchObject({
                selected: 1,
                linked: 1,
                errors: 0,
                conflicts: 0,
                settlementWaiting: 1,
              });
              expect(
                await db.execute(sql`SELECT evidence.result_attempt_id
                  FROM progressive_cfd_evidence evidence
                  JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
                  WHERE attempt.sim_job_id=${job.id}::uuid`),
              ).toEqual([{ result_attempt_id: ordered[1].result_attempt_id }]);
              expect(
                await db.execute(sql`
                  SELECT * FROM progressive_remote_evidence_receipts
                  WHERE sim_job_id=${job.id}::uuid
                  ORDER BY sequence, point_content_signature
                `),
              ).toEqual(originalReceipts);
              expect(
                await db.execute(sql`
                  SELECT * FROM result_attempts
                  WHERE sim_job_id=${job.id}::uuid ORDER BY id
                `),
              ).toEqual(originalAttempts);
              expect(
                await db.execute(sql`
                  SELECT id, current_result_attempt_id, current_result_interpretation_id,
                  current_canonical_selection_id, speed, chord, mach, reynolds
                  FROM results WHERE sim_job_id=${job.id}::uuid ORDER BY id
                `),
              ).toEqual(originalCells);
              const evidenceBeforeReplay = await db.execute(sql`
                SELECT evidence.* FROM progressive_cfd_evidence evidence
                JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
                WHERE attempt.sim_job_id=${job.id}::uuid ORDER BY evidence.result_attempt_id
              `);
              expect(
                await recoverProgressiveStorageOnlyEvidence(db, scope, {
                  limit: 1,
                }),
              ).toMatchObject({
                selected: 1,
                linked: 0,
                replayed: 1,
                errors: 0,
                settlementWaiting: 1,
              });
              expect(
                await db.execute(sql`
                  SELECT evidence.* FROM progressive_cfd_evidence evidence
                  JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
                  WHERE attempt.sim_job_id=${job.id}::uuid ORDER BY evidence.result_attempt_id
                `),
              ).toEqual(evidenceBeforeReplay);
              const [prediction] = await db.execute(sql`
                SELECT id FROM neuralfoil_predictions
                WHERE target_id=${lease.targetId} AND epoch_id=${lease.epochId}::uuid
                ORDER BY created_at DESC, id DESC LIMIT 1
              `);
              const fitting = await claimProgressivePolarFit(db, {
                predictionId: String(prediction.id),
                owner: "storage-recovery-missing-manifest-fit",
                leaseSeconds: 120,
              });
              expect(fitting).not.toBeNull();
              const fitRequest = buildProgressiveFitRequest(fitting!);
              await storeProgressivePolarFit(
                db,
                fitting!,
                fitRequest,
                await fitUsingPython(fitRequest),
              );
              expect(
                await recoverProgressiveStorageOnlyEvidence(db, scope, {
                  limit: 1,
                }),
              ).toMatchObject({
                selected: 1,
                linked: 0,
                replayed: 1,
                errors: 0,
                settledJobs: 1,
                settlementWaiting: 0,
              });
              expect(
                await db.execute(sql`
                  SELECT * FROM result_attempts
                  WHERE sim_job_id=${job.id}::uuid ORDER BY id
                `),
              ).toEqual(originalAttempts);
              expect(
                await db.execute(sql`
                  SELECT * FROM progressive_remote_evidence_receipts
                  WHERE sim_job_id=${job.id}::uuid
                  ORDER BY sequence, point_content_signature
                `),
              ).toEqual(originalReceipts);
              expect(
                await db.execute(sql`
                  SELECT id, current_result_attempt_id, current_result_interpretation_id,
                    current_canonical_selection_id, speed, chord, mach, reynolds
                  FROM results WHERE sim_job_id=${job.id}::uuid ORDER BY id
                `),
              ).toEqual(originalCells);
              expect(
                await db.execute(sql`
                  SELECT classification.state, raw.valid_for_polar
                  FROM result_classifications classification
                  JOIN result_attempts raw ON raw.id=classification.result_attempt_id
                  WHERE raw.sim_job_id=${job.id}::uuid ORDER BY raw.id
                `),
              ).toEqual(
                stored.map(() => ({ state: "rejected", valid_for_polar: false })),
              );
              expect(
                await recoverProgressiveStorageOnlyEvidence(db, scope, {
                  limit: 1,
                }),
              ).toMatchObject({
                selected: 0,
                linked: 0,
                replayed: 0,
                errors: 0,
              });
              throw rollback;
            }
            if (scientificState === "missing-manifest") {
              expect(
                await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_evidence evidence
                JOIN result_attempts attempt ON attempt.id=evidence.result_attempt_id WHERE attempt.sim_job_id=${job.id}::uuid`),
              ).toEqual([{ count: 0 }]);
              expect(
                await db.execute(sql`SELECT state FROM progressive_cfd_units
                WHERE work_id=(SELECT work_id FROM progressive_cfd_units WHERE id=${lease.id}::uuid)`),
              ).toEqual([{ state: "gap" }, { state: "gap" }]);
              throw rollback;
            }
            for (const { selected, source, attempt } of stored) {
              const delivery = {
                solverId,
                promiseId,
                engineJobId: job.id,
                aoaDeg: selected.alpha,
                engineCaseSlug: "isolated-reported-case",
                progressiveEvidence: {
                  sequence: 1,
                  reportContentSignature: (
                    await db.execute(sql`SELECT content_signature FROM progressive_remote_reports
                    WHERE sim_job_id=${job.id}::uuid AND sequence=1`)
                  )[0].content_signature as string,
                  pointContentSignature: source.contentSignature,
                },
                remoteResultId: (
                  await db.execute(sql`SELECT remote_result_id FROM progressive_remote_evidence_receipts
                  WHERE result_attempt_id=${attempt.id}::uuid`)
                )[0].remote_result_id as string,
                remoteResultAttemptId: (
                  await db.execute(sql`SELECT remote_result_attempt_id FROM progressive_remote_evidence_receipts
                  WHERE result_attempt_id=${attempt.id}::uuid`)
                )[0].remote_result_attempt_id as string,
                resultAttemptId: attempt.id,
              };
              await retainStorageRecoveryArchive(db, delivery);
            }
            if (
              scientificState === "wrong-reynolds" ||
              scientificState === "wrong-mach"
            ) {
              const incompatible = await recoverProgressiveStorageOnlyEvidence(
                db,
                scope,
              );
              expect(incompatible).toMatchObject({
                selected: 2,
                linked: 0,
                errors: 1,
                settledJobs: 0,
              });
              expect(incompatible.errorSamples).toEqual([
                "Historical progressive evidence differs from the exact reported physical case",
              ]);
              expect(
                await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_evidence evidence
                  JOIN result_attempts raw ON raw.id=evidence.result_attempt_id WHERE raw.sim_job_id=${job.id}::uuid`),
              ).toEqual([{ count: 0 }]);
              throw rollback;
            }
            if (scientificState === "rejected") {
              expect(
                await recoverProgressiveStorageOnlyEvidence(
                  db,
                  { ...scope, cohort: "low" },
                  { limit: 1 },
                ),
              ).toMatchObject({ selected: 0, linked: 0, errors: 0 });
              await expect(
                recordProgressiveCfdEvidence(db, {
                  simJobId: job.id,
                  engineJobId: job.id,
                  resultAttemptIds: [attempt.id],
                  recoveryScope: { ...scope, cohort: "low" },
                }),
              ).rejects.toThrow("outside the requested low-Mach scope");
            } else {
              const rollbackLowFilter = new Error("restore low-filter fixture");
              await expect(
                db.transaction(async (transaction) => {
                  const connection = transaction as unknown as DB;
                  expect(
                    await recoverProgressiveStorageOnlyEvidence(
                      connection,
                      { ...scope, cohort: "low" },
                      { limit: 1 },
                    ),
                  ).toMatchObject({
                    selected: 1,
                    linked: 1,
                    errors: 0,
                    settlementWaiting: 1,
                  });
                  throw rollbackLowFilter;
                }),
              ).rejects.toBe(rollbackLowFilter);
            }
            const unsafeCases = [
              {
                name: "missing stop proof",
                mutate: (connection: DB) =>
                  connection.execute(
                    sql`DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id=${job.id}::uuid`,
                  ),
              },
              {
                name: "missing final inventory",
                mutate: (connection: DB) =>
                  connection.execute(
                    sql`DELETE FROM progressive_remote_report_inventories WHERE sim_job_id=${job.id}::uuid`,
                  ),
              },
              {
                name: "missing authenticated archive member",
                mutate: (connection: DB) =>
                  connection.execute(sql`
                    DELETE FROM solver_evidence_artifact_members member
                    WHERE member.archive_id IN (
                      SELECT archive.id
                      FROM solver_evidence_archives archive
                      JOIN result_attempts attempt
                        ON attempt.id = archive.result_attempt_id
                      WHERE attempt.sim_job_id = ${job.id}::uuid
                    )
                    AND member.member_path = 'evidence_manifest.json'
                  `),
              },
              {
                name: "active ingest lease",
                mutate: (connection: DB) =>
                  connection.execute(
                    sql`UPDATE sim_jobs SET ingest_lease_token='fixture-owner', ingest_lease_expires_at=clock_timestamp()+interval '1 hour' WHERE id=${job.id}::uuid`,
                  ),
              },
              {
                name: "live unit leases",
                mutate: (connection: DB) =>
                  connection.execute(sql`UPDATE progressive_cfd_units unit
                SET state='leased', lease_token=attempt.token, lease_owner='live-recovery-fixture', lease_until=clock_timestamp()+interval '1 hour'
                FROM progressive_cfd_attempts attempt WHERE attempt.unit_id=unit.id AND attempt.sim_job_id=${job.id}::uuid`),
              },
              {
                name: "wrong local job",
                mutate: (connection: DB) =>
                  connection.execute(
                    sql`UPDATE result_attempts SET sim_job_id=NULL WHERE sim_job_id=${job.id}::uuid`,
                  ),
              },
              {
                name: "closed plan",
                mutate: (connection: DB) =>
                  connection.execute(
                    sql`UPDATE sim_campaigns SET status='cancelled' WHERE id=${fixture.campaignId}::uuid`,
                  ),
              },
            ];
            for (const identity of [
              "campaignId",
              "epochId",
              "generationId",
              "planRevisionId",
            ] as const)
              expect(
                await recoverProgressiveStorageOnlyEvidence(db, {
                  ...scope,
                  [identity]: randomUUID(),
                }),
              ).toMatchObject({ selected: 0, linked: 0, errors: 0 });
            for (const unsafe of unsafeCases) {
              const rollback = new Error(unsafe.name);
              await expect(
                db.transaction(async (transaction) => {
                  const connection = transaction as unknown as DB;
                  await unsafe.mutate(connection);
                  const denied = await recoverProgressiveStorageOnlyEvidence(
                    connection,
                    scope,
                  );
                  expect(denied.linked, unsafe.name).toBe(0);
                  if (
                    unsafe.name === "missing stop proof" ||
                    unsafe.name === "missing final inventory" ||
                    unsafe.name === "missing authenticated archive member"
                  )
                    expect(denied.selected, unsafe.name).toBe(0);
                  expect(
                    await connection.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_evidence evidence
                  JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token WHERE attempt.sim_job_id=${job.id}::uuid`),
                  ).toEqual([{ count: 0 }]);
                  throw rollback;
                }),
              ).rejects.toBe(rollback);
            }
            const presentationRollback = new Error(
              "restore unrelated canonical presentation attempt",
            );
            await expect(
              db.transaction(async (transaction) => {
                const connection = transaction as unknown as DB;
                const [firstReceipt] =
                  await connection.execute(sql`SELECT result_attempt_id
                  FROM progressive_remote_evidence_receipts WHERE sim_job_id=${job.id}::uuid
                  ORDER BY sim_job_id, sequence, point_content_signature LIMIT 1`);
                const original = stored.find(
                  (item) => item.attempt.id === firstReceipt.result_attempt_id,
                )!.attempt;
                const [otherAttempt] = await connection
                  .insert(resultAttempts)
                  .values({
                    ...original,
                    id: randomUUID(),
                    simJobId: null,
                    engineJobId: randomUUID(),
                    engineCaseSlug: "unrelated-presentation-attempt",
                  })
                  .returning();
                await connection.execute(sql`UPDATE results SET speed=999, chord=3, mach=1.5,
                  reynolds=${sample.integerReynolds + 100}, current_result_attempt_id=${otherAttempt.id}::uuid
                  WHERE id=${original.resultId}::uuid`);
                const presentation =
                  await connection.execute(sql`SELECT speed,chord,mach,reynolds,current_result_attempt_id
                  FROM results WHERE id=${original.resultId}::uuid`);
                expect(typeof presentation[0].reynolds).toBe("string");
                expect(
                  await recoverProgressiveStorageOnlyEvidence(connection, scope, {
                    limit: 1,
                  }),
                ).toMatchObject({
                  selected: 1,
                  linked: 1,
                  errors: 0,
                  settlementWaiting: 1,
                });
                expect(
                  await connection.execute(sql`SELECT speed,chord,mach,reynolds,current_result_attempt_id
                  FROM results WHERE id=${original.resultId}::uuid`),
                ).toEqual(presentation);
                throw presentationRollback;
              }),
            ).rejects.toBe(presentationRollback);
            for (const newerOutcome of ["running", "failed"] as const) {
              const rollback = new Error(`newer ${newerOutcome} unit owner`);
              await expect(
                db.transaction(async (transaction) => {
                  const connection = transaction as unknown as DB;
                  await connection.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,started_at,lease_until,outcome,execution_recipe_id)
                  SELECT ${randomUUID()}::uuid, unit_id, 'newer-recovery-fixture', clock_timestamp()+interval '1 second',
                    clock_timestamp()+interval '1 hour', ${newerOutcome}, execution_recipe_id
                  FROM progressive_cfd_attempts WHERE token=${lease.token}::uuid`);
                  const before = await connection.execute(
                    sql`SELECT * FROM progressive_cfd_units WHERE id=${lease.id}::uuid`,
                  );
                  await expect(
                    recordProgressiveCfdEvidence(connection, {
                      simJobId: job.id,
                      engineJobId: job.id,
                      resultAttemptIds: [attempt.id],
                      recoveryScope: scope,
                    }),
                  ).rejects.toThrow("latest unsettled unit attempt");
                  await expect(
                    settleProgressiveCfdExecution(connection, job.id, {
                      recoverStoredEvidence: {
                        scope,
                        resultAttemptIds: [attempt.id],
                      },
                    }),
                  ).rejects.toThrow("latest unsettled unit attempt");
                  expect(
                    await connection.execute(
                      sql`SELECT * FROM progressive_cfd_units WHERE id=${lease.id}::uuid`,
                    ),
                  ).toEqual(before);
                  throw rollback;
                }),
              ).rejects.toBe(rollback);
            }
            const failedLinkRollback = new Error(
              "rollback second recovery link failure",
            );
            await db
              .transaction(async (transaction) => {
                const connection = transaction as unknown as DB;
                const ordered =
                  await connection.execute(sql`SELECT result_attempt_id FROM progressive_remote_evidence_receipts
                WHERE sim_job_id=${job.id}::uuid ORDER BY sequence, point_content_signature`);
                await connection.execute(sql`CREATE FUNCTION pg_temp.fail_storage_recovery_link() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION 'injected second recovery link failure'; END $$`);
                await connection.execute(sql`CREATE TRIGGER storage_recovery_link_failure BEFORE INSERT ON progressive_cfd_evidence
                FOR EACH ROW WHEN (NEW.result_attempt_id = ${sql.raw("'" + String(ordered[1].result_attempt_id) + "'")}::uuid)
                EXECUTE FUNCTION pg_temp.fail_storage_recovery_link()`);
                const unitsBefore =
                  await connection.execute(sql`SELECT unit.* FROM progressive_cfd_units unit
                JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id WHERE attempt.sim_job_id=${job.id}::uuid ORDER BY unit.id`);
                const fitsBefore =
                  await connection.execute(sql`SELECT fit.* FROM progressive_polar_fit_work fit JOIN neuralfoil_predictions prediction
                ON prediction.id=fit.prediction_id WHERE prediction.target_id=${lease.targetId} AND prediction.epoch_id=${lease.epochId}::uuid`);
                const failed = await recoverProgressiveStorageOnlyEvidence(
                  connection,
                  scope,
                );
                expect(failed).toMatchObject({
                  selected: 2,
                  linked: 0,
                  errors: 1,
                  settledJobs: 0,
                });
                expect(
                  failed.errorSamples,
                  JSON.stringify({
                    errors: failed.errorSamples,
                    reported: {
                      speed: physical.flowState.speedMps,
                      chord: physical.referenceGeometry.referenceLengthM,
                      mach: physical.derived.mach,
                      reynolds: physical.derived.reynolds,
                    },
                    stored: await connection.execute(
                      sql`SELECT speed, chord, mach, reynolds FROM results WHERE sim_job_id=${job.id}::uuid`,
                    ),
                    projected: {
                      speed: projection.speed,
                      chord: projection.chord,
                      mach: projection.mach,
                    },
                  }),
                ).toEqual([
                  expect.stringContaining(
                    "injected second recovery link failure",
                  ),
                ]);
                expect(
                  await connection.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_evidence evidence
                JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token WHERE attempt.sim_job_id=${job.id}::uuid`),
                ).toEqual([{ count: 0 }]);
                expect(
                  await connection.execute(sql`SELECT unit.* FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt
                ON attempt.unit_id=unit.id WHERE attempt.sim_job_id=${job.id}::uuid ORDER BY unit.id`),
                ).toEqual(unitsBefore);
                expect(
                  await connection.execute(sql`SELECT fit.* FROM progressive_polar_fit_work fit JOIN neuralfoil_predictions prediction
                ON prediction.id=fit.prediction_id WHERE prediction.target_id=${lease.targetId} AND prediction.epoch_id=${lease.epochId}::uuid`),
                ).toEqual(fitsBefore);
                throw failedLinkRollback;
              })
              .catch((error) => {
                if (error !== failedLinkRollback) throw error;
              });
            const remoteRoleRollback = new Error("remote database role");
            await expect(
              db.transaction(async (transaction) => {
                const connection = transaction as unknown as DB;
                await connection.execute(
                  sql`UPDATE sync_api_settings SET remote_solver_enabled=true WHERE id=${syncRole.id}`,
                );
                await expect(
                  recoverProgressiveStorageOnlyEvidence(connection, scope),
                ).rejects.toThrow("configured hub database");
                throw remoteRoleRollback;
              }),
            ).rejects.toBe(remoteRoleRollback);
            const [receiptBefore] = await db.execute(
              sql`SELECT * FROM progressive_remote_evidence_receipts WHERE sim_job_id=${job.id}::uuid`,
            );
            await db.execute(
              sql`UPDATE progressive_cfd_attempts SET outcome='running', finished_at=NULL
                WHERE sim_job_id=${job.id}::uuid`,
            );
            expect(
              await recoverProgressiveStorageOnlyEvidence(db, {
                campaignId: fixture.campaignId,
                epochId: lease.epochId,
                generationId: lease.generationId,
                planRevisionId: String(campaignRow.current_plan_revision_id),
                stage: 2,
              }),
            ).toMatchObject({ selected: 0, linked: 0, errors: 0 });
            await db.execute(
              sql`UPDATE progressive_cfd_attempts SET outcome='failed', finished_at=clock_timestamp()
                WHERE sim_job_id=${job.id}::uuid`,
            );
            await db.execute(
              sql`UPDATE result_attempts SET cl=cl+1 WHERE id=${attempt.id}::uuid`,
            );
            const rejected = await recoverProgressiveStorageOnlyEvidence(db, {
              campaignId: fixture.campaignId,
              epochId: lease.epochId,
              generationId: lease.generationId,
              planRevisionId: String(campaignRow.current_plan_revision_id),
              stage: 2,
            });
            expect(rejected).toMatchObject({ selected: 2, linked: 0, errors: 1 });
            await db.execute(
              sql`UPDATE result_attempts SET cl=${projection.cl} WHERE id=${attempt.id}::uuid`,
            );
            const closedRollback = new Error("restore closed-scope fixture");
            await expect(
              db.transaction(async (transaction) => {
                const connection = transaction as unknown as DB;
                await connection.execute(
                  sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${lease.generationId}::uuid`,
                );
                expect(
                  await recoverProgressiveStorageOnlyEvidence(connection, {
                    campaignId: fixture.campaignId,
                    epochId: lease.epochId,
                    generationId: lease.generationId,
                    planRevisionId: String(campaignRow.current_plan_revision_id),
                    stage: 2,
                  }),
                ).toMatchObject({ selected: 0, linked: 0 });
                throw closedRollback;
              }),
            ).rejects.toBe(closedRollback);
            const originals = await db
              .select()
              .from(resultAttempts)
              .where(eq(resultAttempts.simJobId, job.id));
            const originalCells =
              await db.execute(sql`SELECT id, speed,chord,mach,reynolds,current_result_attempt_id, current_result_interpretation_id,
              current_canonical_selection_id FROM results WHERE sim_job_id=${job.id}::uuid ORDER BY id`);
            expect(
              originalCells.every(
                (cell) =>
                  cell.speed === null &&
                  cell.chord === null &&
                  cell.mach === null &&
                  cell.reynolds === null &&
                  cell.current_result_attempt_id === null,
              ),
            ).toBe(true);
            const recovered = await recoverProgressiveStorageOnlyEvidence(
              db,
              {
                campaignId: fixture.campaignId,
                epochId: lease.epochId,
                generationId: lease.generationId,
                planRevisionId: String(campaignRow.current_plan_revision_id),
                stage: 2,
              },
              { limit: 1 },
            );
            expect(recovered).toMatchObject({
              selected: 1,
              linked: 1,
              errors: 0,
              conflicts: 0,
              settledJobs: 0,
              settlementWaiting: 1,
              errorSamples: [],
            });
            const [receiptAfter] = await db.execute(
              sql`SELECT * FROM progressive_remote_evidence_receipts WHERE sim_job_id=${job.id}::uuid`,
            );
            expect(receiptAfter).toEqual(receiptBefore);
            expect(receiptAfter.storage_only).toBe(true);
            const [selectedEvidence] =
              await db.execute(sql`SELECT attempt.unit_id, evidence.result_attempt_id
              FROM progressive_cfd_evidence evidence JOIN progressive_cfd_attempts attempt ON attempt.token=evidence.attempt_token
              WHERE attempt.sim_job_id=${job.id}::uuid`);
            expect(selectedEvidence).toBeDefined();
            expect(
              await db.execute(sql`SELECT state FROM progressive_polar_fit_work fit JOIN neuralfoil_predictions prediction
              ON prediction.id=fit.prediction_id WHERE prediction.target_id=${lease.targetId} AND prediction.epoch_id=${lease.epochId}::uuid`),
            ).toEqual([{ state: "pending" }]);
            const [prediction] =
              await db.execute(sql`SELECT id FROM neuralfoil_predictions
              WHERE target_id=${lease.targetId} AND epoch_id=${lease.epochId}::uuid`);
            const fit = async () => {
              const fitting = (await claimProgressivePolarFit(db, {
                predictionId: String(prediction.id),
                owner: "storage-recovery-fit",
                leaseSeconds: 120,
              }))!;
              const request = buildProgressiveFitRequest(fitting);
              await storeProgressivePolarFit(
                db,
                fitting,
                request,
                await fitUsingPython(request),
              );
            };
            await fit();
            expect(
              await recoverProgressiveStorageOnlyEvidence(db, scope, {
                limit: 1,
              }),
            ).toMatchObject({
              selected: 1,
              linked: 0,
              replayed: 1,
              settledJobs: 1,
              errors: 0,
            });
            expect(
              await db.execute(
                sql`SELECT state FROM progressive_cfd_units WHERE id=${selectedEvidence.unit_id}::uuid`,
              ),
            ).toEqual([
              { state: scientificState === "accepted" ? "complete" : "gap" },
            ]);
            const completedSibling = await db.execute(
              sql`SELECT * FROM progressive_cfd_units WHERE id=${selectedEvidence.unit_id}::uuid`,
            );
            expect(
              await recoverProgressiveStorageOnlyEvidence(db, scope, {
                limit: 1,
              }),
            ).toMatchObject({
              selected: 1,
              linked: 1,
              settlementWaiting: 1,
              errors: 0,
            });
            expect(
              await db.execute(
                sql`SELECT * FROM progressive_cfd_units WHERE id=${selectedEvidence.unit_id}::uuid`,
              ),
            ).toEqual(completedSibling);
            await fit();
            expect(
              await recoverProgressiveStorageOnlyEvidence(db, scope, {
                limit: 1,
              }),
            ).toMatchObject({
              selected: 1,
              linked: 0,
              replayed: 1,
              settledJobs: 1,
              errors: 0,
            });
            expect(
              await db
                .select()
                .from(resultAttempts)
                .where(eq(resultAttempts.simJobId, job.id)),
            ).toEqual(originals);
            expect(
              await db.execute(sql`SELECT id, speed,chord,mach,reynolds,current_result_attempt_id, current_result_interpretation_id,
              current_canonical_selection_id FROM results WHERE sim_job_id=${job.id}::uuid ORDER BY id`),
            ).toEqual(originalCells);
            expect(
              await db.execute(sql`SELECT state FROM result_classifications classification JOIN result_attempts attempt
              ON attempt.id=classification.result_attempt_id WHERE attempt.sim_job_id=${job.id}::uuid`),
            ).toEqual(
              stored.map(() => ({
                state: scientificState === "accepted" ? "accepted" : "rejected",
              })),
            );
            expect(
              await recoverProgressiveStorageOnlyEvidence(db, {
                campaignId: fixture.campaignId,
                epochId: lease.epochId,
                generationId: lease.generationId,
                planRevisionId: String(campaignRow.current_plan_revision_id),
                stage: 2,
              }),
            ).toMatchObject({ selected: 0, linked: 0, errors: 0 });
          } finally {
            if (previousRole === undefined)
              delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
            else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previousRole;
          }
          throw rollback;
        })
        .catch((error) => {
          if (error !== rollback) throw error;
        });
    },
    120_000,
  );
  it("republishes current-scope storage-only evidence append-only and remains idempotent (probe lock isolation)", async () => {
    const previousRole = process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
    const parentDatabasePath = targetUrl.pathname;
    const parentCampaignCount = campaignIds.length;
    const probeDatabaseName = `enrollment_probe_${randomUUID().replaceAll("-", "")}`;
    let probeDatabaseCreated = false;
    let observer!: ReturnType<typeof createClient>;
    const solverId = randomUUID();
    const jobIds: string[] = [];
    try {
      await client.sql.end();
      await admin.unsafe(
        `CREATE DATABASE "${probeDatabaseName}" TEMPLATE "${DATABASE}"`,
      );
      probeDatabaseCreated = true;
      targetUrl.pathname = `/${probeDatabaseName}`;
      client = createClient({ url: targetUrl.toString(), max: 4 });
      db = client.db;
      observer = createClient({ url: targetUrl.toString(), max: 1 });
      const [observerConfiguration] = await observer.db.execute(sql`
        SELECT pg_size_bytes(current_setting('track_activity_query_size'))::int AS query_bytes
      `);
      console.info(
        JSON.stringify({
          storageRecoveryProbeActivityQueryBytes: observerConfiguration.query_bytes,
        }),
      );
      const [syncRole] = await db.execute(
        sql`SELECT id FROM sync_api_settings LIMIT 1`,
      );
      const campaignId = await campaign("active", [32.173], [-2, 0], {
        chordM: 0.0726036,
      });
      await materializeProgressiveCampaignScope(db, campaignId);
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
      await initializeProgressiveCfdWork(db);
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "storage-probe-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
        localTimeStepVersion: 1,
      });
      expect(leases).toHaveLength(2);
      const firstFixture = await cfdEvidenceFixture(32.173, 2, [], [-2], false, {
        campaignId,
        leases: [leases[0]],
      });
      const secondFixture = await cfdEvidenceFixture(32.173, 2, [], [0], false, {
        campaignId,
        leases: [leases[1]],
      });
      jobIds.push(firstFixture.composed.jobId, secondFixture.composed.jobId);
      process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = "hub";
      const fixtures = await db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`
              UPDATE sweeper_state SET enabled=true, admission_fence_active=false,
                disk_admission_blocked=false WHERE id=1
            `);
        await connection.execute(sql`
              UPDATE sync_api_settings SET remote_solver_enabled=false WHERE id=${syncRole.id}
            `);
        await connection.execute(sql`
              INSERT INTO registered_remote_solvers(id, instance_id, instance_name,
                cpu_capacity, cpu_budget, max_active_polar_promises, auth_token_hash)
              VALUES (${solverId}::uuid, ${randomUUID()}, 'storage probe fixture',
                96, 96, 96, ${analysisContentHash(randomUUID())})
            `);
        return [
          await prepareStorageRecoveryProbeFixture(
            connection,
            firstFixture,
            solverId,
          ),
          await prepareStorageRecoveryProbeFixture(
            connection,
            secondFixture,
            solverId,
          ),
        ].sort((left, right) => left.jobId.localeCompare(right.jobId));
      });
      const [campaignRow] = await db.execute(sql`
            SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${campaignId}::uuid
          `);
      const scope = {
        campaignId,
        epochId: leases[0].epochId,
        generationId: leases[0].generationId,
        planRevisionId: String(campaignRow.current_plan_revision_id),
        stage: 2 as const,
      };
      const jobList = sql.join(
        jobIds.map((jobId) => sql`${jobId}::uuid`),
        sql`, `,
      );
      const originals = await db.execute(sql`
            SELECT * FROM result_attempts WHERE sim_job_id IN (${jobList}) ORDER BY id
          `);
      const originalReceipts = await db.execute(sql`
            SELECT * FROM progressive_remote_evidence_receipts
            WHERE sim_job_id IN (${jobList}) ORDER BY sim_job_id, sequence, point_content_signature
          `);
      async function withHeldRows(
        statements: Array<Parameters<DB["execute"]>[0]>,
        exercise: (ownerPid: number, releaseLocks: () => void) => Promise<void>,
      ) {
        const owner = createClient({ url: targetUrl.toString(), max: 1 });
        let release!: () => void;
        let signalLocked!: (ownerPid: number) => void;
        const released = new Promise<void>((resolve) => {
          release = resolve;
        });
        const locked = new Promise<number>((resolve) => {
          signalLocked = resolve;
        });
        const holding = owner.db.transaction(async (transaction) => {
          await transaction.execute(sql`SET LOCAL lock_timeout='1s'`);
          for (const statement of statements)
            await transaction.execute(statement);
          const [backend] = await transaction.execute(
            sql`SELECT pg_backend_pid() AS pid`,
          );
          signalLocked(Number(backend.pid));
          await released;
        });
        try {
          const ownerPid = await Promise.race([
            locked,
            holding.then(() => {
              throw new Error("Fixture owner exited before lock acquisition");
            }),
          ]);
          await exercise(ownerPid, release);
        } finally {
          release();
          try {
            await holding;
          } finally {
            await owner.sql.end();
          }
        }
      }
      await withHeldRows(
        [
          sql`SELECT id FROM sim_jobs WHERE id=${fixtures[0].jobId}::uuid FOR UPDATE`,
          sql`SELECT id FROM sync_sweep_promises WHERE id=${fixtures[0].promiseId}::uuid FOR UPDATE`,
        ],
        async () => {
          const recoveryStartedAt = performance.now();
          const recovering = recoverProgressiveStorageOnlyEvidence(db, scope, {
            limit: 1,
          }).then(
            (receipt) => ({ receipt, error: null }),
            (error: unknown) => ({ receipt: null, error }),
          );
          try {
            const outcome = await recovering;
            expect(performance.now() - recoveryStartedAt)
              .toBeGreaterThanOrEqual(5_000);
            expect(outcome.error).toBeNull();
            expect(outcome.receipt).toMatchObject({
              selected: 1,
              linked: 1,
              replayed: 0,
              errors: 1,
              conflicts: 0,
              settlementWaiting: 1,
            });
            expect(outcome.receipt!.errorSamples).toEqual([
              expect.stringContaining("lock timeout"),
            ]);
            expect(
              await db.execute(sql`
                SELECT result_attempt_id FROM progressive_cfd_evidence
                WHERE result_attempt_id IN (${sql.join(
                  fixtures.map(
                    (fixture) => sql`${fixture.resultAttemptId}::uuid`,
                  ),
                  sql`, `,
                )})
              `),
            ).toEqual([{ result_attempt_id: fixtures[1].resultAttemptId }]);
          } finally {
            await recovering;
          }
        },
      );
      await withHeldRows(
        [
          sql`SELECT id FROM sim_campaigns WHERE id=${campaignId}::uuid FOR UPDATE`,
        ],
        async (ownerPid, releaseLocks) => {
          const recovering = recoverProgressiveStorageOnlyEvidence(db, scope, {
            limit: 2,
          }).then(
            (receipt) => ({ receipt, error: null }),
            (error: unknown) => ({ receipt: null, error }),
          );
          try {
            await expect
              .poll(
                async () => {
                  const [waiting] = await observer.db.execute(sql`
                  SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE datname=current_database() AND ${ownerPid}::integer=ANY(pg_blocking_pids(pid))
                      AND query LIKE '%FROM sim_campaigns%' AND query LIKE '%FOR UPDATE%') AS blocked
                `);
                  return waiting.blocked;
                },
                { timeout: 5_000, interval: 25 },
              )
              .toBe(true);
            await expect(
              observer.db.transaction(async (transaction) => {
                await transaction.execute(sql`
                  SELECT id FROM sim_campaigns WHERE id=${campaignId}::uuid FOR UPDATE NOWAIT
                `);
              }),
            ).rejects.toMatchObject({ code: "55P03" });
            await observer.db.transaction(async (transaction) => {
              expect(
                await transaction.execute(sql`
                  SELECT id FROM sim_jobs WHERE id IN (${jobList}) ORDER BY id FOR UPDATE NOWAIT
                `),
              ).toHaveLength(2);
              expect(
                await transaction.execute(sql`
                  SELECT id FROM sync_sweep_promises WHERE registered_solver_id=${solverId}::uuid
                  ORDER BY id FOR UPDATE NOWAIT
                `),
              ).toHaveLength(2);
            });
          } finally {
            releaseLocks();
            const outcome = await recovering;
            expect(outcome.error).toBeNull();
            expect(outcome.receipt).toMatchObject({
              selected: 2,
              linked: 1,
              replayed: 1,
              errors: 0,
              conflicts: 0,
              settlementWaiting: 2,
            });
          }
        },
      );
      expect(
        await recoverProgressiveStorageOnlyEvidence(db, scope, { limit: 2 }),
      ).toMatchObject({
        selected: 2,
        linked: 0,
        replayed: 2,
        errors: 0,
        conflicts: 0,
        settlementWaiting: 2,
      });
      const evidenceBeforeReplay = await db.execute(sql`
            SELECT evidence.* FROM progressive_cfd_evidence evidence
            JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
            WHERE raw.sim_job_id IN (${jobList}) ORDER BY evidence.result_attempt_id
          `);
      expect(
        await recoverProgressiveStorageOnlyEvidence(db, scope, { limit: 2 }),
      ).toMatchObject({
        selected: 2,
        linked: 0,
        replayed: 2,
        errors: 0,
        settlementWaiting: 2,
      });
      expect(
        await db.execute(sql`
            SELECT evidence.* FROM progressive_cfd_evidence evidence
            JOIN result_attempts raw ON raw.id=evidence.result_attempt_id
            WHERE raw.sim_job_id IN (${jobList}) ORDER BY evidence.result_attempt_id
          `),
      ).toEqual(evidenceBeforeReplay);
      expect(
        await db.execute(
          sql`SELECT * FROM result_attempts WHERE sim_job_id IN (${jobList}) ORDER BY id`,
        ),
      ).toEqual(originals);
      expect(
        await db.execute(sql`
            SELECT * FROM progressive_remote_evidence_receipts
            WHERE sim_job_id IN (${jobList}) ORDER BY sim_job_id, sequence, point_content_signature
          `),
      ).toEqual(originalReceipts);
      expect(
        await db.execute(sql`
            SELECT classification.state, raw.valid_for_polar FROM result_classifications classification
            JOIN result_attempts raw ON raw.id=classification.result_attempt_id
            WHERE raw.sim_job_id IN (${jobList}) ORDER BY raw.id
          `),
      ).toEqual([
        { state: "rejected", valid_for_polar: false },
        { state: "rejected", valid_for_polar: false },
      ]);
      await expect(
        db.execute(sql`
          DELETE FROM sync_brokered_evidence_uploads WHERE solver_id=${solverId}::uuid
        `),
      ).rejects.toThrow(
        "bound brokered evidence upload audit ownership is immutable",
      );
      await expect(
        cleanupCampaignFixtures(db, {
          campaignIds: [campaignId],
          presetSlugPrefix: `campaign-${PREFIX}`,
        }),
      ).rejects.toThrow("sync_brokered_evidence_uploads_attempt_fk");
    } finally {
      try {
        await observer?.sql.end();
        await client.sql.end();
        if (probeDatabaseCreated) {
          await admin.unsafe(`DROP DATABASE "${probeDatabaseName}"`);
          expect(
            await admin`
              SELECT count(*)::int AS count FROM pg_database WHERE datname=${probeDatabaseName}
            `,
          ).toEqual([{ count: 0 }]);
        }
      } finally {
        targetUrl.pathname = parentDatabasePath;
        client = createClient({ url: targetUrl.toString(), max: 4 });
        db = client.db;
        campaignIds.splice(parentCampaignCount);
        if (previousRole === undefined)
          delete process.env.AIRFOILFOAM_DEPLOYMENT_ROLE;
        else process.env.AIRFOILFOAM_DEPLOYMENT_ROLE = previousRole;
      }
    }
  }, 60_000);

  it("conserves rejected evidence and charges cumulative observations only once without completing work", async () => {
    const fixture = await cfdEvidenceFixture();
    const first = await fixture.save(50);
    expect(await fixture.record([first, first])).toEqual({
      progressive: true,
      linked: 1,
      stopRequired: false,
    });
    expect(await fixture.record([first])).toEqual({
      progressive: true,
      linked: 0,
      stopRequired: false,
    });
    await heartbeatProgressiveCfdUnit(db, fixture.leases[0], {
      attemptActiveSeconds: 75,
      leaseSeconds: 120,
    });
    await fixture.record([first]);
    const second = await fixture.save(90, "urans");
    expect(await fixture.record([second, first])).toMatchObject({
      linked: 1,
      stopRequired: false,
    });
    const [unit] = await db.execute(
      sql`SELECT state, active_seconds FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}`,
    );
    expect(unit).toMatchObject({ state: "leased", active_seconds: 90 });
    const saved = await db
      .select()
      .from(resultAttempts)
      .where(inArray(resultAttempts.id, [first, second]));
    expect(saved).toHaveLength(2);
    expect(saved.every((row) => !row.validForPolar && row.cl === null)).toBe(
      true,
    );
    const publicCells = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, fixture.composed.jobId));
    expect(
      publicCells.every(
        (row) => row.currentResultAttemptId === null && row.status === "queued",
      ),
    ).toBe(true);
    await expect(
      db.execute(
        sql`UPDATE progressive_cfd_evidence SET solver_active_seconds = 1 WHERE result_attempt_id = ${first}`,
      ),
    ).rejects.toThrow("immutable");
  });

  it("requires exact engine identity, numerical scope and real measured time", async () => {
    const fixture = await cfdEvidenceFixture();
    await expect(
      assertProgressiveCfdEvidenceJob(
        db,
        fixture.composed.jobId,
        "another-engine-job",
      ),
    ).rejects.toThrow("ownership");
    const invalid = await fixture.save("50");
    await expect(fixture.record([invalid])).rejects.toThrow(
      "measured cumulative",
    );
    await expect(fixture.record([randomUUID()])).rejects.toThrow(
      "exact stored job evidence",
    );
    const wrongAngle = await fixture.save(55, "urans", 99);
    await expect(fixture.record([wrongAngle])).rejects.toThrow(
      "immutable physical/numerical scope",
    );
    await expect(
      assertProgressiveCfdEvidenceJob(
        db,
        fixture.composed.jobId,
        fixture.engineJobId,
        [
          {
            alpha: fixture.leases[0].alpha,
            speed: 999,
            chord: 1,
            solverActiveSeconds: 1,
          },
        ],
      ),
    ).rejects.toThrow("physical scope");
    const [count] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM progressive_cfd_evidence WHERE attempt_token = ${fixture.leases[0].token}`,
    );
    expect(count.count).toBe(0);
  });

  it("rolls back a batch containing evidence from outside the exact job", async () => {
    const fixture = await cfdEvidenceFixture();
    const first = await fixture.save(50);
    await expect(fixture.record([first, randomUUID()])).rejects.toThrow(
      "exact stored job evidence",
    );
    const [unit] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}`,
    );
    expect(unit.active_seconds).toBe(0);
  });

  it("rejects an attempt attached to a different physical cell within the same job", async () => {
    const fixture = await cfdEvidenceFixture();
    const evidence = await fixture.save(50);
    const [otherCell] = await db
      .select({ id: results.id })
      .from(results)
      .where(
        and(
          eq(results.simJobId, fixture.composed.jobId),
          eq(results.aoaDeg, fixture.leases[1].alpha),
        ),
      );
    await db
      .update(resultAttempts)
      .set({ resultId: otherCell.id })
      .where(eq(resultAttempts.id, evidence));
    await expect(fixture.record([evidence])).rejects.toThrow(
      "immutable physical/numerical scope",
    );
    const [unit] = await db.execute(
      sql`SELECT active_seconds FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}`,
    );
    expect(unit.active_seconds).toBe(0);
  });

  it("accepts real late delivery during a pause but does not reclaim an expired execution", async () => {
    const fixture = await cfdEvidenceFixture();
    await db
      .update(simCampaigns)
      .set({ status: "paused" })
      .where(eq(simCampaigns.id, fixture.campaignId));
    await db.execute(
      sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 second' WHERE id = ${fixture.leases[0].id}`,
    );
    expect(await fixture.record([await fixture.save(60)])).toMatchObject({
      linked: 1,
    });
    expect(await claimCfd()).toBeNull();
    const [campaignRow] = await db
      .select()
      .from(simCampaigns)
      .where(eq(simCampaigns.id, fixture.campaignId));
    expect(campaignRow.status).toBe("paused");
  });

  it("blocks at measured exhaustion and requires execution stop acknowledgement", async () => {
    const fixture = await cfdEvidenceFixture();
    const evidence = await fixture.save(905);
    expect(await fixture.record([evidence])).toMatchObject({
      linked: 1,
      stopRequired: true,
    });
    expect(await fixture.record([evidence])).toMatchObject({
      linked: 0,
      stopRequired: true,
    });
    expect(await fixture.record([])).toMatchObject({
      linked: 0,
      stopRequired: true,
    });
    const [unit] = await db.execute(
      sql`SELECT state, active_seconds, lease_token FROM progressive_cfd_units WHERE id = ${fixture.leases[0].id}`,
    );
    expect(unit).toMatchObject({
      state: "blocked",
      active_seconds: 905,
      lease_token: null,
    });
    const [attempt] = await db.execute(
      sql`SELECT outcome FROM progressive_cfd_attempts WHERE token = ${fixture.leases[0].token}`,
    );
    expect(attempt.outcome).toBe("running");
  });

  it.each(["cancelled", "archived"] as const)(
    "rejects delivery after campaign %s",
    async (status) => {
      const fixture = await cfdEvidenceFixture();
      const evidence = await fixture.save(10);
      await db
        .update(simCampaigns)
        .set({ status })
        .where(eq(simCampaigns.id, fixture.campaignId));
      await expect(fixture.record([evidence])).rejects.toThrow(
        "no longer accepts",
      );
    },
  );

  it("rejects obsolete calculation epochs", async () => {
    const fixture = await cfdEvidenceFixture();
    const evidence = await fixture.save(10);
    await rotateCalculationEpoch(db, "isolated CFD receipt reset");
    await expect(fixture.record([evidence])).rejects.toThrow(
      "Obsolete CFD calculation epoch",
    );
  });
});

describe("durable progressive CFD units", () => {
  function signal<T = void>() {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>((ready) => { resolve = ready; });
    return { promise, resolve };
  }

  async function fixtureBackendPid(connection: DB) {
    const [backend] = await connection.execute(sql`
      SELECT pg_backend_pid() AS pid, current_database() AS database
    `);
    expect(backend.database).toBe(DATABASE);
    return Number(backend.pid);
  }

  async function waitForFixtureBlock(waiter: number, owner: number) {
    await expect.poll(async () => {
      const [row] = await db.execute(sql`
        SELECT EXISTS (SELECT 1 FROM pg_stat_activity
          WHERE datname = current_database() AND pid = ${waiter}::integer
            AND wait_event_type = 'Lock'
            AND ${owner}::integer = ANY(pg_blocking_pids(pid))) AS waiting
      `);
      return row.waiting;
    }, { timeout: 5_000, interval: 25 }).toBe(true);
  }

  it("locks the campaign before the job while applying remote progress", async () => {
    const fixture = await cfdEvidenceFixture(undefined, 2, [], [0]);
    const lease = fixture.leases[0];
    const solverId = randomUUID();
    const promiseId = randomUUID();
    const actor = createClient({ url: targetUrl.toString(), max: 1 });
    const [settings] = await db.execute(sql`SELECT enabled, remote_solver_enabled FROM sync_api_settings WHERE id=1`);
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
    let applying: Promise<{ result: Awaited<ReturnType<typeof applyProgressiveRemoteProgress>> | null; error: unknown }> | undefined;
    try {
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
      const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
      await db.execute(sql`INSERT INTO registered_remote_solvers
        (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises)
        VALUES (${solverId}::uuid,${randomUUID()},'campaign lock-order fixture',96,96,96)`);
      await db.execute(sql`INSERT INTO sync_sweep_promises
        (id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt")
        VALUES (${promiseId}::uuid,${solverId}::uuid,${job.airfoilId}::uuid,
          ${job.simulationPresetRevisionId}::uuid,1,clock_timestamp()+interval '1 hour')`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points
        (promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg)
        VALUES (${promiseId}::uuid,${job.airfoilId}::uuid,${job.simulationPresetRevisionId}::uuid,${lease.alpha})`);
      await db.update(simJobs).set({ status: "pending", engineJobId: null, engineState: null }).where(eq(simJobs.id, job.id));
      const bound = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
      await storeProgressiveRemoteReport(db, {
        solverId, promiseId, executionId: job.id,
        report: {
          version: 1, solverId, promiseId, executionId: job.id,
          assignmentSignature: bound.envelope.contentSignature, sequence: 1,
          status: {
            job_id: job.id, state: "running", total_cases: 1, completed_cases: 0,
            solver_budget_progress: {
              version: 1, job_id: job.id, observed_at: new Date().toISOString(),
              cases: [{
                chord: fixture.execution.snapshot.referenceGeometry.referenceLengthM,
                speed: fixture.execution.snapshot.flowState.speedMps, aoa_deg: lease.alpha,
                limit_seconds: fixture.composed.request.resources!.case_solver_budget_seconds!,
                solver_active_seconds: 1, solver_running: true,
              }],
            },
          },
          result: null, stopProof: null,
        },
      });
      await db.transaction(async (transaction) => {
        const owner = transaction as unknown as DB;
        const ownerPid = await fixtureBackendPid(owner);
        expect(await owner.execute(sql`SELECT id FROM sim_campaigns WHERE id=${fixture.campaignId}::uuid FOR UPDATE`)).toHaveLength(1);
        const started = signal<number>();
        applying = actor.db.transaction(async (transaction) => {
          const connection = transaction as unknown as DB;
          started.resolve(await fixtureBackendPid(connection));
          return applyProgressiveRemoteProgress(connection, job.id);
        }).then((result) => ({ result, error: null }), (error: unknown) => ({ result: null, error }));
        const actorPid = await Promise.race([started.promise, applying.then(() => { throw new Error("Progress actor exited before observation"); })]);
        await waitForFixtureBlock(actorPid, ownerPid);
        const jobAvailable = await transaction.transaction(async (probe) => {
          expect(await probe.execute(sql`SELECT id FROM sim_jobs WHERE id=${job.id}::uuid FOR UPDATE NOWAIT`)).toHaveLength(1);
          return true;
        }).catch((error: { code?: string }) => {
          if (error.code === "55P03") return false;
          throw error;
        });
        expect.soft(jobAvailable, "campaign-lock-order: progress must not hold the job while waiting for campaign").toBe(true);
      });
      const outcome = await applying!;
      expect(outcome.error).toBeNull();
      expect(outcome.result).toMatchObject({ kind: "applied", sequence: 1, stopped: false });
      expect(await db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token=${lease.token}`)).toEqual([{ active_seconds: 1 }]);
      expect(await applyProgressiveRemoteProgress(db, job.id)).toMatchObject({ kind: "idle" });
      expect(await db.execute(sql`SELECT sequence::integer AS sequence FROM progressive_remote_progress_receipts WHERE sim_job_id=${job.id}::uuid`)).toEqual([{ sequence: 1 }]);
    } finally {
      await applying;
      await actor.sql.end();
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id=${fixture.composed.jobId}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=${settings.enabled},remote_solver_enabled=${settings.remote_solver_enabled} WHERE id=1`);
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled} WHERE id=1`);
    }
  }, 30_000);

  async function claimAndComposeBeside(
    contend: (connection: DB, generation: Awaited<ReturnType<typeof fastCfdGeneration>>) => Promise<void>,
  ) {
    const generation = await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const reader = createClient({ url: targetUrl.toString(), max: 1 });
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
    const pools = await db.execute(sql`SELECT id,enabled FROM solver_execution_pools`);
    const claimed = signal<number>();
    const compose = signal();
    const reading = signal<number>();
    let claiming: Promise<{ jobId: string | null; error: unknown }> | undefined;
    let inspecting: Promise<{ error: unknown }> | undefined;
    let leases: ProgressiveCfdLease[] = [];
    try {
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await db.execute(sql`UPDATE solver_execution_pools SET enabled=true`);
      claiming = db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        leases = await claimProgressiveCfdBatch(connection, {
          owner: "claim-compose-lock-order", leaseSeconds: 120, maximumUnits: 1,
          solverBudgetVersion: 2, localTimeStepVersion: 1,
        });
        expect(leases).toHaveLength(1);
        claimed.resolve(await fixtureBackendPid(connection));
        await compose.promise;
        await connection.execute(sql`SET LOCAL lock_timeout='750ms'`);
        return composeProgressiveCfdJob(connection, leases, {
          cpuSlots: 1, meshRecoveryVersion: 1, solverBudgetVersion: 2, localTimeStepVersion: 1,
        });
      }).then((result) => ({ jobId: result.jobId, error: null }), (error: unknown) => ({ jobId: null, error }));
      const claimPid = await Promise.race([claimed.promise, claiming.then(() => { throw new Error("Claim actor exited before composition"); })]);
      inspecting = reader.db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        reading.resolve(await fixtureBackendPid(connection));
        await contend(connection, generation);
      }).then(() => ({ error: null }), (error: unknown) => ({ error }));
      const readerPid = await Promise.race([reading.promise, inspecting.then(() => { throw new Error("Campaign reader exited before observation"); })]);
      await waitForFixtureBlock(readerPid, claimPid);
      compose.resolve();
      const outcome = await claiming;
      return { outcome, contender: await inspecting, leases, generation };
    } finally {
      compose.resolve();
      await claiming;
      await inspecting;
      await reader.sql.end();
      for (const pool of pools)
        await db.execute(sql`UPDATE solver_execution_pools SET enabled=${pool.enabled} WHERE id=${pool.id}::uuid`);
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled} WHERE id=1`);
    }
  }

  it("locks the campaign before dependent rows across claim and compose", async () => {
    const { outcome, contender } = await claimAndComposeBeside(async (connection, generation) => {
      // Model the campaign reader used by start authorization, then read the
      // generation that the claimant already owns. Either wait must be safe.
      await connection.execute(sql`SELECT id FROM sim_campaigns WHERE id=${generation.campaignId}::uuid FOR SHARE`);
      await connection.execute(sql`SELECT id FROM progressive_generations WHERE id=${generation.generationId}::uuid FOR SHARE`);
    });
    expect.soft(outcome.error, "campaign-lock-order: composition must not upgrade campaign after locking generation").toBeNull();
    expect(contender.error).toBeNull();
    if (outcome.jobId) {
      expect(await db.execute(sql`SELECT status FROM sim_jobs WHERE id=${outcome.jobId}::uuid`)).toEqual([{ status: "pending" }]);
      expect(await db.execute(sql`SELECT sim_job_id FROM progressive_cfd_attempts WHERE sim_job_id=${outcome.jobId}::uuid`)).toHaveLength(1);
    }
  }, 30_000);

  it.each(["pause", "reset"] as const)("serializes %s with one transaction claiming and composing CFD work", async (action) => {
    const { outcome, contender, leases, generation } = await claimAndComposeBeside(async (connection, generation) => {
      if (action === "pause")
        expect(await connection.execute(sql`UPDATE sim_campaigns SET status='paused' WHERE id=${generation.campaignId}::uuid RETURNING id`)).toHaveLength(1);
      else
        await rotateCalculationEpoch(connection, "claim-compose lock-order reset");
    });
    expect(outcome.error).toBeNull();
    expect(outcome.jobId).not.toBeNull();
    expect(contender.error).toBeNull();
    if (action === "pause")
      expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id=${generation.campaignId}::uuid`)).toEqual([{ status: "paused" }]);
    else
      expect(await db.execute(sql`SELECT id FROM calculation_epochs WHERE current`)).not.toEqual([{ id: leases[0].epochId }]);
    const [before] = await db.execute(sql`SELECT count(*)::integer AS count FROM sim_jobs WHERE campaign_id=${generation.campaignId}::uuid`);
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
    try {
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await expect(composeProgressiveCfdJob(db, leases, {
        cpuSlots: 1, meshRecoveryVersion: 1, solverBudgetVersion: 2, localTimeStepVersion: 1,
      })).rejects.toThrow(action === "pause" ? "Campaign does not admit new CFD execution" : "Obsolete CFD calculation epoch");
      expect(await claimProgressiveCfdBatch(db, {
        owner: "after-control-transition", leaseSeconds: 120, maximumUnits: 1,
        solverBudgetVersion: 2, localTimeStepVersion: 1,
      })).toEqual([]);
    } finally {
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled} WHERE id=1`);
    }
    expect(await db.execute(sql`SELECT count(*)::integer AS count FROM sim_jobs WHERE campaign_id=${generation.campaignId}::uuid`)).toEqual([before]);
  }, 30_000);

  it("does not hold the sweeper state lock while candidate selection waits", async () => {
    const generation = await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const [before] = await db.execute(
      sql`SELECT enabled FROM sweeper_state WHERE id = 1`,
    );
    await db.execute(sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`);
    const locker = createClient({ url: targetUrl.toString(), max: 1 });
    const claimant = createClient({ url: targetUrl.toString(), max: 1 });
    const started = signal<number>();
    let release!: () => void;
    let locked!: (ownerPid: number) => void;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    const campaignLocked = new Promise<number>((resolve) => {
      locked = resolve;
    });
    const holding = locker.db.transaction(async (transaction) => {
      expect(await transaction.execute(
        sql`SELECT id FROM sim_campaigns WHERE id = ${generation.campaignId}::uuid FOR UPDATE`,
      )).toHaveLength(1);
      locked(await fixtureBackendPid(transaction as unknown as DB));
      await released;
    });
    const claiming = async () => claimant.db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      started.resolve(await fixtureBackendPid(connection));
      return claimProgressiveCfdUnit(connection, {
        owner: "lock-scope-regression",
        leaseSeconds: 120,
        requireSweeperEnabled: true,
        campaignLockMode: "wait",
        localTimeStepVersion: 1,
      });
    });
    let pending: ReturnType<typeof claiming> | undefined;
    try {
      const ownerPid = await campaignLocked;
      pending = claiming();
      const claimPid = await Promise.race([started.promise, pending.then(() => { throw new Error("Claim actor exited before lock observation"); })]);
      await waitForFixtureBlock(claimPid, ownerPid);
      await db.transaction(async (transaction) => {
        await transaction.execute(sql`SET LOCAL lock_timeout = '300ms'`);
        await transaction.execute(
          sql`UPDATE sweeper_state SET "heartbeatAt" = clock_timestamp() WHERE id = 1`,
        );
      });
      release();
      await holding;
      await pending;
    } finally {
      release();
      await holding.catch(() => undefined);
      await pending?.catch(() => undefined);
      await locker.sql.end();
      await claimant.sql.end();
      await db.execute(
        sql`UPDATE sweeper_state SET enabled = ${before?.enabled ?? false} WHERE id = 1`,
      );
    }
  }, 30_000);

  it("keeps prior-generation stop safety scoped to the exact target and execution", async () => {
    const fixture = await cfdEvidenceFixture();
    const originalLease = fixture.leases[0];
    const [stored] = await db.execute(sql`
      SELECT target.airfoil_id, scope.revision_id, scope.angles, scope.recipes, target.physical,
        generation.plan_revision_id
      FROM progressive_generation_targets scope
      JOIN progressive_generations generation ON generation.id = scope.generation_id
      JOIN polar_analysis_targets target ON target.id = scope.target_id
      WHERE scope.generation_id = ${originalLease.generationId} AND scope.target_id = ${originalLease.targetId}
    `);
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const original: SealedPolarTarget = {
      airfoilId: String(stored.airfoil_id),
      targetId: originalLease.targetId,
      revisionId: String(stored.revision_id),
      physical: stored.physical as SealedPolarTarget["physical"],
      angles: stored.angles as number[],
      recipes: stored.recipes as SealedPolarTarget["recipes"],
    };
    const otherPhysical = { ...original.physical, airfoilId: added };
    const otherTarget = analysisContentHash(otherPhysical);
    const generation = await sealProgressiveGeneration(db, {
      campaignId: fixture.campaignId,
      planRevisionId: String(stored.plan_revision_id),
      scopeKey: "prior-execution-safety",
      targets: [
        original,
        {
          ...original,
          airfoilId: added,
          physical: otherPhysical,
          targetId: otherTarget,
        },
      ],
    });
    for (let index = 0; index < 2; index += 1) {
      const baseline = (await claim([1]))!;
      expect(baseline.generationId).toBe(generation.id);
      await storeNeuralFoilPrediction(
        db,
        baseline,
        predictionFixture(baseline),
      );
    }
    await initializeProgressiveCfdWork(db);
    const unrelated = await claimProgressiveCfdBatch(db, {
      owner: "unrelated-target",
      leaseSeconds: 120,
    });
    expect(unrelated.length).toBeGreaterThan(0);
    expect(unrelated.every((lease) => lease.targetId === otherTarget)).toBe(
      true,
    );
    expect(await claimCfd()).toBeNull();
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db
      .update(simJobs)
      .set({ engineJobId: randomUUID() })
      .where(eq(simJobs.id, fixture.composed.jobId));
    expect(await claimCfd()).toBeNull();
    await db
      .update(simJobs)
      .set({ engineJobId: fixture.engineJobId })
      .where(eq(simJobs.id, fixture.composed.jobId));
    const released = await claimCfd();
    expect(released).toMatchObject({
      generationId: generation.id,
      targetId: originalLease.targetId,
    });
    expect((await claimCfd())?.generationId).toBe(generation.id);
  });

  it("preserves candidate-prefix eligibility and lazily falls back beyond unavailable heads", async () => {
    expect(PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE).toBe(64);
    const profiles = [originalId];
    for (let index = 0; index < PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE / 2; index += 1)
      profiles.push(await newProfile());
    const campaignId = await campaign("active", [32.173], [-2, 0, 2], { chordM: 0.76364 }, profiles);
    const first = await sealProgressiveGeneration(db,
      await progressiveScope(campaignId, "candidate-prefix-heads", profiles.slice(0, -1), true));
    const later = await sealProgressiveGeneration(db,
      await progressiveScope(campaignId, "candidate-prefix-tail", profiles.slice(-1), true));
    for (const _profile of profiles) {
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    }
    expect(await initializeProgressiveCfdWork(db)).toBe(PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE + 2);
    const units = await db.execute(sql`SELECT unit.id,unit.ordinal,work.target_id,work.generation_id
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN progressive_generations generation ON generation.id=work.generation_id
      WHERE generation.campaign_id=${campaignId}::uuid
      ORDER BY generation.created_at,generation.id,unit.ordinal,work.target_id`);
    const heads = units.slice(0, PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE);
    const tail = units[PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE];
    expect(heads.every((unit) => unit.generation_id === first.id)).toBe(true);
    expect(tail.generation_id).toBe(later.id);
    const observer = createClient({ url: targetUrl.toString(), max: 1 });
    const headIds = sql.join(heads.map((unit) => sql`${unit.id}::uuid`), sql`, `);
    const emptyPrefix = (query: SQL): SQL => new SQL(query.queryChunks.map((chunk) =>
      chunk instanceof SQL ? emptyPrefix(chunk)
        : typeof chunk === "number" && chunk === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE ? sql`${0}` : chunk));
    async function probe(connection: DB, forceEmpty = false,
      sameTarget?: Parameters<typeof claimProgressiveCfdUnit>[1]["sameTarget"], checkLocks = false) {
      const rollback = new Error("restore candidate-prefix claim");
      let lease: ProgressiveCfdLease | null = null;
      const calls: string[] = [];
      const captured = {
        transaction: (run: (transaction: DB) => Promise<ProgressiveCfdLease | null>) =>
          connection.transaction(async (transaction) => {
            const execute = transaction.execute.bind(transaction);
            const spy = vi.spyOn(transaction, "execute").mockImplementation((statement) => {
              const query = typeof statement === "string" ? sql.raw(statement) : statement.getSQL();
              const rendered = new PgDialect().sqlToQuery(query);
              const prefix = rendered.sql.includes("candidate_heads AS MATERIALIZED");
              if (prefix) calls.push("prefix");
              else if (rendered.sql.includes("selected AS MATERIALIZED")) calls.push("unrestricted");
              if (prefix && forceEmpty) {
                // Execute a genuinely empty head query in PostgreSQL. No result
                // rows are mocked: the normal lazy fallback must still claim.
                expect(rendered.params.filter((value) => value === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE)).toHaveLength(1);
                const empty = emptyPrefix(query);
                expect(new PgDialect().sqlToQuery(empty).params)
                  .toEqual(rendered.params.map((value) => value === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE ? 0 : value));
                return execute(empty);
              }
              return execute(statement);
            });
            try { lease = await run(transaction as unknown as DB); }
            finally { spy.mockRestore(); }
            if (checkLocks && lease) {
              const selectedId = lease.id;
              await observer.db.transaction(async (inspecting) => {
                const unlocked = await inspecting.execute(sql`SELECT unit.id FROM progressive_cfd_units unit
                  JOIN progressive_work work ON work.id=unit.work_id
                  WHERE work.generation_id IN (${first.id}::uuid,${later.id}::uuid) AND unit.id<>${selectedId}::uuid
                  FOR UPDATE OF unit NOWAIT`);
                expect(unlocked).toHaveLength(units.length - 1);
              });
            }
            throw rollback;
          }),
      } as unknown as DB;
      try {
        await claimProgressiveCfdUnit(captured, {
          owner: "candidate-prefix-fixture", leaseSeconds: 120, localTimeStepVersion: 1, sameTarget,
        });
        throw new Error("Candidate-prefix fixture did not roll back");
      } catch (error) {
        if (error !== rollback) throw error;
      }
      const result = lease as ProgressiveCfdLease | null;
      const identity = result ? (({ token: _token, ...rest }) => rest)(result) : null;
      return { lease: identity, calls };
    }
    async function compare(connection: DB, expectedId: string, hit: boolean, checkLocks = false) {
      const reference = await probe(connection, true);
      expect(reference.calls).toEqual(["prefix", "unrestricted"]);
      expect(reference.lease?.id).toBe(expectedId);
      const actual = await probe(connection, false, undefined, checkLocks);
      expect(actual.lease).toEqual(reference.lease);
      expect(actual.calls).toEqual(hit ? ["prefix"] : ["prefix", "unrestricted"]);
      return actual.lease!;
    }
    try {
      const selected = await compare(db, String(heads[0].id), true, true);
      const sameTarget = await probe(db, false, {
        generationId: selected.generationId, targetId: selected.targetId, recipe: selected.recipe,
        remainingActiveSeconds: selected.remainingActiveSeconds, recoveryParentJobId: selected.recoveryParentJobId,
      });
      expect(sameTarget.calls).toEqual(["unrestricted"]);
      expect(sameTarget.lease?.id).toBe(heads[0].id);
      for (const firstAvailable of [1, 31, 63]) {
        const rollback = new Error(`restore ordered prefix position ${firstAvailable}`);
        try {
          await db.transaction(async (transaction) => {
            const unavailable = sql.join(heads.slice(0, firstAvailable).map((unit) => sql`${unit.id}::uuid`), sql`, `);
            // Budget exhaustion changes eligibility but leaves candidate
            // ordering intact. Check interior and final prefix positions
            // against the unrestricted selector, including its exact lease.
            await transaction.execute(sql`UPDATE progressive_cfd_units
              SET active_seconds=active_budget_seconds WHERE id IN (${unavailable})`);
            await compare(transaction as unknown as DB, String(heads[firstAvailable].id), true);
            throw rollback;
          });
          throw new Error("Ordered-prefix fixture did not roll back");
        } catch (error) {
          if (error !== rollback) throw error;
        }
      }
      for (const mode of ["exhausted", "deferred", "wrong-stage"] as const) {
        const rollback = new Error(`restore unavailable prefix ${mode}`);
        try {
          await db.transaction(async (transaction) => {
            const connection = transaction as unknown as DB;
            if (mode === "exhausted") await connection.execute(sql`UPDATE progressive_cfd_units
              SET active_seconds=active_budget_seconds WHERE id IN (${headIds})`);
            else if (mode === "deferred") await connection.execute(sql`UPDATE progressive_cfd_units
              SET retry_after=clock_timestamp()+interval '1 hour' WHERE id IN (${headIds})`);
            else {
              await connection.execute(sql`UPDATE progressive_generations SET stage=3 WHERE id=${first.id}::uuid`);
              await connection.execute(sql`UPDATE progressive_generation_cohorts SET stage=3 WHERE generation_id=${first.id}::uuid`);
            }
            await compare(connection, String(tail.id), false);
            throw rollback;
          });
          throw new Error("Unavailable-prefix fixture did not roll back");
        } catch (error) {
          if (error !== rollback) throw error;
        }
      }
      // An unfinished FAST target can already have PRECISE units. A whole
      // higher-ranked prefix of these must not force unrestricted discovery.
      const unready = new Error("restore mixed FAST readiness");
      try {
        await db.transaction(async transaction => {
          const connection = transaction as unknown as DB;
          await connection.execute(sql`UPDATE progressive_cfd_units SET state='blocked' WHERE id IN (${headIds})`);
          const added = await connection.execute(sql`INSERT INTO progressive_cfd_units
            (work_id,aoa_deg,ordinal,purpose,recipe,reason,active_budget_seconds,policy_version)
            SELECT precise.id,fast_unit.aoa_deg,fast_unit.ordinal,'precise',fast_unit.recipe,'pending precise sibling',
              fast_unit.active_budget_seconds,fast_unit.policy_version
            FROM progressive_cfd_units fast_unit JOIN progressive_work fast ON fast.id=fast_unit.work_id
            JOIN progressive_work precise ON precise.generation_id=fast.generation_id AND precise.target_id=fast.target_id AND precise.stage=3
            WHERE fast_unit.id IN (${headIds}) RETURNING id`);
          expect(added).toHaveLength(PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE);
          await compare(connection, String(tail.id), true);
          throw unready;
        });
      } catch (error) {
        if (error !== unready) throw error;
      }
      const release = signal();
      const locked = signal();
      const holding = observer.db.transaction(async (transaction) => {
        expect(await transaction.execute(sql`SELECT id FROM progressive_cfd_units WHERE id IN (${headIds}) FOR UPDATE`))
          .toHaveLength(PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE);
        locked.resolve();
        await release.promise;
      }).then(() => ({ error: null }), (error: unknown) => ({ error }));
      try {
        await Promise.race([locked.promise, holding.then((outcome) => {
          throw outcome.error ?? new Error("Prefix locker exited before observation");
        })]);
        await compare(db, String(tail.id), false);
      } finally {
        release.resolve();
        const outcome = await holding;
        if (outcome.error) throw outcome.error;
      }
      expect(await db.execute(sql`SELECT attempt.token FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id JOIN progressive_work work ON work.id=unit.work_id
        WHERE work.generation_id IN (${first.id}::uuid,${later.id}::uuid)`)).toHaveLength(0);
    } finally {
      await observer.sql.end();
    }
  }, 180_000);

  it("preserves full-history admission decisions with the first-attempt shortcut", async () => {
    const generation = await fastCfdGeneration(true);
    expect(await initializeProgressiveCfdWork(db)).toBe(4);
    const marker = "CASE WHEN unit.attempts < 2 THEN true ELSE (";
    const fullHistory = (query: SQL): SQL => new SQL(query.queryChunks.map((chunk) => {
      if (chunk instanceof SQL) return fullHistory(chunk);
      if (chunk instanceof StringChunk)
        return new StringChunk(chunk.value.map((text) => text.replaceAll(marker, "CASE WHEN false THEN true ELSE (")));
      return chunk;
    }));
    async function probe(forceHistory: boolean) {
      const rollback = new Error("restore admission equivalence probe");
      let selected: ProgressiveCfdLease | null = null;
      let shortcutQueries = 0;
      const captured = {
        transaction: (run: (connection: DB) => Promise<ProgressiveCfdLease | null>) =>
          db.transaction(async (transaction) => {
            const execute = transaction.execute.bind(transaction);
            const spy = vi.spyOn(transaction, "execute").mockImplementation((statement) => {
              const query = typeof statement === "string" ? sql.raw(statement) : statement.getSQL();
              if (new PgDialect().sqlToQuery(query).sql.includes(marker)) shortcutQueries += 1;
              return execute(forceHistory ? fullHistory(query) : statement);
            });
            try { selected = await run(transaction as unknown as DB); }
            finally { spy.mockRestore(); }
            throw rollback;
          }),
      } as unknown as DB;
      try {
        await claimProgressiveCfdUnit(captured, { owner: "attempt-equivalence", leaseSeconds: 120, localTimeStepVersion: 1 });
        throw new Error("Admission equivalence fixture did not roll back");
      } catch (error) {
        if (error !== rollback) throw error;
      }
      expect(shortcutQueries).toBeGreaterThan(0);
      const lease = selected as ProgressiveCfdLease | null;
      if (!lease) return null;
      const { token: _token, ...identity } = lease;
      return identity;
    }
    const units = () => db.execute(sql`SELECT unit.* FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id
      WHERE work.generation_id=${generation.generationId}::uuid ORDER BY unit.id`);
    async function compare(expected: "eligible" | "unavailable") {
      const before = await units();
      const reference = await probe(true);
      const shortcut = await probe(false);
      expect(shortcut).toEqual(reference);
      if (expected === "eligible") expect(shortcut).not.toBeNull();
      else expect(shortcut).toBeNull();
      expect(await units()).toEqual(before);
      expect(await db.execute(sql`SELECT attempt.token FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id
        WHERE work.generation_id=${generation.generationId}::uuid`)).toHaveLength(0);
    }
    for (const attempts of [0,1,2,3,4,5]) {
      await db.execute(sql`UPDATE progressive_cfd_units SET attempts=${attempts}
        WHERE work_id IN(SELECT id FROM progressive_work WHERE generation_id=${generation.generationId}::uuid)`);
      await compare(attempts < 2 ? "eligible" : "unavailable");
    }
    await db.execute(sql`UPDATE progressive_cfd_units SET attempts=0,active_seconds=active_budget_seconds
      WHERE work_id IN(SELECT id FROM progressive_work WHERE generation_id=${generation.generationId}::uuid)`);
    await compare("unavailable");
    await db.execute(sql`UPDATE progressive_cfd_units SET active_seconds=0,retry_after=clock_timestamp()+interval '1 hour'
      WHERE work_id IN(SELECT id FROM progressive_work WHERE generation_id=${generation.generationId}::uuid)`);
    await compare("unavailable");
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL
      WHERE work_id IN(SELECT id FROM progressive_work WHERE generation_id=${generation.generationId}::uuid)`);
    await db.execute(sql`UPDATE sim_campaigns SET status='paused' WHERE id=${generation.campaignId}::uuid`);
    await compare("unavailable");
  }, 120_000);

  it.each(["release", "pause", "timeout"] as const)("waits for a contended campaign during normal remote admission (%s)", async (action) => {
    const generation = await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const solverId = randomUUID();
    const locker = createClient({ url: targetUrl.toString(), max: 1 });
    const actor = createClient({ url: targetUrl.toString(), max: 1 });
    const [state] = await db.execute(sql`SELECT enabled,admission_fence_active,disk_admission_blocked FROM sweeper_state WHERE id=1`);
    const [settings] = await db.execute(sql`SELECT enabled,remote_solver_enabled FROM sync_api_settings WHERE id=1`);
    const [permission] = await db.execute(sql`SELECT can_fetch FROM sync_api_permissions WHERE data_type='sweeps'`);
    const [pool] = await db.execute(sql`SELECT pool.id,pool.enabled,pool.routing_key,revision.snapshot
      FROM progressive_generation_targets target
      JOIN simulation_preset_revisions revision ON revision.id=target.revision_id
      JOIN solver_execution_pools pool ON pool.solver_implementation_id=revision.solver_implementation_id
      WHERE target.generation_id=${generation.generationId}::uuid ORDER BY pool.id LIMIT 1`);
    const engine = (pool.snapshot as SimulationSetupSnapshot).engine!;
    const capability = {
      version: 1, solverBudgetVersion: 2, meshRecoveryVersion: 1, uransRecoveryVersion: 14, localTimeStepVersion: 1,
      engine: { family: engine.family, distribution: engine.distribution, version: engine.releaseVersion,
        numerics_revision: engine.numericsRevision, adapter_contract_version: engine.adapterContractVersion },
      executionPools: [pool.routing_key],
    };
    const release = signal();
    const locked = signal<number>();
    const started = signal<number>();
    let holding: Promise<{ error: unknown }> | undefined;
    let preparing: Promise<{ result: Awaited<ReturnType<typeof prepareProgressiveRemoteDispatch>> | null; error: unknown }> | undefined;
    let preparationFinished = false;
    let deadline: ReturnType<typeof setTimeout> | undefined;
    const createdWork = () => db.execute(sql`SELECT
      (SELECT count(*)::integer FROM sim_jobs WHERE campaign_id=${generation.campaignId}::uuid) AS jobs,
      (SELECT count(*)::integer FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work work ON work.id=unit.work_id WHERE work.generation_id=${generation.generationId}::uuid) AS attempts,
      (SELECT count(*)::integer FROM progressive_remote_dispatches WHERE solver_id=${solverId}::uuid) AS dispatches,
      (SELECT count(*)::integer FROM sync_sweep_promises WHERE registered_solver_id=${solverId}::uuid) AS promises`);
    try {
      await db.execute(sql`UPDATE sweeper_state SET enabled=true,admission_fence_active=false,disk_admission_blocked=false WHERE id=1`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=false WHERE id=1`);
      await db.execute(sql`UPDATE solver_execution_pools SET enabled=true WHERE id=${pool.id}::uuid`);
      await db.execute(sql`INSERT INTO sync_api_permissions(data_type,can_fetch,can_push) VALUES('sweeps',true,false)
        ON CONFLICT(data_type) DO UPDATE SET can_fetch=true`);
      await db.execute(sql`INSERT INTO registered_remote_solvers
        (id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash,credential_version,last_heartbeat_at,metadata)
        VALUES(${solverId}::uuid,${`${PREFIX}-${solverId}`},'campaign contention worker',96,96,96,${"a".repeat(64)},1,clock_timestamp(),
          ${JSON.stringify({ progressiveExecution: capability, progressiveExecutionObservedAt: new Date().toISOString() })}::jsonb)`);
      const empty = [{ jobs: 0, attempts: 0, dispatches: 0, promises: 0 }];
      expect(await createdWork()).toEqual(empty);
      holding = locker.db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        expect(await connection.execute(sql`SELECT id FROM sim_campaigns WHERE id=${generation.campaignId}::uuid FOR UPDATE`)).toHaveLength(1);
        locked.resolve(await fixtureBackendPid(connection));
        await release.promise;
        if (action === "pause")
          await connection.execute(sql`UPDATE sim_campaigns SET status='paused' WHERE id=${generation.campaignId}::uuid`);
      }).then(() => ({ error: null }), (error: unknown) => ({ error }));
      const ownerPid = await Promise.race([locked.promise, holding.then((outcome) => {
        throw outcome.error ?? new Error("Campaign owner exited before acquiring its mutex");
      })]);
      const began = performance.now();
      preparing = actor.db.transaction(async (transaction) => {
        const connection = transaction as unknown as DB;
        started.resolve(await fixtureBackendPid(connection));
        return prepareProgressiveRemoteDispatch(connection, solverId);
      }).then((result) => ({ result, error: null }), (error: unknown) => ({ result: null, error }))
        .finally(() => { preparationFinished = true; });
      const actorPid = await Promise.race([started.promise, preparing.then((outcome) => {
        throw outcome.error ?? new Error("Admission exited before backend observation");
      })]);
      await waitForFixtureBlock(actorPid, ownerPid);
      // An independent maintenance pass can still take global admission while
      // the registered claimant waits fairly for this campaign row.
      await db.transaction(async tx => {
        const [gate] = await tx.execute(sql`SELECT pg_try_advisory_xact_lock(
          hashtextextended('progressive-cfd-admission',0)) AS acquired`);
        expect(gate.acquired).toBe(true);
      });
      // The barrier owns release. Time only keeps real, observed contention
      // beyond the former 750ms cutoff; it never stands in for lock evidence.
      await new Promise((resolve) => setTimeout(resolve, 1500));
      expect(preparationFinished, "normal dispatch must keep waiting past 750ms").toBe(false);
      await waitForFixtureBlock(actorPid, ownerPid);
      expect(await createdWork()).toEqual(empty);
      if (action !== "timeout") {
        release.resolve();
        expect((await holding).error).toBeNull();
      }
      const outcome = await Promise.race([preparing, new Promise<never>((_, reject) => {
        deadline = setTimeout(() => reject(new Error("Remote admission exceeded its bounded lock/statement wait")), 20_000);
      })]);
      clearTimeout(deadline);
      expect(outcome.error).toBeNull();
      if (action === "release") {
        expect(outcome.result).toMatchObject({ kind: "prepared", envelope: {
          solverId, scope: { generationId: generation.generationId, stage: 2 },
        } });
        const [created] = await createdWork();
        expect(created).toMatchObject({ jobs: 1, dispatches: 1, promises: 1 });
        expect(created.attempts).toBeGreaterThan(0);
      } else {
        expect(outcome.result).toMatchObject({ kind: "waiting", reason: action === "timeout"
          ? expect.stringContaining("database lock during claim") : "No eligible campaign cases are ready" });
        expect(await createdWork()).toEqual(empty);
        if (action === "timeout") {
          expect(performance.now() - began).toBeGreaterThanOrEqual(9000);
          release.resolve();
          expect((await holding).error).toBeNull();
          // An unrelated maintenance owner legitimately holds admission. The
          // ordinary fleet retries from a fresh transaction after it releases.
          await db.execute(sql`UPDATE registered_remote_solvers SET max_active_polar_promises=1 WHERE id=${solverId}::uuid`);
          const noticed = signal();
          const info = vi.spyOn(console, "info").mockImplementation((event: unknown) => {
            if (typeof event === "string") {
              const record = JSON.parse(event);
              if (record.component === "progressive-remote-admission-contention-retry" && record.solverId === solverId)
                noticed.resolve();
            }
          });
          let refill: ReturnType<typeof prepareProgressiveRemoteFleet> | undefined;
          try {
            await locker.db.transaction(async tx => {
              await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtextextended('progressive-cfd-admission',0))`);
              refill = prepareProgressiveRemoteFleet(actor.db);
              await Promise.race([noticed.promise, refill.then(() => { throw new Error("Fleet did not retry the held admission"); })]);
              expect(await createdWork()).toEqual(empty);
            });
            const receipt = await refill!;
            expect(receipt.prepared).toBe(1);
            const [created] = await createdWork();
            expect(created).toMatchObject({ jobs: 1, dispatches: 1, promises: 1 });
            expect(created.attempts).toBeGreaterThan(0);
          } finally {
            info.mockRestore();
            await refill;
          }
        } else {
          expect(await prepareProgressiveRemoteDispatch(db, solverId)).toMatchObject({ kind: "waiting" });
          expect(await createdWork()).toEqual(empty);
        }
      }
    } finally {
      clearTimeout(deadline);
      release.resolve();
      await holding;
      await preparing;
      await locker.sql.end();
      await actor.sql.end();
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE solver_id=${solverId}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE registered_solver_id=${solverId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
      if (permission) await db.execute(sql`UPDATE sync_api_permissions SET can_fetch=${permission.can_fetch} WHERE data_type='sweeps'`);
      else await db.execute(sql`DELETE FROM sync_api_permissions WHERE data_type='sweeps'`);
      await db.execute(sql`UPDATE solver_execution_pools SET enabled=${pool.enabled} WHERE id=${pool.id}::uuid`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled=${settings.enabled},remote_solver_enabled=${settings.remote_solver_enabled} WHERE id=1`);
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled},admission_fence_active=${state.admission_fence_active},
        disk_admission_blocked=${state.disk_admission_blocked} WHERE id=1`);
    }
  }, 45_000);

  it.each(["rans", "urans"] as const)(
    "reclaims only its stopped failed %s cell for an authorized retry",
    async (regime) => {
      const fixture = await cfdEvidenceFixture(32.173, 3);
      const originalLease = fixture.leases[0];
      const evidenceId = await fixture.save(25, regime, originalLease.alpha, {
        failure_disposition: "infrastructure",
      });
      await fixture.record([evidenceId]);
      const [evidence] = await db
        .select()
        .from(resultAttempts)
        .where(eq(resultAttempts.id, evidenceId));
      await db
        .update(results)
        .set({ status: "failed", regime })
        .where(eq(results.id, evidence.resultId!));
      await db
        .update(simJobs)
        .set({ status: "done", ingestedAt: new Date() })
        .where(eq(simJobs.id, fixture.composed.jobId));
      await acknowledgeProgressiveCfdExecutionStop(db, {
        simJobId: fixture.composed.jobId,
        proof: executionStopProof(fixture.engineJobId),
      });
      expect(
        (await settleProgressiveCfdExecution(db, fixture.composed.jobId)).retry,
      ).toBe(1);
      const retry = await claimProgressiveCfdBatch(db, {
        owner: "owned-retry-fixture",
        leaseSeconds: 120,
        solverBudgetVersion: 2,
      });
      expect(retry).toHaveLength(1);
      expect(retry[0].id).toBe(originalLease.id);
      const [pool] = await db
        .select()
        .from(solverExecutionPools)
        .where(
          eq(
            solverExecutionPools.solverImplementationId,
            fixture.execution.revision.solverImplementationId,
          ),
        )
        .limit(1);
      await db
        .update(sweeperState)
        .set({ enabled: true })
        .where(eq(sweeperState.id, 1));
      await db
        .update(solverExecutionPools)
        .set({ enabled: true })
        .where(eq(solverExecutionPools.id, pool.id));
      const options = {
        cpuSlots: 1,
        meshRecoveryVersion: 1,
        solverBudgetVersion: 2,
      };
      try {
        for (const guard of ["no-stop", "completed-cell"] as const) {
          await expect(
            db.transaction(async (transaction) => {
              if (guard === "no-stop")
                await transaction.execute(sql`
            DELETE FROM progressive_cfd_execution_stops WHERE sim_job_id = ${fixture.composed.jobId}
          `);
              else
                await transaction
                  .update(results)
                  .set({ status: "done" })
                  .where(eq(results.id, evidence.resultId!));
              await composeProgressiveCfdJob(
                transaction as unknown as DB,
                retry,
                options,
              );
            }),
          ).rejects.toThrow("another execution owner");
        }
        const retried = await composeProgressiveCfdJob(db, retry, options);
        expect(retried.jobId).not.toBe(fixture.composed.jobId);
        const [cell] = await db
          .select()
          .from(results)
          .where(eq(results.id, evidence.resultId!));
        expect(cell).toMatchObject({
          simJobId: retried.jobId,
          status: "queued",
        });
        const [preserved] = await db
          .select()
          .from(resultAttempts)
          .where(eq(resultAttempts.id, evidenceId));
        expect(preserved).toEqual(evidence);
      } finally {
        await db
          .update(sweeperState)
          .set({ enabled: false })
          .where(eq(sweeperState.id, 1));
        await db
          .update(solverExecutionPools)
          .set({ enabled: pool.enabled })
          .where(eq(solverExecutionPools.id, pool.id));
      }
    },
  );

  it("matches comparison conditions across geometries without merging different physical inputs", async () => {
    const campaignId = await campaign();
    const scope = await progressiveScope(campaignId);
    const physical = scope.targets[0].physical;
    const key = progressiveComparisonConditionKey(physical);
    expect(
      progressiveComparisonConditionKey({
        ...physical,
        airfoilId: randomUUID(),
        geometry: physical.geometry.map(([coordinateX, coordinateY]) => [
          coordinateX,
          coordinateY * 1.1,
        ]),
      }),
    ).toBe(key);
    for (const changed of [
      {
        ...physical,
        flow: {
          ...physical.flow,
          temperatureK: physical.flow.temperatureK + 0.001,
        },
      },
      {
        ...physical,
        reference: {
          ...physical.reference,
          referenceLengthM: physical.reference.referenceLengthM + 0.001,
        },
      },
      {
        ...physical,
        boundary: {
          ...physical.boundary,
          turbulenceIntensity: physical.boundary.turbulenceIntensity + 0.001,
        },
      },
      {
        ...physical,
        transition: {
          ...physical.transition,
          nCrit: physical.transition.nCrit + 0.001,
        },
      },
      {
        ...physical,
        derived: {
          ...physical.derived,
          reynolds: physical.derived.reynolds + 0.001,
        },
      },
      { ...physical, branch: "decreasing" as const },
    ])
      expect(progressiveComparisonConditionKey(changed)).not.toBe(key);
  });

  it("separates retry budgets without shortening a fresh sibling allocation", async () => {
    await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const previous = (await claimCfd())!;
    await heartbeatProgressiveCfdUnit(db, previous, {
      attemptActiveSeconds: 120,
      leaseSeconds: 60,
    });
    await db.execute(sql`
      UPDATE progressive_cfd_attempts SET outcome = 'failed', finished_at = clock_timestamp()
      WHERE token = ${previous.token}
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units SET state = 'pending', lease_token = NULL, lease_owner = NULL, lease_until = NULL
      WHERE id = ${previous.id}
    `);
    const retried = await claimProgressiveCfdBatch(db, {
      owner: "retry-budget-fixture",
      leaseSeconds: 120,
    });
    const fresh = await claimProgressiveCfdBatch(db, {
      owner: "fresh-budget-fixture",
      leaseSeconds: 120,
    });
    expect(retried).toHaveLength(1);
    expect(fresh).toHaveLength(1);
    expect(retried[0]).toMatchObject({
      id: previous.id,
      remainingActiveSeconds: 780,
    });
    expect(fresh[0].remainingActiveSeconds).toBe(900);
    expect(fresh[0].targetId).toBe(previous.targetId);
    await expect(
      materializeProgressiveCfdExecution(db, {
        ...retried[0],
        remainingActiveSeconds: 900,
      }),
    ).rejects.toThrow("remaining allocation");
    await expect(
      composeProgressiveCfdJob(db, [...retried, ...fresh], {
        solverBudgetVersion: 1,
        cpuSlots: 1,
        meshRecoveryVersion: 1,
      }),
    ).rejects.toThrow("known solver-budget capability");
    const attempts = await db.execute(sql`
      SELECT attempts FROM progressive_cfd_units WHERE id IN (${retried[0].id}, ${fresh[0].id}) ORDER BY attempts
    `);
    expect(attempts.map((unit) => unit.attempts)).toEqual([1, 2]);
  });

  it.each([null, 0.02, 0.2])(
    "composes high-Mach fast local-time work as immutable RANS with smoothing %s",
    async (smoothing) => {
      let id: string;
      await db
        .update(solverProfiles)
        .set({ localTimeStepSmoothing: smoothing })
        .where(eq(solverProfiles.id, numerics.solverProfileId));
      try {
        id = await campaign("active", [900], [-2, 0, 2, 4]);
      } finally {
        await db
          .update(solverProfiles)
          .set({ localTimeStepSmoothing: null })
          .where(eq(solverProfiles.id, numerics.solverProfileId));
      }
      await materializeProgressiveCampaignScope(db, id);
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(
        db,
        baseline,
        predictionFixture(baseline),
      );
      await initializeProgressiveCfdWork(db);
      // Replay an explicitly historical density-based pseudo-time recipe.
      // The current high-Mach selector chooses a pressure-based solver; this
      // fixture must not change that production policy to exercise old work.
      const historical = await db.execute(sql`SELECT unit.id,unit.recipe
        FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
        JOIN progressive_generations generation ON generation.id=work.generation_id
        WHERE generation.campaign_id=${id}::uuid AND work.stage=2
          AND unit.state='pending' AND unit.attempts=0`);
      for (const unit of historical) {
        const recipe = unit.recipe as Record<string, unknown>;
        const legacy = { ...recipe,
          recipe_id: "isolated-historical-local-density",
          timeCoordinate: "local_pseudo_time_iterations",
          selection: { ...(recipe.selection as object), solver: "rhoCentralFoam" },
          solver: { ...(recipe.solver as object), momentumScheme: "upwind",
            nIterations: 5000, localTimeStepSmoothing: smoothing ?? 0.2 },
        };
        // Construct a fresh immutable historical fixture; never update the
        // sealed recipe or disable its protection trigger.
        const inserted = await db.execute(sql`WITH unstarted AS (
          DELETE FROM progressive_cfd_units candidate WHERE candidate.id=${unit.id}::uuid
            AND candidate.state='pending' AND candidate.attempts=0
            AND NOT EXISTS(SELECT 1 FROM progressive_cfd_attempts attempt WHERE attempt.unit_id=candidate.id)
          RETURNING work_id,aoa_deg,ordinal,purpose,reason,active_budget_seconds,policy_version
        ) INSERT INTO progressive_cfd_units
          (work_id,aoa_deg,ordinal,purpose,recipe,reason,active_budget_seconds,policy_version)
          SELECT work_id,aoa_deg,ordinal,purpose,${JSON.stringify(legacy)}::jsonb,
            reason,active_budget_seconds,policy_version FROM unstarted RETURNING id`);
        expect(inserted).toHaveLength(1);
      }
      if (smoothing != null)
        expect(
          await claimProgressiveCfdBatch(db, {
            owner: "legacy-local-density-fixture",
            leaseSeconds: 120,
          }),
        ).toEqual([]);
      const leases = await claimProgressiveCfdBatch(db, {
        owner: "local-density-fixture",
        leaseSeconds: 120,
        localTimeStepVersion: 1,
      });
      expect(leases).toHaveLength(2);
      expect(leases[0].recipe).toMatchObject({
        timeCoordinate: "local_pseudo_time_iterations",
        selection: { solver: "rhoCentralFoam" },
      });
      const execution = await materializeProgressiveCfdExecution(db, leases[0]);
      expect(execution.snapshot.solver.localTimeStepSmoothing).toBe(smoothing ?? 0.2);
      if (smoothing != null) {
        const recovered = progressiveUnsteadyRecipe(
          leases[0].recipe,
          "needs_urans",
        )!;
        expect(recovered.solver).not.toHaveProperty("localTimeStepSmoothing");
        expect(leases[0].recipe.solver).toHaveProperty(
          "localTimeStepSmoothing",
          smoothing,
        );
      }
      expect(execution.snapshot.solver.timeCoordinate).toBe(
        "local_pseudo_time_iterations",
      );
      const [pool] = await db
        .select()
        .from(solverExecutionPools)
        .where(
          eq(
            solverExecutionPools.solverImplementationId,
            execution.revision.solverImplementationId!,
          ),
        );
      expect(pool).toBeTruthy();
      const [previous] = await db
        .select()
        .from(sweeperState)
        .where(eq(sweeperState.id, 1));
      try {
        await db
          .update(solverExecutionPools)
          .set({ enabled: true })
          .where(eq(solverExecutionPools.id, pool.id));
        await db
          .insert(sweeperState)
          .values({ id: 1, enabled: true })
          .onConflictDoUpdate({
            target: sweeperState.id,
            set: { enabled: true },
          });
        const composed = await composeProgressiveCfdJob(db, leases, {
          solverBudgetVersion: 2,
          localTimeStepVersion: 1,
          cpuSlots: 1,
          meshRecoveryVersion: 2,
        });
      expect(composed.request.solver?.local_time_step_smoothing).toBe(smoothing ?? 0.2);
      expect(composed.request.expected_local_time_step_version).toBe(1);
        expect(composed.request.solver).toMatchObject({
          flow_solver_family: "rhoCentralFoam",
          force_transient: false,
          transient_fallback: false,
          momentum_scheme: "upwind",
          n_iterations: 5000,
        });
        const [job] = await db
          .select()
          .from(simJobs)
          .where(eq(simJobs.id, composed.jobId));
        expect(job).toMatchObject({
          wave: 1,
          methodKey: "openfoam.rans",
          simulationPresetRevisionId: execution.revision.id,
        });
        expect(composed.request.resources?.case_solver_budget_seconds).toBe(
          900,
        );
        expect(execution.snapshot.mesh.targetYPlus).toBe(40);
      } finally {
        await db
          .update(solverExecutionPools)
          .set({ enabled: pool.enabled })
          .where(eq(solverExecutionPools.id, pool.id));
        await db
          .update(sweeperState)
          .set({ enabled: previous?.enabled ?? false })
          .where(eq(sweeperState.id, 1));
      }
    },
    120_000,
  );

  it("pins a shared execution revision and composes every batch angle with atomic ownership", async () => {
    const id = await campaign();
    const generation = await materializeProgressiveCampaignScope(db, id);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    const leases = await claimProgressiveCfdBatch(db, {
      owner: "execution-fixture",
      leaseSeconds: 120,
    });
    expect(leases).toHaveLength(2);
    expect(new Set(leases.map((lease) => lease.generationId))).toEqual(
      new Set([generation!.id]),
    );
    const original = await db.execute(
      sql`SELECT snapshot FROM simulation_preset_revisions WHERE id = ${leases[0].revisionId}`,
    );
    const execution = await materializeProgressiveCfdExecution(db, leases[0]);
    expect(execution.revision.id).not.toBe(leases[0].revisionId);
    expect(execution.snapshot.flowState).toEqual(
      (original[0].snapshot as SimulationSetupSnapshot).flowState,
    );
    expect(execution.snapshot.material).toEqual(
      (original[0].snapshot as SimulationSetupSnapshot).material,
    );
    expect(execution.snapshot.solver.flowSolverFamily).toBe("rhoSimpleFoam");
    expect(execution.snapshot.mesh.nSurface).toBeLessThanOrEqual(
      (original[0].snapshot as SimulationSetupSnapshot).mesh.nSurface,
    );
    expect(
      (await materializeProgressiveCfdExecution(db, leases[1])).revision.id,
    ).toBe(execution.revision.id);
    await db.execute(
      sql`UPDATE progressive_cfd_attempts SET execution_recipe_id=NULL WHERE execution_recipe_id=${execution.recipeId}`,
    );
    await db.execute(
      sql`DELETE FROM progressive_cfd_execution_recipes WHERE id=${execution.recipeId}`,
    );
    const restored = await materializeProgressiveCfdExecution(db, leases[0]);
    expect(restored.revision.id).toBe(execution.revision.id);
    expect(restored.snapshot).toEqual(execution.snapshot);
    await db.execute(
      sql`UPDATE progressive_cfd_attempts SET execution_recipe_id=NULL WHERE execution_recipe_id=${execution.recipeId}`,
    );
    await db.execute(
      sql`DELETE FROM progressive_cfd_execution_recipes WHERE id=${execution.recipeId}`,
    );
    const conflict = new Error("isolated retained-preset conflict");
    await expect(
      db.transaction(async (transaction) => {
        await transaction.execute(
          sql`UPDATE simulation_presets SET enabled=true WHERE id=${execution.revision.presetId}`,
        );
        await expect(
          materializeProgressiveCfdExecution(
            transaction as unknown as DB,
            leases[0],
          ),
        ).rejects.toThrow("preserved CFD preset conflicts");
        throw conflict;
      }),
    ).rejects.toBe(conflict);
    expect(
      (await materializeProgressiveCfdExecution(db, leases[1])).revision.id,
    ).toBe(execution.revision.id);
    await expect(
      materializeProgressiveCfdExecution(db, {
        ...leases[0],
        recipe: { ...leases[0].recipe, altered: true },
      }),
    ).rejects.toThrow("sealed scope");
    await db
      .insert(sweeperState)
      .values({ id: 1, enabled: true })
      .onConflictDoUpdate({ target: sweeperState.id, set: { enabled: true } });
    const [pool] = await db
      .select()
      .from(solverExecutionPools)
      .where(
        eq(
          solverExecutionPools.solverImplementationId,
          execution.revision.solverImplementationId,
        ),
      )
      .limit(1);
    expect(pool).toBeTruthy();
    await expect(
      composeProgressiveCfdJob(db, leases, {
        solverBudgetVersion: 2,
        cpuSlots: 1,
        meshRecoveryVersion: 1,
      }),
    ).rejects.toThrow("no enabled execution pool");
    await db
      .update(solverExecutionPools)
      .set({ enabled: true })
      .where(eq(solverExecutionPools.id, pool.id));
    try {
      const composed = await composeProgressiveCfdJob(db, leases, {
        solverBudgetVersion: 2,
        cpuSlots: 1,
        meshRecoveryVersion: 1,
      });
      expect(composed.request.execution_id).toBe(composed.jobId);
      const [registration] = await db.execute(sql`
        SELECT engine_job_id, status, request_payload->'progressive'->>'executionId' AS planned_execution_id
        FROM sim_jobs WHERE id = ${composed.jobId}
      `);
      expect(registration).toMatchObject({
        engine_job_id: null,
        status: "pending",
        planned_execution_id: composed.jobId,
      });
      expect(composed.request.aoa.angles).toEqual(
        leases.map((lease) => lease.alpha),
      );
      expect(composed.request.solver).toMatchObject({
        warm_start: true,
        flow_solver_family: "rhoSimpleFoam",
      });
      expect(composed.request.fluid?.gas?.provenance).toContain(
        "Model approximation",
      );
      expect(composed.request.flow_state).toEqual({
        temperature_k: 288.15,
        pressure_pa: 101325,
      });
      const replay = await composeProgressiveCfdJob(db, leases, {
        solverBudgetVersion: 2,
        cpuSlots: 1,
        meshRecoveryVersion: 1,
      });
      expect(replay).toEqual({ ...composed, replayed: true });
      const cells = await db.execute(
        sql`SELECT aoa_deg, status, cl, cd, cm, sim_job_id FROM results WHERE sim_job_id = ${composed.jobId} ORDER BY aoa_deg`,
      );
      expect(cells).toHaveLength(2);
      expect(cells.map((cell) => cell.aoa_deg)).toEqual(
        leases.map((lease) => lease.alpha),
      );
      for (const cell of cells)
        expect(cell).toMatchObject({
          status: "queued",
          cl: null,
          cd: null,
          cm: null,
          sim_job_id: composed.jobId,
        });
      const attempts = await db.execute(
        sql`SELECT sim_job_id, execution_recipe_id FROM progressive_cfd_attempts WHERE sim_job_id = ${composed.jobId}`,
      );
      expect(attempts).toHaveLength(2);
      expect(
        attempts.every(
          (attempt) => attempt.execution_recipe_id === execution.recipeId,
        ),
      ).toBe(true);
      const engine = new EngineClient("http://unused.invalid");
      const submit = vi
        .spyOn(engine, "submitPolar")
        .mockRejectedValue(
          new Error("must not submit an unvalidated execution contract"),
        );
      await db.execute(
        sql`UPDATE sim_jobs SET request_payload = request_payload #- '{progressive,executionContract}' WHERE id = ${composed.jobId}`,
      );
      try {
        await submitPendingJobWithLifecycleGuard({
          db,
          engine,
          jobId: composed.jobId,
          campaignId: id,
          request: composed.request,
          connectionErrorPrefix: "connection",
          submitErrorPrefix: "submit",
        });
        expect(submit).not.toHaveBeenCalled();
        const [legacy] = await db
          .insert(simJobs)
          .values({
            airfoilId: originalId,
            bcIds: [execution.snapshot.preset.legacyBoundaryConditionId!],
            simulationPresetRevisionId: execution.revision.id,
            solverImplementationId: execution.revision.solverImplementationId,
            solverExecutionPoolId: pool.id,
            campaignId: id,
            referenceChordM:
              execution.snapshot.referenceGeometry.referenceLengthM,
            wave: 1,
            status: "pending",
            totalCases: 1,
            admissionCpuSlots: 1,
            requestPayload: null,
          })
          .returning();
        await claimAoas(
          db,
          originalId,
          execution.snapshot.preset.legacyBoundaryConditionId!,
          execution.revision.id,
          [12],
          legacy.id,
        );
        await submitPendingJobWithLifecycleGuard({
          db,
          engine,
          jobId: legacy.id,
          campaignId: id,
          request: { ...composed.request, aoa: { angles: [12] } },
          connectionErrorPrefix: "connection",
          submitErrorPrefix: "submit",
        });
        expect(submit).not.toHaveBeenCalled();
        const [blockedLegacy] = await db
          .select()
          .from(simJobs)
          .where(eq(simJobs.id, legacy.id));
        expect(blockedLegacy.status).toBe("cancelled");
      } finally {
        submit.mockRestore();
      }
    } finally {
      await db
        .update(solverExecutionPools)
        .set({ enabled: pool.enabled })
        .where(eq(solverExecutionPools.id, pool.id));
      await db
        .update(sweeperState)
        .set({ enabled: false })
        .where(eq(sweeperState.id, 1));
    }
  });

  it("uses frozen physical values even if a reusable medium changes before the execution revision is created", async () => {
    const id = await campaign();
    await materializeProgressiveCampaignScope(db, id);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    const lease = (await claimCfd())!;
    await db
      .update(mediums)
      .set({ constantDynamicViscosity: 3e-5 })
      .where(eq(mediums.id, mediumId));
    try {
      const execution = await materializeProgressiveCfdExecution(db, lease);
      expect(execution.snapshot.material?.viscosity).toEqual({
        model: "constant",
        mu: 1.789e-5,
      });
      expect(execution.snapshot.flowState.dynamicViscosity).toBe(1.789e-5);
    } finally {
      await db
        .update(mediums)
        .set({ constantDynamicViscosity: 1.789e-5 })
        .where(eq(mediums.id, mediumId));
    }
  });

  it("materializes two initial anchors per polar only after baseline coverage, idempotently", async () => {
    const id = await campaign();
    await sealProgressiveGeneration(db, await progressiveScope(id));
    expect(await initializeProgressiveCfdWork(db)).toBe(0);
    expect(await claimCfd()).toBeNull();
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    expect(
      (
        await Promise.all([
          initializeProgressiveCfdWork(db),
          initializeProgressiveCfdWork(db),
        ])
      ).reduce((sum, count) => sum + count, 0),
    ).toBe(2);
    expect(await initializeProgressiveCfdWork(db)).toBe(0);
    expect(await claim([2])).toBeNull();
    const unit = (await claimCfd())!;
    expect(unit).toMatchObject({ stage: 2, remainingActiveSeconds: 900 });
    expect(unit.recipe.selection).toMatchObject({
      solver: "rhoSimpleFoam",
      pressureKind: "absolute",
    });
    expect([-2, 0, 2]).toContain(unit.alpha);
    const second = (await claimCfd())!;
    expect(second.id).not.toBe(unit.id);
    expect(second.alpha).not.toBe(unit.alpha);
    expect(await claimCfd()).toBeNull();
    await expect(
      db.execute(
        sql`UPDATE progressive_cfd_units SET aoa_deg = 17 WHERE id = ${unit.id}`,
      ),
    ).rejects.toThrow("immutable");
    const [resultCount] = await db.execute(
      sql`SELECT count(*)::integer AS count FROM results WHERE airfoil_id = ${originalId}`,
    );
    expect(resultCount.count).toBe(0);
  });

  it("distributes initial coverage before additional angles across the finite cohort", async () => {
    await fastCfdGeneration(true);
    expect(await initializeProgressiveCfdWork(db)).toBe(4);
    const first = (await claimCfd())!;
    const second = (await claimCfd())!;
    expect(first.targetId).not.toBe(second.targetId);
    await db.execute(sql`
      INSERT INTO progressive_cfd_units (work_id, aoa_deg, ordinal, purpose, recipe, reason, active_budget_seconds, policy_version)
      SELECT work_id, -2, 2, 'adaptive', recipe, 'isolated posterior fixture', active_budget_seconds, policy_version
      FROM progressive_cfd_units WHERE id = ${first.id}
    `);
    const third = (await claimCfd())!;
    const fourth = (await claimCfd())!;
    expect(third.alpha).not.toBe(first.alpha);
    expect(fourth.alpha).not.toBe(second.alpha);
    expect(await claimCfd()).toBeNull();
    await db.execute(sql`
      UPDATE progressive_cfd_units SET state = 'complete', lease_token = NULL, lease_owner = NULL, lease_until = NULL
      WHERE purpose = 'initial'
    `);
    const adaptive = (await claimCfd())!;
    expect(adaptive).toMatchObject({
      targetId: first.targetId,
      alpha: -2,
      stage: 2,
    });
  });

  it("prioritizes subsonic CFD targets, orders high Mach targets, and ignores leased work", async () => {
    const id = await campaign(
      "active",
      [340.3 * 0.5, 340.3 * 2, 340.3 * 1.2],
      [0],
    );
    await materializeProgressiveCampaignScope(db, id);
    for (let index = 0; index < 3; index += 1) {
      const baseline = (await claim([1]))!;
      await storeNeuralFoilPrediction(
        db,
        baseline,
        predictionFixture(baseline),
      );
    }
    expect(await initializeProgressiveCfdWork(db)).toBe(3);

    const first = (await claimCfd())!;
    const second = (await claimCfd())!;
    const third = (await claimCfd())!;

    expect(first.physical.derived.mach).toBeCloseTo(0.5);
    expect(second.physical.derived.mach).toBeCloseTo(1.2);
    expect(third.physical.derived.mach).toBeCloseTo(2);
    expect(second.id).not.toBe(first.id);
    expect(second.targetId).not.toBe(first.targetId);
    expect(
      await db.execute(
        sql`SELECT state, lease_owner, lease_token FROM progressive_cfd_units WHERE id = ${first.id}`,
      ),
    ).toEqual([
      {
        state: "leased",
        lease_owner: "isolated-cfd",
        lease_token: first.token,
      },
    ]);
  });

  it("prioritizes a pending bounded continuation before fresh work at the same low Mach frontier", async () => {
    const fixture = await cfdEvidenceFixture(
      32.173,
      2,
      [42.173],
      [-2, 0, 2],
      false,
      undefined,
      {},
      1,
    );
    const lease = fixture.leases[0];
    const resultAttemptId = await fixture.save(900, "urans", lease.alpha, {
      fidelity: "urans_precalc",
      force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
    });
    await db
      .update(resultAttempts)
      .set({
        engineJobId: fixture.engineJobId,
        engineCaseSlug: "c0p1_u30/a0",
        error: "URANS integration stopped by the wall-clock budget guard",
        qualityWarnings: ["stopped by the wall-clock budget guard"],
      })
      .where(eq(resultAttempts.id, resultAttemptId));
    await fixture.record([resultAttemptId]);
    await db.execute(sql`UPDATE progressive_cfd_attempts
      SET outcome = 'failed', active_seconds = 900, finished_at = clock_timestamp(),
        error = 'active compute budget exhausted'
      WHERE token = ${lease.token}`);
    await db.execute(sql`UPDATE progressive_cfd_units
      SET attempts = 2, active_seconds = 900, state = 'pending',
        lease_token = NULL, lease_owner = NULL, lease_until = NULL,
        error = 'active compute budget exhausted'
      WHERE id = ${lease.id}`);
    await db.execute(sql`UPDATE progressive_work SET state = 'pending', error = NULL,
      completed_at = NULL WHERE id = ${lease.workId}`);
    expect(await admitProgressiveCfdBudgetExtension(db, {
      unitId: lease.id,
      attemptToken: lease.token,
    })).toBe(true);
    const claimed = await claimProgressiveCfdUnit(db, {
      owner: "bounded-continuation-priority-test",
      leaseSeconds: 120,
      solverBudgetVersion: 2,
      localTimeStepVersion: 1,
    });
    expect(claimed).toMatchObject({
      id: lease.id,
      budgetExtension: {
        sourceResultAttemptId: resultAttemptId,
        extensionSeconds: 900,
      },
    });
  });

  it("waits for complete cohort initialization before selecting a CFD candidate", async () => {
    const { generationId } = await fastCfdGeneration(true);
    expect(await initializeProgressiveCfdWork(db)).toBe(4);
    const [missing] = await db.execute(sql`
      SELECT id FROM progressive_work WHERE generation_id = ${generationId} AND stage = 2
      ORDER BY target_id DESC LIMIT 1
    `);
    await db.execute(
      sql`DELETE FROM progressive_cfd_units WHERE work_id = ${missing.id}`,
    );
    expect(await claimCfd()).toBeNull();
    expect(await initializeProgressiveCfdWork(db)).toBe(2);
    const first = (await claimCfd())!;
    const second = (await claimCfd())!;
    expect(first.generationId).toBe(generationId);
    expect(second.generationId).toBe(generationId);
    expect(first.targetId).not.toBe(second.targetId);
  });

  it("does not let a terminal gap without units block initialized CFD targets", async () => {
    const { generationId } = await fastCfdGeneration(true);
    expect(await initializeProgressiveCfdWork(db)).toBe(4);
    const [missing] = await db.execute(sql`
      SELECT id FROM progressive_work WHERE generation_id = ${generationId} AND stage = 2
      ORDER BY target_id DESC LIMIT 1
    `);
    await db.execute(
      sql`DELETE FROM progressive_cfd_units WHERE work_id = ${missing.id}`,
    );
    await db.execute(
      sql`UPDATE progressive_work SET state = 'gap' WHERE id = ${missing.id}`,
    );
    const candidate = (await claimCfd())!;
    expect(candidate.generationId).toBe(generationId);
    expect(candidate.workId).not.toBe(missing.id);
  });

  it("charges measured active time idempotently and requires a stop when the shared angle budget is exhausted", async () => {
    await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const lease = (await claimCfd())!;
    const progress = (seconds: number) =>
      heartbeatProgressiveCfdUnit(db, lease, {
        attemptActiveSeconds: seconds,
        leaseSeconds: 60,
      });
    expect(await progress(200)).toEqual({
      remainingActiveSeconds: 700,
      stopRequired: false,
    });
    expect(await progress(200)).toEqual({
      remainingActiveSeconds: 700,
      stopRequired: false,
    });
    await expect(progress(199)).rejects.toThrow("cannot decrease");
    await expect(progress(NaN)).rejects.toThrow("Invalid measured");
    expect(await progress(905)).toEqual({
      remainingActiveSeconds: 0,
      stopRequired: true,
    });
    const [unit] = await db.execute(
      sql`SELECT state, active_seconds FROM progressive_cfd_units WHERE id = ${lease.id}`,
    );
    expect(unit).toEqual({ state: "blocked", active_seconds: 905 });
    await expect(progress(905)).rejects.toThrow("Obsolete");
    expect((await claimCfd())?.id).not.toBe(lease.id);
  });

  it("does not duplicate an expired execution and rejects stale progress after reset", async () => {
    await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const lease = (await claimCfd())!;
    await db.execute(
      sql`UPDATE progressive_cfd_units SET lease_until = clock_timestamp() - interval '1 second' WHERE id = ${lease.id}`,
    );
    await expect(
      heartbeatProgressiveCfdUnit(db, lease, {
        attemptActiveSeconds: 10,
        leaseSeconds: 60,
      }),
    ).rejects.toThrow("expired");
    expect((await claimCfd())?.id).not.toBe(lease.id);
    expect(await claimCfd()).toBeNull();
    await rotateCalculationEpoch(db, "CFD lease reset regression");
    await expect(
      heartbeatProgressiveCfdUnit(db, lease, {
        attemptActiveSeconds: 10,
        leaseSeconds: 60,
      }),
    ).rejects.toThrow("epoch");
    const [unit] = await db.execute(
      sql`SELECT state FROM progressive_cfd_units WHERE id = ${lease.id}`,
    );
    expect(unit.state).toBe("cancelled");
  });

  it("allows no new work on pause but preserves valid in-flight progress until explicit cancellation", async () => {
    const generation = await fastCfdGeneration();
    await initializeProgressiveCfdWork(db);
    const lease = (await claimCfd())!;
    await db
      .update(simCampaigns)
      .set({ status: "paused" })
      .where(eq(simCampaigns.id, generation.campaignId));
    expect(await claimCfd()).toBeNull();
    expect(
      await heartbeatProgressiveCfdUnit(db, lease, {
        attemptActiveSeconds: 25,
        leaseSeconds: 60,
      }),
    ).toMatchObject({ remainingActiveSeconds: 875 });
    await db
      .update(simCampaigns)
      .set({ status: "cancelled" })
      .where(eq(simCampaigns.id, generation.campaignId));
    await expect(
      heartbeatProgressiveCfdUnit(db, lease, {
        attemptActiveSeconds: 26,
        leaseSeconds: 60,
      }),
    ).rejects.toThrow("no longer accepts");
    await reconcileProgressiveGenerationRequest(db);
    const [attempt] = await db.execute(
      sql`SELECT outcome FROM progressive_cfd_attempts WHERE token = ${lease.token}`,
    );
    expect(attempt.outcome).toBe("cancelled");
  });
});

describe("subsonic through precise priority", () => {
  it("keeps precise CFD batches short while preserving larger fast batches", () => {
    expect(progressiveCfdBatchMaximum(1)).toBe(64);
    expect(progressiveCfdBatchMaximum(2)).toBe(64);
    expect(progressiveCfdBatchMaximum(3)).toBe(8);
  });

  async function scope(
    policyBeforeBaselines = false, angles = [0], additionalProfileCount = 0,
    additionalLowMach?: number,
  ) {
    const profileIds = [originalId];
    for (let profileIndex = 0; profileIndex < additionalProfileCount; profileIndex += 1)
      profileIds.push(await newProfile());
    const machNumbers = additionalLowMach === undefined ? [0.5, 1, 2] : [0.5, additionalLowMach, 1, 2];
    const campaignId = await campaign("active", machNumbers.map(mach => 340.3 * mach), angles, {}, profileIds);
    await reconcileProgressiveGenerationRequest(db);
    const [generation] = await db.execute(sql`SELECT id, epoch_id FROM progressive_generations
      WHERE campaign_id = ${campaignId} ORDER BY created_at, id LIMIT 1`);
    if (policyBeforeBaselines) await adoptProgressiveSubsonicPriority(db, campaignId);
    const baselines: ProgressiveLease[] = [];
    for (let index = 0; index < machNumbers.length * profileIds.length; index += 1) {
      const baseline = (await claim([1]))!;
      expect(baseline.generationId).toBe(generation.id);
      baselines.push(baseline);
      if (index === 2 && policyBeforeBaselines) {
        expect(await initializeProgressiveCfdWork(db)).toBe(0);
        expect(await claimCfd()).toBeNull();
      }
      await storeNeuralFoilPrediction(db, baseline, {
        ...predictionFixture(baseline),
        ...(additionalLowMach === undefined ? {} : {
          compressibility_diagnostics: { critical_mach: baseline.angles.map(() => 0.85) },
        }),
      });
    }
    return { campaignId, generationId: String(generation.id), epochId: String(generation.epoch_id), baselines };
  }

  async function storedState(campaignId: string) {
    return db.execute(sql`SELECT generation.id, generation.epoch_id, generation.scope_key, generation.scope_signature,
      scope.target_id, scope.revision_id, scope.angles, scope.recipes, target.physical, revision.snapshot
      FROM progressive_generations generation JOIN progressive_generation_targets scope ON scope.generation_id = generation.id
      JOIN polar_analysis_targets target ON target.id = scope.target_id JOIN simulation_preset_revisions revision ON revision.id = scope.revision_id
      WHERE generation.campaign_id = ${campaignId} ORDER BY generation.id, scope.target_id`);
  }

  async function finish(lease: ProgressiveCfdLease, accepted = false, infrastructure = false) {
    const fixture = await cfdEvidenceFixture(undefined, 2, [], [0], false, { campaignId: lease.campaignId, leases: [lease] });
    const evidenceId = await fixture.save(25, "rans", lease.alpha, {
      fixture: "isolated cohort scheduling acceptance",
      failure_disposition: infrastructure ? "infrastructure" : "hard_solver",
    });
    if (accepted) {
      const coefficients = { cl: lease.alpha * 0.1 + 0.2, cd: 0.02, cm: -0.03 };
      await db.update(resultAttempts).set({
        ...coefficients,
        clCd: coefficients.cl / coefficients.cd,
        status: "done", source: "solved", regime: "rans", methodKey: "openfoam.rans", validForPolar: true,
        converged: true, stalled: false, unsteady: false, firstOrderFallback: false, error: null, solvedAt: new Date(),
        solverImplementationId: fixture.execution.revision.solverImplementationId,
        evidencePayload: {
          ...coefficients, solver_active_seconds: 25, fixture: "isolated accepted RANS cohort scheduling",
          converged: true, stalled: false, unsteady: false, first_order_fallback: false,
          failure_disposition: "none", error: null, engine: fixture.composed.request.expected_engine,
        },
      }).where(eq(resultAttempts.id, evidenceId));
      const [stored] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, evidenceId));
      expect(stored).toMatchObject({ ...coefficients, status: "done", source: "solved", converged: true, stalled: false, regime: "rans" });
      expect(stored.evidencePayload).toMatchObject({ ...coefficients, failure_disposition: "none", error: null, converged: true, stalled: false });
      await db.execute(sql`INSERT INTO result_classifications(result_attempt_id, airfoil_id, simulation_preset_revision_id, aoa_deg, classifier_version, state)
        SELECT id, airfoil_id, simulation_preset_revision_id, aoa_deg, 'isolated-cohort-scheduling', 'accepted'::result_classification_state
        FROM result_attempts WHERE id = ${evidenceId}`);
    }
    await db.update(results).set({ status: accepted ? "done" : "failed" }).where(eq(results.simJobId, fixture.composed.jobId));
    await fixture.record([evidenceId]);
    await db.execute(sql`UPDATE progressive_polar_fit_work fit SET state = 'gap', error = 'isolated scheduling fixture has no fitted model'
      FROM neuralfoil_predictions prediction WHERE fit.prediction_id = prediction.id AND prediction.target_id = ${lease.targetId}`);
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fixture.composed.jobId, proof: executionStopProof(fixture.engineJobId) });
    await db.update(simJobs).set({ status: "done", ingestedAt: new Date() }).where(eq(simJobs.id, fixture.composed.jobId));
    const settlement = await settleProgressiveCfdExecution(db, fixture.composed.jobId);
    return { ...fixture, evidenceId, settlement };
  }

  async function precise(fixture: Awaited<ReturnType<typeof scope>>) {
    await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    expect(await initializeProgressiveCfdWork(db)).toBe(3);
    const fast = (await claimCfd())!;
    expect(fast.physical.derived.mach).toBeCloseTo(0.5);
    expect((await finish(fast)).settlement).toMatchObject({ gaps: 1 });
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    expect(await initializeProgressiveCfdWork(db)).toBe(1);
    const lease = (await claimCfd())!;
    expect(lease).toMatchObject({ stage: 3, targetId: fast.targetId, generationId: fixture.generationId });
    return lease;
  }

  it("prioritizes untouched initial fast anchors ahead of an eligible low precise claim", async () => {
    const fixture = await scope(true, [-2, 0, 2], 1);
    expect(await initializeProgressiveCfdWork(db)).toBeGreaterThanOrEqual(4);

    const fastAnchors = await claimProgressiveCfdBatch(db, {
      owner: "isolated-fast-anchor-batch",
      leaseSeconds: 120,
      maximumUnits: 2,
      localTimeStepVersion: 1,
    });
    expect(fastAnchors).toHaveLength(2);
    const first = fastAnchors[0]!;
    const second = fastAnchors[1]!;
    expect(first.stage).toBe(2);
    expect(second.stage).toBe(2);
    expect(second.targetId).toBe(first.targetId);
    const firstSettlement = await finish(first);
    const secondSettlement = await finish(second);
    expect(firstSettlement.settlement).toMatchObject({ gaps: 1 });
    expect(secondSettlement.settlement).toMatchObject({ gaps: 1 });
    await advanceProgressiveCfdStages(db);
    expect(await initializeProgressiveCfdWork(db)).toBeGreaterThan(0);

    const [precise] = await db.execute(sql`
      SELECT unit.id, unit.attempts, unit.active_seconds, unit.active_budget_seconds,
        unit.recipe, work.target_id
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN polar_analysis_targets target ON target.id = work.target_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.stage = 3 AND target.mach < 1.0 AND unit.state = 'pending'
      ORDER BY unit.ordinal, unit.id
      LIMIT 1
    `);
    const [initial] = await db.execute(sql`
      SELECT unit.id, unit.attempts, unit.active_seconds, unit.active_budget_seconds,
        unit.recipe, work.target_id
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN polar_analysis_targets target ON target.id = work.target_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.stage = 2 AND unit.purpose = 'initial' AND unit.state = 'pending'
        AND unit.attempts = 0 AND target.mach < 1.0
      ORDER BY unit.ordinal, unit.id
      LIMIT 1
    `);
    expect(precise).toBeTruthy();
    expect(initial).toBeTruthy();
    const preciseBefore = await db.execute(sql`
      SELECT unit.id, unit.state, unit.attempts, unit.active_seconds,
        unit.active_budget_seconds, unit.recipe
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      WHERE work.generation_id = ${fixture.generationId} AND work.stage = 3
      ORDER BY unit.id
    `);
    const initialBefore = initial;

    const selected = (await claimCfd())!;
    expect(selected).toMatchObject({
      id: initial.id,
      stage: 2,
      targetId: initial.target_id,
    });
    expect(selected.recipe).toEqual(initialBefore.recipe);
    expect(selected.remainingActiveSeconds).toBe(
      Number(initialBefore.active_budget_seconds) - Number(initialBefore.active_seconds),
    );
    expect(
      await db.execute(sql`
        SELECT unit.id, unit.state, unit.attempts, unit.active_seconds,
          unit.active_budget_seconds, unit.recipe
        FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id = unit.work_id
        WHERE work.generation_id = ${fixture.generationId} AND work.stage = 3
        ORDER BY unit.id
      `),
    ).toEqual(preciseBefore);
    expect(await db.execute(sql`
      SELECT attempts, active_seconds, active_budget_seconds, recipe
      FROM progressive_cfd_units WHERE id = ${selected.id}
    `)).toEqual([{
      attempts: 1,
      active_seconds: 0,
      active_budget_seconds: initialBefore.active_budget_seconds,
      recipe: initialBefore.recipe,
    }]);
  }, 120_000);

  async function initialFastRetryCoverage(
    additionalProfiles = 2,
    { angles = [-2, 0, 2], differentSolverFamilies = false }:
      { angles?: number[]; differentSolverFamilies?: boolean } = {},
  ) {
    const fixture = differentSolverFamilies
      ? await scope(true, angles, 0, 0.1)
      : await scope(true, angles, additionalProfiles);
    await initializeProgressiveCfdWork(db);
    const batch = (family?: "simpleFoam" | "rhoSimpleFoam") => claimProgressiveCfdBatch(db, {
      owner: "initial-fast-retry-coverage-fixture",
      ...(family ? { allowedSolverFamilies: [family] } : {}),
      leaseSeconds: 120,
      maximumUnits: 2,
      localTimeStepVersion: 1,
    });
    const settled = await batch(differentSolverFamilies ? "rhoSimpleFoam" : undefined);
    expect(settled).toHaveLength(2);
    for (const lease of settled) {
      expect(lease.stage).toBe(2);
      expect(lease.physical.derived.mach).toBeCloseTo(0.5);
      expect((await finish(lease)).settlement).toMatchObject({ gaps: 1 });
    }
    await advanceProgressiveCfdStages(db);
    await initializeProgressiveCfdWork(db);
    const retries: ProgressiveCfdLease[] = [];
    for (let index = 0; index < additionalProfiles; index += 1) {
      const firstAttempts = await batch(differentSolverFamilies ? "simpleFoam" : undefined);
      expect(firstAttempts).toHaveLength(2);
      for (const lease of firstAttempts) {
        expect(lease.stage).toBe(2);
        expect(lease.physical.derived.mach).toBeCloseTo(differentSolverFamilies ? 0.1 : 0.5);
        expect((await finish(lease, false, true)).settlement).toMatchObject({ retry: 1 });
        retries.push(lease);
      }
    }
    const units = await db.execute(sql`SELECT unit.id, unit.attempts, unit.active_seconds,
        unit.active_budget_seconds, unit.recipe, work.target_id
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${fixture.generationId} AND work.stage=2 AND target.mach<1
        AND unit.state='pending' ORDER BY unit.id`);
    expect(units).toHaveLength(additionalProfiles * 2);
    expect(units.every(unit => unit.attempts === 1 && Number(unit.active_seconds) === 25)).toBe(true);
    return { ...fixture, units, retries };
  }

  async function preciseCheckpointFastRetryCoverage() {
    const fixture = await initialFastRetryCoverage();
    const targets = [...new Set(fixture.retries.map(lease => lease.targetId))].sort();
    const blocker = fixture.retries.find(lease => lease.targetId === targets.at(-1))!;
    const ordinary = fixture.retries.find(lease => lease.targetId !== blocker.targetId)!;
    const blockerIds = sql.join(fixture.retries.filter(lease => lease.targetId === blocker.targetId)
      .map(lease => sql`${lease.id}::uuid`), sql`, `);
    const options = { owner: "precise-checkpoint-fast-blocker", leaseSeconds: 120,
      maximumUnits: 1, solverBudgetVersion: 2, localTimeStepVersion: 1 };

    // Reconstruct the stopped precise source before reopening its historical
    // FAST prerequisites. Priority must come from stored continuation work.
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id IN (${blockerIds})`);
    await advanceProgressiveCfdStages(db);
    await initializeProgressiveCfdWork(db);
    const [preciseWork] = await db.execute(sql`SELECT id FROM progressive_work
      WHERE generation_id=${fixture.generationId}::uuid AND target_id=${blocker.targetId} AND stage=3`);
    const [last] = await db.execute(sql`SELECT id FROM progressive_cfd_units
      WHERE work_id=${preciseWork.id}::uuid ORDER BY ordinal DESC LIMIT 1`);
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
      WHERE work_id=${preciseWork.id}::uuid AND id<>${last.id}::uuid`);
    const [precise] = await claimProgressiveCfdBatch(db, { ...options, preferredWorkId: String(preciseWork.id) });
    expect(precise).toMatchObject({ id: last.id, stage: 3, targetId: blocker.targetId });
    const source = await cfdEvidenceFixture(undefined, 3, [], [], false,
      { campaignId: fixture.campaignId, leases: [precise!] }, {}, undefined, false, false, 1,
      { historicalTransient: true });
    const seconds = PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds;
    const evidenceId = await source.save(seconds, "urans", precise!.alpha, {
      fidelity: "urans_full",
      solver_budget: { version: 1, scope: "physical_case_v1", limit_seconds: seconds, exhausted: true },
      force_history: { t: [0, 1], cl: [0, 0], cd: [0.02, 0.02], cm: [0, 0] },
    });
    await db.update(resultAttempts).set({
      engineCaseSlug: "c0p1_u30/a0",
      error: "URANS integration stopped by the wall-clock budget guard",
      qualityWarnings: ["stopped by the wall-clock budget guard"],
    }).where(eq(resultAttempts.id, evidenceId));
    expect(await source.record([evidenceId])).toMatchObject({ linked: 1 });
    await db.execute(sql`UPDATE progressive_cfd_units SET attempts=2 WHERE id=${precise!.id}::uuid`);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: source.composed.jobId, proof: executionStopProof(source.engineJobId),
    });
    await db.update(simJobs).set({ status: "failed", ingestedAt: new Date() })
      .where(eq(simJobs.id, source.composed.jobId));
    expect(await settleProgressiveCfdExecution(db, source.composed.jobId)).toMatchObject({ retry: 1 });
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL WHERE work_id=${preciseWork.id}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state='pending',
      retry_after=clock_timestamp()-interval '49 days' WHERE id IN (${blockerIds})`);
    await db.execute(sql`UPDATE progressive_work SET state='pending',completed_at=NULL WHERE id=${blocker.workId}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=3 WHERE campaign_id=${fixture.campaignId}::uuid`);
    expect(await db.execute(sql`SELECT state FROM progressive_cfd_budget_extensions
      WHERE unit_id=${precise!.id}::uuid`)).toEqual([{ state: "pending" }]);
    return { ...fixture, blocker, ordinary, blockerIds, precise: precise!, preciseWork,
      source, seconds, evidenceId, options };
  }

  it("preserves candidate-prefix eligibility and lazily falls back beyond unavailable heads for overdue low-Mach initial no-start retries", async () => {
    const fixture = await preciseCheckpointFastRetryCoverage();
    const { blocker, ordinary, precise, options } = fixture;
    const reason = "unstarted submission retry budget exhausted or history incomplete";
    const units = await db.execute(sql`SELECT unit.id,unit.aoa_deg,unit.active_seconds,unit.active_budget_seconds,
        unit.recipe,work.target_id FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id
      WHERE work.generation_id=${fixture.generationId}::uuid AND work.stage=2 AND unit.state='pending'
        AND work.target_id IN (${ordinary.targetId},${blocker.targetId}) ORDER BY unit.ordinal,unit.id`);
    const ordinaryUnits = units.filter(unit => unit.target_id === ordinary.targetId);
    const blockerUnits = units.filter(unit => unit.target_id === blocker.targetId);
    expect(ordinaryUnits).toHaveLength(2);
    expect(blockerUnits).toHaveLength(2);
    const [undated, newer] = ordinaryUnits;
    const [future, oldest] = blockerUnits;
    const ids = sql.join(units.map(unit => sql`${unit.id}::uuid`), sql`, `);
    const preciseState = (connection: DB) => connection.execute(sql`SELECT to_jsonb(unit) AS unit
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
      WHERE work.generation_id=${fixture.generationId}::uuid AND work.stage=3 ORDER BY unit.id`);
    const history = () => db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      WHERE raw.id=${fixture.evidenceId}::uuid`);
    const original = await history();
    async function configure(connection: DB, keepExtension = false) {
      if (!keepExtension)
        await connection.execute(sql`DELETE FROM progressive_cfd_budget_extensions WHERE unit_id=${precise.id}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET error=${reason},retry_after=NULL WHERE id IN (${ids})`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()-interval '1 day'
        WHERE id=${newer!.id}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()-interval '49 days'
        WHERE id=${oldest!.id}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
        WHERE id=${future!.id}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=3 WHERE campaign_id=${fixture.campaignId}::uuid`);
    }
    // Keep Drizzle's actual chunks and parameters; only force an empty head
    // limit when exercising the real unrestricted selector after a prefix miss.
    async function probe(connection: DB, forceEmpty: boolean) {
      const selectors: string[] = [];
      const emptyPrefix = (query: SQL): SQL => new SQL(query.queryChunks.map(chunk =>
        chunk instanceof SQL ? emptyPrefix(chunk)
          : typeof chunk === "number" && chunk === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE ? sql`${0}` : chunk));
      const capture = (current: DB): DB => ({
        execute: (statement: SQL) => {
          const rendered = new PgDialect().sqlToQuery(statement);
          if (rendered.sql.includes("selected AS MATERIALIZED")) selectors.push(rendered.sql);
          if (forceEmpty && rendered.sql.includes("candidate_heads AS MATERIALIZED")) {
            expect(rendered.params.filter(value => value === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE)).toHaveLength(1);
            return current.execute(emptyPrefix(statement));
          }
          return current.execute(statement);
        },
        transaction: (run: (transaction: DB) => Promise<unknown>) =>
          current.transaction(transaction => run(capture(transaction as unknown as DB))),
      }) as unknown as DB;
      const batch = await claimProgressiveCfdBatch(capture(connection), options);
      expect(batch).toHaveLength(1);
      expect(selectors).toHaveLength(forceEmpty ? 2 : 1);
      expect(selectors[0]).toContain("candidate_heads AS MATERIALIZED");
      if (forceEmpty) expect(selectors[1]).not.toContain("candidate_heads AS MATERIALIZED");
      return batch[0]!;
    }
    for (const forceEmpty of [false, true]) {
      await completionRollback(async connection => {
        await configure(connection);
        const before = await preciseState(connection);
        // Claiming a deferred retry clears its deadline and error. The undated
        // retry has no deferral to clear and must retain its original reason.
        for (const [expected, expectedError] of [[oldest!, null], [newer!, null], [undated!, reason]] as const) {
          await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=3 WHERE campaign_id=${fixture.campaignId}::uuid`);
          const lease = await probe(connection, forceEmpty);
          expect(lease).toMatchObject({ id: expected.id, targetId: expected.target_id, stage: 2,
            recipe: expected.recipe, budgetExtension: null,
            remainingActiveSeconds: Number(expected.active_budget_seconds) - Number(expected.active_seconds) });
          expect(await connection.execute(sql`SELECT unit.state,unit.lease_token,unit.lease_owner,attempt.outcome,
              unit.attempts,unit.active_seconds,unit.active_budget_seconds,unit.recipe,unit.error,unit.retry_after
            FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt
              ON attempt.unit_id=unit.id AND attempt.token=unit.lease_token
            WHERE unit.id=${expected.id}::uuid`)).toEqual([{
            state: "leased", lease_token: lease.token, lease_owner: options.owner, outcome: "running",
            attempts: 2, active_seconds: expected.active_seconds, active_budget_seconds: expected.active_budget_seconds,
            recipe: expected.recipe, error: expectedError, retry_after: null,
          }]);
        }
        expect(await connection.execute(sql`SELECT state,attempts,error,retry_after>clock_timestamp() AS deferred
          FROM progressive_cfd_units WHERE id=${future!.id}::uuid`))
          .toEqual([{ state: "pending", attempts: 1, error: reason, deferred: true }]);
        expect(await preciseState(connection)).toEqual(before);
      });
      for (const guard of ["different-error", "future", "attempt-cap", "spent"] as const) {
        await completionRollback(async connection => {
          await configure(connection);
          if (guard === "different-error")
            await connection.execute(sql`UPDATE progressive_cfd_units SET error='diagnosed infrastructure failure; bounded retry admitted'
              WHERE id=${oldest!.id}::uuid`);
          if (guard === "future")
            await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
              WHERE id=${oldest!.id}::uuid`);
          if (guard === "attempt-cap")
            await connection.execute(sql`UPDATE progressive_cfd_units SET attempts=4 WHERE id=${oldest!.id}::uuid`);
          if (guard === "spent")
            await connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${oldest!.id}::uuid`);
          expect(await probe(connection, forceEmpty), guard).toMatchObject({ id: newer!.id, stage: 2 });
          if (guard === "different-error") {
            await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=3 WHERE campaign_id=${fixture.campaignId}::uuid`);
            expect(await probe(connection, forceEmpty)).toMatchObject({ id: undated!.id, stage: 2 });
          }
        });
      }
      await completionRollback(async connection => {
        await configure(connection);
        await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=2 WHERE campaign_id=${fixture.campaignId}::uuid`);
        const lease = await probe(connection, forceEmpty);
        expect(lease.stage).toBe(3);
        expect(lease.targetId).not.toBe(blocker.targetId);
      });
      await completionRollback(async connection => {
        await configure(connection, true);
        await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL WHERE id IN
          (${sql.join(blockerUnits.map(unit => sql`${unit.id}::uuid`), sql`, `)})`);
        await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()-interval '100 days'
          WHERE id IN (${sql.join(ordinaryUnits.map(unit => sql`${unit.id}::uuid`), sql`, `)})`);
        const before = await preciseState(connection);
        expect(await probe(connection, forceEmpty)).toMatchObject({ targetId: blocker.targetId, stage: 2 });
        expect(await preciseState(connection)).toEqual(before);
        expect(await connection.execute(sql`SELECT state FROM progressive_cfd_budget_extensions
          WHERE unit_id=${precise.id}::uuid`)).toEqual([{ state: "pending" }]);
      });
      await completionRollback(async connection => {
        await configure(connection);
        const alpha = [-2, 0, 2].find(value => !ordinaryUnits.some(unit => Number(unit.aoa_deg) === value))!;
        const [fresh] = await connection.execute(sql`INSERT INTO progressive_cfd_units
          (work_id,aoa_deg,ordinal,purpose,recipe,reason,active_budget_seconds,policy_version)
          SELECT work_id,${alpha},99,'initial',recipe,'unattempted initial fixture',active_budget_seconds,policy_version
          FROM progressive_cfd_units WHERE id=${undated!.id}::uuid RETURNING id`);
        expect(await probe(connection, forceEmpty)).toMatchObject({ id: fresh.id, stage: 2 });
      });
    }
    for (const pinned of ["preferred", "same-target"] as const) {
      await completionRollback(async connection => {
        await configure(connection);
        const lease = pinned === "preferred"
          ? (await claimProgressiveCfdBatch(connection, { ...options, preferredWorkId: ordinary.workId }))[0]
          : await claimProgressiveCfdUnit(connection, { ...options, sameTarget: {
            generationId: fixture.generationId, targetId: ordinary.targetId, recipe: ordinary.recipe,
            remainingActiveSeconds: ordinary.remainingActiveSeconds - 25, recoveryParentJobId: ordinary.recoveryParentJobId,
          } });
        expect(lease, pinned).toMatchObject({ id: undated!.id, stage: 2 });
      });
    }
    expect(await history()).toEqual(original);
  }, 120_000);

  it("preserves candidate-prefix eligibility and lazily falls back beyond unavailable heads for exact precise-checkpoint FAST blockers", async () => {
    const fixture = await preciseCheckpointFastRetryCoverage();
    const { blocker, ordinary, blockerIds, precise, preciseWork, source, seconds, evidenceId, options } = fixture;
    const history = () => db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      WHERE raw.id=${evidenceId}::uuid`);
    const original = await history();

    // Both selectors execute real claims. An empty prefix forces the existing
    // unrestricted fallback without mocking a selected row or changing guards.
    for (const forceEmpty of [false, true]) {
      await completionRollback(async connection => {
        const statements: SQL[] = [];
        const emptyPrefix = (query: SQL): SQL => new SQL(query.queryChunks.map(chunk =>
          chunk instanceof SQL ? emptyPrefix(chunk)
            : typeof chunk === "number" && chunk === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE ? sql`${0}` : chunk));
        const capture = (current: DB): DB => ({
          execute: (statement: SQL) => {
            statements.push(statement);
            const rendered = new PgDialect().sqlToQuery(statement);
            if (forceEmpty && rendered.sql.includes("candidate_heads AS MATERIALIZED")) {
              expect(rendered.params.filter(value => value === PROGRESSIVE_CFD_CANDIDATE_PREFIX_SIZE)).toHaveLength(1);
              return current.execute(emptyPrefix(statement));
            }
            return current.execute(statement);
          },
          transaction: (run: (transaction: DB) => Promise<unknown>) =>
            current.transaction(transaction => run(capture(transaction as unknown as DB))),
        }) as unknown as DB;
        expect(await claimProgressiveCfdBatch(connection, { ...options, checkpointContinuationsOnly: true })).toEqual([]);
        const [lease] = await claimProgressiveCfdBatch(capture(connection), options);
        expect(lease).toMatchObject({ targetId: blocker.targetId, stage: 2, budgetExtension: null,
          remainingActiveSeconds: blocker.remainingActiveSeconds - 25, recipe: blocker.recipe });
        const selectors = statements.map(statement => new PgDialect().sqlToQuery(statement).sql);
        expect(selectors.filter(query => query.includes("selected AS MATERIALIZED"))).toHaveLength(forceEmpty ? 2 : 1);
        const fill = await claimProgressiveCfdUnit(connection, { ...options, sameTarget: {
          generationId: lease!.generationId, targetId: lease!.targetId, recipe: lease!.recipe,
          remainingActiveSeconds: lease!.remainingActiveSeconds, recoveryParentJobId: lease!.recoveryParentJobId,
        } });
        expect(fill).toMatchObject({ targetId: blocker.targetId, stage: 2, budgetExtension: null });
        expect(fill!.id).not.toBe(lease!.id);
        if (!forceEmpty) {
          const ranked = statements.find(statement => new PgDialect().sqlToQuery(statement).sql.includes("candidate_heads AS MATERIALIZED"))!;
          const [explained] = await connection.execute(sql`EXPLAIN (ANALYZE,FORMAT JSON) ${ranked}`);
          const nodes: Array<Record<string, unknown>> = [];
          const visit = (node: Record<string, unknown>) => {
            nodes.push(node);
            for (const child of (node.Plans ?? []) as Array<Record<string, unknown>>) visit(child);
          };
          visit((explained["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0]!.Plan);
          const priorityPlans = new Set(nodes.flatMap(node => (node["Sort Key"] ?? []) as string[])
            .filter(key => key.includes("attempts > 0") && key.includes("hashed SubPlan"))
            .flatMap(key => [...key.matchAll(/hashed (SubPlan \d+)/g)].map(match => match[1])));
          expect(priorityPlans.size).toBeGreaterThan(0);
          const priorityReads = nodes.filter(node => priorityPlans.has(String(node["Subplan Name"])));
          expect(priorityReads.length).toBeGreaterThan(0);
          expect(priorityReads.every(node => Number(node["Actual Loops"]) <= 1)).toBe(true);
        }
      });
    }

    for (const guard of ["no-extension", "extension-claimed", "precise-work-gap", "precise-unit-gap",
      "precise-future", "precise-attempt-cap", "precise-budget-exhausted", "fast-future", "fast-exhausted", "fast-attempt-cap"] as const) {
      await completionRollback(async connection => {
        if (guard === "no-extension")
          await connection.execute(sql`DELETE FROM progressive_cfd_budget_extensions WHERE unit_id=${precise.id}::uuid`);
        if (guard === "extension-claimed")
          await connection.execute(sql`UPDATE progressive_cfd_budget_extensions SET state='claimed',
            claim_attempt_token=${precise.token}::uuid,claimed_at=clock_timestamp() WHERE unit_id=${precise.id}::uuid`);
        if (guard === "precise-work-gap")
          await connection.execute(sql`UPDATE progressive_work SET state='gap' WHERE id=${preciseWork.id}::uuid`);
        if (guard === "precise-unit-gap")
          await connection.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${precise.id}::uuid`);
        if (guard === "precise-future")
          await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${precise.id}::uuid`);
        if (guard === "precise-attempt-cap")
          await connection.execute(sql`UPDATE progressive_cfd_units SET attempts=5 WHERE id=${precise.id}::uuid`);
        if (guard === "precise-budget-exhausted")
          await connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds+${seconds} WHERE id=${precise.id}::uuid`);
        if (guard === "fast-future")
          await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id IN (${blockerIds})`);
        if (guard === "fast-exhausted")
          await connection.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id IN (${blockerIds})`);
        if (guard === "fast-attempt-cap")
          await connection.execute(sql`UPDATE progressive_cfd_units SET attempts=4 WHERE id IN (${blockerIds})`);
        expect((await claimProgressiveCfdBatch(connection, options))[0], guard)
          .toMatchObject({ targetId: ordinary.targetId, stage: 2 });
      });
    }
    await completionRollback(async connection => {
      await connection.execute(sql`UPDATE progressive_cfd_units SET attempts=4 WHERE id=${precise.id}::uuid`);
      await connection.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()-interval '1 second'
        WHERE id IN (${blockerIds})`);
      expect((await claimProgressiveCfdBatch(connection, options))[0])
        .toMatchObject({ targetId: blocker.targetId, stage: 2 });
    });
    await completionRollback(async connection => {
      const alpha = [-2, 0, 2].find(value => !fixture.retries.some(lease =>
        lease.targetId === ordinary.targetId && lease.alpha === value))!;
      const [fresh] = await connection.execute(sql`INSERT INTO progressive_cfd_units
        (work_id,aoa_deg,ordinal,purpose,recipe,reason,active_budget_seconds,policy_version)
        SELECT work_id,${alpha},99,'initial',recipe,'unattempted initial fixture',active_budget_seconds,policy_version
        FROM progressive_cfd_units WHERE id=${ordinary.id}::uuid RETURNING id`);
      expect((await claimProgressiveCfdBatch(connection, options))[0]).toMatchObject({ id: fresh.id, stage: 2 });
    });
    await completionRollback(async connection => {
      await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET last_stage=2 WHERE campaign_id=${fixture.campaignId}::uuid`);
      const [lease] = await claimProgressiveCfdBatch(connection, options);
      expect(lease!.stage).toBe(3);
      expect(lease!.targetId).not.toBe(blocker.targetId);
      expect(lease!.budgetExtension).toBeNull();
    });
    await completionRollback(async connection => {
      expect((await claimProgressiveCfdBatch(connection, { ...options, preferredWorkId: ordinary.workId }))[0])
        .toMatchObject({ targetId: ordinary.targetId, stage: 2 });
    });

    const sealed = (await storedState(fixture.campaignId)).filter(row =>
      row.id === fixture.generationId && [blocker.targetId, ordinary.targetId].includes(String(row.target_id)));
    await completionRollback(async connection => {
      const [campaign] = await connection.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns
        WHERE id=${fixture.campaignId}::uuid`);
      const sibling = await sealProgressiveGeneration(connection, {
        campaignId: fixture.campaignId, planRevisionId: String(campaign.current_plan_revision_id),
        scopeKey: "checkpoint-generation-isolation", targets: sealed.map(row => ({
          airfoilId: (row.physical as SealedPolarTarget["physical"]).airfoilId,
          targetId: String(row.target_id), revisionId: String(row.revision_id),
          physical: row.physical as SealedPolarTarget["physical"], angles: row.angles as number[],
          recipes: row.recipes as SealedPolarTarget["recipes"],
        })),
      });
      expect(await reusePreviousBaselines(connection, sibling.id, [fixture.generationId], fixture.epochId)).toBe(2);
      // Supersede the old generation while retaining its pending checkpoint
      // for this rollback probe. Only the sibling can supply new FAST claims.
      await connection.execute(sql`UPDATE progressive_generations SET status='cancelled' WHERE id=${fixture.generationId}::uuid`);
      expect(await initializeProgressiveCfdWork(connection, fixture.campaignId)).toBe(4);
      await connection.execute(sql`UPDATE progressive_cfd_units unit SET attempts=1,
        retry_after=CASE WHEN work.target_id=${blocker.targetId} THEN clock_timestamp()-interval '49 days' END
        FROM progressive_work work WHERE unit.work_id=work.id AND work.generation_id=${sibling.id}::uuid AND work.stage=2`);
      // Both targets are eligible. The old checkpoint must not move the
      // sibling's dated retries ahead of its ordinary undated retries.
      for (const targetId of [ordinary.targetId, blocker.targetId]) {
        const batch = await claimProgressiveCfdBatch(connection, { ...options, maximumUnits: 2 });
        expect(batch).toHaveLength(2);
        for (const lease of batch)
          expect(lease).toMatchObject({ generationId: sibling.id, targetId, stage: 2, budgetExtension: null });
      }
    });

    expect(await history()).toEqual(original);
    const fast = await claimProgressiveCfdBatch(db, { ...options, maximumUnits: 2 });
    expect(fast).toHaveLength(2);
    expect(fast.every(lease => lease.stage === 2 && lease.targetId === blocker.targetId)).toBe(true);
    for (const lease of fast) expect((await finish(lease)).settlement).toMatchObject({ gaps: 1 });
    await advanceProgressiveCfdStages(db);
    const [continuation] = await claimProgressiveCfdBatch(db, { ...options, checkpointContinuationsOnly: true });
    expect(continuation).toMatchObject({ id: precise.id, stage: 3, remainingActiveSeconds: seconds,
      budgetExtension: { sourceResultAttemptId: evidenceId, engineJobId: source.engineJobId,
        engineCaseSlug: "c0p1_u30/a0", extensionSeconds: seconds } });
    const resumed = await cfdEvidenceFixture(undefined, 3, [], [], false,
      { campaignId: fixture.campaignId, leases: [continuation!] });
    expect(resumed.composed.request.continue_from).toMatchObject({
      engine_job_id: source.engineJobId, case_slug: "c0p1_u30/a0",
    });
    expect(await history()).toEqual(original);
    expect(await db.execute(sql`SELECT unit.id FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${fixture.generationId}::uuid AND target.mach>=1 AND unit.attempts>0`)).toEqual([]);
  }, 120_000);

  it("claims multiple precise units in order without absorbing a saved-case continuation into an ordinary fill", async () => {
    const fixture = await preciseCheckpointFastRetryCoverage();
    const { precise, preciseWork, source, options } = fixture;
    const history = () => db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      WHERE raw.id=${fixture.evidenceId}::uuid`);
    const original = await history();
    await completionRollback(async connection => {
      await connection.execute(sql`UPDATE progressive_cfd_units unit SET state='gap'
        FROM progressive_work work WHERE unit.work_id=work.id AND work.generation_id=${fixture.generationId}::uuid
          AND work.stage=2 AND unit.state='pending'`);
      // A pinned stage-3 claim uses ordinal order. The earlier ordinary angles
      // must remain claimable without taking the later checkpoint as a fill.
      const ordinary = await claimProgressiveCfdBatch(connection, {
        ...options, preferredWorkId: String(preciseWork.id), maximumUnits: 3,
      });
      expect(ordinary).toHaveLength(2);
      expect(ordinary.every(lease => lease.stage === 3 && lease.workId === preciseWork.id && !lease.budgetExtension)).toBe(true);
      expect(ordinary.map(lease => lease.alpha)).toEqual([-2, 0, 2].filter(alpha => alpha !== precise.alpha));
      expect(await connection.execute(sql`SELECT state,attempts FROM progressive_cfd_units WHERE id=${precise.id}::uuid`))
        .toEqual([{ state: "pending", attempts: 2 }]);
      expect(await connection.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions
        WHERE unit_id=${precise.id}::uuid`)).toEqual([{ state: "pending", claim_attempt_token: null }]);
      const continuation = await claimProgressiveCfdBatch(connection, {
        ...options, preferredWorkId: String(preciseWork.id), checkpointContinuationsOnly: true,
      });
      expect(continuation).toHaveLength(1);
      expect(continuation[0]).toMatchObject({ id: precise.id, budgetExtension: { sourceResultAttemptId: fixture.evidenceId } });
      const composition = { cpuSlots: 1, meshRecoveryVersion: 1,
        uransRecoveryVersion: REQUIRED_PRECALC_EVIDENCE_RECOVERY_VERSION, solverBudgetVersion: 2, localTimeStepVersion: 1 };
      const jobs = await connection.execute(sql`SELECT id FROM sim_jobs WHERE campaign_id=${fixture.campaignId}::uuid ORDER BY id`);
      await expect(composeProgressiveCfdJob(connection, [...ordinary, ...continuation], composition))
        .rejects.toThrow("Progressive continuation must be one exact capable case");
      expect(await connection.execute(sql`SELECT id FROM sim_jobs WHERE campaign_id=${fixture.campaignId}::uuid ORDER BY id`)).toEqual(jobs);
      await connection.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      await connection.execute(sql`UPDATE solver_execution_pools SET enabled=true
        WHERE solver_implementation_id=${source.execution.revision.solverImplementationId}::uuid`);
      const plain = await composeProgressiveCfdJob(connection, ordinary, composition);
      expect(plain.request.aoa?.angles).toEqual(ordinary.map(lease => lease.alpha));
      expect(plain.request.continue_from).toBeUndefined();
      const resumed = await composeProgressiveCfdJob(connection, continuation, composition);
      expect(resumed.request.continue_from).toEqual({ engine_job_id: source.engineJobId, case_slug: "c0p1_u30/a0" });
    });
    expect(await history()).toEqual(original);
    expect(await db.execute(sql`SELECT state,attempts FROM progressive_cfd_units WHERE id=${precise.id}::uuid`))
      .toEqual([{ state: "pending", attempts: 2 }]);
    expect(await db.execute(sql`SELECT state,claim_attempt_token FROM progressive_cfd_budget_extensions
      WHERE unit_id=${precise.id}::uuid`)).toEqual([{ state: "pending", claim_attempt_token: null }]);
  }, 120_000);

  it("gives required low initial FAST retries alternating claim turns beside recurring low precise across connections", async () => {
    const fixture = await initialFastRetryCoverage();
    // A registered offer can still fail after its batch claim.
    await expect(db.transaction(async (transaction) => {
      const batch = await claimProgressiveCfdBatch(transaction as unknown as DB, {
        owner: "rolled-back-fast-retry-offer",
        leaseSeconds: 120,
        maximumUnits: 1,
        localTimeStepVersion: 1,
      });
      expect(batch.map(lease => lease.stage)).toEqual([2]);
      throw new Error("rolled back before dispatch");
    })).rejects.toThrow("rolled back before dispatch");
    const stages: number[] = [];
    const leases: ProgressiveCfdLease[] = [];
    for (let turn = 0; turn < 6; turn += 1) {
      const restarted = createClient({ url: targetUrl.toString(), max: 1 });
      try {
        const batch = await claimProgressiveCfdBatch(restarted.db, {
          owner: `initial-fast-fair-turn-${turn}`,
          leaseSeconds: 120,
          maximumUnits: 1,
          localTimeStepVersion: 1,
        });
        expect(batch).toHaveLength(1);
        leases.push(batch[0]!);
        stages.push(batch[0]!.stage);
        expect(batch[0]!.physical.derived.mach).toBeCloseTo(0.5);
      } finally {
        await restarted.sql.end();
      }
    }
    expect(stages).toEqual([2, 3, 2, 3, 2, 3]);
    for (const lease of leases.filter(lease => lease.stage === 2)) {
      const before = fixture.units.find(unit => unit.id === lease.id)!;
      expect(before).toBeTruthy();
      expect(await db.execute(sql`SELECT attempts, active_seconds, active_budget_seconds, recipe
        FROM progressive_cfd_units WHERE id=${lease.id}`)).toEqual([{
        attempts: 2,
        active_seconds: before.active_seconds,
        active_budget_seconds: before.active_budget_seconds,
        recipe: before.recipe,
      }]);
    }
    expect(await db.execute(sql`SELECT unit.id FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id=unit.work_id JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${fixture.generationId} AND target.mach>=1 AND unit.attempts>0`)).toEqual([]);
  }, 120_000);

  it("keeps a reserved low initial FAST retry batch homogeneous and counts its additional selections as one turn", async () => {
    await initialFastRetryCoverage();
    const batches: ProgressiveCfdLease[][] = [];
    for (let turn = 0; turn < 4; turn += 1) {
      const batch = await claimProgressiveCfdBatch(db, {
        owner: `initial-fast-fair-batch-${turn}`,
        leaseSeconds: 120,
        maximumUnits: 2,
        localTimeStepVersion: 1,
      });
      expect(batch.length).toBeGreaterThan(0);
      expect(new Set(batch.map(lease => lease.targetId)).size).toBe(1);
      expect(new Set(batch.map(lease => canonicalAnalysisJson(lease.recipe))).size).toBe(1);
      expect(new Set(batch.map(lease => lease.recoveryParentJobId)).size).toBe(1);
      batches.push(batch);
    }
    expect(batches.map(batch => batch[0]!.stage)).toEqual([2, 3, 2, 3]);
    expect(batches.map(batch => batch.length)).toEqual([2, 2, 2, 1]);
  }, 120_000);

  // These journeys share the existing real campaign enrollment, baseline,
  // composer, result classification and dependency-ordered cleanup fixtures.
  async function completionQuery<T>(run: (connection: DB) => Promise<T>): Promise<T> {
    return db.transaction(async tx => {
      const connection = tx as unknown as DB;
      await connection.execute(sql`SET LOCAL statement_timeout='15s'; SET LOCAL lock_timeout='5s'`);
      return run(connection);
    });
  }

  async function completionRollback<T>(run: (connection: DB) => Promise<T>): Promise<T> {
    const sentinel = new Error("restore precise completion journey");
    let value: T;
    try {
      await completionQuery(async connection => { value = await run(connection); throw sentinel; });
    } catch (error) { if (error !== sentinel) throw error; }
    return value!;
  }

  async function completionScope(withProgress = true, count = withProgress ? 3 : 2, storedEvidence = true) {
    const angles = Array.from({ length: 26 }, (_, index) => index - 5);
    const fixture = await scope(true, angles, count - 1);
    while (await initializeProgressiveCfdWork(db)) { /* bounded normal initialization pages */ }
    // Settled, unavailable FAST fixtures are legitimate prerequisites; the
    // accepted precise evidence below is produced through the ordinary reader.
    await db.execute(sql`UPDATE progressive_cfd_units unit SET state='gap'
      FROM progressive_work work JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE unit.work_id=work.id AND work.generation_id=${fixture.generationId}::uuid AND work.stage=2 AND target.mach<1`);
    await advanceProgressiveCfdStages(db);
    while (await initializeProgressiveCfdWork(db)) { /* initialize every precise work scope */ }
    const works = await db.execute(sql`SELECT work.id,work.target_id FROM progressive_work work
      JOIN polar_analysis_targets target ON target.id=work.target_id
      WHERE work.generation_id=${fixture.generationId}::uuid AND work.stage=3 AND target.mach<1 ORDER BY work.target_id`);
    expect(works).toHaveLength(count);
    const ordinary = works[0]!;
    const near = works[works.length - 1]!;
    const progress = withProgress ? works[1]! : null;
    const options = { owner: "completion-aware-precise", leaseSeconds: 120,
      solverBudgetVersion: 2, localTimeStepVersion: 1 };
    for (const work of works) {
      const accepted = work.id === near.id ? angles.filter(alpha => alpha !== 12 && alpha !== 13)
        : work.id === progress?.id ? angles.slice(0, 15) : angles.slice(0, 1);
      if (!storedEvidence) {
        // The large traversal case tests indexed discovery, not evidence
        // acceptance. The positive journeys below retain real classified rows.
        await db.execute(sql`UPDATE progressive_cfd_units SET state='complete'
          WHERE work_id=${work.id}::uuid AND aoa_deg IN (${sql.join(accepted.map(alpha => sql`${alpha}`), sql`,`)})`);
        continue;
      }
      await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
        WHERE work_id=${work.id}::uuid AND aoa_deg NOT IN (${sql.join(accepted.map(alpha => sql`${alpha}`), sql`,`)})`);
      for (;;) {
        const batch = await claimProgressiveCfdBatch(db, { ...options, preferredWorkId: String(work.id) });
        if (!batch.length) break;
        for (const lease of batch) expect((await finish(lease, true)).settlement).toMatchObject({ complete: 1 });
      }
      await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL WHERE work_id=${work.id}::uuid`);
    }
    const remaining = () => db.execute(sql`SELECT id,aoa_deg,active_budget_seconds-active_seconds AS remaining
      FROM progressive_cfd_units WHERE work_id=${near.id}::uuid AND state='pending' ORDER BY ordinal`);
    if (!storedEvidence) return { ...fixture, works, near, ordinary, progress, options, remaining, sources: [] };

    // Two rejected attempts at +12/+13, one shared recovery parent/recipe,
    // unequal remaining allocations. Nothing is reclassified as accepted.
    const sources: Awaited<ReturnType<typeof cfdEvidenceFixture>>[] = [];
    for (let attempt = 0; attempt < 2; attempt++) {
      const leases = await claimProgressiveCfdBatch(db, { ...options, preferredWorkId: String(near.id) });
      expect(leases.map(lease => lease.alpha)).toEqual([12, 13]);
      const source = await cfdEvidenceFixture(undefined, 3, [], [], false, { campaignId: fixture.campaignId, leases });
      const ids: string[] = [];
      for (const lease of leases) {
        const seconds = attempt === 0 ? 25 : lease.alpha === 12 ? 5151 : 28284;
        ids.push(await source.save(seconds, attempt === 0 ? "rans" : "urans", lease.alpha, {
          failure_disposition: "hard_solver", ...(attempt ? { fidelity: "urans_full" } : {}),
        }));
      }
      for (const id of ids) await db.update(resultAttempts).set({ engineCaseSlug: "c0_u0" }).where(eq(resultAttempts.id, id));
      await db.update(results).set({ status: "failed" }).where(eq(results.simJobId, source.composed.jobId));
      expect(await source.record(ids)).toMatchObject({ linked: 2 });
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: source.composed.jobId, proof: executionStopProof(source.engineJobId) });
      await db.update(simJobs).set({ status: "done", ingestedAt: new Date() }).where(eq(simJobs.id, source.composed.jobId));
      await settleProgressiveCfdExecution(db, source.composed.jobId);
      if (attempt === 0) {
        const recipe = progressiveUnsteadyRecipe(leases[0]!.recipe, "hard_solver");
        await db.execute(sql`INSERT INTO progressive_cfd_recovery_plans
          (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
          SELECT attempt.unit_id,1,attempt.token,attempt.sim_job_id,evidence.result_attempt_id,evidence.evidence_signature,
            'targeted','hard_solver',${JSON.stringify(recipe)}::jsonb
          FROM progressive_cfd_attempts attempt JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
          WHERE attempt.sim_job_id=${source.composed.jobId}::uuid ON CONFLICT(unit_id,ordinal) DO NOTHING`);
      }
      // Reconstruct already-admitted pending completion work, like the
      // diagnosed backlog. The unchanged bounded attempt predicate is tested.
      await db.execute(sql`UPDATE progressive_cfd_units SET state='pending',error='precise evidence remains unresolved'
        WHERE work_id=${near.id}::uuid AND state='gap'`);
      await db.execute(sql`UPDATE progressive_work SET state='pending',completed_at=NULL,error=NULL WHERE id=${near.id}::uuid`);
      sources.push(source);
    }
    expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_units WHERE work_id=${near.id}::uuid AND state='complete'`))
      .toEqual([{ count: 24 }]);
    expect(await remaining()).toHaveLength(2);
    return { ...fixture, works, near, ordinary, progress, options, remaining, sources };
  }

  async function completionCursor(campaignId: string, connection?: DB) {
    const read = (c: DB) => c.execute(sql`SELECT precise_completion_cursor FROM progressive_cfd_claim_turns WHERE campaign_id=${campaignId}::uuid`);
    return connection ? read(connection) : completionQuery(read);
  }

  it("completion-aware precise closes the exact two-angle grid, preserves fair ordinary admissions and rolls back the first batch", async () => {
    const fixture = await completionScope();
    const original = await storedState(fixture.campaignId);
    const remaining = await fixture.remaining();
    const before = await completionCursor(fixture.campaignId);
    const history = () => db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(evidence) AS receipt
      FROM result_attempts raw JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id=raw.id
      WHERE raw.sim_job_id IN (${sql.join(fixture.sources.map(source => sql`${source.composed.jobId}::uuid`), sql`,`)}) ORDER BY raw.id`);
    const rejected = await history();
    expect(rejected).toHaveLength(4);
    await completionRollback(async connection => {
      const batch = await claimProgressiveCfdBatch(connection, fixture.options);
      expect(batch.map(lease => lease.id)).toEqual(remaining.map(row => row.id));
      expect(batch.map(lease => lease.remainingActiveSeconds)).toEqual(remaining.map(row => Number(row.remaining)));
      expect(new Set(batch.map(lease => lease.recoveryParentJobId))).toEqual(new Set([fixture.sources[0]!.composed.jobId]));
      expect(new Set(batch.map(lease => canonicalAnalysisJson(lease.recipe))).size).toBe(1);
      expect((await completionCursor(fixture.campaignId, connection))[0]!.precise_completion_cursor).toMatchObject({ lastCompletion: true });
    });
    expect(await completionCursor(fixture.campaignId)).toEqual(before);
    expect(await fixture.remaining()).toEqual(remaining);
    const client = createClient({ url: targetUrl.toString(), max: 1 });
    try {
      const concurrent = await Promise.all([claimProgressiveCfdBatch(db, fixture.options), claimProgressiveCfdBatch(client.db, fixture.options)]);
      const batches = concurrent.filter(batch => batch.length);
      expect(batches.length).toBeGreaterThan(0);
      expect(new Set(batches.flat().map(lease => lease.id)).size).toBe(batches.flat().length);
      const close = batches.find(batch => batch[0]!.workId === fixture.near.id)!;
      expect(close.map(lease => lease.alpha)).toEqual([12, 13]);
      const normal = batches.find(batch => batch[0]!.workId !== fixture.near.id)
        ?? await claimProgressiveCfdBatch(client.db, fixture.options);
      expect(normal).toHaveLength(8);
      expect(normal.every(lease => lease.workId === fixture.ordinary.id)).toBe(true);
      expect((await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor).toMatchObject({ lastCompletion: false });
      const progress = await claimProgressiveCfdBatch(client.db, fixture.options);
      expect(progress).toHaveLength(8);
      expect(progress.every(lease => lease.workId === fixture.progress!.id)).toBe(true);
      expect(await history()).toEqual(rejected);
      expect(await storedState(fixture.campaignId)).toEqual(original);
      expect(await db.execute(sql`SELECT unit.id FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
        JOIN polar_analysis_targets target ON target.id=work.target_id WHERE work.generation_id=${fixture.generationId}::uuid
        AND target.mach>=1 AND unit.attempts>0`)).toEqual([]);
    } finally { await client.sql.end(); }
  }, 120_000);

  it("completion-aware precise refuses incomplete, incompatible and guarded remainders with full ordinary fallback", async () => {
    const fixture = await completionScope(false);
    const [head] = await fixture.remaining();
    const changes: Array<[string, (c: DB) => Promise<unknown>]> = [
      ["gap", c => c.execute(sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${head!.id}::uuid`)],
      ["blocked", c => c.execute(sql`UPDATE progressive_cfd_units SET state='blocked' WHERE id=${head!.id}::uuid`)],
      ["cancelled", c => c.execute(sql`UPDATE progressive_cfd_units SET state='cancelled' WHERE id=${head!.id}::uuid`)],
      ["leased", c => c.execute(sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${randomUUID()}::uuid,
        lease_owner='competing-completion',lease_until=clock_timestamp()+interval '1 hour' WHERE id=${head!.id}::uuid`)],
      ["deferred", c => c.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour' WHERE id=${head!.id}::uuid`)],
      ["due partition", c => c.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()-interval '1 minute' WHERE work_id=${fixture.near.id}::uuid AND state='pending'`)],
      ["exhausted", c => c.execute(sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${head!.id}::uuid`)],
      ["attempt ceiling", c => c.execute(sql`UPDATE progressive_cfd_units SET attempts=5 WHERE id=${head!.id}::uuid`)],
      ["FAST unsettled", c => c.execute(sql`UPDATE progressive_cfd_units SET state='pending',retry_after=clock_timestamp()+interval '1 hour'
        WHERE work_id IN (SELECT id FROM progressive_work WHERE generation_id=${fixture.generationId}::uuid AND target_id=${fixture.near.target_id} AND stage=2)`)],
      ["recipe", c => c.execute(sql`INSERT INTO progressive_cfd_recovery_plans
        (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
        SELECT unit_id,2,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,'accepted_precalc',
          jsonb_set(recipe,'{solver,transientMaxCourant}','0.125'::jsonb)
        FROM progressive_cfd_recovery_plans WHERE unit_id=${head!.id}::uuid AND ordinal=1`)],
      ["parent", c => c.execute(sql`INSERT INTO progressive_cfd_recovery_plans
        (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
        SELECT plan.unit_id,2,attempt.token,attempt.sim_job_id,evidence.result_attempt_id,evidence.evidence_signature,
          plan.scope,'accepted_precalc',plan.recipe
        FROM progressive_cfd_recovery_plans plan JOIN progressive_cfd_attempts attempt ON attempt.unit_id=plan.unit_id
        JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
        WHERE plan.unit_id=${head!.id}::uuid AND plan.ordinal=1 AND attempt.sim_job_id=${fixture.sources[1]!.composed.jobId}::uuid`)],
    ];
    for (const [label, change] of changes) await completionRollback(async connection => {
      await change(connection);
      if (label === "recipe" || label === "parent")
        expect(await connection.execute(sql`SELECT ordinal,reason,parent_job_id FROM progressive_cfd_recovery_plans
          WHERE unit_id=${head!.id}::uuid AND ordinal=2`), label).toEqual([{
            ordinal: 2, reason: "accepted_precalc",
            parent_job_id: fixture.sources[label === "parent" ? 1 : 0]!.composed.jobId,
          }]);
      const expected = await connection.execute(sql`SELECT id FROM progressive_cfd_units
        WHERE work_id=${fixture.ordinary.id}::uuid AND state='pending' ORDER BY ordinal LIMIT 8`);
      const batch = await claimProgressiveCfdBatch(connection, fixture.options);
      expect(batch.map(lease => lease.id), label).toEqual(expected.map(row => row.id));
      expect(batch.every(lease => lease.workId === fixture.ordinary.id), label).toBe(true);
    });
    await completionRollback(async connection => {
      const batch = await claimProgressiveCfdBatch(connection, { ...fixture.options, solverBudgetVersion: 1 });
      expect(batch).toHaveLength(8);
      expect(batch.every(lease => lease.workId === fixture.ordinary.id)).toBe(true);
    });
    for (const capability of [{ allowPhysicalTime: false }, { allowedSolverFamilies: ["rhoSimpleFoam"] as const }])
      await completionRollback(async connection => {
        const batch = await claimProgressiveCfdBatch(connection, { ...fixture.options, ...capability });
        expect(batch.length).toBeGreaterThan(0);
        expect(batch.every(lease => lease.workId === fixture.ordinary.id)).toBe(true);
      });
    await db.transaction(async holder => {
      await holder.execute(sql`SELECT id FROM progressive_cfd_units WHERE id=${head!.id}::uuid FOR UPDATE`);
      const fallback = await claimProgressiveCfdBatch(db, fixture.options);
      expect(fallback).toHaveLength(8);
      expect(fallback.every(lease => lease.workId === fixture.ordinary.id)).toBe(true);
    });
    expect((await fixture.remaining()).map(row => row.id)).toContain(head!.id);
  }, 120_000);

  it("completion-aware precise bounds indexed discovery, advances past 64 scopes, wraps and ignores old-app plan cursors", async () => {
    const fixture = await completionScope(false, 66, false);
    const boundedClaim = (maximumUnits: number) => completionQuery(connection =>
      claimProgressiveCfdBatch(connection, { ...fixture.options, maximumUnits }));
    // Discovery also visits future high-Mach work without initialized units.
    // Those cheap rejections belong to the cursor's contiguous prefix too.
    const pendingScopes = await completionQuery(connection => connection.execute(sql`SELECT id,target_id FROM progressive_work
      WHERE generation_id=${fixture.generationId}::uuid AND stage=3 AND state='pending' ORDER BY target_id,id`));
    const firstWindow = pendingScopes.slice(0, PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT);
    const lowWorkIds = new Set(fixture.works.map(work => work.id));
    const exactHeads = firstWindow.filter(work => lowWorkIds.has(work.id)).slice(0, PROGRESSIVE_CFD_COMPLETION_EXACT_LIMIT);
    expect(exactHeads).toHaveLength(PROGRESSIVE_CFD_COMPLETION_EXACT_LIMIT);
    expect(exactHeads.every(head => fixture.works.slice(0, 6).some(work => work.id === head.id))).toBe(true);
    const examined = new Set(exactHeads.map(work => work.id));
    const unexamined = firstWindow.findIndex(work => lowWorkIds.has(work.id) && !examined.has(work.id));
    const firstCursorTarget = firstWindow[(unexamined < 0 ? firstWindow.length : unexamined) - 1]!.target_id;
    expect(pendingScopes.findIndex(work => work.id === fixture.near.id)).toBeGreaterThanOrEqual(PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT);
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
      WHERE work_id IN (${sql.join(fixture.works.slice(0, 6).map(work => sql`${work.id}::uuid`), sql`,`)}) AND ordinal=1`);
    const statements: Array<{ sql: string; params: unknown[] }> = [];
    const dialect = new PgDialect();
    // Capture the real query and its plan in the existing isolated DB journey.
    const capture = (connection: DB, output = statements): DB => ({
      execute: async (statement: SQL) => {
        output.push(dialect.sqlToQuery(statement.getSQL()));
        return connection.execute(statement);
      },
      transaction: async (callback: (tx: DB) => Promise<unknown>) =>
        connection.transaction(tx => callback(capture(tx as unknown as DB, output))),
    }) as unknown as DB;
    await completionRollback(async connection => {
      const batch = await claimProgressiveCfdBatch(capture(connection), { ...fixture.options, maximumUnits: 1 });
      expect(batch[0]!.workId).not.toBe(fixture.near.id);
    });
    // Dedicated capture below also checks that the traversal remains directly
    // usable by the pending target index rather than an aggregate over units.
    const plans = await completionQuery(connection => connection.execute(sql`EXPLAIN (FORMAT JSON) SELECT id,target_id FROM progressive_work
      WHERE generation_id=${fixture.generationId}::uuid AND stage=3 AND state='pending'
        AND target_id > ${firstWindow[firstWindow.length - 1]!.target_id}
      ORDER BY target_id,id LIMIT ${PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT}`));
    expect(JSON.stringify(plans)).toMatch(/progressive_work_pending_target_idx|Index Scan|Index Only Scan/);
    const first = await boundedClaim(1);
    expect(first[0]!.workId).not.toBe(fixture.near.id);
    expect((await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor).toMatchObject({
      targetId: firstCursorTarget, lastCompletion: true,
    });
    let later: ProgressiveCfdLease[] = [];
    // Each completion turn must advance past an examined or cheaply rejected
    // prefix. Preserve ordinary turns while traversing the actual mixed index.
    for (let turn = 0; turn < fixture.works.length; turn++) {
      const before = (await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor as { targetId: string };
      expect(await boundedClaim(1)).toHaveLength(1);
      expect((await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor)
        .toEqual({ ...before, lastCompletion: false });
      later = await boundedClaim(2);
      expect(later.length).toBeGreaterThan(0);
      expect(later.every(lease => lease.physical.derived.mach! < 1)).toBe(true);
      if (later[0]!.workId === fixture.near.id) break;
      expect((await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor)
        .toMatchObject({ lastCompletion: true });
      expect(((await completionCursor(fixture.campaignId))[0]!.precise_completion_cursor as { targetId: string }).targetId)
        .not.toBe(before.targetId);
    }
    expect(later.map(lease => lease.alpha)).toEqual([12, 13]);
    expect(later.every(lease => lease.workId === fixture.near.id)).toBe(true);
    const wrapStatements: typeof statements = [];
    await completionRollback(async connection => {
      await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET precise_completion_cursor=
        precise_completion_cursor || jsonb_build_object('targetId',${pendingScopes.at(-1)!.target_id}::text,'lastCompletion',false)
        WHERE campaign_id=${fixture.campaignId}::uuid`);
      expect(await claimProgressiveCfdBatch(capture(connection, wrapStatements), { ...fixture.options, maximumUnits: 1 })).toHaveLength(1);
      expect((await completionCursor(fixture.campaignId, connection))[0]!.precise_completion_cursor).toMatchObject({ lastCompletion: true });
    });
    const wrapTraversals = wrapStatements.filter(row => row.sql.includes("ORDER BY work.target_id, work.id LIMIT"));
    expect(wrapTraversals).toHaveLength(2);
    expect(wrapTraversals[0]!.sql).toContain("work.target_id >");
    expect(wrapTraversals[1]!.sql).toContain("work.target_id <=");
    expect(wrapTraversals.map(row => row.params.at(-1))).toEqual([
      PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT, PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT,
    ]);
    const freshCursor = await completionRollback(async connection => {
      await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET precise_completion_cursor='{}'::jsonb
        WHERE campaign_id=${fixture.campaignId}::uuid`);
      await claimProgressiveCfdBatch(connection, { ...fixture.options, maximumUnits: 1 });
      return (await completionCursor(fixture.campaignId, connection))[0]!.precise_completion_cursor;
    });
    // A previous executable can change stage/class and row scope while leaving
    // the additive JSON cursor untouched. Its own tags prevent stale steering.
    await completionRollback(async connection => {
      await connection.execute(sql`CREATE TEMP TABLE completion_turn_compatibility
        (LIKE progressive_cfd_claim_turns INCLUDING DEFAULTS INCLUDING CONSTRAINTS) ON COMMIT DROP`);
      await connection.execute(sql`INSERT INTO completion_turn_compatibility(campaign_id,epoch_id,plan_revision_id,last_stage,last_precise_measured)
        SELECT campaign_id,epoch_id,plan_revision_id,last_stage,last_precise_measured FROM progressive_cfd_claim_turns WHERE campaign_id=${fixture.campaignId}::uuid`);
      expect(await connection.execute(sql`SELECT precise_completion_cursor FROM completion_turn_compatibility`))
        .toEqual([{ precise_completion_cursor: {} }]);
      await connection.execute(sql`UPDATE progressive_cfd_claim_turns SET precise_completion_cursor=jsonb_build_object(
        'version',1,'epochId',${randomUUID()}::text,'planRevisionId',${randomUUID()}::text,'lastCompletion',true,
        'generationId',${fixture.generationId}::text,'targetId',${fixture.near.target_id}::text) WHERE campaign_id=${fixture.campaignId}::uuid`);
      await connection.execute(sql`INSERT INTO progressive_cfd_claim_turns(campaign_id,epoch_id,plan_revision_id,last_stage,last_precise_measured)
        SELECT campaign_id,epoch_id,plan_revision_id,2,true FROM progressive_cfd_claim_turns WHERE campaign_id=${fixture.campaignId}::uuid
        ON CONFLICT(campaign_id) DO UPDATE SET epoch_id=excluded.epoch_id,plan_revision_id=excluded.plan_revision_id,
          last_stage=excluded.last_stage,last_precise_measured=excluded.last_precise_measured`);
      await claimProgressiveCfdBatch(connection, { ...fixture.options, maximumUnits: 1 });
      expect((await completionCursor(fixture.campaignId, connection))[0]!.precise_completion_cursor).toEqual(freshCursor);
    });
    // Shape checks use captured bound parameters, not string-substituted SQL.
    const traversals = statements.filter(row => row.sql.includes("ORDER BY work.target_id, work.id LIMIT"));
    expect(traversals).toHaveLength(1);
    expect(statements.filter(row => row.sql.includes("bounded precise completion exact alternative")))
      .toHaveLength(exactHeads.length);
    const summaries = statements.filter(row => row.sql.includes("bounded precise completion summaries"));
    expect(summaries).toHaveLength(1);
    expect(summaries[0]!.params.filter(value => typeof value === "string" && /^[a-f0-9-]{36}$/.test(value)))
      .toHaveLength(PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT);
    expect(summaries[0]!.sql).not.toMatch(/progressive_cfd_attempts|GROUP BY|sum\(/i);
    expect(summaries[0]!.sql).toContain("done.work_id=work.id");
    expect(summaries[0]!.sql).toContain("pending.work_id=work.id");
    for (const statement of [...traversals, ...wrapTraversals]) {
      expect(statement.params.at(-1)).toBeLessThanOrEqual(PROGRESSIVE_CFD_COMPLETION_SCOPE_LIMIT);
      expect(statement.sql).not.toMatch(/progressive_cfd_attempts|GROUP BY|sum\(/i);
    }
  }, 120_000);

  it("completion-aware precise registered dispatch preserves budgets and every refusal rolls back completion state", async () => {
    const fixture = await completionScope(false);
    await verifyRegisteredPreciseCompletion(db, fixture);
  }, 120_000);

  it("alternates measured operator-requeued steady repairs with ordinary precise first claims", async () => {
    const fixture = await initialFastRetryCoverage(2, { angles: [0, 1, 2, 3, 4, 5] });
    const [work] = await db.execute(sql`SELECT work.id FROM progressive_work work
      JOIN progressive_cfd_units unit ON unit.work_id=work.id
      WHERE work.generation_id=${fixture.generationId} AND work.stage=3 AND unit.state='pending' LIMIT 1`);
    const options = { owner: "measured-steady-turn", leaseSeconds: 120, maximumUnits: 1,
      solverBudgetVersion: 2, localTimeStepVersion: 1 };
    const first = await claimProgressiveCfdBatch(db, { ...options, preferredWorkId: String(work.id), maximumUnits: 4 });
    expect(first.map(lease => lease.alpha)).toEqual([0, 1, 2, 3]);
    const source = await cfdEvidenceFixture(undefined, 3, [], [], false,
      { campaignId: fixture.campaignId, leases: first }, {}, undefined, false, false, 1, { historicalTransient: true });
    expect(source.execution.snapshot.solver.flowSolverFamily).toBe("rhoSimpleFoam");
    expect(source.composed.request.solver?.flow_solver_family).toBe("rhoPimpleFoam");
    const seconds = [5000, 3599, 3600, 7200];
    const evidence = [];
    for (const lease of first) {
      await heartbeatProgressiveCfdUnit(db, lease, { attemptActiveSeconds: seconds[lease.alpha], leaseSeconds: 120 });
      evidence.push(await source.save(seconds[lease.alpha], "urans", lease.alpha, {
        fidelity: "urans_full", failure_disposition: "hard_solver",
      }));
    }
    await source.record(evidence);
    // Exercise the shared admin/sweeper cancellation boundary. Cancellation
    // alone must not release these measured historical units for a new solve.
    expect(await claimSimJobCancellation(db, source.composed.jobId,
      "historical precise dispatch retired after source preservation"))
      .toMatchObject({ kind: "cancelled", remoteProgressive: false });
    await expect(settleProgressiveCfdExecution(db, source.composed.jobId))
      .rejects.toThrow("no persisted stop acknowledgement");
    await expect(requeueProgressiveCompletionRetries(db, { campaignId: fixture.campaignId,
      unitIds: first.map(lease => lease.id), expectedCount: 4 }))
      .rejects.toThrow("candidate count changed");
    expect(await db.execute(sql`SELECT unit.state,attempt.outcome,
      unit.active_seconds,attempt.active_seconds AS attempt_seconds
      FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
      WHERE attempt.sim_job_id=${source.composed.jobId}::uuid ORDER BY unit.ordinal`))
      .toEqual(seconds.map(active => ({ state: "leased", outcome: "running",
        active_seconds: active, attempt_seconds: active })));
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: source.composed.jobId,
      proof: executionStopProof(source.engineJobId) });
    await db.update(simJobs).set({ engineState: "cancelled", ingestedAt: new Date() }).where(eq(simJobs.id, source.composed.jobId));
    await releaseResultClaimsForJob(db, source.composed.jobId, ["queued", "running"]);
    expect(await settleProgressiveCfdExecution(db, source.composed.jobId)).toMatchObject({ gaps: 4 });
    expect(await requeueProgressiveCompletionRetries(db, { campaignId: fixture.campaignId,
      unitIds: first.map(lease => lease.id), expectedCount: 4 })).toEqual({ requeued: 4 });

    // An approved transient plan wins over the unit's original steady recipe.
    // Despite its marker and 5,000 seconds it competes on the ordinary turn.
    const recovery = progressiveUnsteadyRecipe({ ...first[0].recipe,
      selection: { ...(first[0].recipe.selection as object), solver: "rhoPimpleFoam" } }, "hard_solver");
    const [plan] = await db.execute(sql`INSERT INTO progressive_cfd_recovery_plans
      (unit_id,ordinal,parent_attempt_token,parent_job_id,diagnostic_attempt_id,diagnostic_signature,scope,reason,recipe)
      SELECT ${first[0].id}::uuid,1,${first[0].token}::uuid,${source.composed.jobId}::uuid,result_attempt_id,evidence_signature,
        'targeted','hard_solver',${JSON.stringify(recovery)}::jsonb FROM progressive_cfd_evidence
      WHERE result_attempt_id=${evidence[0]}::uuid RETURNING *`);
    const history = () => db.execute(sql`SELECT to_jsonb(attempt) AS attempt,to_jsonb(receipt) AS receipt
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=attempt.token
      WHERE attempt.sim_job_id=${source.composed.jobId}::uuid ORDER BY attempt.token`);
    const before = await history();
    const next = async () => {
      const client = createClient({ url: targetUrl.toString(), max: 1 });
      try {
        const batch = await claimProgressiveCfdBatch(client.db, options);
        expect(batch).toHaveLength(1);
        return batch[0]!;
      } finally { await client.sql.end(); }
    };
    expect((await next()).stage).toBe(2);
    // A failed offer with a compatible fill must roll back both leases and
    // both cursors. Check the first unit separately since batches sort by AoA.
    const rollback = new Error("discard isolated measured offer");
    await expect(db.transaction(async tx => {
      const batch = await claimProgressiveCfdBatch(tx as unknown as DB, { ...options, maximumUnits: 2 });
      expect(batch).toHaveLength(2);
      expect(batch.map(lease => lease.id)).toContain(first[2].id);
      expect(batch.every(lease => lease.targetId === first[2].targetId && lease.recoveryParentJobId === null)).toBe(true);
      throw rollback;
    })).rejects.toBe(rollback);
    const completionBeforeMeasured = (await completionCursor(fixture.campaignId))[0]?.precise_completion_cursor ?? {};
    const measured = await next();
    expect((await completionCursor(fixture.campaignId))[0]?.precise_completion_cursor ?? {}).toEqual(completionBeforeMeasured);
    expect(measured).toMatchObject({ id: first[2].id, stage: 3, recipe: first[2].recipe,
      remainingActiveSeconds: first[2].remainingActiveSeconds - 3600, recoveryPlanId: null, budgetExtension: null });
    const corrected = await cfdEvidenceFixture(undefined, 3, [], [], false,
      { campaignId: fixture.campaignId, leases: [measured] });
    expect(corrected.composed.request.solver).toMatchObject({ flow_solver_family: "rhoSimpleFoam", force_transient: false });
    expect(corrected.composed.request.resources?.case_solver_budget_seconds).toBe(measured.remainingActiveSeconds);
    expect((await next()).stage).toBe(2);
    const ordinary = await next();
    expect(ordinary).toMatchObject({ id: first[0].id, recipe: recovery, recoveryPlanId: plan.id,
      remainingActiveSeconds: first[0].remainingActiveSeconds - 5000 });

    // With no eligible FAST work the stage-3-only selector uses the same cursor.
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
      WHERE work_id IN (SELECT id FROM progressive_work WHERE generation_id=${fixture.generationId} AND stage=2)
        AND state='pending'`);
    const secondMeasured = await next();
    expect(secondMeasured).toMatchObject({ id: first[3].id, recipe: first[3].recipe,
      remainingActiveSeconds: first[3].remainingActiveSeconds - 7200 });
    await expect(db.transaction(async tx => {
      const pinned = await claimProgressiveCfdBatch(tx as unknown as DB, { ...options, preferredWorkId: String(work.id) });
      expect(pinned[0].id).toBe(first[1].id);
      expect(await tx.execute(sql`SELECT last_precise_measured FROM progressive_cfd_claim_turns
        WHERE campaign_id=${fixture.campaignId}::uuid`)).toEqual([{ last_precise_measured: true }]);
      throw rollback;
    })).rejects.toBe(rollback);
    expect((await next()).id).toBe(first[1].id); // 3,599 seconds is ordinary.
    expect((await next()).alpha).toBe(4); // measured class empty, no idle turn.
    expect(await history()).toEqual(before);
    expect(await db.execute(sql`SELECT * FROM progressive_cfd_recovery_plans WHERE id=${plan.id}::uuid`)).toEqual([plan]);
  }, 120_000);

  it.each(["deferred", "capability"] as const)(
    "falls back to low precise when the reserved initial FAST retry is %s and gives FAST the next usable turn",
    async (blocked) => {
      const fixture = await initialFastRetryCoverage(1, { differentSolverFamilies: blocked === "capability" });
      if (blocked === "deferred")
        await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=clock_timestamp()+interval '1 hour'
          WHERE id IN (${sql.join(fixture.units.map(unit => sql`${unit.id}::uuid`), sql`,`)})`);
      const fallback = await claimProgressiveCfdBatch(db, {
        owner: "initial-fast-retry-fallback",
        leaseSeconds: 120,
        maximumUnits: 1,
        localTimeStepVersion: 1,
        ...(blocked === "capability" ? { allowedSolverFamilies: ["rhoSimpleFoam"] as const } : {}),
      });
      expect(fallback).toHaveLength(1);
      expect(fallback[0]!.stage).toBe(3);
      expect(fallback[0]!.physical.derived.mach).toBeCloseTo(0.5);
      if (blocked === "capability")
        expect(fallback[0]!.recipe.selection).toMatchObject({ solver: "rhoSimpleFoam" });
      await db.execute(sql`UPDATE progressive_cfd_units SET retry_after=NULL
        WHERE id IN (${sql.join(fixture.units.map(unit => sql`${unit.id}::uuid`), sql`,`)})`);
      const next = await claimCfd();
      expect(next?.stage).toBe(2);
      expect(fixture.units.some(unit => unit.id === next!.id)).toBe(true);
    }, 120_000,
  );

  it("keeps precise selection adoption busy until stopped attempts are settled", async () => {
    const fixture = await cfdEvidenceFixture(undefined, 2, [], [0]);
    await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId),
    });
    await db.update(simJobs).set({ status: "cancelled", engineState: "cancelled" })
      .where(eq(simJobs.id, fixture.composed.jobId));
    await db.execute(sql`UPDATE progressive_cfd_units SET state='blocked',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id=${fixture.leases[0].id}`);
    const pending = await previewProgressivePreciseSelectionPolicy(db, fixture.campaignId);
    expect(pending.busy.runningAttempts).toBe(fixture.leases.length);
    expect(pending.busy.unsettledExecutions).toBe(fixture.leases.length);
    expect(await db.execute(sql`SELECT outcome FROM progressive_cfd_attempts
      WHERE sim_job_id=${fixture.composed.jobId}`)).toEqual([{ outcome: "running" }]);
    expect(await db.execute(sql`SELECT generation_id FROM progressive_recipe_adoptions
      WHERE campaign_id=${fixture.campaignId}`)).toHaveLength(0);
  }, 120_000);

  it("adopts a missing precise selection policy and replays idempotently", async () => {
    const campaignId = await campaign();
    const legacy = await sealProgressiveGeneration(
      db,
      await progressiveScope(campaignId, "legacy-precise-selection"),
    );
    await adoptProgressiveSubsonicPriority(db, campaignId);
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    expect(await previewProgressivePreciseSelectionPolicy(db, campaignId)).toMatchObject({
      ready: true,
      affectedTargetCount: 1,
      unsupportedFastCells: 0,
    });
    const adopted = await adoptProgressivePreciseSelectionPolicy(db, campaignId);
    expect(adopted).toMatchObject({
      kind: "adopted",
      previous_generation_ids: [legacy.id],
      reused_cfd: 0,
    });
    const [successor] = await db.execute(sql`SELECT recipes FROM progressive_generation_targets
      WHERE generation_id=${adopted.generation_id}`);
    expect(successor.recipes.precise).toMatchObject({
      selectionPolicy: PRECISE_SOLVER_SELECTION_POLICY,
    });
    expect(await adoptProgressivePreciseSelectionPolicy(db, campaignId)).toMatchObject({
      kind: "replayed",
      generation_id: adopted.generation_id,
    });
  }, 120_000);

  it("rejects an unknown precise selection policy without changing the generation", async () => {
    const campaignId = await campaign();
    const legacyScope = await progressiveScope(campaignId, "unknown-precise-selection");
    (legacyScope.targets[0].recipes.precise as Record<string, unknown>).selectionPolicy =
      "unknown-selection-policy";
    const legacy = await sealProgressiveGeneration(db, legacyScope);
    await adoptProgressiveSubsonicPriority(db, campaignId);
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    await expect(adoptProgressivePreciseSelectionPolicy(db, campaignId)).rejects.toThrow(
      "Unknown precise solver selection policy",
    );
    expect(await db.execute(sql`SELECT status FROM progressive_generations WHERE id=${legacy.id}`)).toEqual([
      { status: "active" },
    ]);
  }, 120_000);

  it("preserves a predecessor fast gap during precise selection adoption", async () => {
    const campaignId = await campaign();
    const legacy = await sealProgressiveGeneration(
      db,
      await progressiveScope(campaignId, "precise-fast-gap"),
    );
    await adoptProgressiveSubsonicPriority(db, campaignId);
    const baseline = (await claim([1]))!;
    await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    await initializeProgressiveCfdWork(db);
    const fast = (await claimCfd())!;
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='failed',finished_at=clock_timestamp()
      WHERE token=${fast.token}`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE id=${fast.id}`);
    await db.execute(sql`UPDATE sweeper_state SET enabled=false WHERE id=1`);
    const adopted = await adoptProgressivePreciseSelectionPolicy(db, campaignId);
    expect(adopted).toMatchObject({ kind: "adopted", previous_generation_ids: [legacy.id] });
    expect(
      await db.execute(sql`SELECT unit.state FROM progressive_cfd_units unit
        JOIN progressive_work work ON work.id=unit.work_id WHERE work.generation_id=${adopted.generation_id}`),
    ).toContainEqual({ state: "gap" });
  }, 120_000);

  it("reuses accepted fast evidence from a full materialized recipe", async () => {
    const fixture = await scope(true);
    await initializeProgressiveCfdWork(db);
    const fast = (await claimCfd())!;
    expect((await finish(fast, true)).settlement).toMatchObject({ complete: 1 });
    await advanceProgressiveCfdStages(db);
    await db.execute(sql`UPDATE progressive_generations SET status='complete' WHERE id=${fixture.generationId}`);
    const successor = await materializeProgressiveCampaignScope(
      db,
      fixture.campaignId,
      undefined,
      "precise-reuse-test",
    );
    expect(successor).not.toBeNull();
    await reusePreviousBaselines(db, successor!.id, [fixture.generationId], fixture.epochId);
    await initializeProgressiveCfdWork(db);
    expect(await reuseAcceptedProgressiveCfdEvidence(db, successor!.id, [fixture.generationId], fixture.epochId)).toBeGreaterThan(0);
    await db.execute(sql`DELETE FROM progressive_cfd_evidence_reuses WHERE source_generation_id=${fixture.generationId}`);
  }, 120_000);

  it("settles all baselines, advances low fast gaps into precise before high fast, and releases high after accepted precise closure", async () => {
    const fixture = await scope(true);
    const before = await storedState(fixture.campaignId);
    const adopted = await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    expect(adopted.replayed).toBe(true);
    const low = await precise(fixture);
    expect((await campaignSummary(db, fixture.campaignId)).progressive?.stage).toBe(3);
    expect(await db.execute(sql`SELECT stage, status FROM progressive_generations WHERE id = ${fixture.generationId}`))
      .toEqual([{ stage: 2, status: "active" }]);
    expect(await db.execute(sql`SELECT cohort, stage, status FROM progressive_generation_cohorts WHERE generation_id = ${fixture.generationId} ORDER BY cohort`))
      .toEqual([{ cohort: "high", stage: 2, status: "active" }, { cohort: "low", stage: 3, status: "active" }]);
    expect(await claimCfd()).toBeNull();
    const finished = await finish(low, true);
    expect(finished.settlement).toMatchObject({ complete: 1 });
    const rollback = new Error("restore campaign review fixture");
    await expect(db.transaction(async (transaction) => {
      const [point] = await transaction.execute(sql`
        UPDATE results r SET current_result_attempt_id = a.id
        FROM result_attempts a WHERE a.id = ${finished.evidenceId} AND r.id = a.result_id
        RETURNING r.id
      `);
      const checkLists = async (solved: number) => {
        for (const list of [listCampaignsFast, listCampaigns]) {
          const page = await list(transaction as unknown as DB, { statuses: ["active"], limit: 100 });
          expect(page.items.find((item) => item.id === fixture.campaignId)?.totals)
            .toMatchObject({ requested: 3, solved, remaining: 3 - solved });
        }
      };
      await checkLists(1);
      await transaction.execute(sql`INSERT INTO result_review_verdicts (result_id, verdict, reviewer)
        VALUES (${point.id}, 'exclude', 'campaign-list-test')`);
      await checkLists(0);
      throw rollback;
    })).rejects.toBe(rollback);
    expect(await claimCfd()).toBeNull();
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    const high = (await claimCfd())!;
    expect(high.stage).toBe(2);
    expect(high.physical.derived.mach).toBe(1);
    expect((await claimCfd())?.physical.derived.mach).toBe(2);
    expect((await campaignSummary(db, fixture.campaignId)).progressive?.stage).toBe(2);
    expect(await storedState(fixture.campaignId)).toEqual(before);
    expect(await adoptProgressiveSubsonicPriority(db, fixture.campaignId)).toEqual(adopted);
    expect(await db.execute(sql`SELECT id FROM calculation_epochs WHERE current`)).toEqual([{ id: fixture.epochId }]);
  }, 120_000);

  it("keeps low precise in-flight retries and precise gaps blocking high across restart, without letting an older attempt close the latest owner", async () => {
    const fixture = await scope();
    const low = await precise(fixture);
    const first = await finish(low, false, true);
    expect(first.settlement).toMatchObject({ retry: 1 });
    const retry = (await claimCfd())!;
    expect(retry).toMatchObject({ id: low.id, stage: 3 });
    const owner = await db.execute(sql`SELECT * FROM progressive_cfd_attempts WHERE token = ${retry.token}`);
    expect(await settleProgressiveCfdExecution(db, first.composed.jobId)).toMatchObject({ complete: 0, gaps: 0, retry: 0 });
    expect(await db.execute(sql`SELECT * FROM progressive_cfd_attempts WHERE token = ${retry.token}`)).toEqual(owner);
    const restarted = createClient({ url: targetUrl.toString(), max: 2 });
    try {
      expect(await claimProgressiveCfdUnit(restarted.db, { owner: "restart-cohort", leaseSeconds: 120 })).toBeNull();
      expect(await adoptProgressiveSubsonicPriority(restarted.db, fixture.campaignId)).toMatchObject({ replayed: true });
    } finally {
      await restarted.sql.end();
    }
    expect((await finish(retry)).settlement).toMatchObject({ gaps: 1 });
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    expect(await claimCfd()).toBeNull();
    expect((await campaignSummary(db, fixture.campaignId)).progressive?.stage).toBe(3);
    expect(await db.execute(sql`SELECT stage, status FROM progressive_generation_cohorts WHERE generation_id = ${fixture.generationId} AND cohort = 'low'`))
      .toEqual([{ stage: 3, status: "attention" }]);
    expect(await db.execute(sql`SELECT state FROM progressive_work WHERE generation_id = ${fixture.generationId} AND stage = 2 AND target_id <> ${low.targetId}`))
      .toEqual([{ state: "pending" }, { state: "pending" }]);
  }, 120_000);

  it("does not skip locked, deferred, capability-ineligible or concurrently claimed low work to admit high", async () => {
    const fixture = await scope(true);
    await initializeProgressiveCfdWork(db);
    const [low] = await db.execute(sql`SELECT unit.id FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generation_cohort_targets member ON member.generation_id = work.generation_id AND member.target_id = work.target_id
      WHERE work.generation_id = ${fixture.generationId} AND member.cohort = 'low'`);
    await db.transaction(async (transaction) => {
      await transaction.execute(sql`SELECT id FROM progressive_cfd_units WHERE id = ${low.id} FOR UPDATE`);
      expect(await claimCfd()).toBeNull();
    });
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after = clock_timestamp() + interval '1 hour' WHERE id = ${low.id}`);
    expect(await claimCfd()).toBeNull();
    await db.execute(sql`UPDATE progressive_cfd_units SET retry_after = NULL WHERE id = ${low.id}`);
    expect(await claimProgressiveCfdUnit(db, { owner: "high-only-capability", leaseSeconds: 120, localTimeStepVersion: 1, allowedSolverFamilies: ["rhoPimpleFoam"] })).toBeNull();
    const claims = await Promise.all([claimCfd(), claimCfd(), claimCfd()]);
    const issued = claims.filter((lease) => lease !== null);
    expect(issued).toHaveLength(1);
    expect(issued[0]!.physical.derived.mach).toBeCloseTo(0.5);
    expect(await claimCfd()).toBeNull();
  }, 120_000);

  it("claims multiple precise units in order, skips unavailable heads, and keeps high work closed until accepted low precise closure", async () => {
    const dialect = new PgDialect();
    async function capturedClaim() {
      const statements: string[] = [];
      const capturedDb = {
        transaction: (
          callback: (transaction: DB) => Promise<ProgressiveCfdLease | null>,
        ) =>
          db.transaction(async (transaction) => {
            const execute = vi.spyOn(transaction, "execute");
            try {
              return await callback(transaction as unknown as DB);
            } finally {
              for (const [statement] of execute.mock.calls)
                statements.push(
                  typeof statement === "string"
                    ? statement
                    : dialect.sqlToQuery(statement.getSQL()).sql,
                );
              execute.mockRestore();
            }
          }),
      } as unknown as DB;
      const lease = await claimProgressiveCfdUnit(capturedDb, {
        owner: "captured-precise-admission",
        leaseSeconds: 120,
        localTimeStepVersion: 1,
      });
      return { lease, statements };
    }

    const fallback = await scope(false, [-8]);
    await initializeProgressiveCfdWork(db);
    const fallbackFast = (
      await claimProgressiveCfdUnit(db, {
        owner: "default-stage-fallback",
        leaseSeconds: 120,
      })
    )!;
    expect(fallbackFast).toMatchObject({ stage: 2 });
    for (const lease of [fallbackFast, (await claimCfd())!, (await claimCfd())!])
      await finish(lease);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 3 });
    expect(await initializeProgressiveCfdWork(db)).toBe(3);
    const [fallbackLow] = await db.execute(sql`
      SELECT unit.id FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN polar_analysis_targets target ON target.id = work.target_id
      WHERE work.generation_id = ${fallback.generationId}
        AND work.stage = 3 AND target.mach < 1.0
    `);
    await db.transaction(async (transaction) => {
      await transaction.execute(sql`SELECT id FROM progressive_cfd_units
        WHERE id = ${fallbackLow.id} FOR UPDATE`);
      const captured = await capturedClaim();
      expect(captured.lease).toMatchObject({ stage: 3 });
      expect(captured.lease?.physical.derived.mach).toBe(1);
      const lowSelector = captured.statements.findIndex((statement) =>
        statement.includes("target.mach < 1.0"),
      );
      const highSelector = captured.statements.findIndex((statement) =>
        statement.includes("target.mach >= 1.0 OR target.mach IS NULL"),
      );
      expect(lowSelector).toBeGreaterThanOrEqual(0);
      expect(highSelector).toBeGreaterThan(lowSelector);
    });
    await db
      .update(simCampaigns)
      .set({ status: "paused" })
      .where(eq(simCampaigns.id, fallback.campaignId));

    const fixture = await scope(false, [-4, -2, 0, 2]);
    const machTargets = await db.execute(sql`
      SELECT target.id AS target_id, target.mach,
        target.physical->'derived'->>'mach' AS physical_mach
      FROM progressive_generation_targets scope
      JOIN polar_analysis_targets target ON target.id = scope.target_id
      WHERE scope.generation_id = ${fixture.generationId}
      ORDER BY target.mach, target.id
    `);
    expect(machTargets.map((target) => Number(target.mach))).toEqual([
      0.5,
      1,
      2,
    ]);
    for (const target of machTargets)
      expect(Number(target.mach)).toBe(Number(target.physical_mach));

    const lowTarget = machTargets[0];
    const lowMach = Number(lowTarget.mach);
    await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    expect(await initializeProgressiveCfdWork(db)).toBe(6);
    const fastLeases = [(await claimCfd())!, (await claimCfd())!];
    expect(fastLeases.every((lease) => lease.stage === 2)).toBe(true);
    expect(fastLeases.every((lease) => lease.targetId === lowTarget.target_id)).toBe(true);
    for (const lease of fastLeases) await finish(lease);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    expect(await initializeProgressiveCfdWork(db)).toBe(4);

    const preciseUnits = await db.execute(sql`
      SELECT unit.id, unit.ordinal, unit.aoa_deg, unit.active_budget_seconds
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.target_id = ${lowTarget.target_id} AND work.stage = 3
      ORDER BY unit.ordinal
    `);
    expect(preciseUnits).toHaveLength(4);
    const [leasedHead, deferredHead, exhaustedHead] = preciseUnits;
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET state = 'leased', lease_token = ${randomUUID()}::uuid,
        lease_owner = 'foreign-precise-owner',
        lease_until = clock_timestamp() + interval '1 hour'
      WHERE id = ${leasedHead.id}
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET retry_after = clock_timestamp() + interval '1 hour'
      WHERE id = ${deferredHead.id}
    `);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET active_seconds = active_budget_seconds
      WHERE id = ${exhaustedHead.id}
    `);

    expect(
      await claimProgressiveCfdUnit(db, {
        owner: "ineligible-precise-capability",
        leaseSeconds: 120,
        allowedSolverFamilies: ["simpleFoam"],
      }),
    ).toBeNull();
    const [highPending] = await db.execute(sql`
      SELECT count(*)::integer AS count
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generation_targets scope ON scope.generation_id = work.generation_id
        AND scope.target_id = work.target_id
      JOIN polar_analysis_targets target ON target.id = scope.target_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.stage = 2 AND target.mach >= 1 AND unit.state = 'pending'
    `);
    expect(Number(highPending.count)).toBeGreaterThan(0);

    await db.transaction(async (transaction) => {
      await transaction.execute(sql`SELECT id FROM progressive_cfd_units
        WHERE id = ${preciseUnits[3].id} FOR UPDATE`);
      const captured = await capturedClaim();
      expect(captured.lease).toBeNull();
      expect(
        captured.statements.filter((statement) =>
          statement.includes("target.mach < 1.0"),
        ),
      ).toHaveLength(1);
      expect(
        captured.statements.some((statement) =>
          statement.includes("target.mach >= 1.0 OR target.mach IS NULL"),
        ),
      ).toBe(false);
      const campaignSelector = captured.statements.find((statement) =>
        statement.includes("AS all_stage3"),
      );
      expect(campaignSelector).toMatch(
        /coalesce\(\(SELECT high_allowed FROM progressive_admission_frontier frontier\s+WHERE frontier.campaign_id = campaign.id\), true\) AS high_allowed/,
      );
    });

    const precise = (await claimCfd())!;
    expect(precise).toMatchObject({
      id: preciseUnits[3].id,
      stage: 3,
      targetId: lowTarget.target_id,
      alpha: Number(preciseUnits[3].aoa_deg),
    });
    expect(precise.physical.derived.mach).toBe(lowMach);
    expect(await claimCfd()).toBeNull();
    await finish(precise, true);

    for (const unit of preciseUnits.slice(0, 3))
      await db.execute(sql`
        UPDATE progressive_cfd_units
        SET state = 'pending', retry_after = NULL, active_seconds = 0,
          lease_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE id = ${unit.id}
      `);
    const remainingAlphas: number[] = [];
    for (const expected of preciseUnits.slice(0, 3)) {
      const lease = (await claimCfd())!;
      remainingAlphas.push(lease.alpha);
      expect(lease).toMatchObject({
        id: expected.id,
        stage: 3,
        targetId: lowTarget.target_id,
      });
      expect(lease.physical.derived.mach).toBe(lowMach);
      await finish(lease, true);
    }
    expect(remainingAlphas).toEqual(
      preciseUnits.slice(0, 3).map((unit) => Number(unit.aoa_deg)),
    );
    expect(await claimCfd()).toBeNull();
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    expect((await claimCfd())?.physical.derived.mach).toBe(1);
  }, 120_000);

  it("claims multiple precise units in order: an eligible earlier retry past a locked head without fabricating later work or admitting high", async () => {
    const fixture = await scope(false, [-4, -2, 0, 2]);
    await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    expect(await initializeProgressiveCfdWork(db)).toBe(6);
    const fastLeases = [(await claimCfd())!, (await claimCfd())!];
    for (const lease of fastLeases) await finish(lease);
    expect(await advanceProgressiveCfdStages(db)).toMatchObject({ closed: 1 });
    expect(await initializeProgressiveCfdWork(db)).toBe(4);

    const preciseUnits = await db.execute(sql`
      SELECT unit.id, unit.ordinal, unit.aoa_deg, work.target_id
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.stage = 3
      ORDER BY unit.ordinal
    `);
    expect(preciseUnits).toHaveLength(4);
    const [head, retryCandidate, laterFresh] = preciseUnits;
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET retry_after = clock_timestamp() + interval '1 hour'
      WHERE id = ${head.id}
    `);

    const allocatedRetry = (await claimCfd())!;
    expect(allocatedRetry).toMatchObject({
      id: retryCandidate.id,
      stage: 3,
      targetId: head.target_id,
    });
    expect((await finish(allocatedRetry, false, true)).settlement).toMatchObject({
      retry: 1,
      gaps: 0,
    });
    const beforeCancellation = (await claimCfd())!;
    expect(beforeCancellation.id).toBe(retryCandidate.id);
    const cancelled = await cfdEvidenceFixture(undefined, 2, [], [0], false, {
      campaignId: fixture.campaignId,
      leases: [beforeCancellation],
    });
    expect(
      await claimSimJobCancellation(
        db,
        cancelled.composed.jobId,
        "isolated precise retry setup",
      ),
    ).toMatchObject({ kind: "cancelled" });
    await db
      .update(simJobs)
      .set({ status: "cancelled", ingestedAt: new Date() })
      .where(eq(simJobs.id, cancelled.composed.jobId));
    await acknowledgeProgressiveCfdExecutionStop(db, {
      simJobId: cancelled.composed.jobId,
      proof: {
        ...executionStopProof(cancelled.engineJobId),
        fence: "cancel_marker",
        ownership_basis: "never_started_cancellation_fence",
      },
    });
    expect(
      await settleProgressiveCfdExecution(db, cancelled.composed.jobId),
    ).toMatchObject({ retry: 1, gaps: 0 });
    expect(
      await db.execute(
        sql`SELECT id FROM result_attempts WHERE sim_job_id = ${cancelled.composed.jobId}`,
      ),
    ).toEqual([]);
    expect(await db.execute(sql`
      SELECT unit.state, unit.attempts, unit.active_seconds,
        count(attempt.token)::integer AS recorded_attempts,
        count(attempt.token) FILTER (WHERE attempt.outcome = 'cancelled'
          AND attempt.active_seconds = 0)::integer AS zero_work_cancellations
      FROM progressive_cfd_units unit
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id = unit.id
      WHERE unit.id = ${retryCandidate.id}
      GROUP BY unit.id
    `)).toEqual([{
      state: "pending", attempts: 2, active_seconds: 25,
      recorded_attempts: 2, zero_work_cancellations: 1,
    }]);
    const retryRollback = new Error("restore precise retry priority claim");
    await expect(db.transaction(async (transaction) => {
      const claimed = await claimProgressiveCfdUnit(transaction as unknown as DB, {
        owner: "earlier-precise-retry", leaseSeconds: 120, localTimeStepVersion: 1,
      });
      expect(claimed).toMatchObject({
        id: retryCandidate.id, stage: 3,
        targetId: head.target_id, alpha: Number(retryCandidate.aoa_deg),
      });
      throw retryRollback;
    })).rejects.toThrow(retryRollback);
    await db.execute(sql`
      UPDATE progressive_cfd_units
      SET retry_after = NULL
      WHERE id = ${head.id}
    `);

    await db.transaction(async (transaction) => {
      await transaction.execute(
        sql`SELECT id FROM progressive_cfd_units WHERE id = ${head.id} FOR UPDATE`,
      );
      const claimed = await claimCfd();
      expect(claimed).toMatchObject({
        id: retryCandidate.id,
        stage: 3,
        targetId: head.target_id,
        alpha: Number(retryCandidate.aoa_deg),
      });
    });
    const untouched = await db.execute(sql`
      SELECT unit.id, unit.state, unit.attempts, unit.active_seconds,
        (SELECT count(*)::integer FROM progressive_cfd_attempts attempt
          WHERE attempt.unit_id = unit.id) AS recorded_attempts,
        (SELECT count(*)::integer FROM progressive_cfd_attempts attempt
          JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
          WHERE attempt.unit_id = unit.id) AS evidence_count
      FROM progressive_cfd_units unit
      WHERE unit.id IN (${head.id}, ${laterFresh.id}, ${preciseUnits[3].id})
      ORDER BY unit.ordinal
    `);
    expect(untouched).toEqual([
      { id: head.id, state: "pending", attempts: 0, active_seconds: 0, recorded_attempts: 0, evidence_count: 0 },
      { id: laterFresh.id, state: "pending", attempts: 0, active_seconds: 0, recorded_attempts: 0, evidence_count: 0 },
      { id: preciseUnits[3].id, state: "pending", attempts: 0, active_seconds: 0, recorded_attempts: 0, evidence_count: 0 },
    ]);
    expect(await claimProgressiveCfdUnit(db, {
      owner: "high-cannot-bypass-precise-retry", leaseSeconds: 120,
      localTimeStepVersion: 1, allowedSolverFamilies: ["rhoPimpleFoam"],
    })).toBeNull();
    const [highPending] = await db.execute(sql`
      SELECT count(*)::integer AS count
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generation_targets scope ON scope.generation_id = work.generation_id
        AND scope.target_id = work.target_id
      JOIN polar_analysis_targets target ON target.id = scope.target_id
      WHERE work.generation_id = ${fixture.generationId}
        AND work.stage = 2 AND target.mach >= 1 AND unit.state = 'pending'
    `);
    expect(Number(highPending.count)).toBeGreaterThan(0);
  }, 120_000);

  it("inherits priority on new-profile enrollment and holds old high work for low obligations in every current generation", async () => {
    const fixture = await scope();
    const low = await precise(fixture);
    await finish(low, true);
    await advanceProgressiveCfdStages(db);
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    expect(await claimCfd()).toBeNull();
    const enrollment = await reconcileProgressiveGenerationRequest(db);
    expect(enrollment).toMatchObject({ campaignId: fixture.campaignId, error: null });
    expect(enrollment!.generationId).not.toBe(fixture.generationId);
    expect(await db.execute(sql`SELECT cohort, stage FROM progressive_generation_cohorts WHERE generation_id = ${enrollment!.generationId} ORDER BY cohort`))
      .toEqual([{ cohort: "high", stage: 1 }, { cohort: "low", stage: 1 }]);
    while (true) {
      const baseline = await claim([1]);
      if (!baseline) break;
      await storeNeuralFoilPrediction(db, baseline, predictionFixture(baseline));
    }
    await initializeProgressiveCfdWork(db);
    expect(await claimProgressiveCfdUnit(db, { owner: "old-high-cannot-bypass-enrollment", leaseSeconds: 120, localTimeStepVersion: 1, allowedSolverFamilies: ["rhoPimpleFoam"] })).toBeNull();
    const fresh = (await claimCfd())!;
    expect(fresh.physical.airfoilId).toBe(added);
    expect(fresh.physical.derived.mach).toBeCloseTo(0.5);
    await finish(fresh);
    await advanceProgressiveCfdStages(db);
    await initializeProgressiveCfdWork(db);
    const freshPrecise = (await claimCfd())!;
    expect(freshPrecise).toMatchObject({ stage: 3, targetId: fresh.targetId });
    expect(await claimCfd()).toBeNull();
    await finish(freshPrecise, true);
    await advanceProgressiveCfdStages(db);
    expect((await claimCfd())?.physical.derived.mach).toBe(1);
  }, 120_000);

  it("preserves pre-policy high ownership and ingests its exact evidence while low advances into precise", async () => {
    const fixture = await scope();
    await initializeProgressiveCfdWork(db);
    const high = (await claimProgressiveCfdUnit(db, { owner: "already-issued-high", leaseSeconds: 120, localTimeStepVersion: 1, allowedSolverFamilies: ["rhoPimpleFoam"] }))!;
    expect(high.physical.derived.mach).toBe(2);
    const active = await cfdEvidenceFixture(undefined, 2, [], [0], false, { campaignId: fixture.campaignId, leases: [high] });
    const ownership = await db.execute(sql`SELECT * FROM progressive_cfd_attempts WHERE token = ${high.token}`);
    const source = await storedState(fixture.campaignId);
    await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
    expect(await db.execute(sql`SELECT * FROM progressive_cfd_attempts WHERE token = ${high.token}`)).toEqual(ownership);
    const low = (await claimCfd())!;
    await finish(low);
    await advanceProgressiveCfdStages(db);
    await initializeProgressiveCfdWork(db);
    expect((await claimCfd())?.stage).toBe(3);
    const evidenceId = await active.save(25);
    expect(await active.record([evidenceId])).toMatchObject({ linked: 1 });
    await assertProgressiveCfdEvidenceJob(db, active.composed.jobId, active.engineJobId);
    expect(await db.execute(sql`SELECT result_attempt_id, attempt_token FROM progressive_cfd_evidence WHERE attempt_token = ${high.token}`))
      .toEqual([{ result_attempt_id: evidenceId, attempt_token: high.token }]);
    expect(await storedState(fixture.campaignId)).toEqual(source);
    expect(await claimCfd()).toBeNull();
  }, 120_000);

  it("scopes initial and adaptive fast coverage to the active cohort while higher-speed initial anchors remain pending", async () => {
    const fixture = await scope(true, [-2, 0, 2]);
    await initializeProgressiveCfdWork(db);
    const first = (await claimCfd())!;
    await db.execute(sql`INSERT INTO progressive_cfd_units(work_id, aoa_deg, ordinal, purpose, recipe, reason, active_budget_seconds, policy_version)
      SELECT work_id, -2, 2, 'adaptive', recipe, 'isolated cohort coverage fixture', active_budget_seconds, policy_version
      FROM progressive_cfd_units WHERE id = ${first.id}`);
    const second = (await claimCfd())!;
    expect(second.targetId).toBe(first.targetId);
    expect(await claimCfd()).toBeNull();
    await finish(first, true);
    expect(await claimCfd()).toBeNull();
    await finish(second, true);
    expect(await db.execute(sql`SELECT count(*)::int AS count FROM progressive_cfd_units unit JOIN progressive_work work ON work.id = unit.work_id
      WHERE work.generation_id = ${fixture.generationId} AND work.target_id <> ${first.targetId} AND unit.state = 'pending'`))
      .toEqual([{ count: 4 }]);
    expect(await claimCfd()).toMatchObject({ targetId: first.targetId, alpha: -2, stage: 2 });
  }, 120_000);

  it.each(["low precise", "existing high"] as const)("uses the effective stage for remote %s start, continuation, reports and runtime evidence", async (mode) => {
    const fixture = await scope();
    let lease: ProgressiveCfdLease;
    if (mode === "low precise") lease = await precise(fixture);
    else {
      await initializeProgressiveCfdWork(db);
      lease = (await claimProgressiveCfdUnit(db, { owner: "pre-policy-remote-high", leaseSeconds: 120, localTimeStepVersion: 1, allowedSolverFamilies: ["rhoPimpleFoam"] }))!;
    }
    const active = await cfdEvidenceFixture(undefined, 2, [], [0], false, { campaignId: fixture.campaignId, leases: [lease] });
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, active.composed.jobId));
    const [settings] = await db.execute(sql`SELECT enabled, remote_solver_enabled FROM sync_api_settings WHERE id = 1`);
    const permissions = await db.execute(sql`SELECT data_type, can_fetch, can_push FROM sync_api_permissions WHERE data_type IN ('sweeps', 'polars')`);
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id = 1`);
    const solverId = randomUUID();
    const promiseId = randomUUID();
    try {
      await db.update(simJobs).set({ status: "pending", engineJobId: null, engineState: null }).where(eq(simJobs.id, job.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled = true WHERE id = 1`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled = true, remote_solver_enabled = false WHERE id = 1`);
      await db.execute(sql`INSERT INTO sync_api_permissions(data_type, can_fetch, can_push) VALUES ('sweeps', true, false), ('polars', false, true)
        ON CONFLICT (data_type) DO UPDATE SET can_fetch = EXCLUDED.can_fetch, can_push = EXCLUDED.can_push`);
      await db.execute(sql`INSERT INTO registered_remote_solvers(id, instance_id, instance_name, cpu_capacity, cpu_budget, max_active_polar_promises, last_heartbeat_at)
        VALUES (${solverId}::uuid, ${randomUUID()}, 'isolated cohort remote worker', 96, 96, 96, clock_timestamp())`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id, registered_solver_id, airfoil_id, simulation_preset_revision_id, aoa_count, "expiresAt")
        VALUES (${promiseId}::uuid, ${solverId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, 1, clock_timestamp() + interval '1 hour')`);
      await db.execute(sql`INSERT INTO sync_sweep_promise_points(promise_id, airfoil_id, simulation_preset_revision_id, aoa_deg)
        VALUES (${promiseId}::uuid, ${job.airfoilId}::uuid, ${job.simulationPresetRevisionId}::uuid, ${lease.alpha})`);
      const bound = await bindProgressiveRemoteDispatch(db, { simJobId: job.id, solverId, promiseId });
      const input = { executionId: job.id, solverId, contentSignature: bound.envelope.contentSignature };
      expect(await authorizeProgressiveRemoteStart(db, input)).toMatchObject({ kind: "authorized" });
      if (mode === "existing high") {
        await adoptProgressiveSubsonicPriority(db, fixture.campaignId);
        const low = (await claimCfd())!;
        await finish(low);
        await advanceProgressiveCfdStages(db);
        await initializeProgressiveCfdWork(db);
        expect((await claimCfd())?.stage).toBe(3);
      }
      expect(await db.execute(sql`SELECT stage FROM progressive_generations WHERE id = ${fixture.generationId}`)).toEqual([{ stage: 2 }]);
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });
      expect(await authorizeProgressiveRemoteStart(db, input)).toMatchObject({ kind: "authorized" });
      const report: ProgressiveRemoteReport = {
        version: 1, solverId, promiseId, executionId: job.id, assignmentSignature: bound.envelope.contentSignature, sequence: 1,
        status: {
          job_id: job.id, state: "running", total_cases: 1, completed_cases: 0,
          solver_budget_progress: {
            version: 1, job_id: job.id, observed_at: new Date().toISOString(),
            cases: [{ chord: bound.envelope.request.chord_lengths![0], speed: bound.envelope.request.speeds![0], aoa_deg: lease.alpha,
              solver_active_seconds: 1, limit_seconds: lease.remainingActiveSeconds, solver_running: true }],
          },
        }, result: null, stopProof: null,
      };
      await storeProgressiveRemoteReport(db, { solverId, promiseId, executionId: job.id, report });
      await applyProgressiveRemoteProgress(db, job.id);
      expect(await db.execute(sql`SELECT active_seconds FROM progressive_cfd_attempts WHERE token = ${lease.token}`)).toEqual([{ active_seconds: 1 }]);
      const evidenceId = await active.save(25);
      expect(await active.record([evidenceId])).toMatchObject({ linked: 1 });
      expect(await readProgressiveRemoteContinuation(db, input)).toMatchObject({ kind: "continue" });
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: job.id, proof: executionStopProof(job.id) });
      expect(await settleProgressiveRemoteJob(db, job.id)).toMatchObject({ kind: "waiting" });
      const [waiting] = await db.select().from(simJobs).where(eq(simJobs.id, job.id));
      expect(waiting.status).not.toBe("cancelled");
      expect(await db.execute(sql`SELECT result_attempt_id FROM progressive_cfd_evidence WHERE attempt_token = ${lease.token}`))
        .toEqual([{ result_attempt_id: evidenceId }]);
      expect(await claimCfd()).toBeNull();
    } finally {
      await db.execute(sql`DELETE FROM progressive_remote_dispatches WHERE sim_job_id = ${job.id}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id = ${promiseId}::uuid`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id = ${solverId}::uuid`);
      for (const permission of permissions)
        await db.execute(sql`UPDATE sync_api_permissions SET can_fetch = ${permission.can_fetch}, can_push = ${permission.can_push} WHERE data_type = ${permission.data_type}`);
      await db.execute(sql`UPDATE sync_api_settings SET enabled = ${settings.enabled}, remote_solver_enabled = ${settings.remote_solver_enabled} WHERE id = 1`);
      await db.execute(sql`UPDATE sweeper_state SET enabled = ${state.enabled} WHERE id = 1`);
    }
  }, 120_000);

  it("adopts through a finite idempotent operator command, rolls back dry runs and preserves paused admissions and issued ownership", async () => {
    const fixture = await scope();
    await initializeProgressiveCfdWork(db);
    const issued = (await claimCfd())!;
    await db.update(simCampaigns).set({ status: "paused" }).where(eq(simCampaigns.id, fixture.campaignId));
    const original = await db.execute(sql`SELECT * FROM progressive_cfd_units WHERE id = ${issued.id}`);
    const command = (mode: string) => JSON.parse(execFileSync(process.execPath,
      ["--import", "tsx", "src/adopt-progressive-subsonic-priority.ts", fixture.campaignId, mode],
      { cwd: resolve(ROOT, "packages/db"), env: { ...process.env, DATABASE_URL: targetUrl.toString() }, timeout: 45_000, encoding: "utf8" }));
    expect(command("--dry-run").result.replayed).toBe(false);
    expect(await db.execute(sql`SELECT campaign_id FROM campaign_progressive_execution_policies WHERE campaign_id = ${fixture.campaignId}`)).toHaveLength(0);
    expect(command("--apply").result.replayed).toBe(false);
    expect(command("--apply").result.replayed).toBe(true);
    expect(await db.execute(sql`SELECT * FROM progressive_cfd_units WHERE id = ${issued.id}`)).toEqual(original);
    expect(await db.execute(sql`SELECT status FROM sim_campaigns WHERE id = ${fixture.campaignId}`)).toEqual([{ status: "paused" }]);
    expect(await claimCfd()).toBeNull();
  }, 120_000);

  it("uses indexed persisted cohort state for a materialized high-admission frontier and classifies Mach 1, missing and invalid Mach as high", async () => {
    const fixture = await scope(true);
    const [row] = await db.execute(sql`EXPLAIN (ANALYZE, FORMAT JSON)
      WITH ${progressiveAdmissionFrontierSql(fixture.epochId)}
      SELECT first.high_allowed, second.high_allowed AS replay FROM progressive_admission_frontier first
      JOIN progressive_admission_frontier second ON second.campaign_id = first.campaign_id WHERE first.campaign_id = ${fixture.campaignId}::uuid`);
    const plan = (row["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0].Plan;
    const text = JSON.stringify(plan);
    expect(text).toContain("CTE progressive_admission_frontier");
    expect(text).toContain("progressive_generation_cohorts");
    expect(text).not.toContain("polar_analysis_targets");
    expect(text).not.toContain("progressive_work");
    const frontier = await db.execute(sql`WITH ${progressiveAdmissionFrontierSql(fixture.epochId)}
      SELECT high_allowed FROM progressive_admission_frontier WHERE campaign_id = ${fixture.campaignId}::uuid`);
    expect(frontier).toEqual([{ high_allowed: false }]);
    for (const [mach, cohort] of [[0.5, "low"], [1, "high"], [2, "high"], [null, "high"], ["invalid", "high"], [-0.5, "high"]] as const) {
      const [classification] = await db.execute(sql`SELECT ${progressiveTargetCohortSql(sql`${JSON.stringify({ derived: { mach } })}::jsonb`)} AS cohort`);
      expect(classification.cohort).toBe(cohort);
    }
  });
});

describe("sealed progressive generations", () => {
  it("materializes full campaign intent and computes matching conditions in one bounded prediction batch", async () => {
    const trustedGeometry = readFileSync(
      resolve(ROOT, "packages/db/seed/selig-database/ag24.dat"),
      "utf8",
    )
      .split(/\r?\n/)
      .slice(1)
      .filter((line) => line.trim())
      .map((line) => {
        const [x, y] = line.trim().split(/\s+/).map(Number);
        return { x, y };
      });
    await db
      .update(airfoils)
      .set({ points: trustedGeometry })
      .where(eq(airfoils.id, originalId));
    const id = await campaign("active", [32.173, 61.173]);
    await db
      .delete(simCampaignPoints)
      .where(eq(simCampaignPoints.campaignId, id));
    const generation = await materializeProgressiveCampaignScope(db, id);
    expect(generation).not.toBeNull();
    expect(await materializeProgressiveCampaignScope(db, id)).toEqual({
      ...generation,
      replayed: true,
    });
    const engine = new EngineClient("http://unused.invalid");
    const gateway = vi
      .spyOn(engine, "predictNeuralFoil")
      .mockImplementation(async (request) => {
        expect(request.conditions).toHaveLength(2);
        return new Promise((resolveResponse, reject) => {
          const child = spawn(
            process.env.XFOILFOAM_PYTHON ?? process.env.PYTHON ?? "python3",
            [resolve(ROOT, "tests/prediction_gateway_fixture.py")],
            { cwd: ROOT, env: pythonFixtureEnvironment(), stdio: ["pipe", "pipe", "pipe"] },
          );
          let output = "";
          let errors = "";
          const deadline = setTimeout(() => child.kill("SIGKILL"), 20_000);
          child.stdout.on("data", (chunk) => {
            output += chunk.toString();
          });
          child.stderr.on("data", (chunk) => {
            errors = (errors + chunk.toString()).slice(-4000);
          });
          child.on("error", (error) => {
            clearTimeout(deadline);
            reject(error);
          });
          child.on("close", (code) => {
            clearTimeout(deadline);
            if (code !== 0)
              reject(
                new Error(`Real prediction gateway fixture failed: ${errors}`),
              );
            else {
              try {
                resolveResponse(JSON.parse(output));
              } catch (error) {
                reject(error);
              }
            }
          });
          child.stdin.end(JSON.stringify(request));
        });
      });
    try {
      expect(
        await runProgressiveBaselineBatch(db, engine, "isolated-batch-test"),
      ).toEqual({ claimed: 2, stored: 2, reused: 0, errors: [] });
      expect(gateway).toHaveBeenCalledTimes(1);
      expect(await publicProgressivePolars(db, originalId)).toEqual([]);
      const [scope] =
        await client.sql`SELECT revision_id FROM progressive_generation_targets WHERE generation_id = ${generation!.id} LIMIT 1`;
      const publicCurves = await publicProgressivePolars(
        db,
        originalId,
        scope.revision_id,
      );
      expect(publicCurves).toHaveLength(1);
      expect(publicCurves[0].curves[0].method).toBe("neuralfoil");
      expect(publicCurves[0].curves[0].samples).toHaveLength(3);
      expect(publicCurves[0].curves[0].metrics?.liftMaximum).toBe(
        Math.max(
          ...publicCurves[0].curves[0].samples.map((sample) => sample.cl),
        ),
      );
      expect(
        publicCurves[0].curves[0].samples.every((sample) => sample.cd > 0),
      ).toBe(true);
      expect(publicCurves[0]).not.toHaveProperty("resultId");
      const [state] =
        await client.sql`SELECT stage FROM progressive_generations WHERE id = ${generation!.id}`;
      expect(state.stage).toBe(2);
      const another = await campaign("active", [32.173, 61.173]);
      await materializeProgressiveCampaignScope(db, another);
      await db
        .insert(sweeperState)
        .values({ id: 1, enabled: false })
        .onConflictDoUpdate({
          target: sweeperState.id,
          set: { enabled: false },
        });
      expect(
        await runProgressiveBaselineBatch(db, engine, "paused-service", {
          requireSweeperEnabled: true,
        }),
      ).toEqual({ claimed: 0, stored: 0, reused: 0, errors: [] });
      const abort = new AbortController();
      const timeout = setTimeout(() => abort.abort(), 30_000);
      const receipts: Record<string, unknown>[] = [];
      const updates: Promise<unknown>[] = [];
      try {
        await runProgressiveBaselineService(
          db,
          client.sql,
          engine,
          abort.signal,
          (receipt) => {
            receipts.push(receipt);
            if (
              receipt.component === "progressive-scope" &&
              updates.length === 0
            )
              updates.push(
                db
                  .update(sweeperState)
                  .set({ enabled: true })
                  .where(eq(sweeperState.id, 1))
                  .execute(),
              );
            if (receipt.component === "progressive-baseline") abort.abort();
          },
        );
        await Promise.all(updates);
        expect(
          receipts.find(
            (receipt) => receipt.component === "progressive-baseline",
          ),
        ).toEqual({
          component: "progressive-baseline",
          claimed: 2,
          stored: 0,
          reused: 2,
          errors: [],
        });
      } finally {
        clearTimeout(timeout);
        abort.abort();
        await Promise.allSettled(updates);
        await db
          .update(sweeperState)
          .set({ enabled: false })
          .where(eq(sweeperState.id, 1));
      }
      expect(gateway).toHaveBeenCalledTimes(1);
    } finally {
      gateway.mockRestore();
      await db
        .update(airfoils)
        .set({ points })
        .where(eq(airfoils.id, originalId));
    }
  }, 60_000);
  it("uses temperature-dependent gas Mach and preserves liquid/unknown sound-speed behavior", () => {
    const material = {
      phase: "gas" as const,
      density: 1.225,
      refTemperatureK: 288.15,
      refPressurePa: 101325,
      speedOfSound: 340.3,
      viscosity: { model: "constant" as const, mu: 1.789e-5 },
    };
    const state = {
      temperatureK: 4 * 288.15,
      pressurePa: 101325,
      speedMps: 340.3,
    };
    expect(deriveFlowConditionState(material, state).mach).toBe(0.5);
    expect(deriveFlowConditionState(material, state).density).toBe(1.225 / 4);
    expect(
      deriveFlowConditionState({ ...material, phase: "liquid" }, state).mach,
    ).toBe(1);
    expect(
      deriveFlowConditionState({ ...material, speedOfSound: null }, state).mach,
    ).toBeNull();
    expect(() =>
      deriveFlowConditionState(material, { ...state, temperatureK: 0 }),
    ).toThrow("temperature");
  });

  it("pins constitutive material inputs without rewriting old resolved setups", async () => {
    const id = await campaign();
    const [source] = await client.sql<
      {
        preset_id: string;
        revision_id: string;
        snapshot: SimulationSetupSnapshot;
      }[]
    >`
      SELECT condition.preset_id, revision.id AS revision_id, revision.snapshot FROM sim_campaign_conditions condition
      JOIN simulation_preset_revisions revision ON revision.id = condition.simulation_preset_revision_id
      WHERE condition.campaign_id = ${id} LIMIT 1
    `;
    expect(source.snapshot.material?.viscosity).toEqual({
      model: "constant",
      mu: 1.789e-5,
    });
    try {
      await db
        .update(mediums)
        .set({ constantDynamicViscosity: 2 * 1.789e-5 })
        .where(eq(mediums.id, mediumId));
      const successor = await ensureSimulationPresetRevision(
        db,
        source.preset_id,
      );
      expect(successor?.revision.id).not.toBe(source.revision_id);
      expect(successor?.snapshot.material?.viscosity).toEqual({
        model: "constant",
        mu: 2 * 1.789e-5,
      });
      expect(successor?.snapshot.flowState.dynamicViscosity).toBe(2 * 1.789e-5);
      const [original] =
        await client.sql`SELECT snapshot FROM simulation_preset_revisions WHERE id = ${source.revision_id}`;
      expect(original.snapshot).toEqual(source.snapshot);
    } finally {
      await db
        .update(mediums)
        .set({ constantDynamicViscosity: 1.789e-5 })
        .where(eq(mediums.id, mediumId));
    }
  });
  it("keeps numerical compatibility separate from physical fusion identity", async () => {
    const id = await campaign();
    const scope = await progressiveScope(id);
    const physical = scope.targets[0].physical;
    expect(physical).not.toHaveProperty("mesh");
    expect(physical).not.toHaveProperty("solver");
    expect(analysisContentHash({ ...physical, branch: "decreasing" })).not.toBe(
      scope.targets[0].targetId,
    );
    expect(
      analysisContentHash({
        ...physical,
        transition: { ...physical.transition, upper: 1 },
      }),
    ).not.toBe(scope.targets[0].targetId);
    expect(() => analysisContentHash({ broken: NaN })).toThrow("finite");
    const first = await sealProgressiveGeneration(db, scope);
    expect(await sealProgressiveGeneration(db, scope)).toEqual({
      ...first,
      replayed: true,
    });
    await expect(
      sealProgressiveGeneration(db, {
        ...scope,
        targets: [{ ...scope.targets[0], angles: [-2, 0, 3] }],
      }),
    ).rejects.toThrow("scope cannot change");
    await expect(
      client.sql`UPDATE progressive_generation_targets SET angles = ARRAY[0, 1] WHERE generation_id = ${first.id}`,
    ).rejects.toThrow("immutable");
  });

  it("requires every baseline before fast work and every bounded fast pass before precise work", async () => {
    const id = await campaign();
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const scope = await progressiveScope(id, "initial", [originalId, added]);
    await sealProgressiveGeneration(db, scope);
    const first = (await claim([1]))!;
    const second = (await claim([1]))!;
    expect(first.id).not.toBe(second.id);
    expect(await claim([2, 3])).toBeNull();
    const payload = predictionFixture(first);
    const predictionId = await storeNeuralFoilPrediction(db, first, payload);
    expect(await storeNeuralFoilPrediction(db, first, payload)).toBe(
      predictionId,
    );
    await expect(
      storeNeuralFoilPrediction(db, first, {
        ...payload,
        analysis_confidence: [0.1, 0.1, 0.1],
      }),
    ).rejects.toThrow("different content");
    expect(await claim([2])).toBeNull();
    await storeNeuralFoilPrediction(db, second, predictionFixture(second));
    const fast = (await claim([2]))!;
    expect(fast.stage).toBe(2);
    expect(await claim([3])).toBeNull();
    await failProgressiveWork(db, fast, "isolated bounded fast failure", false);
    expect(await claim([3])).toBeNull();
    const otherFast = (await claim([2]))!;
    await failProgressiveWork(
      db,
      otherFast,
      "isolated bounded fast failure",
      false,
    );
    expect((await claim([3]))?.stage).toBe(3);
    const [{ count }] =
      await client.sql`SELECT count(*)::integer AS count FROM results WHERE airfoil_id = ${originalId}`;
    expect(count).toBe(0);
  });

  it("fences reset, stale and expired deliveries while preserving failed attempt history", async () => {
    const id = await campaign();
    const scope = await progressiveScope(id);
    await sealProgressiveGeneration(db, scope);
    const first = (await claim([1]))!;
    await failProgressiveWork(db, first, "temporary transport failure", true);
    const retry = (await claim([1]))!;
    expect(retry.attempts).toBe(2);
    await expect(
      storeNeuralFoilPrediction(db, first, predictionFixture(first)),
    ).rejects.toThrow("obsolete");
    const nextEpoch = await rotateCalculationEpoch(db, "isolated reset test");
    expect(nextEpoch).not.toBe(first.epochId);
    await expect(
      storeNeuralFoilPrediction(db, retry, predictionFixture(retry)),
    ).rejects.toThrow("epoch");
    expect(await rotateCalculationEpoch(db, "upstream replay", nextEpoch)).toBe(
      nextEpoch,
    );
    await expect(
      rotateCalculationEpoch(db, "old upstream replay", first.epochId),
    ).rejects.toThrow("reactivated");
    const attempts =
      await client.sql`SELECT outcome, error FROM progressive_work_attempts WHERE work_id = ${first.id} ORDER BY started_at`;
    expect(attempts.map((attempt) => attempt.outcome)).toEqual([
      "failed",
      "cancelled",
    ]);
    expect(attempts[0].error).toBe("temporary transport failure");
    await sealProgressiveGeneration(db, scope);
    const renewed = (await claim([1]))!;
    await client.sql`UPDATE progressive_work SET lease_until = clock_timestamp() - interval '1 second' WHERE id = ${renewed.id}`;
    await expect(
      storeNeuralFoilPrediction(db, renewed, predictionFixture(renewed)),
    ).rejects.toThrow("expired");
  });

  it("never accepts fabricated success for incompatible inputs or nonfinite output", async () => {
    const id = await campaign();
    await sealProgressiveGeneration(db, await progressiveScope(id));
    const lease = (await claim([1]))!;
    const payload = predictionFixture(lease);
    for (const changed of [
      { ...payload, cfd_evidence: true },
      { ...payload, target_signature: "wrong" },
      {
        ...payload,
        coefficients: [
          [0, -1, 0],
          [0, 1, 0],
          [0, 1, 0],
        ],
      },
      { ...payload, model: {} },
    ]) {
      await expect(
        storeNeuralFoilPrediction(db, lease, changed),
      ).rejects.toThrow();
    }
    const [{ count }] =
      await client.sql`SELECT count(*)::integer AS count FROM neuralfoil_predictions WHERE target_id = ${lease.targetId} AND epoch_id = ${lease.epochId}`;
    expect(count).toBe(0);
  });

  it.each(["paused", "cancelled", "archived", "completed"] as const)(
    "respects %s campaigns and reopens only completed additional scope",
    async (status) => {
      const id = await campaign(status);
      await sealProgressiveGeneration(db, await progressiveScope(id));
      const lease = status === "completed" ? await claim([1]) : await claim();
      if (status === "completed") expect(lease?.campaignId).toBe(id);
      else expect(lease).toBeNull();
      const [row] = await db
        .select()
        .from(simCampaigns)
        .where(eq(simCampaigns.id, id));
      expect(row.status).toBe(status === "completed" ? "active" : status);
    },
  );

  it("does not let a late expansion mutate an existing generation or steal its in-flight lease", async () => {
    const id = await campaign();
    const initial = await sealProgressiveGeneration(
      db,
      await progressiveScope(id),
    );
    const lease = (await claim([1]))!;
    const added = await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const expansion = await sealProgressiveGeneration(
      db,
      await progressiveScope(id, "new-profile-batch", [added]),
    );
    expect(expansion.id).not.toBe(initial.id);
    await storeNeuralFoilPrediction(db, lease, predictionFixture(lease));
    expect((await claim([2]))?.generationId).toBe(initial.id);
    expect((await claim([1]))?.generationId).toBe(expansion.id);
  });

  it("serializes concurrent claims without duplicate leases", async () => {
    const id = await campaign();
    await sealProgressiveGeneration(db, await progressiveScope(id));
    const claimed = (
      await Promise.all([claim([1]), claim([1]), claim([1])])
    ).filter(Boolean);
    expect(claimed).toHaveLength(1);
  });
});

afterAll(async () => {
  try {
    await client?.sql.end();
    if (created) await admin.unsafe(`DROP DATABASE "${DATABASE}"`);
    await admin.end();
  } finally {
    const { rm } = await import("node:fs/promises");
    await rm(workerMedia.directory, { recursive: true, force: true });
    if (workerMedia.previous === undefined) delete process.env.MEDIA_DIR;
    else process.env.MEDIA_DIR = workerMedia.previous;
  }
});

describe("durable profile enrollment", () => {
  it("opens a campaign while an unrelated profile deletion commits", async () => {
    const removed = await newProfile();
    let release!: () => void;
    let notify!: (pid: number) => void;
    const ready = new Promise<number>((resolve) => {
      notify = resolve;
    });
    const proceed = new Promise<void>((resolve) => {
      release = resolve;
    });
    const deletion = db.transaction(async (transaction) => {
      const [backend] = await transaction.execute(
        sql`SELECT pg_backend_pid() AS pid`,
      );
      await transaction.delete(airfoils).where(eq(airfoils.id, removed));
      notify(Number(backend.pid));
      await proceed;
    });
    const blocker = await ready;
    const launch = campaign().then(
      (id) => ({ id, error: null }),
      (error: unknown) => ({ id: null, error }),
    );
    try {
      await expect
        .poll(
          async () => {
            const [waiting] = await db.execute(sql`
          SELECT EXISTS (SELECT 1 FROM pg_stat_activity
            WHERE ${blocker}::integer = ANY(pg_blocking_pids(pid))) AS blocked
        `);
            return waiting.blocked;
          },
          { timeout: 10000, interval: 10 },
        )
        .toBe(true);
    } finally {
      release();
      await deletion;
    }
    const result = await launch;
    expect(result.error).toBeNull();
    expect(result.id).not.toBeNull();
    const rows = await db.execute(sql`
      SELECT airfoil_id FROM campaign_catalog_snapshot
      WHERE campaign_id = ${result.id}::uuid AND airfoil_id = ${removed}::uuid
    `);
    expect(rows).toHaveLength(0);
  });

  it("cleans only the owned retained-condition scopes and progressive generations", async () => {
    const removedId = await campaign("active", [73.9181]);
    const survivorId = await campaign("active", [73.9182]);
    await sealProgressiveGeneration(db, await progressiveScope(removedId));
    await sealProgressiveGeneration(db, await progressiveScope(survivorId));
    await db.execute(sql`
      INSERT INTO campaign_condition_scopes (condition_id, angles, source_plan_revision_id)
      SELECT condition.id, ARRAY[-2, 0, 2]::float8[], campaign.current_plan_revision_id
      FROM sim_campaign_conditions condition JOIN sim_campaigns campaign ON campaign.id = condition.campaign_id
      WHERE campaign.id IN (${removedId}::uuid, ${survivorId}::uuid)
    `);
    const [before] = await db.execute(sql`
      SELECT scope.* FROM campaign_condition_scopes scope
      JOIN sim_campaign_conditions condition ON condition.id = scope.condition_id
      WHERE condition.campaign_id = ${survivorId}
    `);
    await cleanupCampaignFixtures(db, {
      campaignIds: [removedId],
      presetSlugPrefix: `campaign-${randomUUID()}`,
    });
    expect(
      await db
        .select()
        .from(simCampaigns)
        .where(eq(simCampaigns.id, removedId)),
    ).toHaveLength(0);
    const [after] = await db.execute(sql`
      SELECT scope.* FROM campaign_condition_scopes scope
      JOIN sim_campaign_conditions condition ON condition.id = scope.condition_id
      WHERE condition.campaign_id = ${survivorId}
    `);
    expect(after).toEqual(before);
    const generations = await db.execute(sql`
      SELECT campaign_id FROM progressive_generations WHERE campaign_id IN (${removedId}::uuid, ${survivorId}::uuid)
    `);
    expect(generations.map((row) => row.campaign_id)).toEqual([survivorId]);
  });

  it("materializes original angles from campaign intent even after all solver points are discarded", async () => {
    const id = await campaign();
    await db
      .delete(simCampaignPoints)
      .where(eq(simCampaignPoints.campaignId, id));
    const added = await newProfile();
    expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
      campaignId: id,
      addedAirfoils: 1,
      addedPoints: 3,
    });
    const rows = await db
      .select()
      .from(simCampaignPoints)
      .where(
        and(
          eq(simCampaignPoints.campaignId, id),
          eq(simCampaignPoints.airfoilId, added),
        ),
      );
    expect(
      rows.map((row) => row.aoaDeg).sort((left, right) => left - right),
    ).toEqual([-2, 0, 2]);
    expect(
      rows.every((row) => row.resultId === null && row.state === "requested"),
    ).toBe(true);
  });

  it("catches direct inserts with backdated source timestamps without enrolling original exclusions", async () => {
    const id = await campaign();
    const added = await newProfile({
      createdAt: new Date("2000-01-01T00:00:00Z"),
    });
    expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
      campaignId: id,
      addedAirfoils: 1,
    });
    const rows = await db
      .select()
      .from(simCampaignAirfoils)
      .where(eq(simCampaignAirfoils.campaignId, id));
    expect(rows.map((row) => row.airfoilId).sort()).toEqual(
      [originalId, added].sort(),
    );
    expect(rows.map((row) => row.airfoilId)).not.toContain(excludedId);
    expect(await reconcileCampaignProfileEnrollment(db)).toBeNull();
  });

  it("reopens completed campaigns and does not rewrite their existing work", async () => {
    const id = await campaign("completed");
    const before = await db
      .select()
      .from(simCampaignPoints)
      .where(eq(simCampaignPoints.airfoilId, originalId));
    await newProfile();
    await reconcileCampaignProfileEnrollment(db);
    const [state] = await db
      .select()
      .from(simCampaigns)
      .where(eq(simCampaigns.id, id));
    expect(state.status).toBe("active");
    const after = await db
      .select()
      .from(simCampaignPoints)
      .where(eq(simCampaignPoints.airfoilId, originalId));
    expect(after.map((row) => [row.aoaDeg, row.resultId, row.state])).toEqual(
      before.map((row) => [row.aoaDeg, row.resultId, row.state]),
    );
  });

  it("enrolls paused campaigns while preserving their pause", async () => {
    const id = await campaign("paused");
    await newProfile();
    expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
      campaignId: id,
    });
    const [state] = await db
      .select()
      .from(simCampaigns)
      .where(eq(simCampaigns.id, id));
    expect(state.status).toBe("paused");
  });

  it.each(["cancelled", "archived"])(
    "leaves %s campaigns inactive and catches up after explicit reactivation",
    async (status) => {
      const id = await campaign(status);
      await newProfile();
      expect(await reconcileCampaignProfileEnrollment(db)).toBeNull();
      await db
        .update(simCampaigns)
        .set({ status: "active" })
        .where(eq(simCampaigns.id, id));
      expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
        campaignId: id,
        addedAirfoils: 1,
      });
    },
  );

  it("seals finite batches and is safe across concurrent reconcilers", async () => {
    const id = await campaign();
    await newProfile();
    await newProfile();
    const first = await Promise.all([
      reconcileCampaignProfileEnrollment(db, 1),
      reconcileCampaignProfileEnrollment(db, 1),
    ]);
    expect(
      first
        .filter(Boolean)
        .reduce((sum, row) => sum + (row?.addedAirfoils ?? 0), 0),
    ).toBeGreaterThanOrEqual(1);
    await reconcileCampaignProfileEnrollment(db, 1);
    expect(await reconcileCampaignProfileEnrollment(db, 1)).toBeNull();
    const batches = await db
      .select()
      .from(campaignProfileExpansions)
      .where(eq(campaignProfileExpansions.campaignId, id));
    expect(batches).toHaveLength(2);
    expect(batches.every((batch) => batch.airfoilIds.length === 1)).toBe(true);
  });

  it("waits for usable geometry without losing the insertion event", async () => {
    const id = await campaign();
    const added = await newProfile({ points: [] });
    expect(await reconcileCampaignProfileEnrollment(db)).toBeNull();
    await db.update(airfoils).set({ points }).where(eq(airfoils.id, added));
    expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
      campaignId: id,
      addedAirfoils: 1,
    });
  });

  it("enrolls an insertion that started before launch but committed after the catalog snapshot", async () => {
    let release!: () => void;
    let inserted!: () => void;
    const ready = new Promise<void>((resolveReady) => {
      inserted = resolveReady;
    });
    const proceed = new Promise<void>((resolveProceed) => {
      release = resolveProceed;
    });
    const insertion = db.transaction(async (tx) => {
      const [row] = await tx
        .insert(airfoils)
        .values({
          slug: `${PREFIX}-concurrent-${sequence++}`,
          name: "concurrent insert",
          categoryId,
          points,
        })
        .returning();
      addedProfileIds.push(row.id);
      inserted();
      await proceed;
      return row.id;
    });
    await ready;
    let id: string;
    try {
      id = await campaign();
    } finally {
      release();
    }
    const added = await insertion;
    expect(await reconcileCampaignProfileEnrollment(db)).toMatchObject({
      campaignId: id,
      addedAirfoils: 1,
    });
    const rows = await db
      .select()
      .from(simCampaignAirfoils)
      .where(
        and(
          eq(simCampaignAirfoils.campaignId, id),
          eq(simCampaignAirfoils.airfoilId, added),
        ),
      );
    expect(rows).toHaveLength(1);
  });
});

// Dispatch ownership: keep this regression separate from terminal recovery tests.
describe("sealed progressive solver dispatch", () => {
  const options = { cpuSlots: 1, meshRecoveryVersion: 1, solverBudgetVersion: 2, localTimeStepVersion: 1 };

  async function admission<T>(run: () => Promise<T>) {
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
    try {
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      return await run();
    } finally {
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled} WHERE id=1`);
    }
  }

  it.each([
    [32.317, 0.8, false, "simpleFoam"],
    [166.317, undefined, false, "rhoSimpleFoam"],
    [32.317, 0.8, true, "pimpleFoam"],
    [166.317, undefined, true, "rhoPimpleFoam"],
  ] as const)("keeps the sealed %s / sonic margin %s / legacy %s solver on hub and remote replay", async (speed, minimumCriticalMach, legacyPolicy, family) => {
    const fixture = await cfdEvidenceFixture(speed, 3, [], [-2, 0, 2], false,
      undefined, { chordM: 0.763197 }, undefined, true, false, 1,
      { minimumCriticalMach, legacyPolicy });
    const transient = legacyPolicy;
    expect(fixture.leases[0].recipe.selection).toMatchObject({ solver: family });
    expect(fixture.execution.snapshot.solver.flowSolverFamily).toBe(family);
    expect(fixture.composed.request.solver).toMatchObject({
      flow_solver_family: family, force_transient: transient,
      transient_fallback: transient, warm_start: true,
      n_iterations: fixture.execution.snapshot.solver.nIterations,
      convergence_tolerance: fixture.execution.snapshot.solver.convergenceTolerance,
      momentum_scheme: fixture.execution.snapshot.solver.momentumScheme,
      transient_cycles: fixture.execution.snapshot.solver.transientCycles,
      transient_discard_fraction: fixture.execution.snapshot.solver.transientDiscardFraction,
      transient_max_courant: fixture.execution.snapshot.solver.transientMaxCourant,
    });
    if (transient) expect(fixture.composed.request.solver?.urans_fidelity).toBe("full");
    else expect(fixture.composed.request.solver).not.toHaveProperty("urans_fidelity");
    expect(fixture.composed.request).not.toHaveProperty("continue_from");
    const [job] = await db.select().from(simJobs).where(eq(simJobs.id, fixture.composed.jobId));
    expect(job).toMatchObject({ wave: transient ? 2 : 1,
      methodKey: transient ? "openfoam.urans" : "openfoam.rans",
      simulationPresetRevisionId: fixture.execution.revision.id });
    const payload = job.requestPayload as { engineRequest: PolarRequest; progressive: unknown; setupSnapshot: SimulationSetupSnapshot };
    expect(payload.setupSnapshot).toEqual(fixture.execution.snapshot);
    const replay = await admission(() => composeProgressiveCfdJob(db, fixture.leases, options));
    expect(replay).toEqual({ ...fixture.composed, replayed: true });
    const envelope = sealProgressiveRemoteExecution({ solverId: randomUUID(), promiseId: randomUUID(),
      scope: payload.progressive, request: replay.request });
    const received = verifyProgressiveRemoteExecution(envelope, {
      solverId: envelope.solverId, promiseId: envelope.promiseId,
      executionId: replay.jobId, contentSignature: envelope.contentSignature,
    });
    expect(received.request).toEqual(JSON.parse(JSON.stringify(replay.request)));
    const [pool] = await db.select().from(solverExecutionPools)
      .where(eq(solverExecutionPools.solverImplementationId, fixture.execution.revision.solverImplementationId!)).limit(1);
    await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget)
      VALUES(${envelope.solverId}::uuid,${randomUUID()},'sealed dispatch mirror fixture',96,96)`);
    try {
      await db.update(solverExecutionPools).set({ enabled: true }).where(eq(solverExecutionPools.id, pool.id));
      await verifyProgressiveWorkerJobMirror(db, envelope, executionStopProof, "never-authorized");
    } finally {
      await db.update(solverExecutionPools).set({ enabled: pool.enabled }).where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${envelope.solverId}::uuid`);
    }
    // A worker restart must receive the same request, including the steady flags.
    expect(verifyProgressiveRemoteExecution(JSON.parse(JSON.stringify(received)), {
      solverId: envelope.solverId, promiseId: envelope.promiseId,
      executionId: replay.jobId, contentSignature: envelope.contentSignature,
    })).toEqual(received);
    expect(await db.execute(sql`SELECT sim_job_id FROM progressive_cfd_attempts WHERE token=${fixture.leases[0].token}::uuid`))
      .toEqual([{ sim_job_id: replay.jobId }]);
  }, 120_000);

  it.each([[32.319, 0.8, "pimpleFoam"], [166.319, undefined, "rhoPimpleFoam"]] as const)(
    "uses full transient recovery only after exact diagnosed RANS evidence at %s", async (speed, minimumCriticalMach, family) => {
      const fixture = await cfdEvidenceFixture(speed, 3, [], [0], false,
        undefined, { chordM: 0.763197 }, undefined, false, false, 1, { minimumCriticalMach });
      expect(fixture.composed.request.solver?.force_transient).toBe(false);
      const resultAttemptId = await fixture.save(20, "rans", 0);
      await fixture.record([resultAttemptId]);
      await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
        aoa_deg,classifier_version,state,reasons) SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,
        'isolated-sealed-dispatch','needs_urans','{}' FROM result_attempts WHERE id=${resultAttemptId}::uuid`);
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fixture.composed.jobId, proof: executionStopProof(fixture.engineJobId) });
      await db.update(simJobs).set({ status: "failed", ingestedAt: new Date() }).where(eq(simJobs.id, fixture.composed.jobId));
      expect(await recordProgressiveCfdRecoveryPlans(db, fixture.composed.jobId)).toBe(1);
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({ retry: 1, complete: 0 });
      const replacement = await claimProgressiveCfdBatch(db, { owner: "sealed-dispatch-recovery", leaseSeconds: 120,
        solverBudgetVersion: 2, localTimeStepVersion: 1, preferredWorkId: fixture.leases[0].workId });
      expect(replacement).toHaveLength(1);
      expect(replacement[0]).toMatchObject({ recoveryParentJobId: fixture.composed.jobId,
        recipe: { selection: { solver: family } } });
      const recovery = await cfdEvidenceFixture(speed, 3, [], [0], false,
        { campaignId: fixture.campaignId, leases: replacement });
      expect(recovery.composed.request.solver).toMatchObject({ flow_solver_family: family,
        force_transient: true, transient_fallback: true, urans_fidelity: "full" });
      for (const key of ["nIterations", "convergenceTolerance", "momentumScheme", "transientCycles", "transientDiscardFraction", "transientMaxCourant"] as const)
        expect(recovery.execution.snapshot.solver[key]).toEqual(fixture.execution.snapshot.solver[key]);
      expect(recovery.execution.snapshot.mesh).toMatchObject(fixture.leases[0].recipe.mesh as Record<string, unknown>);
      expect(recovery.execution.revision.id).not.toBe(fixture.execution.revision.id);
      expect(await db.execute(sql`SELECT regime,valid_for_polar FROM result_attempts WHERE id=${resultAttemptId}::uuid`))
        .toEqual([{ regime: "rans", valid_for_polar: false }]);
      expect(await admission(() => composeProgressiveCfdJob(db, replacement, options)))
        .toEqual({ ...recovery.composed, replayed: true });
    }, 120_000);
});

describe("sealed dispatch cutover compatibility", () => {
  it("replays historical mirrors, fences expired unmirrored identities without starting, and retains accepted URANS by stable id", async () => {
    const fixture = await cfdEvidenceFixture(166.327, 3, [], [0, 2], false,
      undefined, { chordM: 0.763199 }, 1, true, false, 1, { historicalTransient: true });
    const lease = fixture.leases[0];
    const [pool] = await db.select().from(solverExecutionPools)
      .where(eq(solverExecutionPools.solverImplementationId, fixture.execution.revision.solverImplementationId!)).limit(1);
    const [state] = await db.execute(sql`SELECT enabled FROM sweeper_state WHERE id=1`);
    try {
      await db.update(solverExecutionPools).set({ enabled: true }).where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled=true WHERE id=1`);
      const replay = await composeProgressiveCfdJob(db, fixture.leases, { cpuSlots: 1, meshRecoveryVersion: 1,
        solverBudgetVersion: 2, localTimeStepVersion: 1 });
      expect(replay).toEqual({ ...fixture.composed, replayed: true });
      await verifyHistoricalWorkerCutover(db, fixture.composed.jobId, replay.request, executionStopProof);
      await db.update(simJobs).set({ engineJobId: fixture.engineJobId, status: "running" })
        .where(eq(simJobs.id, fixture.composed.jobId));
      const point = { ...periodicPoint(lease.alpha, 20, true), fidelity: "urans_full",
        solver_active_seconds: 20, error: null, stalled: false,
        engine: { ...fixture.composed.request.expected_engine!, build_id: "historical-cutover-fixture",
          application_source_sha256: analysisContentHash({ fixture: fixture.composed.jobId }) } };
      const id = await fixture.save(20, "urans", lease.alpha);
      await db.update(resultAttempts).set({ cl: point.cl!, cd: point.cd!, cm: point.cm!, clCd: point.cl! / point.cd!,
        status: "done", source: "solved", regime: "urans", methodKey: "openfoam.urans", validForPolar: true,
        converged: true, unsteady: true, stalled: false, firstOrderFallback: false, error: null,
        engineCaseSlug: point.case_slug, solverImplementationId: fixture.execution.revision.solverImplementationId,
        evidencePayload: { ...point, fixture: "isolated pre-cutover accepted URANS" } }).where(eq(resultAttempts.id, id));
      await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
        aoa_deg,classifier_version,state,reasons) SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,
        'isolated-pre-cutover-accepted','accepted','{}' FROM result_attempts WHERE id=${id}::uuid`);
      await fixture.record([id]);
      const [accepted] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, id));
      await db.update(results).set({ currentResultAttemptId: id, status: "done", source: "solved",
        cl: point.cl!, cd: point.cd!, cm: point.cm!, clCd: point.cl! / point.cd! })
        .where(eq(results.id, accepted.resultId));
      const retained = async () => (await db.execute(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(classification) AS classification,
        to_jsonb(receipt) AS receipt,to_jsonb(result) AS result FROM result_attempts raw
        JOIN result_classifications classification ON classification.result_attempt_id=raw.id
        JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        JOIN results result ON result.id=raw.result_id WHERE raw.id=${id}::uuid`))[0];
      const before = await retained();
      const [airfoil] = await db.select().from(airfoils).where(eq(airfoils.id, lease.physical.airfoilId));
      const readPublic = () => JSON.parse(execFileSync(process.execPath,
        ["--import", "tsx", "test-support/historical-cutover-public.mjs", airfoil.slug, accepted.resultId, id],
        { cwd: resolve(ROOT, "packages/db"), env: { ...process.env, DATABASE_URL: targetUrl.toString(),
          NODE_ENV: "test", LOG_LEVEL: "silent" }, timeout: 30_000, encoding: "utf8" }));
      expect(readPublic()).toMatchObject({ status: 200, cl: point.cl, cd: point.cd });
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fixture.composed.jobId, proof: executionStopProof(fixture.engineJobId) });
      await db.update(simJobs).set({ status: "done", ingestedAt: new Date() }).where(eq(simJobs.id, fixture.composed.jobId));
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({ complete: 1, gaps: 0 });
      const next = await claimProgressiveCfdBatch(db, { owner: "cutover-future-steady", leaseSeconds: 120,
        maximumUnits: 1, preferredWorkId: lease.workId, solverBudgetVersion: 2, localTimeStepVersion: 1 });
      expect(next).toHaveLength(1);
      expect(next[0].alpha).toBe(2);
      const future = await composeProgressiveCfdJob(db, next, { cpuSlots: 1, meshRecoveryVersion: 1,
        solverBudgetVersion: 2, localTimeStepVersion: 1 });
      expect(future.request.solver).toMatchObject({ flow_solver_family: "rhoSimpleFoam", force_transient: false });
      expect(await retained()).toEqual(before);
      expect(readPublic()).toMatchObject({ status: 200, cl: point.cl, cd: point.cd });
    } finally {
      await db.update(solverExecutionPools).set({ enabled: pool.enabled }).where(eq(solverExecutionPools.id, pool.id));
      await db.execute(sql`UPDATE sweeper_state SET enabled=${state.enabled} WHERE id=1`);
    }
  }, 120_000);
});

import { verifyProgressiveCheckpointAuthority } from "./progressive-checkpoint-authority-fixture";

describe("budget continuation checkpoint authority", () => {
  it.each([false, true])("keeps exact checkpoint ownership through admission, binding and start (remote source=%s)", async remote => {
    const speed = remote ? 90.763283 : 90.763281;
    const physical = { chordM: remote ? 0.763283 : 0.763281 };
    const parent = await cfdEvidenceFixture(speed, 3, [], [0], false, undefined, physical, 1);
    const diagnosis = await parent.save(20, "rans", 0, { failure_disposition: "material_domain" });
    await parent.record([diagnosis]);
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: parent.composed.jobId,
      proof: executionStopProof(parent.engineJobId) });
    await db.execute(sql`UPDATE sim_jobs SET status='failed',"ingestedAt"=clock_timestamp()
      WHERE id=${parent.composed.jobId}::uuid`);
    expect(await recordProgressiveCfdMaterialDomainRecoveryPlans(db, parent.composed.jobId)).toBe(1);
    expect(await settleProgressiveCfdExecution(db, parent.composed.jobId)).toMatchObject({ retry: 1 });
    const recovery = await claimProgressiveCfdBatch(db, { owner: "checkpoint-source-material-recovery",
      leaseSeconds: 120, solverBudgetVersion: 2, localTimeStepVersion: 1,
      preferredWorkId: parent.leases[0].workId });
    expect(recovery).toHaveLength(1);
    const source = await cfdEvidenceFixture(speed, 3, [], [0], false,
      { campaignId: parent.campaignId, leases: recovery }, physical, 1);
    await verifyProgressiveCheckpointAuthority(db, source, remote, executionStopProof);
  }, 120_000);
});

describe("exact ambiguous RANS maintenance", () => {
  const reason = "ambiguous-rans-force-generation";
  type MaintenanceRow = Record<string, any>;
  type LegacyState = "accepted" | "needs_urans" | "rejected" | "unclassified" | "superseded_by_urans";

  async function legacySource(state: LegacyState = "accepted", historyModel = false, attempts: 1 | 2 = 1) {
    let fixture = await ambiguousRansFitFixture();
    if (attempts === 2) {
      // Establish the earlier charged failure and its replacement through the
      // existing settlement/requeue/claim/composition paths, keeping their
      // actual scopes, stop fence and remaining per-case allocation intact.
      const previous = fixture.leases[0];
      await heartbeatProgressiveCfdUnit(db, previous, { attemptActiveSeconds: 120, leaseSeconds: 120 });
      await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fixture.composed.jobId,
        proof: executionStopProof(fixture.engineJobId) });
      await db.update(simJobs).set({ status: "failed", engineState: "failed", ingestedAt: new Date() })
        .where(eq(simJobs.id, fixture.composed.jobId));
      expect(await settleProgressiveCfdExecution(db, fixture.composed.jobId)).toMatchObject({ gaps: 1 });
      expect(await requeueProgressiveCompletionRetries(db, { campaignId: previous.campaignId,
        expectedCount: 1, unitIds: [previous.id] })).toEqual({ requeued: 1 });
      const next = (await claimProgressiveCfdUnit(db, { owner: "historical-precise-completion-fixture", leaseSeconds: 120,
        localTimeStepVersion: 1, preferredWorkId: previous.workId }))!;
      expect(next).toMatchObject({ id: previous.id, remainingActiveSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds - 120 });
      fixture = { ...fixture, ...await cfdEvidenceFixture(undefined, 3, [], [0, 2], false,
        { campaignId: previous.campaignId, leases: [next] }, {}, 1) };
    }
    const id = await fixture.save(60);
    const iterations = Array.from({ length: 1500 }, (_, index) => index + 1);
    const history = { iterations, cl: iterations.map(i => 0.7 + 0.001 * Math.sin(i / 20)),
      cd: iterations.map(i => 0.025 + 0.0001 * Math.cos(i / 20)), cm: iterations.map(() => -0.03),
      window: { start_iter: 200, end_iter: 1500 }, mean_stable: true };
    const payload = { aoa_deg: 0, solver_active_seconds: 60, fidelity: "rans", unsteady: false,
      converged: true, cl: 0.7, cd: 0.025, cm: -0.03, iterations: 200,
      rans_hold_certificate: { end_iteration: 1000 }, steady_history: history,
      evidence_artifacts: ["coefficient.dat", "coefficient_0.dat"].map(name => ({ kind: "force_coefficients",
        path: `a1/evidence/openfoam/postProcessing/forceCoeffs1/0/${name}` })) };
    await db.update(resultAttempts).set({ status: "done", source: "solved", validForPolar: true,
      converged: true, unsteady: false, error: null, cl: 0.7, cd: 0.025, cm: -0.03, iterations: 200,
      evidencePayload: payload }).where(eq(resultAttempts.id, id));
    if (state !== "unclassified") await db.execute(sql`INSERT INTO result_classifications
      (result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
      SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,'rans','historical-before-force-guard',
        ${state}::result_classification_state,${state === "rejected" ? sql`ARRAY[${reason}]::text[]` : sql`'{}'::text[]`}
      FROM result_attempts WHERE id=${id}::uuid`);
    await fixture.record([id]);
    const [raw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, id));
    const selected = state === "accepted" || state === "needs_urans";
    await db.update(results).set({ currentResultAttemptId: selected ? id : null, status: "done", source: "solved",
      regime: "rans", cl: 0.7, cd: 0.025, cm: -0.03, steadyHistory: history })
      .where(eq(results.id, raw.resultId!));
    if (selected) await db.execute(sql`INSERT INTO result_classifications
      (result_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
      SELECT result_id,airfoil_id,simulation_preset_revision_id,aoa_deg,'rans','historical-result-projection',
        ${state}::result_classification_state,'{}' FROM result_attempts WHERE id=${id}::uuid`);
    const lease = (await fixture.acquire())!;
    const request = fittingRequest(lease);
    if (historyModel) {
      const observation = { ...request.observations[0], coefficients: null, standard_error: null,
        statistical_certification: "informative_uncertified" };
      request.observations = [];
      request.histories = [{ observation, artifact_sha256: analysisContentHash(history), coordinate_kind: "iteration",
        coordinate: iterations, coefficients: iterations.map((_, i): ProgressiveCoefficientVector => [history.cl[i], history.cd[i], history.cm[i]]),
        informative_start: 200, correlation_time: null, correlation_evidence_id: null }];
      request.history_policy = { block_duration: 200, minimum_samples: 4, noise_floor: [0.01, 0.001, 0.002] };
    }
    // Reconstruct a real fit made before the new guard, with its exact request
    // and gateway response. The current writer correctly refuses this input.
    const response = await fitUsingPython(request);
    expect(response.estimate.contributors.some(row => row.attempt_id === id)).toBe(true);
    const modelId = analysisContentHash({ source: lease.source.signature, request, response });
    const manifest = { kind: "progressive-fit-replay-manifest-v1", ...request,
      histories: request.histories.map(({ coordinate, coefficients: _coefficients, ...item }) =>
        ({ ...item, sample_count: coordinate.length })) };
    await db.execute(sql`INSERT INTO progressive_polar_models(id,prediction_id,source_signature,request,response)
      VALUES(${modelId},${lease.predictionId},${lease.source.signature},${JSON.stringify(manifest)}::jsonb,${JSON.stringify(response)}::jsonb)`);
    await db.execute(sql`INSERT INTO progressive_polar_geometry_verifications(model_id,policy_version,source_geometry_compatible)
      VALUES(${modelId},1,true)`);
    await db.execute(sql`INSERT INTO progressive_polar_model_evidence(model_id,attempt_token,result_attempt_id)
      VALUES(${modelId},${fixture.leases[0].token}::uuid,${id}::uuid)`);
    await db.execute(sql`UPDATE progressive_polar_fit_work SET state=${state === "needs_urans" ? "pending" : "ready"},
      model_id=${state === "needs_urans" ? null : modelId},policy_refresh_model_id=${state === "needs_urans" ? modelId : null},
      policy_refresh_policy_id=${state === "needs_urans" ? "historical-refresh" : null},lease_token=NULL,lease_owner=NULL,lease_until=NULL
      WHERE prediction_id=${lease.predictionId}`);
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: fixture.composed.jobId,
      proof: executionStopProof(fixture.engineJobId) });
    await db.execute(sql`UPDATE sim_jobs SET status='done',engine_state='completed',"ingestedAt"=clock_timestamp(),
      ingest_lease_token=NULL,ingest_lease_expires_at=NULL WHERE id=${fixture.composed.jobId}::uuid`);
    // Preserve the historical completion as incident input; invoking the new
    // settlement gate here would already diagnose the ambiguity.
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='complete',finished_at=clock_timestamp()
      WHERE token=${fixture.leases[0].token}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state=${state === "needs_urans" ? "gap" : "complete"},error=NULL,
      lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${fixture.leases[0].id}::uuid`);
    await db.execute(sql`UPDATE progressive_work SET state='complete',completed_at=clock_timestamp()
      WHERE id=${fixture.leases[0].workId}::uuid`);
    const selection = { scope: "hub" as const, attempts: [{ resultAttemptId: id, resultId: raw.resultId!,
      simJobId: fixture.composed.jobId, evidenceSignature: analysisContentHash(payload) }] };
    return { fixture, id, resultId: raw.resultId!, payload, history, modelId, selection };
  }

  async function withdrawnRetrySource(attempts: 1 | 2 = 1) {
    const source = await legacySource("accepted", false, attempts);
    const lease = source.fixture.leases[0];
    // Reuse the suite's generation-pinned archive fixture and registration
    // path. These isolated archive identities never refer to live storage.
    const [raw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, source.id));
    const digest = analysisContentHash({ attempt: source.id, kind: "retry-archive-fixture" });
    const identity = { bucket: "isolated-ambiguous-rans-retry", objectKey: `evidence/${digest}.tar.zst`, generation: "1",
      storedSha256: digest, storedByteSize: 500, tarSha256: analysisContentHash({ tar: digest }), tarByteSize: 1500,
      crc32c: "ImIEBA==", manifestSha256: progressiveArchiveManifestSha256,
      manifestByteSize: progressiveArchiveManifestBytes.byteLength, zstdLevel: 3, bundledFileCount: 1, verifiedAt: new Date() };
    const owner = { resultId: source.resultId, resultAttemptId: source.id, airfoilId: raw.airfoilId, simJobId: raw.simJobId,
      engineJobId: raw.engineJobId, engineCaseSlug: raw.engineCaseSlug, methodKey: raw.methodKey,
      solverImplementationId: raw.solverImplementationId, solverRuntimeBuildId: raw.solverRuntimeBuildId, aoaDeg: raw.aoaDeg };
    const [bundle] = await db.insert(solverEvidenceArtifacts).values({ ...owner, kind: "engine_bundle",
      storageKey: identity.objectKey, mimeType: "application/zstd", sha256: digest, byteSize: 500,
      metadata: { bundledFileCount: 1 } }).returning();
    const [manifestArtifact] = await db.insert(solverEvidenceArtifacts).values({ ...owner, kind: "manifest",
      storageKey: `${identity.objectKey}.manifest`, mimeType: "application/json", sha256: identity.manifestSha256,
      byteSize: identity.manifestByteSize }).returning();
    const archive = await registerVerifiedBrokeredEvidenceArchive(db, { resultId: source.resultId, resultAttemptId: source.id,
      sourceArtifactId: bundle.id, manifestArtifactId: manifestArtifact.id, evidenceBase: "isolated-case", identity,
      memberSet: progressiveArchiveMembers });
    const { recoverAmbiguousRansForceGenerations: withdraw } = await import("../src/recover-ambiguous-rans-force-generations");
    const withdrawal = (await withdraw(db, source.selection)).manifest;
    await withdraw(db, source.selection, { apply: true, manifest: withdrawal });
    const correctedEngines = [
      { host: "hub-fixture", solverId: null, buildId: "corrected-rans-hub-fixture", applicationSourceSha256: analysisContentHash("corrected hub fixture") },
      { host: "worker-fixture", solverId: randomUUID(), buildId: "corrected-rans-worker-fixture", applicationSourceSha256: analysisContentHash("corrected worker fixture") },
    ];
    // Read the actual current plan, rather than inventing a second fixture
    // identity independently of the sealed execution's setup.
    const [campaign] = await db.execute(sql`SELECT current_plan_revision_id FROM sim_campaigns WHERE id=${lease.campaignId}::uuid`);
    const selection: AmbiguousRansRetrySelection = { campaignId: lease.campaignId, epochId: lease.epochId,
      generationId: lease.generationId, planRevisionId: String(campaign.current_plan_revision_id), correctedEngines, withdrawal,
      units: [{ unitId: lease.id, attemptToken: lease.token, resultAttemptId: source.id }] };
    const verification = (): CorrectedRansEngineVerification => ({ kind: "operator-verified-corrected-rans-engines-v1",
      operator: "isolated-parent-operator", checkedAt: new Date().toISOString(), evidenceRef: "fixture:both-engine-workers",
      evidenceSha256: analysisContentHash(correctedEngines), engines: correctedEngines });
    const immutable = () => db.execute<MaintenanceRow>(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt,
      to_jsonb(attempt) AS attempt,to_jsonb(job) AS job,to_jsonb(quality) AS quality,to_jsonb(archive) AS archive,
      unit.active_seconds,unit.active_budget_seconds,unit.attempts,unit.recipe,unit.policy_version
      FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
      JOIN progressive_cfd_attempts attempt ON attempt.token=receipt.attempt_token
      JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id JOIN sim_jobs job ON job.id=attempt.sim_job_id
      JOIN result_classifications quality ON quality.result_attempt_id=raw.id
      JOIN solver_evidence_archives archive ON archive.result_attempt_id=raw.id AND archive.state='current'
      WHERE raw.id=${source.id}::uuid`);
    const mutable = () => db.execute<MaintenanceRow>(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(work) AS work,
      (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.started_at,a.token) FROM progressive_cfd_attempts a WHERE a.unit_id=unit.id) AS attempts
      FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id WHERE unit.id=${lease.id}::uuid`);
    return { ...source, lease, retrySelection: selection, verification, immutable, mutable, archiveId: archive.archiveId };
  }

  it.each([1, 2] as const)("admits exactly one reviewed withdrawn RANS retry through the normal claim with %s historical attempts", async attempts => {
    const source = await withdrawnRetrySource(attempts);
    const { retrySelection: selection, lease } = source;
    const before = await source.immutable(), beforeMutable = await source.mutable();
    const siblings = () => db.execute(sql`SELECT to_jsonb(unit) AS unit FROM progressive_cfd_units unit
      WHERE work_id=${lease.workId}::uuid AND id<>${lease.id}::uuid ORDER BY id`);
    const siblingBefore = await siblings();
    const preview = await retryWithdrawnAmbiguousRans(db, selection);
    expect(preview.applied).toBe(false);
    expect(preview.manifest.plan).toEqual([expect.objectContaining({ unitId: lease.id, attemptToken: lease.token,
      resultAttemptId: source.id, attempts, activeSeconds: attempts === 1 ? 60 : 180,
      remainingActiveSeconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds - (attempts === 1 ? 60 : 180) })]);
    expect(await source.mutable()).toEqual(beforeMutable);
    expect(await source.immutable()).toEqual(before);
    await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true })).rejects.toThrow("reviewed");
    await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest })).rejects.toThrow("BOTH hosts");
    const apply = () => retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest,
      engineVerification: source.verification() });
    expect(await apply()).toMatchObject({ applied: true, unchanged: false });
    expect(await source.immutable()).toEqual(before);
    const admitted = await source.mutable();
    expect(admitted[0]).toMatchObject({ unit: { state: "pending", error: "precise evidence remains unresolved", attempts },
      work: { state: "pending", completed_at: null } });
    expect(await apply()).toMatchObject({ applied: true, unchanged: true });
    expect(await source.mutable()).toEqual(admitted);
    expect(await siblings()).toEqual(siblingBefore);
    const retry = (await claimProgressiveCfdUnit(db, { owner: "normal-withdrawn-rans-retry", leaseSeconds: 120,
      localTimeStepVersion: 1, preferredWorkId: lease.workId }))!;
    expect(retry).toMatchObject({ id: lease.id, stage: 3, alpha: 0,
      remainingActiveSeconds: preview.manifest.plan[0].remainingActiveSeconds });
    expect(retry.token).not.toBe(lease.token);
    expect(analysisContentHash(retry.recipe)).toBe(preview.manifest.plan[0].recipeSignature);
    const next = await cfdEvidenceFixture(undefined, 3, [], [0, 2], false,
      { campaignId: lease.campaignId, leases: [retry] }, {}, 1);
    expect(next.composed.jobId).not.toBe(source.fixture.composed.jobId);
    expect(await db.execute(sql`SELECT outcome,sim_job_id FROM progressive_cfd_attempts WHERE token=${retry.token}::uuid`))
      .toEqual([{ outcome: "running", sim_job_id: next.composed.jobId }]);
    expect((await source.mutable())[0].unit).toMatchObject({ attempts: attempts + 1,
      active_seconds: attempts === 1 ? 60 : 180, active_budget_seconds: PROGRESSIVE_COMPUTE_POLICY.preciseInitialActiveSeconds });
    await expect(apply()).rejects.toBeInstanceOf(AmbiguousRansRetryRefused);
    await expect(retryWithdrawnAmbiguousRans(db, selection)).rejects.toBeInstanceOf(AmbiguousRansRetryRefused);
    expect(await settleProgressiveCfdExecution(db, source.fixture.composed.jobId)).toMatchObject({ complete: 0 });
    expect(await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${source.resultId}::uuid`))
      .toEqual([{ current_result_attempt_id: null }]);
    const fit = (await source.fixture.acquire())!;
    const request = buildProgressiveFitRequest(fit);
    expect(request.observations.find(row => row.attempt_id === source.id)).toMatchObject({ eligible: false,
      exclusion_reason: reason, coefficients: null });
    const response = await fitUsingPython(request);
    expect(response.estimate.contributors.some(row => row.attempt_id === source.id)).toBe(false);
    await storeProgressivePolarFit(db, fit, request, response);
    expect((await publicProgressivePolars(db, originalId, lease.revisionId))
      .flatMap(curve => curve.explanation.contributors ?? []).some(row => row.attemptId === source.id)).toBe(false);
    const [retained] = await source.immutable();
    expect({ ...retained, attempts: before[0].attempts }).toEqual(before[0]);
  }, 120_000);

  it("refuses stale or edited retry reviews and corrected-engine attestations without changing any history", async () => {
    const source = await withdrawnRetrySource();
    const selection = source.retrySelection;
    const preview = await retryWithdrawnAmbiguousRans(db, selection);
    const before = await source.mutable(), immutable = await source.immutable();
    const edited = structuredClone(preview.manifest);
    edited.plan[0].remainingActiveSeconds += 1;
    await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: edited,
      engineVerification: source.verification() })).rejects.toThrow("manifest changed");
    for (const invalid of [
      { ...source.verification(), checkedAt: new Date(Date.now() - 16 * 60_000).toISOString() },
      { ...source.verification(), checkedAt: new Date(Date.now() + 60_000).toISOString() },
      { ...source.verification(), engines: source.verification().engines.slice(0, 1) },
      { ...source.verification(), engines: source.verification().engines.map((engine, index) => index ? engine : { ...engine, buildId: "changed-engine-build" }) },
      { ...source.verification(), engines: source.verification().engines.map((engine, index) => index ? engine : { ...engine, applicationSourceSha256: "f".repeat(64) }) },
    ]) await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest,
      engineVerification: invalid })).rejects.toBeInstanceOf(AmbiguousRansRetryRefused);
    await db.execute(sql`UPDATE progressive_cfd_units SET reason=reason||' changed after review' WHERE id=${source.lease.id}::uuid`);
    const changed = await source.mutable();
    await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest,
      engineVerification: source.verification() })).rejects.toThrow("preview again");
    expect(await source.mutable()).toEqual(changed);
    expect(await source.immutable()).toEqual(immutable);
    expect(before[0].attempts).toEqual(changed[0].attempts);
  }, 120_000);

  it("refuses non-withdrawn, superseded, reviewed, reserved, obsolete or exhausted retry sources atomically", async () => {
    const source = await withdrawnRetrySource();
    const { lease } = source, selection = source.retrySelection;
    const preview = await retryWithdrawnAmbiguousRans(db, selection);
    const [classification] = await db.execute<MaintenanceRow>(sql`SELECT * FROM result_classifications WHERE result_attempt_id=${source.id}::uuid`);
    const [manifestRow] = await db.execute<MaintenanceRow>(sql`SELECT to_jsonb(member) AS member FROM solver_evidence_artifact_members member
      WHERE archive_id=${source.archiveId}::uuid AND member_path='evidence_manifest.json'`);
    const manifestMember = manifestRow.member;
    const reviewId = randomUUID(), repairId = randomUUID(), laterToken = randomUUID(), newerRawId = randomUUID();
    const guards: Array<{ name: string; change: SQL; restore: SQL }> = [
      { name: "already pending", change: sql`UPDATE progressive_cfd_units SET state='pending' WHERE id=${lease.id}::uuid`,
        restore: sql`UPDATE progressive_cfd_units SET state='gap' WHERE id=${lease.id}::uuid` },
      { name: "previously failed", change: sql`UPDATE progressive_cfd_attempts SET outcome='failed' WHERE token=${lease.token}::uuid`,
        restore: sql`UPDATE progressive_cfd_attempts SET outcome='complete' WHERE token=${lease.token}::uuid` },
      { name: "attempt ceiling", change: sql`UPDATE progressive_cfd_units SET attempts=3 WHERE id=${lease.id}::uuid`,
        restore: sql`UPDATE progressive_cfd_units SET attempts=1 WHERE id=${lease.id}::uuid` },
      { name: "active-time ceiling", change: sql`UPDATE progressive_cfd_units SET active_seconds=active_budget_seconds WHERE id=${lease.id}::uuid`,
        restore: sql`UPDATE progressive_cfd_units SET active_seconds=60 WHERE id=${lease.id}::uuid` },
      { name: "pointer", change: sql`UPDATE results SET current_result_attempt_id=${source.id}::uuid WHERE id=${source.resultId}::uuid`,
        restore: sql`UPDATE results SET current_result_attempt_id=NULL WHERE id=${source.resultId}::uuid` },
      { name: "conflicting owner", change: sql`UPDATE progressive_cfd_units SET state='leased',lease_token=${lease.token}::uuid,
          lease_owner='conflicting-fixture-owner',lease_until=clock_timestamp()+interval '1 minute' WHERE id=${lease.id}::uuid`,
        restore: sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL WHERE id=${lease.id}::uuid` },
      { name: "live engine", change: sql`UPDATE sim_jobs SET status='running',engine_state='running' WHERE id=${source.fixture.composed.jobId}::uuid`,
        restore: sql`UPDATE sim_jobs SET status='done',engine_state='completed' WHERE id=${source.fixture.composed.jobId}::uuid` },
      { name: "paused campaign", change: sql`UPDATE sim_campaigns SET status='paused' WHERE id=${lease.campaignId}::uuid`,
        restore: sql`UPDATE sim_campaigns SET status='active' WHERE id=${lease.campaignId}::uuid` },
      { name: "inactive generation", change: sql`UPDATE progressive_generations SET status='attention' WHERE id=${lease.generationId}::uuid`,
        restore: sql`UPDATE progressive_generations SET status='active' WHERE id=${lease.generationId}::uuid` },
      { name: "wrong band", change: sql`UPDATE progressive_generation_cohorts SET stage=1 WHERE generation_id=${lease.generationId}::uuid`,
        restore: sql`UPDATE progressive_generation_cohorts SET stage=3 WHERE generation_id=${lease.generationId}::uuid` },
      { name: "provisional", change: sql`UPDATE result_classifications SET state='needs_urans' WHERE result_attempt_id=${source.id}::uuid`,
        restore: sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${source.id}::uuid` },
      { name: "superseded URANS", change: sql`UPDATE result_classifications SET state='superseded_by_urans' WHERE result_attempt_id=${source.id}::uuid`,
        restore: sql`UPDATE result_classifications SET state='rejected' WHERE result_attempt_id=${source.id}::uuid` },
      { name: "unclassified", change: sql`DELETE FROM result_classifications WHERE result_attempt_id=${source.id}::uuid`,
        restore: sql`INSERT INTO result_classifications SELECT * FROM jsonb_populate_record(NULL::result_classifications,${JSON.stringify(classification)}::jsonb)` },
      { name: "different rejection", change: sql`UPDATE result_classifications SET reasons=ARRAY['different rejection'] WHERE result_attempt_id=${source.id}::uuid`,
        restore: sql`UPDATE result_classifications SET reasons=ARRAY[${reason}] WHERE result_attempt_id=${source.id}::uuid` },
      { name: "manual review", change: sql`INSERT INTO result_review_verdicts(id,result_id,verdict,reviewer)
          VALUES(${reviewId}::uuid,${source.resultId}::uuid,'waive','isolated reviewer')`,
        restore: sql`DELETE FROM result_review_verdicts WHERE id=${reviewId}::uuid` },
      { name: "unsettled media", change: sql`INSERT INTO result_media_repairs(id,result_id,result_attempt_id,evidence_signature)
          VALUES(${repairId}::uuid,${source.resultId}::uuid,${source.id}::uuid,${analysisContentHash("unsettled media fixture")})`,
        restore: sql`DELETE FROM result_media_repairs WHERE id=${repairId}::uuid` },
      { name: "unfinished media publication", change: sql`INSERT INTO result_media_repairs(id,result_id,result_attempt_id,
          evidence_signature,state,completed_at) VALUES(${repairId}::uuid,${source.resultId}::uuid,${source.id}::uuid,
          ${analysisContentHash("unsettled media fixture")},'done',clock_timestamp())`,
        restore: sql`DELETE FROM result_media_repairs WHERE id=${repairId}::uuid` },
      { name: "missing archived manifest", change: sql`DELETE FROM solver_evidence_artifact_members
          WHERE archive_id=${source.archiveId}::uuid AND member_path='evidence_manifest.json'`,
        restore: sql`INSERT INTO solver_evidence_artifact_members SELECT * FROM jsonb_populate_record(
          NULL::solver_evidence_artifact_members,${JSON.stringify(manifestMember)}::jsonb)` },
      { name: "newer raw evidence", change: sql`INSERT INTO result_attempts(id,result_id,airfoil_id,bc_id,
          simulation_preset_revision_id,sim_job_id,engine_job_id,aoa_deg,regime,status,source,unsteady,evidence_payload)
          SELECT ${newerRawId}::uuid,result_id,airfoil_id,bc_id,simulation_preset_revision_id,sim_job_id,engine_job_id,
            aoa_deg,'urans','failed','solved',true,${JSON.stringify(periodicPoint(0, 70, true))}::jsonb
          FROM result_attempts WHERE id=${source.id}::uuid`,
        restore: sql`DELETE FROM result_attempts WHERE id=${newerRawId}::uuid` },
      { name: "newer attempt", change: sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,lease_until,outcome,finished_at)
          VALUES(${laterToken}::uuid,${lease.id}::uuid,'later-attempt-fixture',clock_timestamp(),'cancelled',clock_timestamp())`,
        restore: sql`DELETE FROM progressive_cfd_attempts WHERE token=${laterToken}::uuid` },
    ];
    for (const guard of guards) {
      await db.execute(guard.change);
      try {
        const before = await source.mutable();
        await expect(retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest,
          engineVerification: source.verification() }), guard.name).rejects.toBeInstanceOf(AmbiguousRansRetryRefused);
        expect(await source.mutable(), guard.name).toEqual(before);
      } finally {
        await db.execute(guard.restore);
      }
    }
    // A provisional/unclassified original plan is never an admission, even
    // if containment later gave it the same rejected classification.
    for (const state of ["needs_urans", "unclassified", "superseded_by_urans"] as const) {
      const edited = structuredClone(selection);
      edited.withdrawal.plan[0].classificationBefore = state === "unclassified" ? null : state;
      const { signature: _signature, ...unsigned } = edited.withdrawal;
      edited.withdrawal.signature = analysisContentHash(unsigned);
      await expect(retryWithdrawnAmbiguousRans(db, edited)).rejects.toThrow("previously accepted");
    }
    // All rejected mutations were restored; the original reviewed request
    // still applies once and only once through the same gate.
    expect(await retryWithdrawnAmbiguousRans(db, selection, { apply: true, manifest: preview.manifest,
      engineVerification: source.verification() })).toMatchObject({ applied: true, unchanged: false });
  }, 120_000);

  it.each(["accepted", "needs_urans", "rejected", "unclassified", "superseded_by_urans"] as const)(
    "withdraws ambiguous RANS force generations from exact classifications and live fits (%s)", async state => {
      const { recoverAmbiguousRansForceGenerations: recover } = await import("../src/recover-ambiguous-rans-force-generations");
      const source = await legacySource(state, state === "unclassified");
      const { fixture, id, resultId, modelId, selection } = source;
      let replacement: string | null = null;
      if (state === "superseded_by_urans") {
        replacement = await fixture.save(70, "urans", 0, { ...periodicPoint(0, 70, true) });
        await db.update(resultAttempts).set({ status: "done", source: "solved", regime: "urans", validForPolar: true,
          unsteady: true, converged: true, error: null }).where(eq(resultAttempts.id, replacement));
        await db.execute(sql`INSERT INTO result_classifications
          (result_attempt_id,airfoil_id,simulation_preset_revision_id,aoa_deg,regime,classifier_version,state,reasons)
          SELECT id,airfoil_id,simulation_preset_revision_id,aoa_deg,'urans','newer-accepted-generation','accepted','{}'
          FROM result_attempts WHERE id=${replacement}::uuid`);
        await db.update(results).set({ currentResultAttemptId: replacement, regime: "urans" }).where(eq(results.id, resultId));
      }
      const cached: { revision: string; compatibility: string } | null = state === "accepted"
        ? { revision: randomUUID(), compatibility: randomUUID() } : null;
      if (cached) {
        const { POLAR_COMPATIBILITY_VERSION, resolveRevisionMethodCompatibilityHash } = await import("../src/polar-compatibility-cache");
        const [raw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, id));
        const hash = (await resolveRevisionMethodCompatibilityHash(db, raw.simulationPresetRevisionId!))!;
        expect(hash).toMatch(/^[a-f0-9]{64}$/);
        await db.execute(sql`INSERT INTO polar_fit_sets(id,airfoil_id,simulation_preset_revision_id,fit_version,
          evidence_signature,status,accepted_point_count,is_current) VALUES(${cached.revision}::uuid,
          ${raw.airfoilId}::uuid,${raw.simulationPresetRevisionId}::uuid,'historical-before-force-guard',
          ${selection.attempts[0].evidenceSignature},'final',1,true)`);
        await db.execute(sql`INSERT INTO polar_fit_points(fit_set_id,aoa_deg,cl,cd,cm,cl_cd)
          VALUES(${cached.revision}::uuid,0,${raw.cl},${raw.cd},${raw.cm},${Number(raw.cl) / Number(raw.cd)})`);
        await db.execute(sql`INSERT INTO polar_compatibility_fit_sets(id,airfoil_id,compatibility_version,compatibility_hash,
          fit_version,evidence_signature,status,accepted_point_count,is_current) VALUES(${cached.compatibility}::uuid,
          ${raw.airfoilId}::uuid,${POLAR_COMPATIBILITY_VERSION},${hash},'historical-before-force-guard',
          ${selection.attempts[0].evidenceSignature},'final',1,true)`);
        await db.execute(sql`INSERT INTO polar_compatibility_fit_members(fit_set_id,result_id,simulation_preset_revision_id,
          aoa_deg,role,selection_rank,selection_reason,classification_state,classification_region,classification_reasons,
          classification_confidence,fidelity,regime,cl,cd,cm,cl_cd,stalled,unsteady,converged,result_updated_at)
          SELECT ${cached.compatibility}::uuid,r.id,r.simulation_preset_revision_id,0,'selected',0,'historical accepted attempt',
            'accepted','unknown','{}',1,'rans','rans',r.cl,r.cd,r.cm,r.cl/r.cd,false,false,true,r."updatedAt"
          FROM results r WHERE r.id=${resultId}::uuid`);
        await db.execute(sql`UPDATE progressive_generations SET status='complete',completed_at=clock_timestamp()
          WHERE id=${fixture.leases[0].generationId}::uuid`);
        await db.execute(sql`UPDATE sim_campaigns SET status='completed',"completedAt"=clock_timestamp()
          WHERE id=${fixture.campaignId}::uuid`);
      }
      const immutable = () => db.execute<MaintenanceRow>(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(receipt) AS receipt,
        to_jsonb(attempt) AS execution_attempt,unit.active_seconds,unit.active_budget_seconds,unit.attempts,
        to_jsonb(model) AS model,to_jsonb(member) AS membership,to_jsonb(job) AS job
        FROM result_attempts raw JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        JOIN progressive_cfd_attempts attempt ON attempt.token=receipt.attempt_token
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_polar_model_evidence member ON member.result_attempt_id=raw.id AND member.model_id=${modelId}
        JOIN progressive_polar_models model ON model.id=member.model_id JOIN sim_jobs job ON job.id=raw.sim_job_id
        WHERE raw.id=${id}::uuid`);
      const derived = () => db.execute<MaintenanceRow>(sql`SELECT to_jsonb(cell) AS cell,
        (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM result_classifications c WHERE c.result_attempt_id=${id}::uuid OR c.result_id=cell.id) AS classifications,
        (SELECT to_jsonb(fit) FROM progressive_polar_fit_work fit WHERE fit.prediction_id=${fixture.predictionId}) AS fit,
        (SELECT to_jsonb(unit) FROM progressive_cfd_units unit WHERE unit.id=${fixture.leases[0].id}::uuid) AS unit
        FROM results cell WHERE cell.id=${resultId}::uuid`);
      const before = await immutable(), beforeDerived = await derived();
      const newer = replacement ? await db.execute(sql`SELECT to_jsonb(a) AS raw,to_jsonb(c) AS quality FROM result_attempts a
        JOIN result_classifications c ON c.result_attempt_id=a.id WHERE a.id=${replacement}::uuid`) : [];
      const preview = await recover(db, selection);
      expect(preview.applied).toBe(false);
      expect(await immutable()).toEqual(before);
      expect(await derived()).toEqual(beforeDerived);
      expect(preview.manifest.plan[0]).toMatchObject({ resultAttemptId: id,
        rejectAttempt: state !== "rejected", clearCurrentPointer: state === "accepted" || state === "needs_urans",
        gapUnitId: state !== "needs_urans" && state !== "superseded_by_urans" ? fixture.leases[0].id : null,
        progressiveFits: [expect.objectContaining({ predictionId: fixture.predictionId,
          via: state === "rejected" ? "model-contributor" : "classification-trigger" })] });
      if (cached) expect(preview.manifest.plan[0]).toMatchObject({ retirePolarFitIds: [cached.revision],
        retireCompatibilityFitIds: [cached.compatibility], gapWorkId: fixture.leases[0].workId,
        attentionGenerationId: fixture.leases[0].generationId, attentionCampaignId: fixture.campaignId });
      await expect(recover(db, selection, { apply: true })).rejects.toThrow("reviewed");
      expect(await recover(db, selection, { apply: true, manifest: preview.manifest })).toMatchObject({ applied: true, unchanged: false });
      expect(await immutable()).toEqual(before);
      expect(await db.execute(sql`SELECT state,reasons FROM result_classifications WHERE result_attempt_id=${id}::uuid`))
        .toEqual([{ state: "rejected", reasons: [reason] }]);
      const [after] = await derived();
      expect(after.cell.current_result_attempt_id).toBe(replacement);
      expect(after.fit).toMatchObject({ state: "pending", model_id: null, policy_refresh_model_id: null });
      expect(Number(after.fit.source_version)).toBeGreaterThan(Number(beforeDerived[0].fit.source_version));
      expect(after.unit.state).toBe(state === "superseded_by_urans" ? "complete" : "gap");
      if (cached) {
        expect(await db.execute(sql`SELECT is_current FROM polar_fit_sets WHERE id=${cached.revision}::uuid`))
          .toEqual([{ is_current: false }]);
        expect(await db.execute(sql`SELECT is_current FROM polar_compatibility_fit_sets WHERE id=${cached.compatibility}::uuid`))
          .toEqual([{ is_current: false }]);
        expect(await db.execute(sql`SELECT cl,cd,cm FROM polar_fit_points WHERE fit_set_id=${cached.revision}::uuid`))
          .toEqual([{ cl: 0.7, cd: 0.025, cm: -0.03 }]);
        expect(await db.execute(sql`SELECT role FROM polar_compatibility_fit_members WHERE fit_set_id=${cached.compatibility}::uuid`))
          .toEqual([{ role: "selected" }]);
        expect(await db.execute(sql`SELECT status,completed_at FROM progressive_generations WHERE id=${fixture.leases[0].generationId}::uuid`))
          .toEqual([{ status: "attention", completed_at: null }]);
        expect(await db.execute(sql`SELECT status,"completedAt" FROM sim_campaigns WHERE id=${fixture.campaignId}::uuid`))
          .toEqual([{ status: "attention", completedAt: null }]);
      }
      if (replacement) expect(await db.execute(sql`SELECT to_jsonb(a) AS raw,to_jsonb(c) AS quality FROM result_attempts a
        JOIN result_classifications c ON c.result_attempt_id=a.id WHERE a.id=${replacement}::uuid`)).toEqual(newer);
      const stable = await derived();
      expect(await recover(db, selection, { apply: true, manifest: preview.manifest })).toMatchObject({ unchanged: true });
      expect(await derived()).toEqual(stable);
      // Refit through the normal guarded writer, retain excluded membership,
      // and prove a later maintenance replay cannot invalidate the safe fit.
      const lease = (await fixture.acquire())!;
      const request = buildProgressiveFitRequest(lease);
      const response = await fitUsingPython(request);
      expect(response.estimate.contributors.some(row => row.attempt_id === id)).toBe(false);
      const corrected = await storeProgressivePolarFit(db, lease, request, response);
      const curves = await publicProgressivePolars(db, originalId, fixture.leases[0].revisionId);
      expect(curves.flatMap(curve => curve.explanation.contributors ?? []).some(row => row.attemptId === id)).toBe(false);
      expect(await recover(db, selection, { apply: true, manifest: preview.manifest })).toMatchObject({ unchanged: true });
      expect(await db.execute(sql`SELECT model_id FROM progressive_polar_fit_work WHERE prediction_id=${fixture.predictionId}`))
        .toEqual([{ model_id: corrected }]);
      expect(await immutable()).toEqual(before);
    }, 120_000);

  it("withdraws ambiguous RANS force generations after history shortening while preserving the original archive and proof", async () => {
    const { recoverAmbiguousRansForceGenerations: recover } = await import("../src/recover-ambiguous-rans-force-generations");
    const { archiveAttemptEvidence } = await import("../../../apps/sweeper/src/attempt-evidence-service");
    const { AttemptEvidenceStore } = await import("../../../apps/sweeper/src/attempt-evidence-store");
    const { SettlementGcs } = await import("../../../apps/sweeper/test-support/attempt-settlement-fixture");
    const { configuredAttemptEvidenceSettlementDependencies, settleAttemptEvidenceHistory } =
      await import("../../../apps/sweeper/src/attempt-evidence-settlement");
    const { setAttemptEvidenceStoragePolicy } = await import("../src/attempt-evidence-projection");
    const { env } = await import("../../../apps/api/src/env");
    const source = await legacySource("accepted", true);
    const memory = new SettlementGcs();
    const store = new AttemptEvidenceStore(memory as unknown as ConstructorParameters<typeof AttemptEvidenceStore>[0]);
    const realRead = store.read.bind(store);
    const read = vi.spyOn(AttemptEvidenceStore.prototype, "read").mockImplementation(realRead);
    const savedBucket = env.evidenceBucket;
    vi.stubEnv("AIRFOILFOAM_DEPLOYMENT_ROLE", "hub");
    vi.stubEnv("AIRFOILFOAM_EVIDENCE_BUCKET", "fixture");
    env.evidenceBucket = "fixture";
    try {
      await setAttemptEvidenceStoragePolicy(db, { enabled: true, consumerContractVersion: 1, receiptBearing: true });
      const { archive } = await archiveAttemptEvidence(db, store, { attemptId: source.id, bucket: "fixture", sourceInstance: "fixture" });
      await settleAttemptEvidenceHistory(db, { ...(await configuredAttemptEvidenceSettlementDependencies(db)), store },
        { attemptId: source.id, archiveId: archive.id });
      const retained = () => db.execute<MaintenanceRow>(sql`SELECT to_jsonb(raw) AS raw,to_jsonb(archive) AS archive,
        to_jsonb(event) AS event,to_jsonb(projection) AS projection,to_jsonb(receipt) AS receipt
        FROM result_attempts raw JOIN attempt_evidence_archives archive ON archive.id=raw.evidence_archive_id
        JOIN attempt_evidence_storage_events event ON event.id=raw.evidence_storage_event_id
        JOIN attempt_evidence_history_projections projection ON projection.archive_id=archive.id
          AND projection.result_attempt_id=raw.id JOIN progressive_cfd_evidence receipt ON receipt.result_attempt_id=raw.id
        WHERE raw.id=${source.id}::uuid`);
      const before = await retained();
      expect(before).toHaveLength(1);
      expect(before[0].raw.evidence_payload.evidence_artifacts).toEqual(source.payload.evidence_artifacts);
      expect(before[0].raw.evidence_payload.steady_history).not.toHaveProperty("iterations");
      const preview = await recover(db, source.selection);
      expect(preview.manifest.plan[0]).toMatchObject({ clearCurrentPointer: true, gapUnitId: source.fixture.leases[0].id });
      await recover(db, source.selection, { apply: true, manifest: preview.manifest });
      expect(await retained()).toEqual(before);
      expect((await store.read(archive)).payloadText).toContain("coefficient_0.dat");
      expect(await recover(db, source.selection, { apply: true, manifest: preview.manifest })).toMatchObject({ unchanged: true });
    } finally {
      read.mockRestore();
      env.evidenceBucket = savedBucket;
      vi.unstubAllEnvs();
    }
  }, 120_000);

  it("withdraws ambiguous RANS force generations only from an unchanged reviewed plan and refuses live, modified or resolved sources", async () => {
    const { recoverAmbiguousRansForceGenerations: recover } = await import("../src/recover-ambiguous-rans-force-generations");
    const source = await legacySource();
    const preview = await recover(db, source.selection);
    const raw = () => db.execute(sql`SELECT to_jsonb(a) AS attempt,to_jsonb(r) AS result FROM result_attempts a
      JOIN results r ON r.id=a.result_id WHERE a.id=${source.id}::uuid`);
    const before = await raw();
    const edited = structuredClone(preview.manifest);
    edited.plan[0].clearCurrentPointer = false;
    await expect(recover(db, source.selection, { apply: true, manifest: edited })).rejects.toThrow("manifest changed");
    await db.execute(sql`UPDATE progressive_polar_fit_work SET error='state changed after review'
      WHERE prediction_id=${source.fixture.predictionId}`);
    await expect(recover(db, source.selection, { apply: true, manifest: preview.manifest })).rejects.toThrow("preview again");
    expect(await raw()).toEqual(before);
    await expect(recover(db, { ...source.selection, attempts: [{ ...source.selection.attempts[0], evidenceSignature: "0".repeat(64) }] }))
      .rejects.toThrow("original evidence changed");
    await expect(recover(db, { ...source.selection, attempts: [{ ...source.selection.attempts[0], simJobId: randomUUID() }] }))
      .rejects.toThrow("owner");
    await db.update(simJobs).set({ status: "running", engineState: "running" }).where(eq(simJobs.id, source.fixture.composed.jobId));
    await expect(recover(db, source.selection)).rejects.toThrow("terminal");
    await db.update(simJobs).set({ status: "done", engineState: "completed" }).where(eq(simJobs.id, source.fixture.composed.jobId));
    await expect(recover(db, { ...source.selection, scope: "hz" })).rejects.toThrow("HZ mirror");
    // A competing old segment is resolved by a later clean segment. Build a
    // separate exact receipt, rather than modifying the original incident.
    const valid = await ambiguousRansFitFixture();
    const payload = { ...source.payload, evidence_artifacts: [...source.payload.evidence_artifacts,
      { kind: "force_coefficients", path: "a1/evidence/openfoam/postProcessing/forceCoeffs1/800/coefficient.dat" }] };
    const validId = await valid.save(60, "rans", 0);
    await db.update(resultAttempts).set({ evidencePayload: payload }).where(eq(resultAttempts.id, validId));
    await valid.record([validId]);
    await acknowledgeProgressiveCfdExecutionStop(db, { simJobId: valid.composed.jobId, proof: executionStopProof(valid.engineJobId) });
    await db.update(simJobs).set({ status: "done", engineState: "completed", ingestedAt: new Date() }).where(eq(simJobs.id, valid.composed.jobId));
    const [validRaw] = await db.select().from(resultAttempts).where(eq(resultAttempts.id, validId));
    await expect(recover(db, { scope: "hub", attempts: [{ resultAttemptId: validId, resultId: validRaw.resultId!,
      simJobId: valid.composed.jobId, evidenceSignature: analysisContentHash(payload) }] })).rejects.toThrow("newest force segment");
    expect(await raw()).toEqual(before);
    const childId = randomUUID();
    try {
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,parent_job_id,airfoil_id,bc_ids,
        simulation_preset_revision_id,reference_chord_m,status,engine_state)
        SELECT ${childId}::uuid,${childId},id,airfoil_id,bc_ids,simulation_preset_revision_id,
          reference_chord_m,'running','running' FROM sim_jobs WHERE id=${source.fixture.composed.jobId}::uuid`);
      const child = () => db.execute(sql`SELECT to_jsonb(job) AS job FROM sim_jobs job WHERE id=${childId}::uuid`);
      const activeBefore = await child();
      const containment = await recover(db, source.selection);
      expect(containment.manifest.plan[0]).toMatchObject({ clearCurrentPointer: true, gapUnitId: null,
        unitRepair: "unit retained; dependent execution or delivery owns separate work" });
      await recover(db, source.selection, { apply: true, manifest: containment.manifest });
      expect(await child()).toEqual(activeBefore);
      expect(await db.execute(sql`SELECT state FROM progressive_cfd_units WHERE id=${source.fixture.leases[0].id}::uuid`))
        .toEqual([{ state: "complete" }]);
      expect(await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${source.resultId}::uuid`))
        .toEqual([{ current_result_attempt_id: null }]);
    } finally {
      await db.delete(simJobs).where(eq(simJobs.id, childId));
    }
  }, 120_000);

  it.each([true, false])("withdraws ambiguous RANS force generations on a standalone unqualified HZ mirror with exact CAS (selected=%s)", async selected => {
    const { recoverAmbiguousRansForceGenerations: recover } = await import("../src/recover-ambiguous-rans-force-generations");
    const source = await cfdEvidenceFixture(selected ? 32.763921 : 32.763923, 3, [], [0, 2], false,
      undefined, { chordM: selected ? 0.763921 : 0.763923 }, 1, true);
    const executionId = randomUUID(), solverId = randomUUID(), instanceId = randomUUID(), promiseId = randomUUID();
    const upstream = "https://ambiguous-rans-mirror-fixture.invalid/api/sync/v1";
    const [recorded] = await db.execute(sql`SELECT request_payload->'progressive' AS scope,
      request_payload->'engineRequest' AS engine_request FROM sim_jobs
      WHERE id=${source.composed.jobId}::uuid`);
    // Sign the persisted JSON request, as real remote dispatch does.
    expect(recorded.engine_request).toEqual(JSON.parse(JSON.stringify(source.composed.request)));
    const envelope = sealProgressiveRemoteExecution({ solverId, promiseId,
      scope: { ...(recorded.scope as Record<string, unknown>), executionId },
      request: { ...(recorded.engine_request as PolarRequest), execution_id: executionId } });
    const [settings] = await db.execute(sql`SELECT instance_id,remote_solver_registered_id,upstream_base_url
      FROM sync_api_settings WHERE id=1`);
    const alpha = source.leases[0].alpha;
    const [cell] = await db.select().from(results).where(and(
      eq(results.simJobId, source.composed.jobId), eq(results.aoaDeg, alpha),
    ));
    const canonical = () => db.execute(sql`SELECT to_jsonb(unit) AS unit,to_jsonb(attempt) AS attempt,to_jsonb(job) AS job
      FROM progressive_cfd_units unit JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
      JOIN sim_jobs job ON job.id=attempt.sim_job_id WHERE attempt.token=${source.leases[0].token}::uuid`);
    const beforeCanonical = await canonical();
    try {
      await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget)
        VALUES(${solverId}::uuid,${instanceId},'ambiguous mirror fixture',1,1)`);
      await db.execute(sql`INSERT INTO sync_api_settings(id,instance_id,remote_solver_registered_id,upstream_base_url)
        VALUES(1,${instanceId},${solverId}::uuid,${upstream}) ON CONFLICT(id) DO UPDATE SET
          instance_id=EXCLUDED.instance_id,remote_solver_registered_id=EXCLUDED.remote_solver_registered_id,
          upstream_base_url=EXCLUDED.upstream_base_url`);
      await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,source_base_url,airfoil_id,
        simulation_preset_revision_id,aoa_count,"expiresAt",request_payload,status)
        VALUES(${promiseId}::uuid,${solverId}::uuid,${upstream},${cell.airfoilId}::uuid,
          ${cell.simulationPresetRevisionId}::uuid,1,clock_timestamp()-interval '1 second','{"remoteSolver":true}'::jsonb,'expired')`);
      const requestPayload = { remoteSolver: true, solverId, syncPromiseId: promiseId, upstreamBaseUrl: upstream,
        remoteProgressiveExecution: envelope, engineRequest: envelope.request };
      await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,airfoil_id,bc_ids,simulation_preset_revision_id,
        reference_chord_m,status,engine_state,request_payload,"ingestedAt")
        SELECT ${executionId}::uuid,${executionId},airfoil_id,bc_ids,simulation_preset_revision_id,
          reference_chord_m,'done','completed',${JSON.stringify(requestPayload)}::jsonb,clock_timestamp()
        FROM sim_jobs WHERE id=${source.composed.jobId}::uuid`);
      await db.execute(sql`INSERT INTO progressive_worker_submission_intents(sim_job_id,token,assignment_signature,"authorization")
        VALUES(${executionId}::uuid,${randomUUID()}::uuid,${envelope.contentSignature},
          ${JSON.stringify({ kind: "authorized", executionId, contentSignature: envelope.contentSignature })}::jsonb)`);
      const reportedResult = progressiveRemoteEvidenceResult(envelope);
      reportedResult.state = "completed";
      const polar = reportedResult.polars[0];
      polar.reynolds = source.execution.snapshot.derived.reynolds;
      polar.mach = source.execution.snapshot.derived.mach;
      const forceBytes = Buffer.from("# Time Cm Cd Cl\n0 -0.02 0.03 0.4\n");
      const forceSha256 = createHash("sha256").update(forceBytes).digest("hex");
      const payload = { ...polar.attempts![0], aoa_deg: alpha, solver_active_seconds: 45, fidelity: "rans" as const, unsteady: false,
        evidence_artifacts: ["coefficient.dat", "coefficient_0.dat"].map(name => ({ kind: "force_coefficients",
          path: `a1/evidence/openfoam/postProcessing/forceCoeffs1/0/${name}`, mime_type: "text/plain",
          sha256: forceSha256, byte_size: forceBytes.byteLength })) };
      polar.attempts = [payload];
      const [attempt] = await db.insert(resultAttempts).values({ resultId: cell.id, airfoilId: cell.airfoilId,
        bcId: cell.bcId, simulationPresetRevisionId: cell.simulationPresetRevisionId, simJobId: executionId,
        engineJobId: executionId, engineCaseSlug: payload.case_slug, aoaDeg: alpha, regime: "rans", status: "done", source: "solved",
        validForPolar: false, unsteady: false, evidencePayload: payload }).returning();
      const report: ProgressiveRemoteReport = { version: 1, executionId, sequence: 1, solverId, promiseId, assignmentSignature: envelope.contentSignature,
        stopProof: executionStopProof(executionId), status: { job_id: executionId, state: "completed",
          total_cases: envelope.scope.units.length, completed_cases: 1, engine: reportedResult.engine },
        result: reportedResult };
      const { contentSignature: reportSignature } = validateProgressiveRemoteReport(report, envelope);
      const { contentSignature: pointSignature } = resolveProgressiveReportedPoint(reportedResult, {
        alpha, speed: polar.speed, chord: polar.chord, caseSlug: payload.case_slug!,
      });
      await db.execute(sql`INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report,acknowledged_at)
        VALUES(${executionId}::uuid,1,${reportSignature},${JSON.stringify(report)}::jsonb,clock_timestamp())`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_receipts(sim_job_id,sequence,content_signature)
        VALUES(${executionId}::uuid,1,${reportSignature})`);
      await db.execute(sql`INSERT INTO progressive_worker_evidence_attempts(sim_job_id,sequence,result_attempt_id,point_content_signature)
        VALUES(${executionId}::uuid,1,${attempt.id}::uuid,${pointSignature})`);
      let pointer = attempt.id;
      if (!selected) {
        const [newer] = await db.insert(resultAttempts).values({ resultId: cell.id, airfoilId: cell.airfoilId,
          bcId: cell.bcId, simulationPresetRevisionId: cell.simulationPresetRevisionId, simJobId: executionId,
          engineJobId: executionId, aoaDeg: alpha, regime: "urans", status: "done", source: "solved",
          validForPolar: true, unsteady: true, evidencePayload: periodicPoint(alpha, 60, true) }).returning();
        pointer = newer.id;
        await db.execute(sql`INSERT INTO result_classifications(result_attempt_id,airfoil_id,simulation_preset_revision_id,
          aoa_deg,regime,classifier_version,state,reasons) VALUES(${newer.id}::uuid,${cell.airfoilId}::uuid,
          ${cell.simulationPresetRevisionId}::uuid,${alpha},'urans','newer-mirror-generation','accepted','{}')`);
      }
      await db.update(results).set({ simJobId: executionId, engineJobId: executionId, status: "done", source: "solved",
        currentResultAttemptId: pointer }).where(eq(results.id, cell.id));
      const selection = { scope: "hz" as const, attempts: [{ resultAttemptId: attempt.id, resultId: cell.id,
        simJobId: executionId, evidenceSignature: analysisContentHash(payload) }] };
      const retained = () => db.execute(sql`SELECT to_jsonb(a) AS raw,to_jsonb(h) AS association,to_jsonb(report) AS report
        FROM result_attempts a JOIN progressive_worker_evidence_attempts h ON h.result_attempt_id=a.id
        JOIN progressive_worker_reports report ON report.sim_job_id=h.sim_job_id AND report.sequence=h.sequence
        WHERE a.id=${attempt.id}::uuid`);
      const before = await retained();
      const preview = await recover(db, selection);
      expect(preview.manifest.plan[0]).toMatchObject({ classificationBefore: null, rejectAttempt: true,
        currentResultAttemptId: pointer, clearCurrentPointer: selected, gapUnitId: null, progressiveFits: [] });
      expect(await retained()).toEqual(before);
      await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=NULL WHERE id=1`);
      await expect(recover(db, selection, { apply: true, manifest: preview.manifest })).rejects.toThrow("registered");
      await db.execute(sql`UPDATE sync_api_settings SET remote_solver_registered_id=${solverId}::uuid WHERE id=1`);
      await recover(db, selection, { apply: true, manifest: preview.manifest });
      expect(await db.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${cell.id}::uuid`))
        .toEqual([{ current_result_attempt_id: selected ? null : pointer }]);
      expect(await db.execute(sql`SELECT state,reasons FROM result_classifications WHERE result_attempt_id=${attempt.id}::uuid`))
        .toEqual([{ state: "rejected", reasons: [reason] }]);
      if (!selected) expect(await db.execute(sql`SELECT state FROM result_classifications WHERE result_attempt_id=${pointer}::uuid`))
        .toEqual([{ state: "accepted" }]);
      expect(await canonical()).toEqual(beforeCanonical);
      expect(await retained()).toEqual(before);
      expect(await recover(db, selection, { apply: true, manifest: preview.manifest })).toMatchObject({ unchanged: true });
    } finally {
      await db.update(results).set({ currentResultAttemptId: null, simJobId: source.composed.jobId, engineJobId: null })
        .where(eq(results.id, cell.id));
      await db.delete(resultAttempts).where(eq(resultAttempts.simJobId, executionId));
      await db.execute(sql`DELETE FROM progressive_worker_reports WHERE sim_job_id=${executionId}::uuid`);
      await db.execute(sql`DELETE FROM progressive_worker_submission_intents WHERE sim_job_id=${executionId}::uuid`);
      await db.execute(sql`DELETE FROM sim_jobs WHERE id=${executionId}::uuid`);
      await db.execute(sql`DELETE FROM sync_sweep_promises WHERE id=${promiseId}::uuid`);
      if (settings) await db.execute(sql`UPDATE sync_api_settings SET instance_id=${settings.instance_id},
        remote_solver_registered_id=${settings.remote_solver_registered_id}::uuid,upstream_base_url=${settings.upstream_base_url} WHERE id=1`);
      else await db.execute(sql`DELETE FROM sync_api_settings WHERE id=1`);
      await db.execute(sql`DELETE FROM registered_remote_solvers WHERE id=${solverId}::uuid`);
    }
  }, 120_000);
});
