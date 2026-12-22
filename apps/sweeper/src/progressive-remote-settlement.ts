import {
  promotionForSettlement, withUnlockedPromotionHistory, type PreparedPromotionHistory,
} from "./progressive-promotion-history";
import { resolveStoredProgressiveReport } from "@aerodb/db/progressive-report-reader";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { classifyRetainedProgressiveEvidence, requestRetainedProgressiveClassification } from "./progressive-retained-classification";
import {
  preparePublicationHistories,
  publicationHistoryJoin,
  publicationHistoryPayload,
  type PreparedPublicationHistory,
} from "./attempt-publication-history";
import { effectiveProgressiveStageSql } from "@aerodb/db/progressive-execution-policy";
import { progressiveBenchmarkAttemptSql } from "@aerodb/db/progressive-recipe-policy";
import { assertProgressiveCfdTerminalDiagnostics, readProgressiveDiagnosticRecoveryTrigger } from "@aerodb/db/progressive-cfd-evidence";
import { issueProgressiveRemoteDiagnosticReceipts } from "@aerodb/db/progressive-remote-diagnostic-receipts";
import { readStoppedAcceptedProgressivePublication, lockStoppedPublicationResults, stoppedPublicationState } from "@aerodb/db/progressive-stopped-publication";
import { polarEvidencePublicationRank } from "@aerodb/core";
import {
  acknowledgeProgressiveCfdExecutionStop,
  assertProgressiveCfdEvidenceJob,
  canonicalAnalysisJson,
  recordProgressiveCfdRecoveryPlans,
  settleProgressiveCfdExecution,
  verifyProgressiveRemoteExecution,
  validateProgressiveRemoteReport,
  progressiveReportedPointSources,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
  type ProgressiveRansPromotion,
  progressiveCfdEffectiveBudgetSql,
  ProgressiveCfdEvidenceScopeClosed,
  recordProgressiveCfdMaterialDomainRecoveryPlans,
  requestedOrderEligibleSql,
  steadySchemeStatusSql,
} from "@aerodb/db";
import { EngineClient, type JobResult } from "@aerodb/engine-client";
import {
  readProgressiveRemoteRetention, progressiveRetentionReader, withPreparedProgressiveRemoteRetention,
  MissingProgressivePromotionReport,
  readProgressiveRemoteSourceClassifications,
  terminalReportHasNoPhysicalEvidence,
} from "@aerodb/db/progressive-remote-retention";
import {
  refreshPolarCacheForRevision,
  refreshPolarClassificationsForJob,
} from "@aerodb/db/polar-cache";
import { releaseResultClaimsForJob } from "@aerodb/db/result-claim-lifecycle";
import { retireSettledProgressivePromise } from "./progressive-remote-lease-retirement";
import {
  ingestResult,
  type ConditionMapEntry,
  type SpeedBc,
} from "./ingest";

async function settleInactiveUndeliveredExecution(
  db: DB,
  executionId: string,
  promiseId: string,
) {
  const [promise] =
    await db.execute(sql`SELECT status, response_payload FROM sync_sweep_promises
    WHERE id = ${promiseId}::uuid FOR UPDATE`);
  const authoritativeLeaseLoss =
    (promise?.response_payload as Record<string, unknown> | null | undefined)
      ?.authoritativeLeaseLoss === true;
  const [stopped] =
    await db.execute(sql`SELECT proof FROM progressive_cfd_execution_stops
    WHERE sim_job_id = ${executionId}::uuid`);
  const [job] = await db.execute(sql`SELECT status, engine_state FROM sim_jobs
    WHERE id = ${executionId}::uuid`);
  const terminalExpiredPromise =
    promise?.status === "expired" &&
    ["ingesting", "failed", "cancelled"].includes(String(job?.status)) &&
    ["completed", "failed", "cancelled"].includes(String(job?.engine_state));
  if (
    !promise ||
    (promise.status !== "cancelled" &&
      !(
        promise.status === "expired" &&
        (authoritativeLeaseLoss || terminalExpiredPromise)
      ))
  )
    return null;
  if (!stopped) return null;
  await acknowledgeProgressiveCfdExecutionStop(db, {
    simJobId: executionId,
    proof: stopped.proof as Parameters<
      typeof acknowledgeProgressiveCfdExecutionStop
    >[1]["proof"],
  });
  const units =
    await db.execute(sql`SELECT attempt.token,unit.id,unit.state,unit.lease_token,unit.active_seconds,
      ${progressiveCfdEffectiveBudgetSql(sql`unit`)} AS effective_budget_seconds
    FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
    WHERE attempt.sim_job_id=${executionId}::uuid AND attempt.outcome='running'
    ORDER BY unit.id FOR UPDATE OF unit,attempt`);
  if (
    units.some(
      (unit) =>
        !(
          (unit.state === "leased" && unit.lease_token === unit.token) ||
          (unit.state === "blocked" &&
            unit.lease_token === null &&
            Number(unit.active_seconds) >=
              Number(unit.effective_budget_seconds))
        ),
    )
  )
    throw new Error(
      "Inactive remote execution no longer owns its pending units",
    );
  for (const unit of units) {
    await db.execute(sql`UPDATE progressive_cfd_attempts SET outcome='cancelled',finished_at=clock_timestamp(),
      error='Scheduling promise became inactive before evidence delivery; retained reports remain unresolved'
      WHERE token=${unit.token}::uuid`);
    await db.execute(sql`UPDATE progressive_cfd_units SET state='gap',lease_token=NULL,lease_owner=NULL,lease_until=NULL,
      error='Inactive remote delivery has unresolved evidence' WHERE id=${unit.id}::uuid`);
  }
  await db.execute(sql`UPDATE sim_jobs SET status='cancelled',"finishedAt"=coalesce("finishedAt",clock_timestamp()),
    error='Scheduling promise became inactive; evidence delivery remains unresolved'
    WHERE id=${executionId}::uuid`);
  await releaseResultClaimsForJob(db, executionId, ["queued", "running"]);
  return {
    kind: "settled" as const,
    counts: {
      complete: 0,
      retry: 0,
      gaps: units.length,
      cancelled: 0,
      waiting: 0,
    },
    evidencePending: true,
  };
}

export async function promoteRetainedProgressiveAttempts(
  db: DB,
  input: {
    executionId: string;
    airfoilId: string;
    simulationPresetRevisionId: string;
    attemptIds: readonly string[];
    stoppedPublication?: boolean;
    originalOwnersOnly?: boolean;
  },
  preparedHistories: readonly PreparedPublicationHistory[] = [],
) {
  if (!input.attemptIds.length) return false;
  const promotion = sql`
    WITH candidates AS (
      SELECT DISTINCT ON (raw.result_id)
        raw.id AS attempt_id,
        raw.result_id,
        result.current_result_attempt_id AS observed_current_attempt_id,
        classification.state AS incoming_state,
        raw.regime AS incoming_regime,
        raw.evidence_payload->>'fidelity' AS incoming_fidelity,
        current_attempt.regime AS current_regime,
        current_attempt.evidence_payload->>'fidelity' AS current_fidelity,
        current_classification.state AS current_state
      FROM result_attempts raw
      JOIN result_classifications classification
        ON classification.result_attempt_id = raw.id
        AND classification.state IN ('accepted', 'needs_urans')
        AND ${requestedOrderEligibleSql(sql`raw.id`)}
      JOIN results result ON result.id = raw.result_id
      LEFT JOIN result_attempts current_attempt
        ON current_attempt.id = result.current_result_attempt_id
        AND current_attempt.result_id = result.id
      LEFT JOIN result_classifications current_classification
        ON current_classification.result_attempt_id = current_attempt.id
        AND ${requestedOrderEligibleSql(sql`current_attempt.id`)}
      WHERE raw.id IN (${sql.join(
        input.attemptIds.map((id) => sql`${id}::uuid`),
        sql`, `,
      )})
        AND raw.sim_job_id = ${input.executionId}::uuid
        AND raw.airfoil_id = ${input.airfoilId}::uuid
        AND raw.simulation_preset_revision_id = ${input.simulationPresetRevisionId}::uuid
        AND raw.status = 'done'
        AND raw.valid_for_polar
        AND NOT ${progressiveBenchmarkAttemptSql(sql`raw.id`)}
        AND result.current_result_attempt_id IS DISTINCT FROM raw.id
        AND (${input.stoppedPublication !== true} OR result.current_result_attempt_id IS NULL)
        AND coalesce((SELECT review.verdict::text
          FROM result_review_verdicts review
          WHERE review.result_id = result.id AND review."revokedAt" IS NULL
          ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '')
          NOT IN ('exclude', 'defer')
        AND (
          SELECT count(*) = 1
            AND count(*) FILTER (
              WHERE manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
                AND manifest.byte_size > 0
                AND length(trim(manifest.storage_key)) > 0
                AND length(trim(manifest.mime_type)) > 0
            ) = 1
          FROM solver_evidence_artifacts manifest
          WHERE manifest.result_id = raw.result_id
            AND manifest.result_attempt_id = raw.id
            AND manifest.kind = 'manifest'
        )
      ORDER BY raw.result_id,
        CASE classification.state WHEN 'accepted' THEN 200 ELSE 100 END +
        CASE
          WHEN raw.evidence_payload->>'fidelity' = 'urans_full' THEN 30
          WHEN raw.evidence_payload->>'fidelity' = 'urans_precalc'
            OR raw.regime = 'urans' THEN 20
          ELSE 10
        END DESC,
        raw."solvedAt" DESC NULLS LAST,
        raw.id
    ), eligible AS (
      SELECT candidates.*,
        CASE incoming_state WHEN 'accepted' THEN 200 ELSE 100 END +
        CASE
          WHEN incoming_fidelity = 'urans_full' THEN 30
          WHEN incoming_fidelity = 'urans_precalc'
            OR incoming_regime = 'urans' THEN 20
          ELSE 10
        END AS incoming_rank,
        coalesce(
          CASE current_state
            WHEN 'accepted' THEN 200
            WHEN 'needs_urans' THEN 100
            ELSE NULL
          END +
          CASE
            WHEN current_fidelity = 'urans_full' THEN 30
            WHEN current_fidelity = 'urans_precalc'
              OR current_regime = 'urans' THEN 20
            ELSE 10
          END,
          -1
        ) AS current_rank
      FROM candidates
    ), projection AS MATERIALIZED (
      SELECT eligible.result_id, eligible.attempt_id, eligible.observed_current_attempt_id,
        ${publicationHistoryPayload(sql`raw`)} AS original
      FROM eligible JOIN result_attempts raw ON raw.id=eligible.attempt_id
      ${publicationHistoryJoin(sql`raw`, preparedHistories)}
      WHERE eligible.incoming_rank >= eligible.current_rank
    )
    UPDATE results result SET current_result_attempt_id = projection.attempt_id,
      status = raw.status, source = raw.source, regime = raw.regime,
      method_key = raw.method_key, solver_implementation_id = raw.solver_implementation_id,
      solver_runtime_build_id = raw.solver_runtime_build_id, cl = raw.cl, cd = raw.cd,
      cm = raw.cm, cl_cd = raw.cl_cd, cl_std = raw.cl_std, cd_std = raw.cd_std,
      cm_std = raw.cm_std, stalled = raw.stalled, unsteady = raw.unsteady,
      converged = raw.converged, final_residual = raw.final_residual,
      iterations = raw.iterations, y_plus_avg = raw.y_plus_avg, y_plus_max = raw.y_plus_max,
      n_cells = raw.n_cells, first_order_fallback = raw.first_order_fallback,
      strouhal = raw.strouhal, error = raw.error, quality_warnings = raw.quality_warnings,
      frame_track = coalesce(projection.original->'frame_track', projection.original->'frameTrack'),
      fidelity = raw.evidence_payload->>'fidelity',
      steady_history = coalesce(projection.original->'steady_history', projection.original->'steadyHistory'),
      engine_job_id = raw.engine_job_id, engine_case_slug = raw.engine_case_slug,
      sim_job_id = raw.sim_job_id, "solvedAt" = raw."solvedAt", priority = 0,
      "updatedAt" = clock_timestamp()
    FROM projection
    JOIN result_attempts raw ON raw.id = projection.attempt_id
    WHERE result.id = projection.result_id
      AND result.current_result_attempt_id IS NOT DISTINCT FROM projection.observed_current_attempt_id
    RETURNING result.id
  `;
  const noPromotion = new Error("No eligible retained progressive attempt");
  try {
    await refreshPolarCacheForRevision(
      db,
      input.airfoilId,
      input.simulationPresetRevisionId,
      {
        beforeEvidenceLoad: async (transaction) => {
          if (input.stoppedPublication)
            await lockStoppedPublicationResults(transaction, input.executionId, input.attemptIds, input.originalOwnersOnly);
          const promoted = await transaction.execute(promotion);
          if (!promoted.length) throw noPromotion;
        },
      },
    );
    return true;
  } catch (error) {
    if (error === noPromotion) return false;
    throw error;
  }
}

async function publishStoppedAttempts(db: DB, executionId: string, status: "cancelled" | "ingesting", originalOwnersOnly = false) {
  const candidate = sql`a.sim_job_id=${executionId}::uuid AND a.status='done' AND a.valid_for_polar
    AND EXISTS (SELECT FROM result_classifications c WHERE c.result_attempt_id=a.id AND c.state='accepted')
    AND ${requestedOrderEligibleSql(sql`a.id`)}
    AND EXISTS (SELECT FROM progressive_cfd_evidence receipt WHERE receipt.result_attempt_id=a.id)
    AND EXISTS (SELECT FROM results r WHERE r.id=a.result_id AND r.current_result_attempt_id IS NULL)`;
  if (!(await db.execute(sql`SELECT 1 FROM result_attempts a WHERE ${candidate} LIMIT 1`)).length) return;
  const histories = await preparePublicationHistories(db, candidate);
  await db.transaction(async transaction => {
    const connection = transaction as unknown as DB;
    const publication = await readStoppedAcceptedProgressivePublication(connection, executionId, false, status, originalOwnersOnly);
    if (publication?.attemptIds.length)
      await promoteRetainedProgressiveAttempts(connection, { ...publication, stoppedPublication: true }, histories);
  });
}

async function publishAcceptedProgressiveAttempts(db: DB, executionId: string) {
  const state = await stoppedPublicationState(db, executionId);
  if (state === "cancelled") return publishStoppedAttempts(db, executionId, state);
  const [candidate] = await db.execute(sql`
    SELECT job.airfoil_id, job.simulation_preset_revision_id, job.campaign_id,
      (job.status='ingesting' AND job.engine_state='completed' AND job.request_payload#>>'{progressive,stage}'='3'
       AND (job.ingest_lease_token IS NULL OR job.ingest_lease_expires_at<=clock_timestamp())) AS completed_precise
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
    JOIN progressive_cfd_execution_stops stopped
      ON stopped.sim_job_id = job.id AND stopped.engine_job_id = job.engine_job_id
    WHERE job.id = ${executionId}::uuid AND job.engine_job_id = job.id::text
      AND job.status <> 'cancelled'
      AND job."ingestedAt" IS NULL
      AND EXISTS (
        SELECT 1 FROM result_attempts raw
        JOIN progressive_cfd_evidence evidence ON evidence.result_attempt_id = raw.id
        JOIN results result ON result.id = raw.result_id
        LEFT JOIN result_classifications classification
          ON classification.result_attempt_id = raw.id
        WHERE raw.sim_job_id = job.id AND raw.status = 'done' AND raw.valid_for_polar
          AND NOT ${progressiveBenchmarkAttemptSql(sql`raw.id`)}
          AND (
            classification.id IS NULL
            OR (classification.state='rejected'
              AND 'rans-unverified-momentum-scheme'=ANY(classification.reasons)
              AND ${requestedOrderEligibleSql(sql`raw.id`)})
            OR (
              classification.state IN ('accepted', 'needs_urans')
              AND ${requestedOrderEligibleSql(sql`raw.id`)}
              AND result.current_result_attempt_id IS DISTINCT FROM raw.id
              AND EXISTS (
                SELECT 1 FROM solver_evidence_archives archive
                WHERE archive.result_attempt_id = raw.id AND archive.state = 'current'
              )
              AND (
                SELECT count(*) = 1
                  AND count(*) FILTER (
                    WHERE manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
                      AND manifest.byte_size > 0
                      AND length(trim(manifest.storage_key)) > 0
                      AND length(trim(manifest.mime_type)) > 0
                  ) = 1
                FROM solver_evidence_artifacts manifest
                WHERE manifest.result_id = raw.result_id
                  AND manifest.result_attempt_id = raw.id
                  AND manifest.kind = 'manifest'
              )
            )
          ))
  `);
  if (!candidate) return;
  const retained = await readProgressiveRemoteRetention(db, executionId);
  if (retained.kind !== "retained") {
    if (retained.reason === "raw_evidence" || retained.reason === "archives") {
      if (state === "ingesting") await publishStoppedAttempts(db, executionId, state);
      else if (candidate.completed_precise === true) await publishStoppedAttempts(db, executionId, "ingesting", true);
    }
    return;
  }
  const result = retained.report.result;
  const finalSources = result ? progressiveReportedPointSources({
    ...result,
    polars: result.polars.map((polar) => ({ ...polar, attempts: [] })),
  }) : [];
  const finalPoints = new Set(finalSources.map((source) => source.contentSignature));
  const publicationSources = retained.sources
    .filter(
      (source) =>
        source.archived &&
        !source.storageOnly &&
        finalPoints.has(
          source.delivery.progressiveEvidence.pointContentSignature,
        ),
    );
  const attemptIds = publicationSources.map((source) => source.resultAttemptId);
  if (!attemptIds.length) return;
  const [current] = await db.execute(sql`
    SELECT job."ingestedAt", job.ingest_lease_expires_at > clock_timestamp() AS ingestion_owned
    FROM sim_jobs job
    JOIN sim_campaigns campaign ON campaign.id = job.campaign_id
    JOIN progressive_generations generation
      ON generation.id::text = job.request_payload->'progressive'->>'generationId'
      AND generation.campaign_id = campaign.id
    JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
    WHERE job.id = ${executionId}::uuid AND job.engine_job_id = job.id::text
      AND generation.status <> 'cancelled'
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND campaign.status IN ('active', 'attention', 'paused', 'completed')
    FOR SHARE OF epoch FOR UPDATE OF campaign, job
  `);
  if (!current || current.ingestion_owned) return;
  if (!current.ingestedAt) {
    const signatures = new Set(publicationSources.map((source) => source.delivery.progressiveEvidence.pointContentSignature));
    try {
      await assertProgressiveCfdEvidenceJob(db, executionId, executionId,
        finalSources.filter((source) => signatures.has(source.contentSignature)).map((source) => ({
          alpha: source.point.aoa_deg,
          speed: source.polar.speed,
          chord: source.polar.chord,
          solverActiveSeconds: source.point.solver_active_seconds,
        })),
      );
    } catch (error) {
      if (state !== "ingesting" || !(error instanceof ProgressiveCfdEvidenceScopeClosed)) throw error;
      // New evidence still requires the full ingestion scope. Only previously
      // receipted, classified, archived points can use stopped publication.
      return publishStoppedAttempts(db, executionId, state);
    }
  }
  await refreshPolarClassificationsForJob(
    db,
    String(candidate.airfoil_id),
    String(candidate.simulation_preset_revision_id),
    executionId,
  );
  const histories = await preparePublicationHistories(db, sql`
    a.sim_job_id=${executionId}::uuid AND a.id IN
      (SELECT value::uuid FROM jsonb_array_elements_text(${JSON.stringify(attemptIds)}::jsonb))
  `);
  await promoteRetainedProgressiveAttempts(db, {
    executionId,
    airfoilId: String(candidate.airfoil_id),
    simulationPresetRevisionId: String(candidate.simulation_preset_revision_id),
    attemptIds,
  }, histories);
}


type RetainedExecution = Extract<
  Awaited<ReturnType<typeof readProgressiveRemoteRetention>>,
  { kind: "retained" }
>;

async function settleObsoleteProgressiveRemoteJob(
  db: DB,
  executionId: string,
) {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const units = await connection.execute(sql`
      SELECT attempt.token, unit.id
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      WHERE attempt.sim_job_id = ${executionId}::uuid
        AND attempt.outcome = 'running'
      FOR UPDATE OF attempt, unit
    `);
    for (const unit of units) {
      await connection.execute(sql`
        UPDATE progressive_cfd_attempts
        SET outcome = 'cancelled', finished_at = clock_timestamp(),
            error = 'obsolete execution physically stopped'
        WHERE token = ${unit.token}::uuid
      `);
      await connection.execute(sql`
        UPDATE progressive_cfd_units
        SET state = 'gap', lease_token = NULL, lease_owner = NULL,
            lease_until = NULL, error = 'obsolete execution physically stopped'
        WHERE id = ${unit.id}::uuid AND state <> 'complete'
      `);
    }
    await connection.execute(sql`
      UPDATE sim_jobs
      SET status = 'cancelled', engine_state = 'cancelled',
          "ingestedAt" = coalesce("ingestedAt", clock_timestamp()),
          "finishedAt" = coalesce("finishedAt", clock_timestamp()),
          "updatedAt" = clock_timestamp(),
          error = 'obsolete execution physically stopped',
          ingest_lease_token = NULL, ingest_lease_claimed_at = NULL,
          ingest_lease_expires_at = NULL
      WHERE id = ${executionId}::uuid
    `);
    await releaseResultClaimsForJob(connection, executionId, [
      "queued",
      "running",
    ]);
    return {
      complete: 0,
      retry: 0,
      gaps: units.length,
      cancelled: 0,
      waiting: 0,
    };
  });
}

async function recoveryPromotions(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  retained: RetainedExecution,
  prepared?: PreparedPromotionHistory,
): Promise<ProgressiveRansPromotion[] | null> {
  const observed=await promotionForSettlement(db,envelope,prepared);
  if(!observed) return [];
  const {triggerAoaDeg,attemptedAoas,intentionallyOmittedAoas}=observed;
  const scope={attemptedAoas,intentionallyOmittedAoas};
  const receipt = retained.sources.find(
    (item) =>
      item.delivery.progressiveEvidence.pointContentSignature ===
      observed.pointSignature,
  );
  // The original report remains the recovery obligation until its exact
  // trigger is retained. An accepted sibling cannot stand in for that source.
  if (!receipt) {
    const diagnostic = await readProgressiveDiagnosticRecoveryTrigger(db, envelope.scope.executionId, {
      sequence: observed.sequence, reportContentSignature: observed.signature,
      pointContentSignature: observed.pointSignature,
    });
    if (!diagnostic) return null;
    return [{
      revisionId: diagnostic.revisionId, triggerDiagnosticReceipt: diagnostic.reference,
      triggerAoaDeg: triggerAoaDeg, ...scope,
    }];
  }
  const [revision] =
    await db.execute(sql`SELECT simulation_preset_revision_id FROM result_attempts
    WHERE id = ${receipt.resultAttemptId}::uuid AND sim_job_id = ${envelope.scope.executionId}::uuid`);
  if (!revision?.simulation_preset_revision_id)
    throw new Error("Remote RANS promotion has no executed setup revision");
  return [
    {
      revisionId: String(revision.simulation_preset_revision_id),
      triggerResultAttemptId: receipt.resultAttemptId,
      triggerAoaDeg: triggerAoaDeg,
      ...scope,
    },
  ];
}

type ProgressiveRemoteReceiptPrefix = {
  min_sequence?: unknown;
  max_sequence?: unknown;
  receipt_count?: unknown;
};

async function ingestTerminalRemoteFailureAttempts(
  db: DB,
  executionId: string,
): Promise<boolean> {
  const [latest] = await db.execute(sql`
    SELECT report.report, report.sequence, report.content_signature,
      dispatch.envelope
    FROM progressive_remote_dispatches dispatch
    JOIN LATERAL (
      SELECT resolve_progressive_report(to_jsonb(progressive_remote_reports.*)) AS report, sequence, content_signature
      FROM progressive_remote_reports
      WHERE sim_job_id = dispatch.sim_job_id
      ORDER BY sequence DESC LIMIT 1
    ) report ON true
    WHERE dispatch.sim_job_id = ${executionId}::uuid
  `);
  if (!latest) return false;
  const envelope = latest.envelope as ProgressiveRemoteExecutionEnvelope;
  const validated = validateProgressiveRemoteReport(
    await resolveStoredProgressiveReport(db, "remote", latest, executionId),
    envelope,
  );
  if (
    validated.contentSignature !== latest.content_signature ||
    !terminalReportHasNoPhysicalEvidence(validated.report) ||
    !validated.report.result
  )
    return false;
  // This compatibility path only imports material-domain diagnostics. Other
  // authenticated diagnostic kinds already have their own immutable receipts.
  const sourceResult = validated.report.result as JobResult;
  const attempts = sourceResult.polars.flatMap((polar) => polar.attempts ?? []);
  if (!attempts.length || !attempts.every((point) => point.failure_disposition === "material_domain"))
    return false;
  const [existing] = await db.execute(sql`
    SELECT EXISTS (
      SELECT 1 FROM result_attempts
      WHERE sim_job_id = ${executionId}::uuid
    ) AS present
  `);
  if (existing?.present === true) return false;
  if (await assertProgressiveCfdTerminalDiagnostics(db, executionId, executionId)) return true;
  const [job] = await db.execute(sql`
    SELECT airfoil_id, simulation_preset_revision_id, bc_ids, request_payload,
      status
    FROM sim_jobs
    WHERE id = ${executionId}::uuid
      AND (ingest_lease_expires_at IS NULL OR ingest_lease_expires_at <= clock_timestamp())
    FOR UPDATE
  `);
  if (!job || !job.simulation_preset_revision_id)
    throw new Error(
      "Remote material-domain report has no immutable setup revision",
    );
  const report = sourceResult;
  const payload = (job.request_payload ?? {}) as Record<string, unknown>;
  const engineRequest = (payload.engineRequest ?? {}) as Record<string, unknown>;
  const solverRequest = (engineRequest.solver ?? {}) as Record<string, unknown>;
  const selection = (solverRequest.selection ?? {}) as Record<string, unknown>;
  const solverFamily =
    selection.solver ?? solverRequest.flow_solver_family ?? solverRequest.solver;
  if (solverFamily !== "rhoSimpleFoam") return false;
  const rawConditionMap = payload.conditionMap;
  const conditionMap = Array.isArray(rawConditionMap)
    ? (rawConditionMap as ConditionMapEntry[])
    : null;
  const bcIds = Array.isArray(job.bc_ids)
    ? job.bc_ids.filter((id): id is string => typeof id === "string")
    : [];
  if (!bcIds.length && !conditionMap?.length)
    throw new Error(
      "Remote material-domain report has no boundary-condition identity",
    );
  const speedForPolar = (speed: number) =>
    report.polars.find((polar) => polar.speed === speed)?.mach ?? null;
  const speedMap: SpeedBc[] = conditionMap?.length
    ? conditionMap.map((entry) => ({
        speed: entry.speed,
        bcId: entry.bcId,
        presetRevisionId: entry.revisionId,
        mach: speedForPolar(entry.speed),
      }))
    : report.polars.map((polar) => ({
        speed: polar.speed,
        bcId: bcIds[0],
        presetRevisionId: String(job.simulation_preset_revision_id),
        mach: polar.mach ?? null,
      }));
  if (!speedMap.length)
    throw new Error("Remote material-domain report has no physical polar");
  const ingestLeaseToken = randomUUID();
  const [claimed] = await db.execute(sql`
    UPDATE sim_jobs
    SET status = 'ingesting',
      ingest_lease_previous_status = CASE WHEN status = 'ingesting' THEN
        coalesce(ingest_lease_previous_status,
          ${validated.report.status.state === "cancelled" ? "cancelled" : "failed"}::sim_job_status)
        ELSE status END,
      ingest_lease_token = ${ingestLeaseToken},
      ingest_lease_claimed_at = clock_timestamp(),
      ingest_lease_expires_at = clock_timestamp() + 120000 * interval '1 millisecond'
    WHERE id = ${executionId}::uuid
      AND (ingest_lease_expires_at IS NULL OR ingest_lease_expires_at <= clock_timestamp())
    RETURNING id, ingest_lease_previous_status
  `);
  if (!claimed) return false;
  try {
    await ingestResult({
      db,
      engine: new EngineClient("http://127.0.0.1:9"),
      engineJobId: executionId,
      simJobId: executionId,
      airfoilId: String(job.airfoil_id),
      speedMap,
      conditionMap: conditionMap ?? undefined,
      jobAoas: envelope.request.aoa?.angles ?? [],
      uransFidelity:
        envelope.request.solver?.urans_fidelity === "precalc" ||
        envelope.request.solver?.urans_fidelity === "full"
          ? envelope.request.solver.urans_fidelity
          : undefined,
      result: report,
      ingestLeaseToken,
    });
    await db.execute(sql`
      UPDATE sim_jobs
      SET status = ingest_lease_previous_status, ingest_lease_previous_status = NULL,
        ingest_lease_token = NULL, ingest_lease_claimed_at = NULL,
        ingest_lease_expires_at = NULL, "updatedAt" = clock_timestamp()
      WHERE id = ${executionId}::uuid AND ingest_lease_token = ${ingestLeaseToken}
    `);
    return true;
  } catch (error) {
    await db.execute(sql`
      UPDATE sim_jobs
      SET status = ingest_lease_previous_status,
        ingest_lease_previous_status = NULL,
        ingest_lease_token = NULL, ingest_lease_claimed_at = NULL,
        ingest_lease_expires_at = NULL
      WHERE id = ${executionId}::uuid AND ingest_lease_token = ${ingestLeaseToken}
    `);
    throw error;
  }
}

function contiguousReceiptPrefixEnd(
  receiptPrefix: ProgressiveRemoteReceiptPrefix | undefined,
) {
  if (!receiptPrefix || receiptPrefix.receipt_count == null) return null;
  let receiptCount: bigint;
  try {
    receiptCount = BigInt(String(receiptPrefix.receipt_count));
  } catch {
    return null;
  }
  if (receiptCount === 0n)
    return receiptPrefix.min_sequence == null &&
      receiptPrefix.max_sequence == null
      ? "0"
      : null;
  if (
    receiptPrefix.min_sequence == null ||
    receiptPrefix.max_sequence == null
  )
    return null;
  try {
    if (
      BigInt(String(receiptPrefix.min_sequence)) !== 1n ||
      BigInt(String(receiptPrefix.max_sequence)) !== receiptCount
    )
      return null;
  } catch {
    return null;
  }
  return String(receiptPrefix.max_sequence);
}

export async function selectPendingProgressiveRemoteReport(
  db: DB,
  executionId: string,
) {
  const [receiptPrefix] = await db.execute(sql`
    SELECT min(sequence) AS min_sequence, max(sequence) AS max_sequence,
      count(*)::bigint AS receipt_count
    FROM progressive_remote_progress_receipts
    WHERE sim_job_id = ${executionId}::uuid
  `);
  const prefixEnd = contiguousReceiptPrefixEnd(receiptPrefix);
  if (prefixEnd !== null)
    return db.execute(sql`SELECT report.sequence
      FROM progressive_remote_reports report
      WHERE report.sim_job_id = ${executionId}::uuid
        AND report.sequence > ${prefixEnd}::bigint
        AND NOT (
          report.received_at <= clock_timestamp() - interval '30 minutes'
          AND report.report#>>'{stopProof,execution_stopped}' = 'true'
          AND report.report#>>'{status,state}' IN ('completed', 'failed', 'cancelled')
        )
      ORDER BY report.sequence LIMIT 1`);
  return db.execute(sql`SELECT report.sequence
    FROM progressive_remote_reports report
    WHERE report.sim_job_id = ${executionId}::uuid
      AND NOT EXISTS (SELECT 1 FROM progressive_remote_progress_receipts receipt
        WHERE receipt.sim_job_id = report.sim_job_id AND receipt.sequence = report.sequence)
      AND NOT (
        report.received_at <= clock_timestamp() - interval '30 minutes'
        AND report.report#>>'{stopProof,execution_stopped}' = 'true'
        AND report.report#>>'{status,state}' IN ('completed', 'failed', 'cancelled')
      )
    ORDER BY report.sequence LIMIT 1`);
}

/** A rejection-only hint for an automatic, already-idle report drain. Never
 * authorizes publication or settlement, and never survives this turn. Unknown
 * ownership must reach the original preparation and locked checks instead. */
export async function canDeferRunningProgressiveRemoteSettlement(db: DB, executionId: string) {
  const [dispatch] = await db.execute(sql`SELECT envelope, solver_id, promise_id, content_signature
    FROM progressive_remote_dispatches WHERE sim_job_id = ${executionId}::uuid`);
  if (!dispatch) return false;
  let envelope: ProgressiveRemoteExecutionEnvelope;
  try {
    envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
      executionId, solverId: String(dispatch.solver_id), promiseId: String(dispatch.promise_id),
      contentSignature: String(dispatch.content_signature),
    });
  } catch {
    return false;
  }
  // Keep continuations and every uncertain/expired owner on the full path.
  if (envelope.scope.continuation || envelope.scope.units.length > 512) return false;
  const [current] = await db.execute(sql`SELECT job.id
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
    JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
    JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
      AND promise.registered_solver_id = solver.id AND promise.status = 'active'
      AND promise."expiresAt" > clock_timestamp()
      AND NOT coalesce(promise.response_payload ? 'remoteCancellation', false)
      AND NOT coalesce(promise.response_payload ? 'authoritativeLeaseLoss', false)
    JOIN progressive_generations generation ON generation.id = ${envelope.scope.generationId}::uuid
    JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
    JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id AND campaign.id = job.campaign_id
    WHERE job.id = ${executionId}::uuid AND job.engine_job_id = job.id::text
      AND job.status = 'running' AND job.engine_state = 'running' AND job."ingestedAt" IS NULL
      AND job.ingest_lease_token IS NULL AND job.ingest_lease_expires_at IS NULL
      AND dispatch.solver_id = ${envelope.solverId}::uuid AND dispatch.promise_id = ${envelope.promiseId}::uuid
      AND dispatch.content_signature = ${envelope.contentSignature}
      AND dispatch.envelope = ${JSON.stringify(envelope)}::jsonb
      AND job.request_payload->'engineRequest' = ${JSON.stringify(envelope.request)}::jsonb
      AND job.request_payload->'progressive' = ${JSON.stringify(envelope.scope)}::jsonb
      AND epoch.id = ${envelope.scope.epochId}::uuid AND generation.status = 'active'
      AND generation.plan_revision_id = campaign.current_plan_revision_id
      AND campaign.status IN ('active', 'attention')
      AND NOT EXISTS (SELECT FROM sync_remote_promise_cancellations cancellation WHERE cancellation.promise_id = promise.id)
      AND NOT EXISTS (SELECT FROM progressive_remote_report_obligations pending WHERE pending.sim_job_id = job.id)
      AND NOT EXISTS (SELECT FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id = job.id)
      AND NOT EXISTS (SELECT FROM progressive_remote_reports stopped WHERE stopped.sim_job_id = job.id
        AND stopped.report#>>'{stopProof,execution_stopped}' = 'true')
      AND (SELECT count(*) FROM progressive_cfd_attempts attempt WHERE attempt.sim_job_id = job.id) = ${envelope.scope.units.length}
      AND (SELECT count(*) FROM jsonb_to_recordset(${JSON.stringify(envelope.scope.units)}::jsonb)
          AS signed("unitId" uuid, token uuid, alpha double precision)
        JOIN progressive_cfd_attempts attempt ON attempt.token = signed.token AND attempt.sim_job_id = job.id
        JOIN progressive_cfd_units unit ON unit.id = signed."unitId" AND unit.id = attempt.unit_id
        JOIN progressive_work work ON work.id = unit.work_id
        WHERE attempt.outcome = 'running' AND attempt.finished_at IS NULL
          AND attempt.execution_recipe_id = ${envelope.scope.recipeId}
          AND unit.aoa_deg = signed.alpha AND unit.state = 'leased' AND unit.lease_token = attempt.token
          AND unit.lease_owner = attempt.owner AND unit.lease_until > clock_timestamp()
          AND work.generation_id = generation.id AND work.target_id = ${envelope.scope.targetId}
          AND work.stage = ${envelope.scope.stage} AND work.stage = ${effectiveProgressiveStageSql()}
          AND work.state = 'pending') = ${envelope.scope.units.length}
  `);
  return current?.id === executionId;
}

export async function settleProgressiveRemoteJob(db: DB, executionId: string) {
  const settle = () => withUnlockedPromotionHistory(db, prepared => settleWithCurrentOwnership(db, executionId, prepared));
  const reader = progressiveRetentionReader();
  let published = false;
  const result = await withPreparedProgressiveRemoteRetention(db, executionId, reader, async () => {
    await publishForSettlement(db,executionId);
    published = true;
    return settle();
  }).catch((error: unknown) => {
    if (!published || !(error instanceof MissingProgressivePromotionReport) || error.executionId !== executionId)
      throw error;
    // Both the transaction and its preparation scope have unwound. Authenticate
    // the missing signed transition once, then repeat all locked checks. Do not
    // republish or retry a changed pin.
    return withPreparedProgressiveRemoteRetention(db, executionId, reader, settle, undefined, undefined, error);
  });
  // Keep the independent wake for older ingested gaps and for an archive
  // arriving after the pre-publication classification read. Notify only
  // after ownership locks and archive preparation contexts have unwound.
  if (result.kind === "settled" || (result.kind === "waiting" && result.reason === "classification"))
    await requestRetainedProgressiveClassification(db, executionId);
  return result;
}

async function publishForSettlement(db: DB, executionId: string) {
  // Classification has its own archived-proof gate. In particular a closed
  // pilot window can prevent normal publication without invalidating the
  // already delivered point. Finish this bounded job's science first.
  await classifyRetainedProgressiveEvidence(db, { jobIds: [executionId] });
  try {
    await publishAcceptedProgressiveAttempts(db, executionId);
  } catch (error) {
    if (
      !(error instanceof ProgressiveCfdEvidenceScopeClosed) &&
      !(error instanceof Error &&
        error.message === "Obsolete or settled progressive CFD execution scope")
    )
      throw error;
  }
}

async function settleWithCurrentOwnership(db:DB, executionId:string, prepared?:PreparedPromotionHistory) {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [dispatch] =
      await connection.execute(sql`SELECT envelope, solver_id, promise_id, content_signature
      FROM progressive_remote_dispatches WHERE sim_job_id = ${executionId}::uuid`);
    if (!dispatch) throw new Error("Remote settlement has no exact dispatch");
    const [promise] = await connection.execute(sql`
      SELECT status, response_payload
      FROM sync_sweep_promises
      WHERE id = ${dispatch.promise_id}::uuid
    `);
    const responsePayload = promise?.response_payload as
      | Record<string, unknown>
      | null
      | undefined;
    const remoteCancellation = responsePayload?.remoteCancellation as
      | Record<string, unknown>
      | undefined;
    const authoritativeLeaseLoss =
      promise?.status === "cancelled" &&
      (responsePayload?.authoritativeLeaseLoss === true ||
        remoteCancellation?.disposition === "operator_release" ||
        remoteCancellation?.disposition === "terminal_local_state");
    const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
      executionId,
      solverId: String(dispatch.solver_id),
      promiseId: String(dispatch.promise_id),
      contentSignature: String(dispatch.content_signature),
    });
    await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE id = ${envelope.scope.epochId}::uuid FOR SHARE`,
    );
    const [campaign] = await connection.execute(sql`SELECT campaign.id FROM sim_campaigns campaign JOIN sim_jobs job ON job.campaign_id = campaign.id
      WHERE job.id = ${executionId}::uuid FOR UPDATE OF campaign`);
    if (!campaign)
      return { kind: "waiting" as const, reason: "campaign_lock" };
    // Reuse stopped-publication validation for occupied cells before taking the
    // job lock: epoch -> campaign -> generation/work/unit/attempt -> job.
    // This authorizes retirement only; it never promotes an occupied cell.
    const historical = await stoppedPublicationState(connection, executionId);
    let stoppedAcceptedIds: readonly string[] = [];
    if (historical) {
      try {
        stoppedAcceptedIds = (await readStoppedAcceptedProgressivePublication(
          connection, executionId, true, historical,
        ))?.attemptIds ?? [];
      } catch (error) {
        if (!(error instanceof ProgressiveCfdEvidenceScopeClosed)) throw error;
      }
    }
    const [job] =
      await connection.execute(sql`SELECT engine_job_id, request_payload, status, "ingestedAt",
        ingest_lease_expires_at > clock_timestamp() AS ingestion_owned,
        EXISTS (
          SELECT 1 FROM progressive_generations generation
          WHERE generation.id::text = job.request_payload->'progressive'->>'generationId'
            AND generation.benchmark_only
        ) AS benchmark_only
      FROM sim_jobs job WHERE id = ${executionId}::uuid FOR UPDATE`);
    if (
      !job ||
      job.engine_job_id !== executionId ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).engineRequest,
      ) !== canonicalAnalysisJson(envelope.request) ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).progressive,
      ) !== canonicalAnalysisJson(envelope.scope)
    )
      throw new Error(
        "Remote settlement differs from immutable execution ownership",
      );
    if (job.ingestion_owned)
      return { kind: "waiting" as const, reason: "ingestion_owner" };
    const [pending] = await selectPendingProgressiveRemoteReport(
      connection,
      executionId,
    );
    if (pending) return { kind: "waiting" as const, reason: "report_progress" };
    const [stop] = await connection.execute(
      sql`SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${executionId}::uuid`,
    );
    if (!stop) return { kind: "waiting" as const, reason: "physical_stop" };
    if (job.ingestedAt) {
      await retireSettledProgressivePromise(connection, executionId);
      return {
        kind: "settled" as const,
        counts: await settleProgressiveCfdExecution(connection, executionId),
      };
    }
    const [scope] = await connection.execute(sql`SELECT EXISTS (
      SELECT 1 FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE attempt.sim_job_id = ${executionId}::uuid AND epoch.current AND generation.status = 'active' AND ${effectiveProgressiveStageSql()} = work.stage
        AND generation.plan_revision_id = campaign.current_plan_revision_id AND campaign.status IN ('active', 'attention', 'paused')
      ) AS current_scope`);
    if (!scope.current_scope) {
      await connection.execute(sql`UPDATE sim_jobs SET status = 'cancelled', "finishedAt" = coalesce("finishedAt", clock_timestamp())
        WHERE id = ${executionId}::uuid`);
      await retireSettledProgressivePromise(connection, executionId);
      return {
        kind: "settled" as const,
        counts: await settleObsoleteProgressiveRemoteJob(connection, executionId),
      };
    }
    await issueProgressiveRemoteDiagnosticReceipts(connection,executionId);
    const [materialFailure] = await connection.execute(sql`
      SELECT EXISTS (
        SELECT 1
        FROM progressive_cfd_attempts attempt
        JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = attempt.token
        JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
        WHERE attempt.sim_job_id = ${executionId}::uuid
          AND raw.evidence_payload->>'failure_disposition' = 'material_domain'
      ) AS present
    `);
    if (materialFailure?.present === true)
      await recordProgressiveCfdMaterialDomainRecoveryPlans(
        connection,
        executionId,
      );
    let retained = await readProgressiveRemoteRetention(
      connection,
      executionId,
    );
    if (retained.kind === "waiting") {
      if (
        retained.reason === "raw_evidence" ||
        retained.reason === "archives" ||
        retained.reason === "final_report"
      ) {
        const inactive = await settleInactiveUndeliveredExecution(
          connection,
          executionId,
          String(dispatch.promise_id),
        );
        if (inactive) return inactive;
      }
      return retained;
    }
    if (retained.sources.length === 0) {
      const sources = await readProgressiveRemoteSourceClassifications(
        connection,
        executionId,
      );
      // A diagnostic-only final report can omit earlier physical history.
      // Empty retention is sufficient only when every historical source is
      // covered by the authenticated diagnostic path above.
      if (sources.some((source) => source.kind === "requires_evidence"))
        return { kind: "waiting" as const, reason: "raw_evidence" };
      await ingestTerminalRemoteFailureAttempts(connection, executionId);
      await recordProgressiveCfdMaterialDomainRecoveryPlans(
        connection,
        executionId,
      );
      // Diagnostic custody can legitimately retain no physical attempts.
      // Re-read after legacy material-failure ingestion without requiring
      // physical evidence that the authenticated report never claimed.
      retained = await readProgressiveRemoteRetention(connection, executionId);
      if (retained.kind === "waiting") return retained;
    }
    const result = retained.report.result;
    const finalPoints = new Set(
      result
        ? progressiveReportedPointSources({
            ...result,
            polars: result.polars.map((polar) => ({ ...polar, attempts: [] })),
          }).map((source) => source.contentSignature)
        : [],
    );
    const finalAttemptIds = retained.sources
      .filter(
        (source) =>
          !source.storageOnly &&
          finalPoints.has(
            source.delivery.progressiveEvidence.pointContentSignature,
          ),
      )
      .map((source) => source.resultAttemptId);
    if (finalAttemptIds.length) {
      const [unclassified] = await connection.execute(sql`
        SELECT raw.id FROM result_attempts raw
        LEFT JOIN result_classifications classification ON classification.result_attempt_id = raw.id
        WHERE raw.id IN (${sql.join(finalAttemptIds.map(id => sql`${id}::uuid`), sql`, `)})
          AND raw.status = 'done' AND raw.valid_for_polar AND (
            classification.id IS NULL OR (classification.state='rejected'
              AND 'rans-unverified-momentum-scheme'=ANY(classification.reasons)
              AND ${steadySchemeStatusSql(sql`raw.id`)}='unverified'))
        LIMIT 1
      `);
      // Absence of a verdict is not a failed calculation. Retain the original
      // claim until the independent verifier has a decisive classification.
      if (unclassified) return { kind: "waiting" as const, reason: "classification" as const };
      // Read the selected point/classification/custody together without taking
      // canonical row locks outside the cache scope. This decision retires only
      // the historical job; later cache/review changes still own canonical truth.
      const unpublished =
        await connection.execute(sql`SELECT raw.id, raw.regime, raw.evidence_payload->>'fidelity' AS fidelity,
          selected.regime AS selected_regime, selected.evidence_payload->>'fidelity' AS selected_fidelity,
          (selected.airfoil_id = raw.airfoil_id
            AND selected.simulation_preset_revision_id = raw.simulation_preset_revision_id
            AND selected.aoa_deg = raw.aoa_deg
            AND result.airfoil_id = raw.airfoil_id
            AND result.simulation_preset_revision_id = raw.simulation_preset_revision_id
            AND result.aoa_deg = raw.aoa_deg) AS selected_exact_cell,
          (selected.status = 'done' AND selected.valid_for_polar AND selected_class.state = 'accepted'
            AND ${requestedOrderEligibleSql(sql`selected.id`)}) AS selected_accepted,
          (result.status = 'done' AND result.source = 'solved'
            AND result.sim_job_id = selected.sim_job_id
            AND owner.status IN ('done','failed','cancelled')
            AND (owner.ingest_lease_token IS NULL OR owner.ingest_lease_expires_at <= clock_timestamp())
            AND coalesce(selected."solvedAt",selected."createdAt") >= coalesce(raw."solvedAt",raw."createdAt")
            AND NOT ${progressiveBenchmarkAttemptSql(sql`selected.id`)}
            AND EXISTS (
              SELECT 1 FROM solver_evidence_archives archive
              JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
              JOIN solver_evidence_artifact_members member ON member.archive_id=archive.id
              JOIN solver_evidence_artifacts manifest ON manifest.id=member.artifact_id
              WHERE archive.result_attempt_id=selected.id AND archive.result_id=result.id AND archive.state='current'
                AND manifest.result_attempt_id=selected.id AND manifest.result_id=result.id AND manifest.kind='manifest'
                AND manifest.sim_job_id=selected.sim_job_id AND manifest.engine_job_id=selected.engine_job_id
                AND manifest.airfoil_id=selected.airfoil_id AND manifest.aoa_deg=selected.aoa_deg
                AND manifest.sha256 ~ '^[0-9a-fA-F]{64}$' AND manifest.byte_size>0
                AND length(trim(manifest.storage_key))>0 AND length(trim(manifest.mime_type))>0
                AND blob."verifiedAt" IS NOT NULL
            )) AS selected_retained_owner
        FROM result_attempts raw
        JOIN result_classifications classification ON classification.result_attempt_id = raw.id
        JOIN results result ON result.id = raw.result_id
        LEFT JOIN result_attempts selected ON selected.id = result.current_result_attempt_id AND selected.result_id = result.id
        LEFT JOIN result_classifications selected_class ON selected_class.result_attempt_id = selected.id
        LEFT JOIN sim_jobs owner ON owner.id=result.sim_job_id
        WHERE raw.id IN (${sql.join(
          finalAttemptIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )})
          AND raw.status = 'done' AND raw.valid_for_polar AND classification.state = 'accepted'
          AND ${requestedOrderEligibleSql(sql`raw.id`)}
          AND NOT ${progressiveBenchmarkAttemptSql(sql`raw.id`)}
          AND coalesce((SELECT review.verdict FROM result_review_verdicts review WHERE review.result_id = result.id
            AND review."revokedAt" IS NULL ORDER BY review."createdAt" DESC, review.id DESC LIMIT 1), '') NOT IN ('exclude', 'defer')
          AND result.current_result_attempt_id IS DISTINCT FROM raw.id`);
      if (
        job.benchmark_only !== true &&
        unpublished.some(
          (source) => {
            const incomingRank = polarEvidencePublicationRank(
              "accepted", source.fidelity as string | null,
              source.regime as "rans" | "urans" | null,
            );
            const selectedRank = polarEvidencePublicationRank(
              "accepted",
              source.selected_fidelity as string | null,
              source.selected_regime as "rans" | "urans" | null,
            );
            return source.selected_accepted !== true || source.selected_exact_cell !== true ||
              (historical
                ? !stoppedAcceptedIds.includes(String(source.id)) ||
                  source.selected_retained_owner !== true || selectedRank < incomingRank
                : selectedRank <= incomingRank);
          },
        )
      ) {
        if (authoritativeLeaseLoss) {
          const inactive = await settleInactiveUndeliveredExecution(
            connection,
            executionId,
            String(dispatch.promise_id),
          );
          if (inactive) return inactive;
        }
        return {
          kind: "waiting" as const,
          reason: "accepted_point_publication" as const,
          // A real locked recheck found no stopped point it could publish.
          // A valid candidate that merely lost a race must remain urgent.
          cancelledPublicationBlocked: historical === "cancelled" && !stoppedAcceptedIds.length,
        };
      }
    }
    await acknowledgeProgressiveCfdExecutionStop(connection, {
      simJobId: executionId,
      proof: retained.report.stopProof!,
    });
    let recoveryWarning: string | null = null;
    try {
      const promotions = await recoveryPromotions(
        connection,
        envelope,
        retained,
        prepared,
      );
      if (promotions === null)
        return { kind: "waiting" as const, reason: "promotion_trigger" };
      await recordProgressiveCfdRecoveryPlans(
        connection,
        executionId,
        promotions,
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (
        !(error instanceof ProgressiveCfdEvidenceScopeClosed) &&
        message !== "Obsolete or settled progressive CFD execution scope" &&
        !message.includes(
          "Numerical recovery changed the exact original RANS promotion scope",
        )
      )
        throw error;
      recoveryWarning = message;
    }
    const status = retained.report.status;
    await connection.execute(sql`UPDATE sim_jobs SET status = CASE WHEN status = 'cancelled'
        OR (status = 'ingesting' AND ingest_lease_previous_status = 'cancelled') THEN 'cancelled'::sim_job_status
        ELSE ${status.state === "completed" ? "done" : status.state === "cancelled" ? "cancelled" : "failed"}::sim_job_status END,
      engine_state = ${status.state}, completed_cases = ${status.completed_cases}, total_cases = ${status.total_cases},
      "ingestedAt" = clock_timestamp(), "finishedAt" = clock_timestamp(), "updatedAt" = clock_timestamp(),
      error = ${recoveryWarning ?? (status.state === "completed" ? null : (status.message ?? "Remote execution stopped"))},
      ingest_lease_token = NULL, ingest_lease_previous_status = NULL, ingest_lease_claimed_at = NULL, ingest_lease_expires_at = NULL
      WHERE id = ${executionId}::uuid`);
    await releaseResultClaimsForJob(connection, executionId, [
      "queued",
      "running",
    ]);
    await retireSettledProgressivePromise(connection, executionId);
    return {
      kind: "settled" as const,
      counts: await settleProgressiveCfdExecution(connection, executionId),
    };
  });
}
