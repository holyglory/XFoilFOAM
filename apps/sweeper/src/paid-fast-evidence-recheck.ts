import { sql } from "drizzle-orm";
import {
  analysisContentHash, canonicalAnalysisJson, type DB,
  progressiveReportedPointSources, verifyProgressiveRemoteExecution,
} from "@aerodb/db";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "@aerodb/db/attempt-evidence-digest";
import type { AttemptEvidenceArchiveReader } from "@aerodb/db/attempt-evidence-reader";
import { tryProgressiveAdmissionLock } from "@aerodb/db/progressive-admission-lock";
import { effectiveProgressiveStageSql } from "@aerodb/db/progressive-execution-policy";
import { fastRansCreditSql } from "@aerodb/db/progressive-fast-rans-credit";
import { paidWakeSpentSql } from "@aerodb/db/progressive-fast-wake-history";
import { assertProgressiveRemoteEvidenceAttempt } from "@aerodb/db/progressive-remote-evidence-receipts";
import { resolveProgressiveRemoteEvidence } from "@aerodb/db/progressive-remote-evidence";
import { assertProgressiveRemotePhysicalCase } from "@aerodb/db/progressive-remote-point-projection";
import { progressiveEvidencePreservesGeometry } from "@aerodb/db/progressive-evidence-geometry";
import {
  readProgressiveRemoteRetention, progressiveRetentionReader, withPreparedProgressiveRemoteRetention,
} from "@aerodb/db/progressive-remote-retention";
import { assertProgressiveStorageEvidenceRecoveryRole } from "@aerodb/db/progressive-storage-recovery-scope";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-execution-stop-proof";
import type { SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { preparePublicationHistories } from "./attempt-publication-history";
import { classifyRetainedProgressiveEvidence } from "./progressive-retained-classification";
import { promoteRetainedProgressiveAttempts } from "./progressive-remote-settlement";

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const GAP = "single-use paid-history FAST wake closed without an accepted hold";

export interface PaidFastEvidenceRecheckInput {
  executionId: string;
  unitId: string;
  attemptToken: string;
  resultAttemptId: string;
  mode: "dry-run" | "apply";
  expectedSignature?: string;
}

export interface PaidFastEvidenceRecheckReceipt {
  version: 1;
  kind: "paid-fast-evidence-recheck";
  mode: "dry-run" | "apply";
  result: "eligible" | "rechecked";
  reviewSha256: string;
  executionId: string;
  unitId: string;
  attemptToken: string;
  resultAttemptId: string;
  fullFastCredit: true;
  newAttempts: 0;
  addedActiveSeconds: 0;
}

export function validatePaidFastEvidenceRecheck(input: PaidFastEvidenceRecheckInput) {
  if (![input.executionId, input.unitId, input.attemptToken, input.resultAttemptId].every(id => UUID.test(id)) ||
      !["dry-run", "apply"].includes(input.mode) ||
      (input.mode === "apply" ? !/^[0-9a-f]{64}$/.test(input.expectedSignature ?? "") : input.expectedSignature != null))
    throw new Error("Paid FAST recheck requires one exact execution, unit, claim and raw attempt; apply requires its reviewed SHA256");
}

/** One existing paid claim only. The preview runs the complete transaction and
 * rolls it back. Apply repeats every check against the same reviewed state.
 * No scheduler, engine, retry, window or grant writer is called here. */
export async function recheckPaidFastEvidence(db: DB, input: PaidFastEvidenceRecheckInput,
  options: { signal?: AbortSignal; attemptReader?: AttemptEvidenceArchiveReader } = {}): Promise<PaidFastEvidenceRecheckReceipt> {
  validatePaidFastEvidenceRecheck(input);
  assertProgressiveStorageEvidenceRecoveryRole();
  options.signal?.throwIfAborted();
  const refuse = () => { throw new Error("Paid FAST recheck lost its exact stopped, unowned, current evidence or full credit proof"); };
  const rollback = new Error("rollback paid FAST evidence preview");
  let receipt: PaidFastEvidenceRecheckReceipt | undefined;
  // Refuse a broad or mismatched job before any cold report/attempt read.
  // The locked transaction below authenticates this binding again.
  const [dispatch]=await db.execute(sql`SELECT envelope,solver_id,promise_id,content_signature
    FROM progressive_remote_dispatches WHERE sim_job_id=${input.executionId}::uuid`);
  if (!dispatch) return refuse();
  const preflight=verifyProgressiveRemoteExecution(dispatch.envelope,{
    executionId:input.executionId,solverId:String(dispatch.solver_id),promiseId:String(dispatch.promise_id),
    contentSignature:String(dispatch.content_signature),
  });
  if (preflight.scope.stage!==2 || preflight.scope.units.length!==1 || preflight.scope.units[0].unitId!==input.unitId ||
      preflight.scope.units[0].token!==input.attemptToken) return refuse();
  const sources=await db.execute(sql`SELECT result_attempt_id,storage_only FROM progressive_remote_evidence_receipts
    WHERE sim_job_id=${input.executionId}::uuid ORDER BY result_attempt_id LIMIT 2`);
  if (sources.length!==1 || sources[0].result_attempt_id!==input.resultAttemptId || sources[0].storage_only!==false) return refuse();
  return withPreparedProgressiveRemoteRetention(db, input.executionId, options.attemptReader ?? progressiveRetentionReader(), async () => {
    const histories = await preparePublicationHistories(db, sql`a.id=${input.resultAttemptId}::uuid AND a.sim_job_id=${input.executionId}::uuid`);
    try {
      await db.transaction(async transaction => {
        const connection = transaction as unknown as DB;
        await connection.execute(sql`SET LOCAL lock_timeout='3s'`);
        await connection.execute(sql`SET LOCAL statement_timeout='20s'`);
        if (!(await tryProgressiveAdmissionLock(connection))) throw new Error("Paid FAST recheck admission is busy");
        const [initial] = await connection.execute(sql`SELECT campaign_id,request_payload#>>'{progressive,epochId}' AS epoch_id
          FROM sim_jobs WHERE id=${input.executionId}::uuid`);
        if (!initial) return refuse();
        const [epoch] = await connection.execute(sql`SELECT id FROM calculation_epochs
          WHERE id=${initial.epoch_id}::uuid AND current FOR SHARE`);
        const [campaign] = await connection.execute(sql`SELECT id,current_plan_revision_id FROM sim_campaigns
          WHERE id=${initial.campaign_id}::uuid AND status='paused' FOR UPDATE`);
        if (!epoch || !campaign) return refuse();
        const [owner] = await connection.execute(sql`
          SELECT attempt.token,attempt.sim_job_id,attempt.outcome,attempt.active_seconds,attempt.finished_at,
            unit.id,unit.state,unit.attempts,unit.active_seconds AS unit_seconds,unit.active_budget_seconds,
            generation.id AS generation_id,generation.epoch_id,work.target_id,unit.aoa_deg,recipe.execution_revision_id,
            recipe.id AS recipe_id,revision.snapshot,target.physical,airfoil.points,
            raw.result_id,raw.airfoil_id,to_jsonb(raw) AS raw_row,${attemptDigestColumns(sql`raw`,true)},
            evidence.evidence_signature,stopped.proof,stopped.proof_signature,
            dispatch.envelope,dispatch.solver_id,dispatch.promise_id,dispatch.content_signature,
            promise.status AS promise_status,remote.sequence,remote.point_content_signature,
            (SELECT jsonb_agg(jsonb_build_object('archive',to_jsonb(archive),'blob',to_jsonb(blob)) ORDER BY archive.id)
              FROM solver_evidence_archives archive JOIN solver_evidence_blobs blob ON blob.id=archive.blob_id
              WHERE archive.result_attempt_id=raw.id) AS archives
          FROM progressive_cfd_attempts attempt
          JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
          JOIN progressive_work work ON work.id=unit.work_id
          JOIN progressive_generations generation ON generation.id=work.generation_id
          JOIN polar_analysis_targets target ON target.id=work.target_id
          JOIN airfoils airfoil ON airfoil.id=target.airfoil_id
          JOIN progressive_cfd_execution_recipes recipe ON recipe.id=attempt.execution_recipe_id
          JOIN simulation_preset_revisions revision ON revision.id=recipe.execution_revision_id
          JOIN progressive_cfd_evidence evidence ON evidence.attempt_token=attempt.token
          JOIN result_attempts raw ON raw.id=evidence.result_attempt_id AND raw.sim_job_id=attempt.sim_job_id
          JOIN progressive_remote_evidence_receipts remote ON remote.result_attempt_id=raw.id AND remote.sim_job_id=attempt.sim_job_id
            AND NOT remote.storage_only
          JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=attempt.sim_job_id
          JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id AND promise.status<>'active'
          JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id=attempt.sim_job_id
          JOIN results cell ON cell.id=raw.result_id
          WHERE attempt.token=${input.attemptToken}::uuid AND unit.id=${input.unitId}::uuid
            AND raw.id=${input.resultAttemptId}::uuid AND attempt.sim_job_id=${input.executionId}::uuid
            AND attempt.outcome='failed' AND attempt.error=${GAP} AND attempt.finished_at IS NOT NULL AND attempt.active_seconds>0
            AND unit.state='gap' AND unit.error=${GAP} AND unit.attempts=3
            AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
            AND work.stage=2 AND work.state IN ('pending','gap') AND ${effectiveProgressiveStageSql()}=2
            AND generation.campaign_id=${campaign.id}::uuid AND generation.epoch_id=${epoch.id}::uuid
            AND generation.plan_revision_id=${campaign.current_plan_revision_id}::uuid AND generation.status='active'
            AND NOT generation.benchmark_only AND ${paidWakeSpentSql(sql`unit.id`,sql`attempt.token`)}
            AND EXISTS (SELECT FROM progressive_fast_wake_grants grant_row
              JOIN progressive_fast_wake_disables disabled USING(review_sha256)
              JOIN registered_short_work_only_windows window_row
                ON window_row.plan->>'wakeReviewSha256'=grant_row.review_sha256
                AND window_row.solver_id=dispatch.solver_id AND window_row.ended_at IS NOT NULL
              JOIN sim_jobs original_job ON original_job.id=attempt.sim_job_id
                AND original_job.request_payload->>'fastPilotWindowId'=window_row.id::text
              WHERE grant_row.unit_id=unit.id)
            AND NOT EXISTS (SELECT FROM progressive_cfd_attempts newer WHERE newer.unit_id=unit.id
              AND (newer.started_at,newer.token)>(attempt.started_at,attempt.token))
            AND NOT EXISTS (SELECT FROM progressive_cfd_recovery_plans recovery
              WHERE recovery.unit_id=unit.id AND recovery.parent_attempt_token=attempt.token)
            AND raw.status='done' AND raw.valid_for_polar AND raw.regime='rans'
            AND cell.status='pending' AND cell.current_result_attempt_id IS NULL AND cell.sim_job_id IS NULL
          FOR UPDATE OF generation,work,unit,attempt
        `);
        if (!owner || !matchesOriginalAttemptDigest(owner,owner.evidence_signature)) return refuse();
        const [job] = await connection.execute(sql`SELECT status,engine_state,"ingestedAt",engine_job_id,request_payload
          FROM sim_jobs WHERE id=${input.executionId}::uuid AND status='done' AND engine_state='completed'
            AND "ingestedAt" IS NOT NULL AND engine_job_id=${input.executionId}
            AND ingest_lease_token IS NULL AND ingest_lease_expires_at IS NULL FOR UPDATE`);
        if (!job) return refuse();
        const envelope = verifyProgressiveRemoteExecution(owner.envelope,{
          executionId:input.executionId,solverId:String(owner.solver_id),promiseId:String(owner.promise_id),
          contentSignature:String(owner.content_signature),
        });
        if (envelope.scope.stage!==2 || envelope.scope.generationId!==owner.generation_id || envelope.scope.epochId!==epoch.id ||
            envelope.scope.recipeId!==owner.recipe_id || envelope.scope.targetId!==owner.target_id || envelope.scope.units.length!==1 ||
            envelope.scope.units[0].token!==input.attemptToken || envelope.scope.units[0].unitId!==input.unitId ||
            envelope.scope.units[0].alpha!==owner.aoa_deg ||
            canonicalAnalysisJson(envelope.request)!==canonicalAnalysisJson((job.request_payload as Record<string,unknown>).engineRequest) ||
            canonicalAnalysisJson(envelope.scope)!==canonicalAnalysisJson((job.request_payload as Record<string,unknown>).progressive)) return refuse();
        const proof = owner.proof as Parameters<typeof validateProgressiveExecutionStopProof>[0];
        validateProgressiveExecutionStopProof(proof);
        if (proof.job_id!==input.executionId || analysisContentHash(proof)!==owner.proof_signature ||
            proof.ownership_basis!=="recorded_execution_namespace") return refuse();
        const retained = await readProgressiveRemoteRetention(connection,input.executionId);
        if (retained.kind!=="retained" || retained.report.status.state!=="completed" || !retained.report.result ||
            retained.sources.length!==1 || retained.sources[0].resultAttemptId!==input.resultAttemptId ||
            retained.sources[0].storageOnly || !retained.sources[0].archived) return refuse();
        const source = retained.sources[0];
        const final = progressiveReportedPointSources({...retained.report.result,
          polars:retained.report.result.polars.map(polar=>({...polar,attempts:[]}))});
        if (final.length!==1 || final[0].contentSignature!==source.delivery.progressiveEvidence.pointContentSignature) return refuse();
        await assertProgressiveRemoteEvidenceAttempt(connection,{...source.delivery,resultAttemptId:input.resultAttemptId});
        const resolved = await resolveProgressiveRemoteEvidence(connection,source.delivery);
        if (!resolved) return refuse();
        assertProgressiveRemotePhysicalCase(resolved,owner.snapshot as SimulationSetupSnapshot);
        const physical=owner.physical as Parameters<typeof progressiveEvidencePreservesGeometry>[0];
        if (analysisContentHash(physical)!==owner.target_id ||
            canonicalAnalysisJson(physical.geometry)!==canonicalAnalysisJson(envelope.request.airfoil.points) ||
            canonicalAnalysisJson((owner.points as Array<{x:number;y:number}>).map(({x,y})=>[x,y]))!==canonicalAnalysisJson(physical.geometry) ||
            !progressiveEvidencePreservesGeometry(physical,owner.evidence_payload as Record<string,unknown>)) return refuse();
        const reviewSha256=analysisContentHash(JSON.parse(JSON.stringify({version:1,executionId:input.executionId,unitId:input.unitId,
          attemptToken:input.attemptToken,resultAttemptId:input.resultAttemptId,owner,job,report:analysisContentHash(retained.report)})));
        if (input.mode==='apply' && reviewSha256!==input.expectedSignature)
          throw new Error("Paid FAST evidence changed since the reviewed preview");
        await classifyRetainedProgressiveEvidence(connection,{jobIds:[input.executionId]});
        options.signal?.throwIfAborted();
        await connection.execute(sql`SELECT id FROM solver_evidence_archives
          WHERE result_attempt_id=${input.resultAttemptId}::uuid FOR SHARE`);
        // Stage only mutable scheduling resolution inside this transaction.
        // The unchanged full production credit predicate below must approve
        // before any resolution or classification becomes visible.
        await connection.execute(sql`UPDATE progressive_cfd_attempts SET outcome='complete',error=NULL
          WHERE token=${input.attemptToken}::uuid AND outcome='failed'`);
        await connection.execute(sql`UPDATE progressive_cfd_units SET state='complete',error=NULL
          WHERE id=${input.unitId}::uuid AND state='gap'`);
        const [credit] = await connection.execute(sql`SELECT ${fastRansCreditSql()} AS credited
          FROM progressive_cfd_units unit JOIN progressive_work work ON work.id=unit.work_id
          JOIN progressive_generations generation ON generation.id=work.generation_id WHERE unit.id=${input.unitId}::uuid`);
        if (credit?.credited!==true) return refuse();
        if (!(await promoteRetainedProgressiveAttempts(connection,{
          executionId:input.executionId,airfoilId:String(owner.airfoil_id),simulationPresetRevisionId:String(owner.execution_revision_id),
          attemptIds:[input.resultAttemptId],stoppedPublication:true,
        },histories))) return refuse();
        const [published] = await connection.execute(sql`SELECT current_result_attempt_id FROM results WHERE id=${owner.result_id}::uuid`);
        if (published?.current_result_attempt_id!==input.resultAttemptId) return refuse();
        options.signal?.throwIfAborted();
        receipt={version:1,kind:'paid-fast-evidence-recheck',mode:input.mode,result:input.mode==='apply' ? 'rechecked' : 'eligible',
          reviewSha256,executionId:input.executionId,unitId:input.unitId,attemptToken:input.attemptToken,resultAttemptId:input.resultAttemptId,
          fullFastCredit:true,newAttempts:0,addedActiveSeconds:0};
        if (input.mode==='dry-run') throw rollback;
      });
    } catch (error) { if (error!==rollback) throw error; }
    if (!receipt) return refuse();
    return receipt;
  });
}
