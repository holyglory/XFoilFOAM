import { sql } from "drizzle-orm";
import type { EngineExecutionStopProof } from "../../engine-client/src/types";
import { analysisContentHash } from "./analysis-target";
import type { DB } from "./client";
import { acquireProgressiveAdmissionLock } from "./progressive-admission-lock";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import {
  progressiveCfdNeverStartedAttemptCountSql,
  progressiveCfdNoAcceptedHistoryAndSettledSql,
  progressiveCfdOrdinaryRetryHistoryAvailableSql,
} from "./progressive-attempt-budget";
import { validateProgressiveExecutionStopProof } from "./progressive-cfd-settlement";
import { assertProgressiveExecutionIdentity } from "./progressive-execution-identity";

const UUID_RE = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const MAX_REVIEWED_UNITS = 128;
const TERMINAL_JOB_STATUSES = new Set(["done", "failed", "cancelled"]);
const TERMINAL_ENGINE_STATES = new Set(["completed", "failed", "cancelled"]);
const FAST_NO_START_GAP_ERRORS = new Set([
  "stored RANS diagnosis; bounded immutable URANS recovery admitted",
  "unstarted submission retry budget exhausted or history incomplete",
  "terminal execution has no measured case evidence",
  "fast pass has no informative accepted evidence",
]);
type ParentTerminal = "failed" | "completed";

type Candidate = {
  id: string;
  work_id: string;
  generation_id: string;
  epoch_id: string;
  campaign_id: string;
  target_id: string;
  aoa_deg: number;
  stage: number;
  purpose: string;
  state: string;
  work_state: string;
  attempts: number;
  active_seconds: number;
  active_budget_seconds: number;
  error: string | null;
  effective_stage: number | null;
  never_started_attempts: number;
  recorded_attempts: number;
  ordinary_retry_history_available: boolean;
  no_accepted_history_and_settled: boolean;
};

type History = {
  token: string;
  sim_job_id: string | null;
  outcome: string;
  active_seconds: number;
  finished_at: string | Date | null;
  campaign_id: string | null;
  job_status: string | null;
  engine_state: string | null;
  ingested_at: string | Date | null;
  job_finished_at: string | Date | null;
  job_total_cases: number | null;
  job_completed_cases: number | null;
  engine_job_id: string | null;
  generation_id: string | null;
  epoch_id: string | null;
  target_id: string | null;
  progressive_stage: string | null;
  stop_engine_job_id: string | null;
  stop_epoch_id: string | null;
  proof: unknown;
  proof_signature: string | null;
  request_payload: unknown;
  has_evidence: boolean;
  measured_evidence_seconds: number | null;
  has_result_attempt: boolean;
  has_completed_result_attempt: boolean;
  has_artifact: boolean;
  has_runtime_work: boolean;
  runtime: {
    engineJobId: string;
    activeSeconds: number;
    limitSeconds: number;
    solverRunning: boolean;
    exactTime: boolean;
    beforeStop: boolean;
    observation: {
      job_id: string;
      observed_at: string;
      case: { aoa_deg: number; solver_active_seconds: number; limit_seconds: number; solver_running: boolean };
    };
    signature: string;
  } | null;
};

type RecoveryPlan = {
  unit_id: string;
  id: string;
  ordinal: number;
  parent_attempt_token: string;
  parent_job_id: string;
  diagnostic_attempt_id: string | null;
  scope: string;
  reason: string;
  claimed: boolean;
};

type ProtectionFlags = {
  protected: boolean;
};

function isTrue(value: unknown): boolean {
  return value === true || value === "true" || value === "t";
}

function asNumber(value: unknown): number {
  return Number(value);
}

function asCandidate(row: Record<string, unknown>): Candidate {
  return {
    id: String(row.id),
    work_id: String(row.work_id),
    generation_id: String(row.generation_id),
    epoch_id: String(row.epoch_id),
    campaign_id: String(row.campaign_id),
    target_id: String(row.target_id),
    aoa_deg: asNumber(row.aoa_deg),
    stage: asNumber(row.stage),
    purpose: String(row.purpose),
    state: String(row.state),
    work_state: String(row.work_state),
    attempts: asNumber(row.attempts),
    active_seconds: asNumber(row.active_seconds),
    active_budget_seconds: asNumber(row.active_budget_seconds),
    error: row.error == null ? null : String(row.error),
    effective_stage: row.effective_stage == null ? null : asNumber(row.effective_stage),
    never_started_attempts: asNumber(row.never_started_attempts),
    recorded_attempts: asNumber(row.recorded_attempts),
    ordinary_retry_history_available: isTrue(row.ordinary_retry_history_available),
    no_accepted_history_and_settled: isTrue(row.no_accepted_history_and_settled),
  };
}

function hasCurrentScope(candidate: Candidate, campaignStatus: string): boolean {
  return (
    ["active", "attention", "paused"].includes(campaignStatus) &&
    candidate.stage === 2 &&
    candidate.purpose === "initial" &&
    candidate.state === "pending" &&
    candidate.work_state === "pending" &&
    candidate.effective_stage === 2 &&
    candidate.attempts >= 2 &&
    candidate.active_seconds >= 0 &&
    candidate.active_seconds < candidate.active_budget_seconds &&
    candidate.error !== null &&
    FAST_NO_START_GAP_ERRORS.has(candidate.error)
  );
}

async function readHistory(connection: DB, candidate: Candidate): Promise<History[]> {
  return (await connection.execute(sql`
    SELECT history.token, history.sim_job_id, history.outcome, history.active_seconds,
      history.finished_at, job.campaign_id, job.status AS job_status,
      job.engine_state, job."ingestedAt" AS ingested_at, job."finishedAt" AS job_finished_at,
      job.total_cases AS job_total_cases, job.completed_cases AS job_completed_cases,
      job.engine_job_id,
      job.request_payload->'progressive'->>'generationId' AS generation_id,
      job.request_payload->'progressive'->>'epochId' AS epoch_id,
      job.request_payload->'progressive'->>'targetId' AS target_id,
      job.request_payload->'progressive'->>'stage' AS progressive_stage,
      stopped.engine_job_id AS stop_engine_job_id,
      stopped.epoch_id AS stop_epoch_id, stopped.proof,
      stopped.proof_signature, job.request_payload,
      EXISTS (SELECT 1 FROM progressive_cfd_evidence evidence
        WHERE evidence.attempt_token = history.token) AS has_evidence,
      (SELECT max(evidence.solver_active_seconds) FROM progressive_cfd_evidence evidence
        WHERE evidence.attempt_token = history.token) AS measured_evidence_seconds,
      EXISTS (SELECT 1 FROM result_attempts raw
        WHERE raw.sim_job_id = history.sim_job_id) AS has_result_attempt,
      EXISTS (SELECT 1 FROM result_attempts raw
        WHERE raw.sim_job_id = history.sim_job_id AND raw.status = 'done') AS has_completed_result_attempt,
      EXISTS (SELECT 1 FROM solver_evidence_artifacts artifact
        WHERE artifact.sim_job_id = history.sim_job_id) AS has_artifact,
      (EXISTS (SELECT 1 FROM progressive_cfd_attempts sibling
        WHERE sibling.sim_job_id = history.sim_job_id AND sibling.active_seconds > 0)
      OR EXISTS (SELECT 1 FROM progressive_cfd_runtime_progress progress
        JOIN progressive_cfd_attempts sibling ON sibling.token = progress.attempt_token
        WHERE sibling.sim_job_id = history.sim_job_id
          AND (progress.active_seconds > 0 OR progress.solver_running))) AS has_runtime_work,
      CASE WHEN runtime.attempt_token IS NULL THEN NULL ELSE jsonb_build_object(
        'engineJobId',runtime.engine_job_id,'activeSeconds',runtime.active_seconds,
        'limitSeconds',runtime.limit_seconds,'solverRunning',runtime.solver_running,
        'exactTime',runtime.observed_at=(runtime.observation->>'observed_at')::timestamptz,
        'beforeStop',runtime.observed_at<=stopped.observed_at,
        'observation',runtime.observation,'signature',runtime.observation_signature) END AS runtime
    FROM progressive_cfd_attempts history
    LEFT JOIN sim_jobs job ON job.id = history.sim_job_id
    LEFT JOIN progressive_cfd_execution_stops stopped
      ON stopped.sim_job_id = history.sim_job_id
      AND stopped.engine_job_id = job.engine_job_id
    LEFT JOIN progressive_cfd_runtime_progress runtime ON runtime.attempt_token = history.token
    WHERE history.unit_id = ${candidate.id}::uuid
    ORDER BY history.started_at DESC, history.token DESC
  `)) as unknown as History[];
}

function isNeverStartedHistory(item: History): boolean {
  const proof = item.proof;
  return Boolean(
    proof && typeof proof === "object" &&
    (proof as { ownership_basis?: unknown }).ownership_basis === "never_started_cancellation_fence"
  );
}

function parentTerminalForHistory(history: History[]): ParentTerminal | null {
  const recorded = history.filter(item => {
    return !isNeverStartedHistory(item);
  });
  if (recorded.length === 0 && history.length === 2 && history.every(isNeverStartedHistory)) return "failed";
  if (recorded.length !== 1) return null;
  const parent = recorded[0]!;
  if (parent.job_status === "failed" && parent.engine_state === "failed") return "failed";
  if (parent.job_status === "done" && parent.engine_state === "completed") return "completed";
  return null;
}

function hasCompletedParentEvidence(
  item: History,
  authorization: { units: { token: string; unitId: string; alpha: number; activeBudgetSeconds: number }[] },
  runtime: History["runtime"],
): boolean {
  const totalCases = Number(item.job_total_cases);
  const completedCases = Number(item.job_completed_cases);
  return (
    item.job_finished_at !== null &&
    Number.isSafeInteger(totalCases) && totalCases > 0 &&
    totalCases === authorization.units.length &&
    Number.isSafeInteger(completedCases) && completedCases > 0 && completedCases <= totalCases &&
    item.has_completed_result_attempt &&
    (item.has_evidence || item.measured_evidence_seconds !== null || runtime !== null)
  );
}

function validateHistoryCore(
  candidate: Candidate,
  history: History[],
  parentTerminal: ParentTerminal,
  requireCompletedParentEvidence: boolean,
): boolean {
  if (history.length !== candidate.attempts || history.length < 2 || history.length > 3) return false;
  const credited = history.reduce((sum, item) => sum + Number(item.active_seconds), 0);
  // Use the existing cancelled-runtime charge accounting bound; no new solver
  // allowance or uncharged historical work is admitted by this transition.
  if (!Number.isFinite(credited) || Math.abs(credited - candidate.active_seconds) >
      Number.EPSILON * Math.max(1, credited, candidate.active_seconds) * (history.length + 1) * 8) return false;
  let noStarts = 0;
  for (const item of history) {
    if (
      !item.sim_job_id ||
      !item.finished_at ||
      !TERMINAL_JOB_STATUSES.has(String(item.job_status)) ||
      !TERMINAL_ENGINE_STATES.has(String(item.engine_state)) ||
      !item.ingested_at ||
      item.campaign_id !== candidate.campaign_id ||
      item.generation_id !== candidate.generation_id ||
      item.epoch_id !== candidate.epoch_id ||
      item.target_id !== candidate.target_id ||
      item.progressive_stage !== "2" ||
      !item.stop_engine_job_id ||
      item.stop_engine_job_id !== item.engine_job_id ||
      item.stop_epoch_id !== candidate.epoch_id ||
      !item.proof ||
      !item.proof_signature ||
      !Number.isFinite(Number(item.active_seconds)) || Number(item.active_seconds) < 0
    )
      return false;
    try {
      assertProgressiveExecutionIdentity(item.sim_job_id, item.engine_job_id, item.request_payload);
      const authorization = (item.request_payload as { progressive: {
        tokens: string[]; units: { token: string; unitId: string; alpha: number; activeBudgetSeconds: number }[];
      } }).progressive;
      const bindings = authorization.units.filter(unit => unit.token === item.token);
      if (authorization.tokens.filter(token => token === item.token).length !== 1 || bindings.length !== 1 ||
          bindings[0]!.unitId !== candidate.id || bindings[0]!.alpha !== candidate.aoa_deg) return false;
      const proof = item.proof as EngineExecutionStopProof;
      validateProgressiveExecutionStopProof(proof);
      if (
        proof.job_id !== item.engine_job_id ||
        analysisContentHash(proof) !== item.proof_signature
      )
        return false;
      const evidenceSeconds = item.measured_evidence_seconds;
      if (evidenceSeconds !== null && (!Number.isFinite(Number(evidenceSeconds)) ||
          Number(evidenceSeconds) < 0 || Number(evidenceSeconds) > Number(item.active_seconds))) return false;
      if (Number(item.active_seconds) > 0 && !item.runtime && evidenceSeconds === null) return false;
      const runtime = item.runtime;
      if (runtime && (runtime.engineJobId !== item.engine_job_id || runtime.exactTime !== true ||
          runtime.beforeStop !== true || !Number.isFinite(runtime.activeSeconds) || runtime.activeSeconds < 0 ||
          runtime.activeSeconds > Number(item.active_seconds) || runtime.limitSeconds !== bindings[0]!.activeBudgetSeconds ||
          runtime.observation.job_id !== item.engine_job_id ||
          runtime.observation.case.aoa_deg !== candidate.aoa_deg ||
          runtime.observation.case.solver_active_seconds !== runtime.activeSeconds ||
          runtime.observation.case.limit_seconds !== runtime.limitSeconds ||
          runtime.observation.case.solver_running !== runtime.solverRunning ||
          analysisContentHash(runtime.observation) !== runtime.signature)) return false;
      if (proof.ownership_basis === "never_started_cancellation_fence") {
        if (item.outcome !== "cancelled" || item.job_status !== "cancelled" || item.engine_state !== "cancelled" ||
          Number(item.active_seconds) !== 0 || item.has_runtime_work ||
          item.has_evidence ||
          item.has_result_attempt ||
          item.has_artifact) return false;
        noStarts += 1;
      } else if (proof.ownership_basis !== "recorded_execution_namespace" || item.outcome !== "failed" ||
          item.job_status !== (parentTerminal === "completed" ? "done" : "failed") ||
          item.engine_state !== parentTerminal ||
          (requireCompletedParentEvidence && parentTerminal === "completed" &&
            !hasCompletedParentEvidence(item, authorization, runtime))) return false;
    } catch {
      return false;
    }
  }
  return noStarts === 2;
}

/** V2 reuses this exact proof contract; V1 adds its own completed-parent gate. */
function validateHistory(candidate: Candidate, history: History[], parentTerminal: "failed" | "completed" = "failed"): boolean {
  return validateHistoryCore(candidate, history, parentTerminal, false);
}

function validateV1History(candidate: Candidate, history: History[], parentTerminal: ParentTerminal): boolean {
  return validateHistoryCore(candidate, history, parentTerminal, true);
}

function validRecoveryPlans(
  candidate: Candidate,
  history: History[],
  plans: RecoveryPlan[],
): boolean {
  if (history.length === 0) return false;
  if (plans.length === 0) {
    return candidate.error === "unstarted submission retry budget exhausted or history incomplete" ||
      candidate.error === "terminal execution has no measured case evidence" ||
      candidate.error === "fast pass has no informative accepted evidence";
  }
  if (plans.length !== 1) return false;
  const plan = plans[0]!;
  const latest = history[0];
  if (!latest?.sim_job_id) return false;
  return (
    plan.ordinal === 1 &&
    plan.reason === "needs_urans" &&
    ["targeted", "original_sweep"].includes(plan.scope) &&
    plan.claimed === false &&
    plan.diagnostic_attempt_id !== null &&
    plan.parent_attempt_token === latest!.token &&
    plan.parent_job_id === latest!.sim_job_id &&
    candidate.error === "stored RANS diagnosis; bounded immutable URANS recovery admitted"
  );
}

async function hasProtectedState(connection: DB, candidate: Candidate, reviewedPlanId?: string): Promise<boolean> {
  const [flags] = (await connection.execute(sql`
    SELECT (
      EXISTS (SELECT 1 FROM progressive_cfd_recovery_claims claim
        JOIN progressive_cfd_attempts attempt ON attempt.token = claim.attempt_token
        WHERE attempt.unit_id = ${candidate.id}::uuid
          ${reviewedPlanId ? sql`AND claim.recovery_plan_id <> ${reviewedPlanId}::uuid` : sql``})
      OR EXISTS (SELECT 1 FROM progressive_cfd_budget_extensions extension
        WHERE extension.unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_publication_recoveries recovery
        WHERE recovery.unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_publication_recovery_claims claim
        WHERE claim.unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_diagnostic_retry_reviews review
        WHERE review.unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_cfd_evidence_reuses reuse
        WHERE reuse.successor_unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_ambiguous_rans_retry_authorizations ambiguous_authorization
        WHERE ambiguous_authorization.unit_id = ${candidate.id}::uuid)
      OR EXISTS (SELECT 1 FROM progressive_unused_material_claims claim
        WHERE claim.unit_id = ${candidate.id}::uuid)
      OR EXISTS (
        SELECT 1
        FROM progressive_cfd_evidence evidence
        JOIN result_attempts raw ON raw.id = evidence.result_attempt_id
        JOIN result_review_verdicts review ON review.result_id = raw.result_id
        WHERE evidence.attempt_token IN (
          SELECT history.token FROM progressive_cfd_attempts history
          WHERE history.unit_id = ${candidate.id}::uuid
        ) AND review."revokedAt" IS NULL
      )
      OR EXISTS (
        SELECT 1
        FROM progressive_cfd_attempts history
        JOIN sim_jobs job ON job.id = history.sim_job_id
        JOIN sync_sweep_promises promise
          ON promise.id::text = job.request_payload->>'syncPromiseId'
        WHERE history.unit_id = ${candidate.id}::uuid AND promise.status = 'active'
      )
      OR EXISTS (
        SELECT 1
        FROM progressive_cfd_attempts history
        JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = history.sim_job_id
        JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
        WHERE history.unit_id = ${candidate.id}::uuid AND promise.status = 'active'
      )
    ) AS protected
  `)) as unknown as ProtectionFlags[];
  return isTrue(flags?.protected);
}

/** Internal proof reuse. V1 uses the unchanged default failed-parent and
 * all-claims-protected rules. The separate exhausted-claim operator must prove
 * its exact plan and two claims before selecting either explicit exception. */
export const fastNoStartGapProof = { asCandidate, readHistory, validateHistory, hasProtectedState };

export type ProgressiveFastNoStartGapRecoveryInput = {
  campaignId: string;
  expectedCount: number;
  unitIds: readonly string[];
  apply?: boolean;
};

export type ProgressiveFastNoStartGapRecoveryResult = {
  mode: "dry-run" | "apply";
  eligible: number;
  transitioned: number;
  unitIds: string[];
  recoveryKinds: Array<"needs_urans" | "ordinary_no_start">;
};

export async function recoverProgressiveFastNoStartGaps(
  db: DB,
  input: ProgressiveFastNoStartGapRecoveryInput,
): Promise<ProgressiveFastNoStartGapRecoveryResult> {
  if (
    !UUID_RE.test(input.campaignId) ||
    !Number.isSafeInteger(input.expectedCount) ||
    input.expectedCount < 1 ||
    input.expectedCount > MAX_REVIEWED_UNITS ||
    !Array.isArray(input.unitIds) ||
    input.unitIds.length !== input.expectedCount ||
    input.unitIds.some((id) => typeof id !== "string" || !UUID_RE.test(id)) ||
    new Set(input.unitIds.map((id) => id.toLowerCase())).size !== input.unitIds.length
  )
    throw new Error(
      "FAST no-start gap recovery requires a unique, exact, bounded reviewed unit list",
    );

  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    await acquireProgressiveAdmissionLock(connection);
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (!epoch) throw new Error("FAST no-start gap recovery requires the current calculation epoch");
    const [campaign] = await connection.execute(sql`
      SELECT id, status, current_plan_revision_id
      FROM sim_campaigns WHERE id = ${input.campaignId}::uuid FOR UPDATE
    `);
    if (!campaign) throw new Error("FAST no-start gap recovery campaign is missing");

    const ids = sql.join(
      input.unitIds.map((id) => sql`${id}::uuid`),
      sql`, `,
    );
    const candidates = (await connection.execute(sql`
      SELECT unit.id, unit.work_id, unit.attempts, unit.active_seconds, unit.aoa_deg,
        unit.active_budget_seconds, unit.state, unit.error, unit.lease_token,
        unit.lease_owner, unit.lease_until, unit.purpose,
        work.state AS work_state, work.stage, work.target_id,
        generation.id AS generation_id, generation.epoch_id,
        generation.campaign_id, generation.status AS generation_status,
        campaign.status AS campaign_status,
        ${effectiveProgressiveStageSql()} AS effective_stage,
        ${progressiveCfdNeverStartedAttemptCountSql()} AS never_started_attempts,
        (SELECT count(*)::int FROM progressive_cfd_attempts history
          WHERE history.unit_id = unit.id) AS recorded_attempts,
        ${progressiveCfdOrdinaryRetryHistoryAvailableSql()} AS ordinary_retry_history_available,
        ${progressiveCfdNoAcceptedHistoryAndSettledSql()} AS no_accepted_history_and_settled
      FROM progressive_cfd_units unit
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE campaign.id = ${input.campaignId}::uuid
        AND unit.id IN (${ids})
        AND generation.epoch_id = ${epoch.id}::uuid
        AND generation.status = 'active'
        AND generation.plan_revision_id = campaign.current_plan_revision_id
        AND work.stage = 2 AND work.state = 'pending'
        AND unit.state = 'pending'
        AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
        AND (unit.retry_after IS NULL OR unit.retry_after <= clock_timestamp())
      FOR UPDATE OF generation, work, unit
    `)) as unknown as Array<Record<string, unknown>>;
    if (candidates.length !== input.expectedCount)
      throw new Error("FAST no-start gap recovery reviewed unit count changed");

    const plans = (await connection.execute(sql`
      SELECT plan.unit_id, plan.id, plan.ordinal, plan.parent_attempt_token,
        plan.parent_job_id, plan.diagnostic_attempt_id, plan.scope, plan.reason,
        EXISTS (SELECT 1 FROM progressive_cfd_recovery_claims claim
          WHERE claim.recovery_plan_id = plan.id) AS claimed
      FROM progressive_cfd_recovery_plans plan
      WHERE plan.unit_id IN (${ids})
      ORDER BY plan.unit_id, plan.ordinal
    `)) as unknown as RecoveryPlan[];
    const plansByUnit = new Map<string, RecoveryPlan[]>();
    for (const plan of plans) {
      const key = String(plan.unit_id);
      const list = plansByUnit.get(key) ?? [];
      list.push(plan);
      plansByUnit.set(key, list);
    }

    const eligible: Candidate[] = [];
    const recoveryKinds: Array<"needs_urans" | "ordinary_no_start"> = [];
    for (const raw of candidates) {
      const candidate = asCandidate(raw);
      const history = await readHistory(connection, candidate);
      const currentScope = hasCurrentScope(candidate, String(campaign.status));
      const protectedState = await hasProtectedState(connection, candidate);
      const parentTerminal = parentTerminalForHistory(history);
      const valid =
        currentScope &&
        candidate.epoch_id.toLowerCase() === String(epoch.id).toLowerCase() &&
        candidate.campaign_id.toLowerCase() === input.campaignId.toLowerCase() &&
        candidate.recorded_attempts === candidate.attempts &&
        candidate.never_started_attempts === 2 &&
        candidate.ordinary_retry_history_available === false &&
        candidate.no_accepted_history_and_settled === true &&
        !protectedState &&
        parentTerminal !== null &&
        validateV1History(candidate, history, parentTerminal) &&
        validRecoveryPlans(candidate, history, plansByUnit.get(candidate.id) ?? []);
      if (!valid) continue;
      eligible.push(candidate);
      recoveryKinds.push(
        (plansByUnit.get(candidate.id)?.length ?? 0) === 1
          ? "needs_urans"
          : "ordinary_no_start",
      );
    }
    if (eligible.length !== input.expectedCount)
      throw new Error("FAST no-start gap recovery reviewed proof set failed closed");

    if (!input.apply) {
      return {
        mode: "dry-run",
        eligible: eligible.length,
        transitioned: 0,
        unitIds: eligible.map((unit) => unit.id),
        recoveryKinds,
      };
    }

    const transitioned = await connection.execute(sql`
      UPDATE progressive_cfd_units unit
      SET state = 'gap', lease_token = NULL, lease_owner = NULL,
        lease_until = NULL, retry_after = NULL
      WHERE unit.id IN (${sql.join(eligible.map((unit) => sql`${unit.id}::uuid`), sql`, `)})
        AND unit.state = 'pending'
        AND unit.lease_token IS NULL AND unit.lease_owner IS NULL AND unit.lease_until IS NULL
      RETURNING unit.id
    `);
    if (transitioned.length !== input.expectedCount)
      throw new Error("FAST no-start gap recovery transition count changed");
    return {
      mode: "apply",
      eligible: eligible.length,
      transitioned: transitioned.length,
      unitIds: transitioned.map((unit) => String(unit.id)),
      recoveryKinds,
    };
  });
}
