import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";
import { attemptDigestColumns, matchesOriginalAttemptDigest } from "./attempt-evidence-digest";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS } from "./progressive-remote-start";
import { assertProgressiveCheckpointExecutionOwner, ProgressiveCheckpointAuthorityError } from "./progressive-checkpoint-authority";

const FINAL_CASE_REPORT_DELAY_MS = 30 * 60_000;
const RUNTIME_CLOCK_SKEW_MS = 30_000;

export async function readProgressiveRemoteContinuation(
  db: DB,
  input: { solverId: string; executionId: string; contentSignature: string },
): Promise<{ kind: "continue" | "stop"; reason: string }> {
  return db.transaction(
    async (transaction) => {
      const connection = transaction as unknown as DB;
      const [epoch] = await connection.execute(
        sql`SELECT id, clock_timestamp() AS checked_at FROM calculation_epochs WHERE current`,
      );
      const [dispatch] = await connection.execute(sql`
      SELECT dispatch.envelope, dispatch.promise_id FROM progressive_remote_dispatches dispatch
      JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
      WHERE dispatch.sim_job_id = ${input.executionId}::uuid AND dispatch.solver_id = ${input.solverId}::uuid
    `);
      if (!dispatch)
        return {
          kind: "stop",
          reason: "The worker no longer owns this execution",
        };
      const envelope = verifyProgressiveRemoteExecution(dispatch.envelope, {
        ...input,
        promiseId: String(dispatch.promise_id),
      });
      const assignedStage = effectiveProgressiveStageSql(
        "generation",
        sql`${envelope.scope.targetId}`,
        sql`${envelope.scope.stage}::smallint`,
      );
      const [generation] = await connection.execute(sql`
      SELECT generation.status, generation.campaign_id, ${assignedStage} AS stage, generation.plan_revision_id, campaign.current_plan_revision_id,
        campaign.status AS campaign_status
      FROM progressive_generations generation JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE generation.id = ${envelope.scope.generationId}::uuid AND generation.epoch_id = ${envelope.scope.epochId}::uuid
    `);
      if (
        epoch?.id !== envelope.scope.epochId ||
        generation?.status !== "active" ||
        Number(generation.stage) !== envelope.scope.stage ||
        generation.plan_revision_id !== generation.current_plan_revision_id ||
        !["active", "attention", "paused"].includes(
          String(generation.campaign_status),
        )
      )
        return {
          kind: "stop",
          reason:
            "The campaign or calculation stage no longer owns this execution",
        };
      const [job] = await connection.execute(sql`
      SELECT job.status, job.campaign_id, job.engine_job_id, job.request_payload, promise.registered_solver_id,
        promise.status AS promise_status, promise."expiresAt" > clock_timestamp() AS promise_live,
        EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped WHERE stopped.sim_job_id = job.id) AS stopped
      FROM sim_jobs job JOIN sync_sweep_promises promise ON promise.id = ${envelope.promiseId}::uuid
      WHERE job.id = ${input.executionId}::uuid
    `);
      if (
        !job ||
        job.campaign_id !== generation.campaign_id ||
        job.registered_solver_id !== input.solverId ||
        job.stopped ||
        ["done", "failed", "cancelled"].includes(String(job.status)) ||
        (job.engine_job_id !== null &&
          job.engine_job_id !== input.executionId) ||
        job.promise_status !== "active" ||
        !job.promise_live
      )
        return {
          kind: "stop",
          reason: "The assigned execution is stopped, cancelled or expired",
        };
      const payload = job.request_payload as Record<string, unknown>;
      const authorization = payload.remoteStartAuthorization as
        | Record<string, unknown>
        | undefined;
      const authorizedAt =
        typeof authorization?.authorizedAt === "string"
          ? Date.parse(authorization.authorizedAt)
          : NaN;
      const expiresAt =
        typeof authorization?.expiresAt === "string"
          ? Date.parse(authorization.expiresAt)
          : NaN;
      if (
        !authorization ||
        Object.keys(authorization).length !== 5 ||
        authorization.kind !== "authorized" ||
        authorization.executionId !== input.executionId ||
        authorization.contentSignature !== input.contentSignature ||
        !Number.isFinite(authorizedAt) ||
        !Number.isFinite(expiresAt) ||
        authorizedAt > new Date(epoch.checked_at as string | Date).getTime() ||
        expiresAt <= authorizedAt ||
        expiresAt - authorizedAt > PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS ||
        canonicalAnalysisJson(payload.engineRequest) !==
          canonicalAnalysisJson(envelope.request) ||
        canonicalAnalysisJson(payload.progressive) !==
          canonicalAnalysisJson(envelope.scope)
      )
        return {
          kind: "stop",
          reason: "The execution has no unchanged original start authorization",
        };
      const units = await connection.execute(sql`
      SELECT attempt.token, attempt.outcome, attempt.owner, attempt.finished_at, attempt.active_seconds AS attempt_seconds,
        attempt.execution_recipe_id, recipe.execution_revision_id, unit.id, unit.aoa_deg, unit.state,
        unit.active_seconds, ${progressiveCfdEffectiveBudgetSql(sql`unit`)} AS effective_budget_seconds,
        unit.lease_token, unit.lease_owner, unit.lease_until,
        NOT EXISTS (SELECT 1 FROM progressive_cfd_attempts newer WHERE newer.unit_id = unit.id
          AND (newer.started_at, newer.token) > (attempt.started_at, attempt.token)) AS latest_attempt,
        work.generation_id, work.target_id, work.stage, work.state AS work_state
      FROM progressive_cfd_attempts attempt JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_cfd_execution_recipes recipe ON recipe.id = attempt.execution_recipe_id
      WHERE attempt.sim_job_id = ${input.executionId}::uuid ORDER BY attempt.token
    `);
      if (
        units.length !== envelope.scope.units.length ||
        units.some(
          (unit) =>
            unit.execution_recipe_id !== envelope.scope.recipeId ||
            unit.generation_id !== envelope.scope.generationId ||
            unit.target_id !== envelope.scope.targetId ||
            Number(unit.stage) !== envelope.scope.stage ||
            (unit.outcome === "running" && (!unit.latest_attempt || unit.work_state !== "pending")) ||
            !envelope.scope.units.some(
              (expected) =>
                expected.token === unit.token &&
                expected.unitId === unit.id &&
                expected.alpha === Number(unit.aoa_deg),
            ),
        )
      )
        return {
          kind: "stop",
          reason: "The execution no longer owns its exact case attempts",
        };
      const ownedSibling = units.some((unit) => unit.outcome === "running" && unit.state === "leased" &&
        unit.lease_token === unit.token && unit.lease_owner === unit.owner && unit.lease_until !== null &&
        Number(unit.active_seconds) < Number(unit.effective_budget_seconds));
      const runningUnits = units.filter((unit) => unit.outcome === "running");
      const finalizing = !ownedSibling && runningUnits.length > 0;
      // The shared-mesh URANS march visits angles in increasing order. Earlier
      // saved cases cannot substitute for the last unfinished case's live guard.
      const finalizingAlpha = Math.max(...runningUnits.map((unit) => Number(unit.aoa_deg)));
      for (const unit of units.filter((unit) => unit.outcome === "running" || finalizing)) {
        const effectiveBudget = Number(unit.effective_budget_seconds);
        const total = Number(unit.active_seconds);
        const measured = Number(unit.attempt_seconds);
        const finished = unit.outcome !== "running";
        if (!finished && unit.state === "leased" && unit.lease_token === unit.token &&
            unit.lease_owner === unit.owner && unit.lease_until !== null && total < effectiveBudget) continue;

        const expected = envelope.scope.units.find((expected) => expected.token === unit.token)!;
        // Ingestion clears only the exhausted case's lease. It must not revoke
        // its siblings or interrupt the final case's packaging. Neither path
        // grants further compute, a new lease, or a successful point outcome.
        if (job.engine_job_id !== input.executionId ||
            (finished ? !unit.latest_attempt || unit.work_state !== "pending" || unit.finished_at === null ||
              !["complete", "failed"].includes(String(unit.outcome)) || !["complete", "gap"].includes(String(unit.state))
              : unit.state !== "blocked") ||
            unit.lease_token !== null || unit.lease_owner !== null || unit.lease_until !== null ||
            !Number.isFinite(total) || !Number.isFinite(measured) || measured < 0 ||
            (!finished && (measured < expected.activeBudgetSeconds || total < effectiveBudget)) || total < measured ||
            expected.activeBudgetSeconds > effectiveBudget - (total - measured))
          return { kind: "stop", reason: "The execution no longer owns its exact case attempts" };

        const [runtime] = await connection.execute(sql`
          SELECT engine_job_id, active_seconds, limit_seconds, solver_running, observed_at, observation, observation_signature
          FROM progressive_cfd_runtime_progress WHERE attempt_token = ${unit.token}::uuid
        `);
        const observation = runtime?.observation as {
          job_id?: unknown; observed_at?: string; case?: { chord?: unknown; speed?: unknown; aoa_deg?: unknown;
            solver_active_seconds?: unknown; limit_seconds?: unknown; solver_running?: unknown };
        } | undefined;
        const runtimeGuard = runtime?.engine_job_id === input.executionId && runtime.solver_running === false &&
          Number(runtime.active_seconds) === measured && Number(runtime.limit_seconds) === expected.activeBudgetSeconds &&
          analysisContentHash(observation) === runtime.observation_signature && observation?.job_id === input.executionId &&
          typeof observation.observed_at === "string" &&
          Date.parse(observation.observed_at) === new Date(runtime.observed_at as string | Date).getTime() &&
          observation.case?.chord === envelope.request.chord_lengths![0] && observation.case.speed === envelope.request.speeds![0] &&
          observation.case.aoa_deg === expected.alpha && observation.case.solver_active_seconds === measured &&
          observation.case.limit_seconds === expected.activeBudgetSeconds && observation.case.solver_running === false;
        if (finalizing && !finished && expected.alpha === finalizingAlpha) {
          const age = new Date(epoch.checked_at as string | Date).getTime() -
            new Date(runtime?.observed_at as string | Date).getTime();
          if (!runtimeGuard || !Number.isFinite(age) || age < -RUNTIME_CLOCK_SKEW_MS || age > FINAL_CASE_REPORT_DELAY_MS)
            return { kind: "stop", reason: "The final case has no fresh authenticated stopped-solver budget guard" };
        }
        if (runtimeGuard && !finished) continue;

        const [evidence] = await connection.execute(sql`
          SELECT receipt.evidence_signature, ${attemptDigestColumns(sql`raw`, true)}
          FROM progressive_cfd_evidence receipt JOIN result_attempts raw ON raw.id = receipt.result_attempt_id
          WHERE receipt.attempt_token = ${unit.token}::uuid ${finished ? sql`` : sql`AND receipt.budget_guard_exhausted`}
            AND receipt.solver_active_seconds = ${measured}
            AND raw.sim_job_id = ${input.executionId}::uuid AND raw.engine_job_id = ${input.executionId}
            AND raw.simulation_preset_revision_id = ${unit.execution_revision_id}::uuid AND raw.aoa_deg = ${expected.alpha}
          ORDER BY receipt.created_at DESC, receipt.result_attempt_id LIMIT 1
        `);
        const source = evidence?.evidence_payload as {
          solver_active_seconds?: unknown;
          solver_budget?: { version?: unknown; scope?: unknown; limit_seconds?: unknown; exhausted?: unknown };
        } | undefined;
        if (!evidence || !matchesOriginalAttemptDigest(evidence, evidence.evidence_signature) ||
            source?.solver_active_seconds !== measured || (!finished && (source.solver_budget?.version !== 1 ||
            source.solver_budget.scope !== "physical_case_v1" || source.solver_budget.exhausted !== true ||
            source.solver_budget.limit_seconds !== expected.activeBudgetSeconds)))
          return { kind: "stop", reason: "The exhausted case has no authenticated engine budget guard" };
      }
      try {
        await assertProgressiveCheckpointExecutionOwner(connection, {
          request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
        });
      } catch (error) {
        if (!(error instanceof ProgressiveCheckpointAuthorityError)) throw error;
        return { kind: "stop", reason: error.message };
      }
      return {
        kind: "continue",
        reason:
          "The original assigned execution remains owned; this is not permission to start another execution",
      };
    },
    { isolationLevel: "repeatable read", accessMode: "read only" },
  );
}
