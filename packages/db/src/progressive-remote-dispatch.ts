import { sql, type SQL } from "drizzle-orm";
import { effectiveProgressiveStageSql, progressiveFastBindingSql } from "./progressive-execution-policy";
import type { PolarRequest } from "../../engine-client/src/types";
import type { DB } from "./client";
import { progressiveSolverOwnerLock } from "./progressive-solver-lock";
import { canonicalAnalysisJson } from "./analysis-target";
import { progressiveCfdEffectiveBudgetSql } from "./progressive-cfd-budget-extension";
import { assertRhoTailExecutionOwner, RhoTailAuthorityError } from "./progressive-fast-rho-tail";
import { usesFastFiniteD, usesFastRhoTail, usesFastGasSelector } from "../../engine-client/src/fast-rho-tail";
import { assertProgressiveCheckpointExecutionOwner } from "./progressive-checkpoint-authority";
import { FAST_WAKE_MESHER } from "./progressive-fast-wake";
import { assertRegisteredShortWorkOnlyDispatch } from "./registered-short-work-only";
import {
  sealProgressiveRemoteExecution,
  verifyProgressiveRemoteExecution,
  type ProgressiveRemoteExecutionEnvelope,
} from "./progressive-remote-execution";

export async function progressiveRemoteReservedSlots(
  db: DB,
  solverId: string,
): Promise<number> {
  const [row] = await db.execute(sql`
    SELECT coalesce(sum(dispatch.cpu_slots), 0)::integer AS reserved
    FROM progressive_remote_dispatches dispatch
    WHERE dispatch.solver_id = ${solverId}::uuid
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
        WHERE stopped.sim_job_id = dispatch.sim_job_id AND stopped.engine_job_id = dispatch.sim_job_id::text)
      AND NOT EXISTS (
        SELECT 1 FROM sim_jobs job
        WHERE job.id = dispatch.sim_job_id
          AND job.status = 'pending'
          AND job.engine_job_id IS NULL
          AND job.engine_state IS NULL
          AND EXISTS (
            SELECT 1 FROM progressive_cfd_attempts attempt
            WHERE attempt.sim_job_id = job.id
          )
          AND NOT EXISTS (
            SELECT 1
            FROM progressive_cfd_attempts attempt
            JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
            WHERE attempt.sim_job_id = job.id
              AND attempt.outcome = 'running'
              AND unit.state = 'leased'
              AND unit.lease_until > clock_timestamp()
          )
      )
  `);
  return Number(row.reserved);
}

/** One row per live assignment, including an issued assignment awaiting start.
 * Shared by capacity and the optional ordering hint; the latter grants no slots. */
export function progressiveRemoteAdmissionReservationsSql(solverId: SQL) {
  return sql`
    SELECT dispatch.sim_job_id, dispatch.cpu_slots
    FROM progressive_remote_dispatches dispatch
    JOIN sync_sweep_promises promise ON promise.id = dispatch.promise_id
    WHERE dispatch.solver_id = ${solverId}
      AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
      AND NOT EXISTS (SELECT 1 FROM progressive_cfd_execution_stops stopped
        WHERE stopped.sim_job_id = dispatch.sim_job_id AND stopped.engine_job_id = dispatch.sim_job_id::text)
      AND NOT EXISTS (
        SELECT 1
        FROM sim_jobs job
        WHERE job.id = dispatch.sim_job_id
          AND (
            job.status IN ('done', 'failed')
            OR job.engine_state IN ('completed', 'failed', 'cancelled')
            OR (
              job.status = 'cancelled'
              AND (
                job.engine_state = 'cancelled'
                OR (job.engine_job_id IS NULL AND job.engine_state IS NULL)
              )
            )
            OR (
              job.status = 'pending'
              AND job.engine_job_id IS NULL
              AND job.engine_state IS NULL
              AND EXISTS (
                SELECT 1 FROM progressive_cfd_attempts attempt
                WHERE attempt.sim_job_id = job.id
              )
              AND NOT EXISTS (
                SELECT 1
                FROM progressive_cfd_attempts attempt
                JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id
                WHERE attempt.sim_job_id = job.id
                  AND attempt.outcome = 'running'
                  AND unit.state = 'leased'
                  AND unit.lease_until > clock_timestamp()
              )
            )
          )
      )
  `;
}

export function progressiveRemoteAdmissionReservedSlotsSql(solverId: SQL) {
  return sql`SELECT coalesce(sum(reservation.cpu_slots), 0)::integer AS reserved
    FROM (${progressiveRemoteAdmissionReservationsSql(solverId)}) reservation`;
}

export async function progressiveRemoteAdmissionReservedSlots(
  db: DB,
  solverId: string,
): Promise<number> {
  const [row] = await db.execute(progressiveRemoteAdmissionReservedSlotsSql(sql`${solverId}::uuid`));
  return Number(row.reserved);
}

export function progressiveRemoteActivePromiseIdsSql(solverId: string | SQL) {
  const owner = typeof solverId === "string" ? sql`${solverId}::uuid` : solverId;
  return sql`
    SELECT promise.id FROM sync_sweep_promises promise
    LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.promise_id = promise.id
      AND dispatch.solver_id = promise.registered_solver_id
    LEFT JOIN progressive_cfd_execution_stops stopped ON stopped.sim_job_id = dispatch.sim_job_id
      AND stopped.engine_job_id = dispatch.sim_job_id::text
    WHERE promise.registered_solver_id = ${owner}
      AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
      AND stopped.sim_job_id IS NULL
  `;
}

export async function progressiveRemoteActivePromiseCount(
  db: DB,
  solverId: string,
): Promise<number> {
  const [row] = await db.execute(sql`SELECT count(*)::integer AS count
    FROM (${progressiveRemoteActivePromiseIdsSql(solverId)}) active_promises`);
  return Number(row.count);
}

export async function clearHubWorkerPayloadFields(
  db: DB,
  limit = 512,
): Promise<number> {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 2_000)
    throw new Error("Invalid hub dispatch payload cleanup limit");
  const rows = await db.execute(sql`
    WITH candidates AS MATERIALIZED (
      SELECT job.id
      FROM sim_jobs job
      JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id = job.id
      JOIN sync_api_settings settings ON settings.id = 1
      WHERE NOT settings.remote_solver_enabled
        AND job.status IN ('done', 'failed', 'cancelled')
        AND job."ingestedAt" IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM progressive_cfd_execution_stops stopped
          WHERE stopped.sim_job_id = job.id
            AND stopped.engine_job_id = job.id::text
        )
        AND NOT EXISTS (
          SELECT 1 FROM sync_remote_result_deliveries delivery
          WHERE delivery.sim_job_id = job.id
            AND delivery.state IN ('pending', 'pushing', 'retry_wait')
        )
        AND (
          job.request_payload ? 'remoteSolver'
          OR job.request_payload ? 'solverId'
          OR job.request_payload ? 'syncPromiseId'
          OR job.request_payload ? 'upstreamBaseUrl'
          OR job.request_payload ? 'remoteProgressiveExecution'
        )
      ORDER BY job."updatedAt", job.id
      LIMIT ${limit}
      FOR UPDATE OF job SKIP LOCKED
    )
    UPDATE sim_jobs job
    SET request_payload = request_payload
      - 'remoteSolver'
      - 'solverId'
      - 'syncPromiseId'
      - 'upstreamBaseUrl'
      - 'remoteProgressiveExecution',
      "updatedAt" = clock_timestamp()
    FROM candidates
    WHERE job.id = candidates.id
    RETURNING job.id
  `);
  return rows.length;
}

export async function bindProgressiveRemoteDispatch(
  db: DB,
  input: { simJobId: string; promiseId: string; solverId: string; steadyMaintenanceWindowId?: string },
): Promise<{
  replayed: boolean;
  envelope: ProgressiveRemoteExecutionEnvelope;
}> {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [state] = await connection.execute(sql`
      SELECT enabled, admission_fence_active, disk_admission_blocked FROM sweeper_state WHERE id = 1
    `);
    const [role] = await connection.execute(
      sql`SELECT remote_solver_enabled FROM sync_api_settings LIMIT 1`,
    );
    if (
      !state?.enabled ||
      state.admission_fence_active ||
      state.disk_admission_blocked ||
      role?.remote_solver_enabled
    )
      throw new Error(
        "The hub does not currently admit remote campaign dispatch",
      );
    const [solver] = await connection.execute(sql`
      SELECT id, cpu_capacity, cpu_budget, max_active_polar_promises FROM registered_remote_solvers
      WHERE id = ${input.solverId}::uuid AND revoked_at IS NULL ${progressiveSolverOwnerLock}
    `);
    if (!solver)
      throw new Error("Remote execution owner is missing or revoked");
    const [existing] = await connection.execute(sql`
      SELECT * FROM progressive_remote_dispatches WHERE sim_job_id = ${input.simJobId}::uuid
    `);
    if (existing) {
      const envelope = verifyProgressiveRemoteExecution(existing.envelope, {
        solverId: input.solverId, promiseId: input.promiseId,
        executionId: input.simJobId, contentSignature: String(existing.content_signature),
      });
      await assertRhoTailExecutionOwner(connection, {
        request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
      });
      await assertProgressiveCheckpointExecutionOwner(connection, {
        request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
      });
      return {
        replayed: true,
        envelope,
      };
    }
    const [job] = await connection.execute(sql`
      SELECT job.airfoil_id, job.simulation_preset_revision_id, job.admission_cpu_slots, job.request_payload
      FROM sim_jobs job WHERE job.id = ${input.simJobId}::uuid
        AND job.status = 'pending' AND job.engine_job_id IS NULL AND job.engine_state IS NULL
      FOR UPDATE
    `);
    if (!job)
      throw new Error("Remote dispatch requires an unsubmitted hub execution");
    const payload = job.request_payload as {
      engineRequest: PolarRequest;
      progressive: unknown;
      fastPilotWindowId?: unknown;
      fastFiniteD?: ProgressiveRemoteExecutionEnvelope["fastFiniteD"];
      fastRhoRollout?: ProgressiveRemoteExecutionEnvelope["fastRhoRollout"];
    };
    const envelope = sealProgressiveRemoteExecution({
      solverId: input.solverId,
      promiseId: input.promiseId,
      request: payload.engineRequest,
      scope: payload.progressive,
      fastFiniteD: payload.fastFiniteD,
      fastRhoRollout: payload.fastRhoRollout,
    });
    if (envelope.scope.executionId !== input.simJobId)
      throw new Error(
        "Remote dispatch cannot replace the hub execution identity",
      );
    const selector = usesFastGasSelector(envelope.request);
    const finite = usesFastFiniteD(envelope.request);
    if (finite || selector || usesFastRhoTail(envelope.request)) {
      const { rhoTailWorkerReady } = await import("./progressive-fast-rho-tail-policy");
      const compact = envelope.request.solver?.fast_rho_tail_version===2;
      if ((finite || compact) && (job.admission_cpu_slots!==1 || (envelope.fastRhoRollout
          ? payload.fastPilotWindowId!==undefined : typeof payload.fastPilotWindowId!=="string")))
        throw new RhoTailAuthorityError("Compact FAST rho tail requires one exact authority and one slot");
      if (!await rhoTailWorkerReady(connection,input.solverId,finite ? "finite_d" : selector
        ? envelope.request.solver?.fast_gas_selector_version===2 ? "gas_selector_v2" : "gas_selector"
        : compact ? "rho_tail_v2" : "rho_tail"))
        throw new RhoTailAuthorityError("Selected solver has no current FAST gas pilot readiness");
      await assertRhoTailExecutionOwner(connection, {
        request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
      });
    }
    await assertProgressiveCheckpointExecutionOwner(connection, {
      request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
    });
    const [promise] = await connection.execute(sql`
      SELECT promise.id, promise.aoa_count FROM sync_sweep_promises promise
      WHERE promise.id = ${input.promiseId}::uuid
        AND (promise.registered_solver_id IS NULL OR promise.registered_solver_id = ${input.solverId}::uuid)
        AND promise.airfoil_id = ${job.airfoil_id}::uuid
        AND promise.simulation_preset_revision_id = ${job.simulation_preset_revision_id}::uuid
        AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
      FOR UPDATE
    `);
    if (!promise)
      throw new Error(
        "Remote dispatch promise does not own the exact active execution scope",
      );
    const [assignedPromise] = await connection.execute(sql`
      UPDATE sync_sweep_promises SET registered_solver_id = ${input.solverId}::uuid
      WHERE id = ${input.promiseId}::uuid AND registered_solver_id IS NULL
      RETURNING id
    `);
    if (!assignedPromise) {
      const [owner] = await connection.execute(sql`
        SELECT registered_solver_id FROM sync_sweep_promises WHERE id = ${input.promiseId}::uuid
      `);
      if (owner?.registered_solver_id !== input.solverId)
        throw new Error(
          "Remote dispatch promise belongs to another execution owner",
        );
    }
    const promised = await connection.execute(sql`
      SELECT aoa_deg FROM sync_sweep_promise_points WHERE promise_id = ${input.promiseId}::uuid
        AND airfoil_id = ${job.airfoil_id}::uuid AND simulation_preset_revision_id = ${job.simulation_preset_revision_id}::uuid
        AND status = 'active' ORDER BY aoa_deg FOR UPDATE
    `);
    const angles = envelope.scope.units
      .map((unit) => unit.alpha)
      .sort((left, right) => left - right);
    if (
      Number(promise.aoa_count) !== angles.length ||
      canonicalAnalysisJson(promised.map((row) => row.aoa_deg)) !==
        canonicalAnalysisJson(angles)
    )
      throw new Error(
        "Remote dispatch promise changes the exact owned angle list",
      );
    const solverRequest = envelope.request.solver;
    const steady = solverRequest?.force_transient === false && solverRequest.transient_fallback === false
      && solverRequest.urans_fidelity === undefined && solverRequest.urans_quality_recovery === undefined
      && !envelope.scope.continuation && !envelope.request.continue_from;
    const current = await connection.execute(sql`
      SELECT attempt.token, unit.id AS unit_id, unit.aoa_deg,
        CASE WHEN EXISTS (
          SELECT 1 FROM progressive_cfd_budget_extensions extension
          WHERE extension.unit_id = unit.id
            AND extension.state = 'claimed'
            AND extension.claim_attempt_token = attempt.token
        ) THEN LEAST(
          ${progressiveCfdEffectiveBudgetSql(sql`unit`)} - unit.active_seconds,
          (SELECT extension.extension_seconds
           FROM progressive_cfd_budget_extensions extension
           WHERE extension.unit_id = unit.id
             AND extension.state = 'claimed'
             AND extension.claim_attempt_token = attempt.token
           LIMIT 1)
        ) ELSE ${progressiveCfdEffectiveBudgetSql(sql`unit`)} - unit.active_seconds END AS remaining_seconds
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id AND unit.lease_token = attempt.token
      JOIN progressive_work work ON work.id = unit.work_id
      JOIN progressive_generations generation ON generation.id = work.generation_id
      JOIN calculation_epochs epoch ON epoch.id = generation.epoch_id AND epoch.current
      JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE attempt.sim_job_id = ${input.simJobId}::uuid AND attempt.outcome = 'running'
        AND attempt.execution_recipe_id = ${envelope.scope.recipeId}
        AND unit.state = 'leased' AND unit.lease_until > clock_timestamp()
        AND generation.id = ${envelope.scope.generationId}::uuid AND epoch.id = ${envelope.scope.epochId}::uuid
        AND generation.status = 'active' AND ${effectiveProgressiveStageSql()} = work.stage AND work.stage = ${envelope.scope.stage}
        AND ${progressiveFastBindingSql(sql`${steady} AND unit.recipe#>>'{selection,solver}' = ${solverRequest?.flow_solver_family ?? null}`)}
        AND (${finite || usesFastRhoTail(envelope.request)} OR NOT EXISTS (
          SELECT FROM progressive_fast_rho_tail_claims tail WHERE tail.attempt_token=attempt.token
          UNION ALL SELECT FROM progressive_fast_rho_cohort_members cohort WHERE cohort.attempt_token=attempt.token
          UNION ALL SELECT FROM progressive_fast_rho_rollout_members rollout WHERE rollout.attempt_token=attempt.token))
        AND (${usesFastGasSelector(envelope.request)} OR NOT EXISTS (
          SELECT FROM progressive_fast_gas_selector_claims selector WHERE selector.attempt_token=attempt.token))
        AND (${envelope.request.mesh?.mesher === FAST_WAKE_MESHER} OR NOT EXISTS (
          SELECT FROM progressive_fast_wake_claims wake WHERE wake.attempt_token=attempt.token))
        AND work.target_id = ${envelope.scope.targetId} AND work.state = 'pending'
        AND generation.plan_revision_id = campaign.current_plan_revision_id
        AND ${payload.fastPilotWindowId!==undefined ? sql`campaign.status='paused'` : sql`campaign.status IN ('active', 'attention')`}
      ORDER BY attempt.token FOR UPDATE OF generation, work, unit, attempt
    `);
    const [attemptCount] = await connection.execute(sql`
      SELECT count(*)::integer AS count FROM progressive_cfd_attempts WHERE sim_job_id = ${input.simJobId}::uuid
    `);
    if (
      Number(attemptCount.count) !== current.length ||
      canonicalAnalysisJson(current.map((row) => row.token)) !==
        canonicalAnalysisJson([...envelope.scope.tokens].sort())
    )
      throw new Error(
        "Remote dispatch no longer owns the current campaign execution attempts",
      );
    for (const unit of envelope.scope.units) {
      const owned = current.find((row) => row.token === unit.token);
      if (
        !owned ||
        owned.unit_id !== unit.unitId ||
        Number(owned.aoa_deg) !== unit.alpha ||
        Number(owned.remaining_seconds) !== unit.activeBudgetSeconds
      )
        throw new Error(
          "Remote dispatch changed an owned physical unit or remaining allocation",
        );
    }
    const slots = Number(job.admission_cpu_slots);
    const capacity =
      Number(solver.cpu_budget) > 0
        ? Math.min(Number(solver.cpu_budget), Number(solver.cpu_capacity))
        : Number(solver.cpu_capacity);
    const requestedProcesses =
      envelope.request.resources?.solver_processes ?? 1;
    if (
      !Number.isSafeInteger(slots) ||
      slots < 1 ||
      slots !== requestedProcesses ||
      !Number.isSafeInteger(capacity) ||
      capacity < 1 ||
      slots +
        (await progressiveRemoteAdmissionReservedSlots(
          connection,
          input.solverId,
        )) >
        capacity
    )
      throw new Error(
        "Remote execution exceeds the exact available CPU reservation",
      );
    const active = await progressiveRemoteActivePromiseCount(
      connection,
      input.solverId,
    );
    if (active > Number(solver.max_active_polar_promises))
      throw new Error("Remote execution exceeds the registered promise policy");
    const [finalState] = await connection.execute(sql`
      SELECT enabled, admission_fence_active, disk_admission_blocked
      FROM sweeper_state WHERE id = 1
    `);
    if (
      !finalState?.enabled ||
      finalState.admission_fence_active ||
      finalState.disk_admission_blocked
    )
      throw new Error(
        "The hub stopped remote campaign dispatch during exact binding",
      );
    await assertRegisteredShortWorkOnlyDispatch(connection, envelope, input.steadyMaintenanceWindowId, payload.fastPilotWindowId);
    await connection.execute(sql`
      INSERT INTO progressive_remote_dispatches (sim_job_id, promise_id, solver_id, cpu_slots, content_signature, envelope)
      VALUES (${input.simJobId}::uuid, ${input.promiseId}::uuid, ${input.solverId}::uuid, ${slots},
        ${envelope.contentSignature}, ${JSON.stringify(envelope)}::jsonb)
    `);
    return { replayed: false, envelope };
  });
}
