import { sql } from "drizzle-orm";
import type { DB } from "./client";
import { effectiveProgressiveStageSql } from "./progressive-execution-policy";
import { canonicalAnalysisJson } from "./analysis-target";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import { isFastWakeRequestV1, usesFastWake } from "../../engine-client/src/fast-wake";
import { assertRegisteredShortWorkOnlyDispatch, RegisteredShortWorkOnlyWait } from "./registered-short-work-only";
import { observedProgressiveRemoteCapabilities } from "./progressive-remote-capabilities";
import { assertRhoTailExecutionOwner, gasSelectorRequestVersion, rhoTailRequestVersion, RhoTailAuthorityError } from "./progressive-fast-rho-tail";
import { usesFastFiniteD, usesFastRhoTail, usesFastGasSelector } from "../../engine-client/src/fast-rho-tail";
import { assertProgressiveCheckpointExecutionOwner, ProgressiveCheckpointAuthorityError } from "./progressive-checkpoint-authority";

export const PROGRESSIVE_REMOTE_START_LEASE_SECONDS = 900;
export const PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS =
  PROGRESSIVE_REMOTE_START_LEASE_SECONDS * 1000;

export type ProgressiveRemoteStartDecision =
  | {
      kind: "authorized";
      executionId: string;
      contentSignature: string;
      authorizedAt: string;
      expiresAt: string;
    }
  | { kind: "wait" | "stop"; reason: string };

export async function authorizeProgressiveRemoteStart(
  db: DB,
  input: { solverId: string; executionId: string; contentSignature: string; pilotWindowId?: string },
): Promise<ProgressiveRemoteStartDecision> {
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    const [state] = await connection.execute(sql`
      SELECT enabled, admission_fence_active, disk_admission_blocked FROM sweeper_state WHERE id = 1 FOR SHARE
    `);
    const [settings] = await connection.execute(sql`
      SELECT enabled, remote_solver_enabled FROM sync_api_settings WHERE id = 1
    `);
    const [dispatch] = await connection.execute(sql`
      SELECT envelope, content_signature, promise_id FROM progressive_remote_dispatches
      WHERE sim_job_id = ${input.executionId}::uuid AND solver_id = ${input.solverId}::uuid
    `);
    if (!dispatch)
      return {
        kind: "stop",
        reason: "The worker does not own this assignment",
      };
    const initialEnvelope = verifyProgressiveRemoteExecution(
      dispatch.envelope,
      {
        ...input,
        promiseId: String(dispatch.promise_id),
      },
    );
    const assignedStage = effectiveProgressiveStageSql(
      "generation",
      sql`${initialEnvelope.scope.targetId}`,
      sql`${initialEnvelope.scope.stage}::smallint`,
    );
    const [generation] = await connection.execute(sql`
      SELECT generation.status, ${assignedStage} AS stage, campaign.status AS campaign_status,
        generation.plan_revision_id = campaign.current_plan_revision_id AS current_plan
      FROM progressive_generations generation JOIN sim_campaigns campaign ON campaign.id = generation.campaign_id
      WHERE generation.id = ${initialEnvelope.scope.generationId}::uuid AND generation.epoch_id = ${initialEnvelope.scope.epochId}::uuid
      FOR SHARE OF campaign, generation
    `);
    if (
      !generation ||
      generation.status !== "active" ||
      !generation.current_plan ||
      Number(generation.stage) !== initialEnvelope.scope.stage ||
      !["active", "attention", "paused"].includes(
        String(generation.campaign_status),
      )
    )
      return {
        kind: "stop",
        reason: "The campaign no longer owns this execution stage",
      };
    const finite = usesFastFiniteD(initialEnvelope.request);
    const rho = usesFastRhoTail(initialEnvelope.request);
    const compact = initialEnvelope.request.solver?.fast_rho_tail_version === 2;
    const gas = usesFastGasSelector(initialEnvelope.request);
    const wake = usesFastWake(initialEnvelope.request);
    const [solver] = await connection.execute(sql`
      SELECT id, last_heartbeat_at > clock_timestamp() - interval '2 minutes' AS recent
        ${finite || wake || rho || gas ? sql`, metadata, auth_token_hash IS NOT NULL AND credential_version > 0 AS authenticated` : sql``}
      FROM registered_remote_solvers WHERE id = ${input.solverId}::uuid AND revoked_at IS NULL FOR SHARE
    `);
    const [lockedDispatch] = await connection.execute(sql`
      SELECT envelope, content_signature, promise_id FROM progressive_remote_dispatches
      WHERE sim_job_id = ${input.executionId}::uuid AND solver_id = ${input.solverId}::uuid FOR UPDATE
    `);
    const [job] = await connection.execute(sql`
      SELECT status, engine_job_id, request_payload, request_payload->'remoteStartAuthorization' AS authorization
      FROM sim_jobs WHERE id = ${input.executionId}::uuid FOR UPDATE
    `);
    const [promise] = await connection.execute(sql`
      SELECT status, "expiresAt" > clock_timestamp() AS active, "expiresAt" AS expires_at
      FROM sync_sweep_promises WHERE id = ${initialEnvelope.promiseId}::uuid FOR UPDATE
    `);
    if (
      !solver ||
      !lockedDispatch ||
      String(dispatch.content_signature) !== input.contentSignature ||
      String(lockedDispatch.content_signature) !==
        String(dispatch.content_signature) ||
      String(lockedDispatch.promise_id) !== String(dispatch.promise_id)
    )
      return {
        kind: "stop",
        reason: "The worker does not own this assignment",
      };
    const envelope = verifyProgressiveRemoteExecution(lockedDispatch.envelope, {
      ...input,
      promiseId: String(lockedDispatch.promise_id),
    });
    if (
      canonicalAnalysisJson(envelope.scope) !==
      canonicalAnalysisJson(initialEnvelope.scope)
    )
      return {
        kind: "stop",
        reason: "The registered request differs from the immutable assignment",
      };
    const [stopped] = await connection.execute(sql`
      SELECT sim_job_id FROM progressive_cfd_execution_stops WHERE sim_job_id = ${input.executionId}::uuid
    `);
    if (
      !job ||
      ["done", "failed", "cancelled"].includes(String(job.status)) ||
      stopped ||
      promise?.status !== "active" ||
      !promise.active ||
      epoch?.id !== envelope.scope.epochId
    )
      return {
        kind: "stop",
        reason:
          "The assignment is stopped, expired or belongs to an obsolete calculation",
      };
    const units = await connection.execute(sql`
      SELECT attempt.token, unit.id, unit.aoa_deg, unit.lease_until,
        unit.lease_until > clock_timestamp() AS fresh
      FROM progressive_cfd_attempts attempt
      JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id AND unit.lease_token = attempt.token
      JOIN progressive_work work ON work.id = unit.work_id
      WHERE attempt.sim_job_id = ${input.executionId}::uuid AND attempt.outcome = 'running'
        AND attempt.execution_recipe_id = ${envelope.scope.recipeId} AND unit.state = 'leased'
        AND work.generation_id = ${envelope.scope.generationId}::uuid AND work.stage = ${envelope.scope.stage}
        AND work.target_id = ${envelope.scope.targetId} AND work.state = 'pending'
      ORDER BY attempt.token FOR UPDATE OF work, unit, attempt
    `);
    if (
      canonicalAnalysisJson(units.map((unit) => unit.token)) !==
        canonicalAnalysisJson([...envelope.scope.tokens].sort()) ||
      units.some(
        (unit) =>
          !unit.fresh ||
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
        reason: "The exact case ownership has expired or changed",
      };
    const pilotWindowId = (job.request_payload as Record<string,unknown>)?.fastPilotWindowId;
    if (
      !state?.enabled ||
      state.admission_fence_active ||
      state.disk_admission_blocked ||
      !settings?.enabled ||
      settings.remote_solver_enabled ||
      !solver.recent ||
      input.pilotWindowId !== pilotWindowId ||
      (finite && pilotWindowId===undefined) ||
      canonicalAnalysisJson((job.request_payload as Record<string,unknown>).fastFiniteD ?? null)!==
        canonicalAnalysisJson(envelope.fastFiniteD ?? null) ||
      (compact && (envelope.fastRhoRollout ? pilotWindowId!==undefined : typeof pilotWindowId!=="string")) ||
      (generation.campaign_status === "paused") !== (pilotWindowId !== undefined)
    )
      return {
        kind: "wait",
        reason:
          "New remote execution is paused or its authenticated heartbeat is stale",
      };
    const [permissions] = await connection.execute(sql`
      SELECT EXISTS (SELECT 1 FROM sync_api_permissions WHERE data_type = 'sweeps' AND can_fetch) AS fetch,
        EXISTS (SELECT 1 FROM sync_api_permissions WHERE data_type = 'polars' AND can_push) AS push
    `);
    if (!permissions.fetch || !permissions.push)
      return {
        kind: "wait",
        reason: "The existing sweep or polar transfer permission is disabled",
      };
    if (
      canonicalAnalysisJson((job.request_payload as Record<string,unknown>).fastRhoRollout ?? null) !==
        canonicalAnalysisJson(envelope.fastRhoRollout ?? null) ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).engineRequest,
      ) !== canonicalAnalysisJson(envelope.request) ||
      canonicalAnalysisJson(
        (job.request_payload as Record<string, unknown>).progressive,
      ) !== canonicalAnalysisJson(envelope.scope)
    )
      return {
        kind: "stop",
        reason: "The registered request differs from the immutable assignment",
      };
    try {
      await assertRhoTailExecutionOwner(connection, {
        request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
      });
      await assertProgressiveCheckpointExecutionOwner(connection, {
        request: envelope.request, scope: envelope.scope, remoteSolverId: input.solverId,
      });
    } catch (error) {
      if (!(error instanceof ProgressiveCheckpointAuthorityError || error instanceof RhoTailAuthorityError)) throw error;
      return { kind: "stop", reason: error.message };
    }
    // The solver and campaign locks above serialize this check with window
    // activation/end and policy disable. Never replay a previous authorization
    // across a changed window, even if the campaign has since been resumed.
    let pilotDeadline: number | undefined;
    try {
      pilotDeadline = await assertRegisteredShortWorkOnlyDispatch(connection,envelope,undefined,pilotWindowId,true);
    } catch (error) {
      if (!(error instanceof RegisteredShortWorkOnlyWait)) throw error;
      return { kind:"wait",reason:error.message };
    }
    const [clock] = await connection.execute(
      sql`SELECT clock_timestamp() AS now`,
    );
    const now = new Date(clock.now as string | Date);
    if (finite) {
      const worker = observedProgressiveRemoteCapabilities(solver.metadata, now);
      if (!solver.authenticated || pilotDeadline===undefined || worker?.fastFiniteDVersion!==1 ||
          worker.fastFiniteDEngineBuild!==envelope.fastFiniteD?.engineBuild)
        return {kind:"wait",reason:"Selected worker has not confirmed the reviewed FAST finite D engine"};
    }
    if (rho) {
      const worker = observedProgressiveRemoteCapabilities(solver.metadata, now);
      if (!solver.authenticated || rhoTailRequestVersion(envelope.request)!==(compact ? 2 : 1) ||
          (compact ? worker?.fastRhoTailV2Version !== 2 || pilotDeadline===undefined : worker?.fastRhoTailVersion !== 1))
        return { kind: "wait", reason: `Selected worker has not confirmed FAST rho tail v${compact ? 2 : 1}` };
    }
    if (gas) {
      const version = gasSelectorRequestVersion(envelope.request);
      const worker = observedProgressiveRemoteCapabilities(solver.metadata, now);
      if (!solver.authenticated || !version ||
          (version===2 ? worker?.fastGasSelectorV2Version : worker?.fastGasSelectorVersion) !== version)
        return { kind: "wait", reason: "Selected worker has not confirmed the requested FAST gas selector version" };
    }
    if (wake && (!solver.authenticated || !isFastWakeRequestV1(envelope.request) ||
        observedProgressiveRemoteCapabilities(solver.metadata, now)?.fastWakeVersion !== 1))
      return { kind: "wait", reason: "Selected worker has not confirmed FAST wake v1" };
    if (job.authorization) {
      const authorization = job.authorization as Extract<
        ProgressiveRemoteStartDecision,
        { kind: "authorized" }
      >;
      if (
        authorization.kind !== "authorized" ||
        authorization.executionId !== input.executionId ||
        authorization.contentSignature !== input.contentSignature ||
        Object.keys(authorization).length !== 5 ||
        !Number.isFinite(Date.parse(authorization.authorizedAt)) ||
        Date.parse(authorization.authorizedAt) > now.getTime() ||
        Date.parse(authorization.expiresAt) -
          Date.parse(authorization.authorizedAt) >
          PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS ||
        (pilotDeadline !== undefined && Date.parse(authorization.expiresAt) > pilotDeadline) ||
        !(Date.parse(authorization.expiresAt) > now.getTime())
      )
        return {
          kind: "stop",
          reason: "The original start authorization expired or changed",
        };
      return authorization;
    }
    if (job.status !== "pending" || job.engine_job_id !== null)
      return {
        kind: "stop",
        reason:
          "This assignment already crossed its initial submission boundary",
      };
    const authorization = {
      kind: "authorized" as const,
      executionId: input.executionId,
      contentSignature: input.contentSignature,
      authorizedAt: now.toISOString(),
      expiresAt: new Date(
        Math.min(
          now.getTime() + PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS,
          pilotDeadline ?? Infinity,
          new Date(promise.expires_at as string | Date).getTime(),
          ...units.map((unit) =>
            new Date(unit.lease_until as string | Date).getTime(),
          ),
        ),
      ).toISOString(),
    };
    if (Date.parse(authorization.expiresAt) <= now.getTime())
      return {
        kind: "stop",
        reason: "The case lease expired before start authorization",
      };
    await connection.execute(sql`
      UPDATE sim_jobs SET request_payload = jsonb_set(request_payload, '{remoteStartAuthorization}', ${JSON.stringify(authorization)}::jsonb)
      WHERE id = ${input.executionId}::uuid
    `);
    return authorization;
  });
}
