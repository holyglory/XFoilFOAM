import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import {
  canonicalAnalysisJson,
  PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS,
  verifyProgressiveRemoteExecution,
  type DB,
  type ProgressiveRemoteExecutionEnvelope,
} from "@aerodb/db";
import { EngineError, usesFastWake, usesFastRhoTail, usesFastGasSelector, type EngineClient, type JobStatus } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { persistEngineRuntimeForJob } from "./engine-provenance";
import { withGlobalAdmissionPermit } from "./submit-lifecycle";
import { RemoteStartTiming } from "./remote-reconciliation-timing";
import { fetchProgressiveRemote } from "./progressive-remote-http";
import {
  checkpointBindingUnchanged,
  checkpointFileUnchanged,
  pollProgressiveCheckpointStage,
} from "./progressive-checkpoint-stage";

type StartAuthorization = {
  kind: "authorized";
  executionId: string;
  contentSignature: string;
  authorizedAt: string;
  expiresAt: string;
};

export type ProgressiveWorkerSubmitOutcome =
  | { kind: "submitted"; status: JobStatus }
  | {
      kind: "observe" | "waiting" | "stop_required" | "identity_conflict";
      reason: string;
    };

async function localSubmissionReady(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  token?: string,
) {
  const [job] = await db.execute(sql`
    SELECT job.request_payload FROM sim_jobs job
    JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id = 1
    WHERE job.id = ${envelope.scope.executionId}::uuid AND job.status = 'pending' AND job.engine_job_id IS NULL
      AND ${token ? sql`job.engine_state = 'submitting' AND EXISTS (SELECT 1 FROM progressive_worker_submission_intents intent WHERE intent.sim_job_id = job.id AND intent.token = ${token}::uuid)` : sql`job.engine_state IS NULL`}
      AND settings.remote_solver_enabled AND settings.remote_solver_registered_id = ${envelope.solverId}::uuid
      ${usesFastWake(envelope.request) || usesFastRhoTail(envelope.request) || usesFastGasSelector(envelope.request)
        ? sql`AND NOT settings.remote_solver_transfer_paused AND EXISTS (
            SELECT FROM sweeper_state WHERE id=1 AND enabled AND NOT admission_fence_active)`
        : sql``}
      AND promise.id = ${envelope.promiseId}::uuid AND promise.registered_solver_id = ${envelope.solverId}::uuid
      AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
      AND promise.source_base_url = settings.upstream_base_url
      AND job.request_payload->>'upstreamBaseUrl' = settings.upstream_base_url
  `);
  if (!job) return false;
  const payload = job.request_payload as Record<string, unknown>;
  return (
    payload.remoteSolver === true &&
    canonicalAnalysisJson(payload.remoteProgressiveExecution) ===
      canonicalAnalysisJson(envelope) &&
    canonicalAnalysisJson(payload.engineRequest) ===
      canonicalAnalysisJson(envelope.request)
  );
}

/** Release only the exact reservation which never reached the engine call.
 *
 * A queued global-admission timeout is deterministic pre-engine backpressure.
 * Keeping its intent would make the next tick observe a job that this caller
 * never started, while deleting an intent after an engine call could lose
 * uncertain ownership. The job row and intent token are locked together so a
 * retry can claim the same assignment only after this release commits. */
async function releaseUnstartedSubmissionIntent(
  db: DB,
  envelope: ProgressiveRemoteExecutionEnvelope,
  token: string,
): Promise<boolean> {
  let released = false;
  await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`SET LOCAL lock_timeout = '5s'`);
    await tx.execute(sql`SET LOCAL statement_timeout = '5s'`);
    const [owned] = await tx.execute(sql`
      SELECT job.id
      FROM sim_jobs job
      JOIN progressive_worker_submission_intents intent ON intent.sim_job_id = job.id
      WHERE job.id = ${envelope.scope.executionId}::uuid
        AND intent.token = ${token}::uuid
        AND intent.assignment_signature = ${envelope.contentSignature}
        AND job.status = 'pending'
        AND job.engine_state = 'submitting'
        AND job.engine_job_id IS NULL
        AND job.request_payload->>'remoteSolver' = 'true'
        AND job.request_payload#>>'{remoteProgressiveExecution,contentSignature}' = ${envelope.contentSignature}
      FOR UPDATE OF job, intent
    `);
    if (!owned) return;
    const [deleted] = await tx.execute(sql`
      DELETE FROM progressive_worker_submission_intents
      WHERE sim_job_id = ${envelope.scope.executionId}::uuid
        AND token = ${token}::uuid
        AND assignment_signature = ${envelope.contentSignature}
      RETURNING sim_job_id
    `);
    if (!deleted) return;
    const [cleared] = await tx.execute(sql`
      UPDATE sim_jobs
      SET engine_state = NULL, "updatedAt" = clock_timestamp()
      WHERE id = ${envelope.scope.executionId}::uuid
        AND status = 'pending'
        AND engine_state = 'submitting'
        AND engine_job_id IS NULL
        AND NOT EXISTS (
          SELECT 1 FROM progressive_worker_submission_intents intent
          WHERE intent.sim_job_id = sim_jobs.id
        )
      RETURNING id
    `);
    if (!cleared)
      throw new Error("Unstarted progressive submission changed during admission release");
    released = true;
  });
  return released;
}

export async function submitProgressiveRemoteJob(
  db: DB,
  engine: EngineClient,
  executionId: string,
  fetcher: typeof fetch = fetch,
  pilotWindowId?: string,
): Promise<ProgressiveWorkerSubmitOutcome> {
  const timing = new RemoteStartTiming();
  let outcome: ProgressiveWorkerSubmitOutcome | undefined;
  try {
    outcome = await submitTimedRemoteJob(db, engine, executionId, fetcher, timing, pilotWindowId);
    return outcome;
  } finally {
    timing.finish(outcome?.kind ?? "error");
  }
}

async function submitTimedRemoteJob(
  db: DB,
  engine: EngineClient,
  executionId: string,
  fetcher: typeof fetch,
  timing: RemoteStartTiming,
  pilotWindowId?: string,
): Promise<ProgressiveWorkerSubmitOutcome> {
  const [owned] = await db.execute(sql`
    SELECT job.request_payload, promise.id AS promise_id, promise.source_base_url,
      settings.remote_solver_registered_id AS solver_id, settings.remote_solver_auth_token AS auth_token,
      settings.upstream_base_url, EXISTS (SELECT 1 FROM progressive_worker_submission_intents intent WHERE intent.sim_job_id = job.id) AS intended
    FROM sim_jobs job JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id = 1
    WHERE job.id = ${executionId}::uuid AND job.request_payload->>'remoteSolver' = 'true'
      AND promise.registered_solver_id = settings.remote_solver_registered_id
  `);
  if (!owned)
    throw new Error("This worker does not own the progressive execution");
  const payload = owned.request_payload as Record<string, unknown>;
  const rawEnvelope = payload.remoteProgressiveExecution as
    | Record<string, unknown>
    | undefined;
  const envelope = verifyProgressiveRemoteExecution(rawEnvelope, {
    solverId: String(owned.solver_id),
    promiseId: String(owned.promise_id),
    executionId,
    contentSignature: String(rawEnvelope?.contentSignature ?? ""),
  });
  const baseUrl = canonicalRemoteHubBaseUrl(
    String(owned.upstream_base_url ?? ""),
  );
  if (
    !owned.auth_token ||
    baseUrl !== owned.source_base_url ||
    baseUrl !== payload.upstreamBaseUrl
  )
    throw new Error(
      "The progressive execution has no matching authenticated upstream",
    );
  if (payload.progressiveStopOnly != null)
    return {
      kind: "stop_required",
      reason: "The expired historical identity permits only a native cancellation fence",
    };
  if (owned.intended)
    return {
      kind: "observe",
      reason:
        "The durable submission intent requires exact engine reconciliation",
    };
  if (usesFastGasSelector(envelope.request) && pilotWindowId === undefined)
    return { kind: "waiting", reason: "FAST gas selector requires a dedicated window" };
  if (envelope.request.solver?.fast_rho_tail_version === 2 && pilotWindowId === undefined)
    return { kind: "waiting", reason: "Compact FAST rho tail requires a dedicated window" };
  if (pilotWindowId !== undefined && !usesFastWake(envelope.request) && !usesFastRhoTail(envelope.request) &&
      !usesFastGasSelector(envelope.request))
    return { kind: "waiting", reason: "Dedicated FAST window excludes ordinary work" };
  timing.enter("checkpoint");
  const checkpoint = await pollProgressiveCheckpointStage(db, envelope, {
    baseUrl,
    authToken: String(owned.auth_token),
  });
  if (checkpoint.kind !== "ready") return checkpoint;
  // Wait for the existing serialized capacity/safety check before spending
  // any of the hub's fixed start window. The signed request cannot be fitted.
  const ready = await withGlobalAdmissionPermit(
    db,
    executionId,
    "remote",
    envelope.request,
    (connection) => localSubmissionReady(connection, envelope),
    { phase: timing.permit("ready") },
  );
  timing.permitResult = ready.kind;
  if (ready.kind === "operation_error") throw ready.error;
  if (ready.kind !== "accepted")
    return { kind: "waiting", reason: ready.error };
  if (!ready.value) {
    const [intent] = await db.execute(sql`
      SELECT sim_job_id FROM progressive_worker_submission_intents
      WHERE sim_job_id = ${executionId}::uuid AND assignment_signature = ${envelope.contentSignature}
    `);
    if (intent)
      return {
        kind: "observe",
        reason: "Another caller committed the exact submission intent",
      };
    return {
      kind: "waiting",
      reason: "The local worker or promise does not admit this exact execution",
    };
  }
  let pilotSubmission: (() => Promise<JobStatus>) | undefined;
  if (usesFastGasSelector(envelope.request)) {
    if (envelope.scope.stage !== 2 || envelope.scope.units.length !== 1 || envelope.scope.continuation)
      return { kind: "identity_conflict", reason: "Invalid FAST gas selector execution scope" };
    try {
      pilotSubmission = await engine.prepareFastGasSelectorSubmission(envelope.request);
      if (typeof pilotSubmission !== "function")
        return { kind: "waiting", reason: "Selected engine has no FAST gas selector preflight" };
    } catch {
      return { kind: "waiting", reason: `Selected engine has not confirmed FAST gas selector v${envelope.request.solver?.fast_gas_selector_version}` };
    }
  } else if (usesFastRhoTail(envelope.request)) {
    if (envelope.scope.stage !== 2 || envelope.scope.units.length !== 1 || envelope.scope.continuation)
      return { kind: "identity_conflict", reason: "Invalid FAST rho tail execution scope" };
    try {
      pilotSubmission = await engine.prepareFastRhoTailSubmission(envelope.request);
      if (typeof pilotSubmission !== "function")
        return { kind: "waiting", reason: "Selected engine has no FAST rho tail preflight" };
    } catch {
      return { kind: "waiting", reason: `Selected engine has not confirmed FAST rho tail v${envelope.request.solver?.fast_rho_tail_version}` };
    }
  } else if (usesFastWake(envelope.request)) {
    if (envelope.scope.stage !== 2 || envelope.scope.units.length !== 1 || envelope.scope.continuation)
      return { kind: "identity_conflict", reason: "Invalid FAST wake execution scope" };
    try {
      pilotSubmission = await engine.prepareFastWakeSubmission(envelope.request);
      if (typeof pilotSubmission !== "function")
        return { kind: "waiting", reason: "Selected engine has no FAST wake preflight" };
    } catch {
      return { kind: "waiting", reason: "Selected engine has not confirmed FAST wake v1" };
    }
  }
  timing.enter("authorization");
  const requestedAt = performance.now();
  const response = await fetchProgressiveRemote(
    fetcher,
    `${baseUrl}/progressive-executions/${executionId}/start`,
    {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(30_000),
      headers: {
        "content-type": "application/json",
        "x-xfoilfoam-solver-token": String(owned.auth_token),
      },
      body: JSON.stringify({ contentSignature: envelope.contentSignature, pilotWindowId }),
    },
  );
  const body = (await response.json()) as {
    decision?: unknown;
    checkedAt?: unknown;
  } | null;
  const decision = body?.decision as Record<string, unknown> | undefined;
  if (response.status === 409 && decision?.kind === "stop")
    return {
      kind: "stop_required",
      reason: String(decision.reason ?? "The hub withdrew this execution"),
    };
  if (!response.ok)
    throw new Error(
      `Progressive start authorization failed (${response.status})`,
    );
  if (decision?.kind === "wait")
    return {
      kind: "waiting",
      reason: String(decision.reason ?? "The hub paused new work"),
    };
  if (
    decision?.kind !== "authorized" ||
    Object.keys(decision).length !== 5 ||
    decision.executionId !== executionId ||
    decision.contentSignature !== envelope.contentSignature ||
    typeof decision.authorizedAt !== "string" ||
    typeof decision.expiresAt !== "string"
  )
    throw new Error("The hub did not authorize the exact assigned execution");
  const duration =
    Date.parse(decision.expiresAt) - Date.parse(decision.authorizedAt);
  if (
    !Number.isFinite(duration) ||
    duration <= 0 ||
    duration > PROGRESSIVE_REMOTE_START_AUTHORIZATION_MS
  )
    throw new Error("The hub returned an invalid bounded start authorization");
  const checkedAt =
    typeof body?.checkedAt === "string" ? Date.parse(body.checkedAt) : NaN;
  const remaining = Date.parse(decision.expiresAt) - checkedAt;
  if (
    !Number.isFinite(checkedAt) ||
    checkedAt < Date.parse(decision.authorizedAt) ||
    remaining > duration
  )
    throw new Error(
      "The hub did not provide a valid current authorization clock",
    );
  const deadline = requestedAt + remaining;
  timing.remainingMs = Math.max(0, Math.round(deadline - performance.now()));
  if (performance.now() >= deadline)
    return {
      kind: "stop_required",
      reason: "The start authorization expired in transit",
    };
  const authorization = decision as StartAuthorization;
  // Full byte verification has finished. Check the file before admission
  // locks; only the DB binding is checked inside the intent transaction.
  timing.enter("file_recheck");
  try {
    if (!(await checkpointFileUnchanged(checkpoint.proof)))
      return { kind: "stop_required", reason: "Checkpoint input changed before submission intent" };
  } catch {
    return { kind: "waiting", reason: "Checkpoint input recheck is temporarily unavailable before submission intent" };
  }
  const token = randomUUID();
  let checkpointChanged = false;
  const reservation = await withGlobalAdmissionPermit(
    db,
    executionId,
    "remote",
    envelope.request,
    async (connection) => {
      await connection.execute(
        sql`SELECT id FROM sim_jobs WHERE id = ${executionId}::uuid FOR UPDATE`,
      );
      if (
        performance.now() >= deadline ||
        !(await localSubmissionReady(connection, envelope)) ||
        performance.now() >= deadline
      )
        return false;
      if (!(await checkpointBindingUnchanged(connection, envelope, checkpoint.proof))) {
        checkpointChanged = true;
        return false;
      }
      if (performance.now() >= deadline) return false;
      const [intent] = await connection.execute(sql`
      INSERT INTO progressive_worker_submission_intents (sim_job_id, token, assignment_signature, "authorization")
      VALUES (${executionId}::uuid, ${token}::uuid, ${envelope.contentSignature}, ${JSON.stringify(authorization)}::jsonb)
      ON CONFLICT (sim_job_id) DO NOTHING RETURNING token
    `);
      if (!intent) return false;
      await connection.execute(sql`UPDATE sim_jobs SET engine_state = 'submitting', "updatedAt" = clock_timestamp()
      WHERE id = ${executionId}::uuid AND status = 'pending' AND engine_state IS NULL`);
      return true;
    },
    { phase: timing.permit("intent") },
  );
  timing.permitResult = reservation.kind;
  if (checkpointChanged)
    return { kind: "stop_required", reason: "Checkpoint source changed before submission intent" };
  if (reservation.kind === "denied")
    return { kind: "waiting", reason: reservation.error };
  if (reservation.kind !== "accepted" || !reservation.value)
    return {
      kind: "observe",
      reason: "Submission reservation did not commit for this caller",
    };
  let engineCalled = false;
  const submitted = await withGlobalAdmissionPermit(
    db,
    executionId,
    "remote",
    envelope.request,
    () => {
      if (pilotSubmission) {
        const submission = pilotSubmission();
        engineCalled = true;
        return submission;
      }
      engineCalled = true;
      return engine.submitPolar(envelope.request);
    },
    {
      engine,
      phase: timing.permit("submit"),
      beforeSubmit: async (connection) => {
        if (
          performance.now() >= deadline ||
          !(await localSubmissionReady(connection, envelope, token)) ||
          !(await checkpointBindingUnchanged(connection, envelope, checkpoint.proof)) ||
          performance.now() >= deadline
        )
          return "The exact worker submission was withdrawn before the engine call";
        return null;
      },
    },
  );
  timing.permitResult = submitted.kind;
  if (submitted.kind === "check_failed" ||
      (submitted.kind === "operation_error" && !engineCalled &&
       submitted.error instanceof EngineError && (submitted.error.code === "fast_wake_preflight_expired" ||
         submitted.error.code === "fast_gas_selector_preflight_expired" ||
         submitted.error.code === "fast_rho_tail_preflight_expired"))) {
    const reason = submitted.kind === "check_failed" ? submitted.error :
      usesFastGasSelector(envelope.request) ? "FAST gas selector readiness expired" :
      usesFastRhoTail(envelope.request) ? "FAST rho tail readiness expired" : "FAST wake readiness expired";
    try {
      timing.enter("release");
      if (await releaseUnstartedSubmissionIntent(db, envelope, token))
        return { kind: "waiting", reason };
    } catch {
      // Retain the exact intent when its release cannot be proven. The next
      // reconciliation pass owns that durable reservation instead of risking
      // a duplicate engine submission.
    }
    return {
      kind: "observe",
      reason: `${reason}; the exact submission reservation is retained`,
    };
  }
  if (submitted.kind === "denied")
    return { kind: "stop_required", reason: submitted.error };
  if (submitted.kind === "operation_error") {
    const message =
      submitted.error instanceof Error
        ? submitted.error.message
        : "Engine submission outcome is unknown";
    await db.execute(
      sql`UPDATE sim_jobs SET error = ${message} WHERE id = ${executionId}::uuid`,
    );
    // Only this caller owns the committed intent token. No other caller can
    // submit it, so a failure before invocation can enter normal cancellation
    // immediately. The evidence controller still owns proof and CPU release.
    if (!engineCalled) return { kind: "stop_required", reason: message };
    return {
      kind: "observe",
      reason:
        "Engine acceptance is uncertain; the durable CPU reservation is retained",
    };
  }
  const status = submitted.value;
  if (status.job_id !== executionId) {
    await db.execute(sql`UPDATE sim_jobs SET engine_job_id = ${status.job_id}, engine_state = 'submission_identity_conflict',
      error = 'Engine acknowledged a foreign execution identity; both namespaces require reconciliation' WHERE id = ${executionId}::uuid`);
    return {
      kind: "identity_conflict",
      reason: "The engine returned a foreign execution identity",
    };
  }
  if (submitted.kind === "accepted_gate_commit_failed")
    return {
      kind: "observe",
      reason:
        "Engine accepted but its admission transaction did not commit; CPU ownership is retained",
    };
  if (status.total_cases !== envelope.scope.units.length)
    return {
      kind: "stop_required",
      reason: "The engine acknowledged a different physical case scope",
    };
  timing.enter("persist");
  await persistEngineRuntimeForJob(db, executionId, status.engine);
  const [recorded] = await db.execute(sql`
    UPDATE sim_jobs SET status = 'submitted', engine_job_id = ${executionId}, engine_state = ${status.state},
      "submittedAt" = clock_timestamp(), "updatedAt" = clock_timestamp(), total_cases = ${status.total_cases}
    WHERE id = ${executionId}::uuid AND status = 'pending' AND engine_state = 'submitting'
    RETURNING id
  `);
  if (!recorded)
    return {
      kind: "stop_required",
      reason: "The worker job changed after engine acceptance",
    };
  return { kind: "submitted", status };
}
