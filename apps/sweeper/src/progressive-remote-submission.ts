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
import { EngineError, isFastFiniteDRequest, usesFastFiniteD, isFastWakeRequestV1, usesFastWake, usesFastRhoTail, usesFastGasSelector, type EngineClient, type JobStatus } from "@aerodb/engine-client";
import { sql } from "drizzle-orm";
import { persistEngineRuntimeForJob } from "./engine-provenance";
import { GLOBAL_ADMISSION_WAIT_MS, withGlobalAdmissionPermit, type GlobalAdmissionResult } from "./submit-lifecycle";
import { RemoteStartTiming, type PermitPhase } from "./remote-reconciliation-timing";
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

interface FinalProof {
  engine: EngineClient;
  token: string;
  authorization: StartAuthorization;
  deadline: number;
  checkpointUnchanged: (connection: DB) => Promise<boolean>;
}

interface PilotOwner {
  solverId: string;
  upstream: string;
  authToken: string;
}

export const FAST_RHO_ROLLOUT_SUBMISSION_VERSION = 1;
export interface OrdinaryCompactFence extends PilotOwner {
  engineBuild: string;
  requestedAt: number;
}

function currentCompactFence(owner: PilotOwner | OrdinaryCompactFence | undefined, envelope: ProgressiveRemoteExecutionEnvelope) {
  if (!envelope.fastRhoRollout) return true;
  if (!owner || !("requestedAt" in owner) || typeof owner.requestedAt !== "number" ||
      owner.engineBuild !== envelope.fastRhoRollout.engineBuild) return false;
  const age = performance.now() - owner.requestedAt;
  return age >= 0 && age < 60_000;
}

interface StartCheck {
  envelope: ProgressiveRemoteExecutionEnvelope;
  owner?: PilotOwner | OrdinaryCompactFence;
  final?: FinalProof;
}

// Read all final bindings in one statement snapshot after the disk sample.
// Use the same ownership predicates and canonical payload check at every gate.
async function locallyReady(db: DB, checks: readonly StartCheck[], remoteSlots = 0) {
  const rows = await db.execute(sql.join(checks.map(({ envelope, final }) => sql`
    SELECT job.id, job.request_payload, settings.remote_solver_auth_token FROM sim_jobs job
    JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
    JOIN sync_api_settings settings ON settings.id = 1
    WHERE job.id = ${envelope.scope.executionId}::uuid AND job.status = 'pending' AND job.engine_job_id IS NULL
      AND ${final ? sql`job.engine_state = 'submitting' AND EXISTS (
        SELECT 1 FROM progressive_worker_submission_intents intent WHERE intent.sim_job_id = job.id
          AND intent.token = ${final.token}::uuid AND intent.assignment_signature = ${envelope.contentSignature}
          AND intent."authorization" = ${JSON.stringify(final.authorization)}::jsonb)` : sql`job.engine_state IS NULL`}
      ${checks.length > 1 || envelope.fastRhoRollout ? sql`AND job.total_cases = 1 AND job.completed_cases = 0
        AND job.admission_cpu_slots = 1 AND settings.remote_solver_cpu_budget >= ${remoteSlots}` : sql``}
      AND settings.remote_solver_enabled AND settings.remote_solver_registered_id = ${envelope.solverId}::uuid
      ${usesFastFiniteD(envelope.request) || usesFastWake(envelope.request) || usesFastRhoTail(envelope.request) || usesFastGasSelector(envelope.request)
        ? sql`AND NOT settings.remote_solver_transfer_paused AND EXISTS (
            SELECT FROM sweeper_state WHERE id=1 AND enabled AND NOT admission_fence_active)`
        : sql``}
      AND promise.id = ${envelope.promiseId}::uuid AND promise.registered_solver_id = ${envelope.solverId}::uuid
      AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
      AND promise.source_base_url = settings.upstream_base_url
      AND job.request_payload->>'upstreamBaseUrl' = settings.upstream_base_url
  `), sql` UNION ALL `));
  const ready = new Set<string>();
  for (const { envelope, owner } of checks) {
    const job = rows.find(row => row.id === envelope.scope.executionId);
    if (!job) continue;
    const payload = job.request_payload as Record<string, unknown>;
    if (!currentCompactFence(owner, envelope) ||
        (envelope.fastRhoRollout && Object.hasOwn(payload, "fastPilotWindowId"))) continue;
    if (owner && (owner.solverId !== envelope.solverId || payload.upstreamBaseUrl !== owner.upstream ||
                  job.remote_solver_auth_token !== owner.authToken)) continue;
    if (payload.remoteSolver === true && payload.progressiveStopOnly == null &&
        payload.remoteProgressiveExecution != null && payload.engineRequest != null &&
        canonicalAnalysisJson(payload.remoteProgressiveExecution) === canonicalAnalysisJson(envelope) &&
        canonicalAnalysisJson(payload.engineRequest) === canonicalAnalysisJson(envelope.request))
      ready.add(envelope.scope.executionId);
  }
  return ready;
}

interface StartStep<Value> extends StartCheck {
  intentDeadline?: number;
  operation: (connection: DB) => Promise<Value>;
  phase: (phase: PermitPhase) => void;
}

const withdrawn = "The exact worker submission was withdrawn before the engine call";

async function singlePermit<Value>(db: DB, step: StartStep<Value>, queuedAt?: number) {
  const { envelope, final, phase, operation } = step;
  const id = envelope.scope.executionId;
  return withGlobalAdmissionPermit(db, id, "remote", envelope.request, operation, {
    phase, queuedAt, engine: final?.engine,
    beforeSubmit: final && (async (connection, remoteSlots) =>
      performance.now() < final.deadline && (await locallyReady(connection, [step], remoteSlots)).has(id) &&
      await final.checkpointUnchanged(connection) && performance.now() < final.deadline &&
      currentCompactFence(step.owner, envelope) ? null : withdrawn),
  });
}

interface WaitingStep<Value> extends StartStep<Value> {
  queuedAt: number;
  resolve: (result: GlobalAdmissionResult<Value>) => void;
  reject: (error: unknown) => void;
}

async function runTogether<Value>(db: DB, steps: WaitingStep<Value>[]) {
  if (steps.length === 1) {
    const [only] = steps;
    only.resolve(await singlePermit(db, only, only.queuedAt));
    return;
  }
  // Acquire the intent job locks in a stable order. No engine call can
  // happen in this transaction until a preceding intent turn has committed.
  steps.sort((a, b) => a.envelope.scope.executionId.localeCompare(b.envelope.scope.executionId));
  const { envelope, final, owner } = steps[0];
  if (!owner || new Set(steps.map(step => step.envelope.promiseId)).size !== steps.length ||
      new Set(steps.map(step => step.envelope.scope.units[0].unitId)).size !== steps.length ||
      new Set(steps.map(step => step.envelope.scope.units[0].token)).size !== steps.length ||
      steps.some(step => step.owner !== owner || step.final?.engine !== final?.engine)) {
    for (const step of steps)
      step.resolve({ kind: "denied", error: "Dedicated FAST group ownership is ambiguous" });
    return;
  }
  const allowed = new Set<string>();
  const outcome = await withGlobalAdmissionPermit(
    db, envelope.scope.executionId, "remote", envelope.request,
    async (connection): Promise<GlobalAdmissionResult<Value>[]> => {
      if (!final) {
        const results: GlobalAdmissionResult<Value>[] = [];
        for (const step of steps) {
          if (performance.now() >= step.queuedAt + GLOBAL_ADMISSION_WAIT_MS)
            results.push({ kind: "check_failed", error: "global admission wait timed out" });
          else results.push({ kind: "accepted", value: await step.operation(connection) });
        }
        return results;
      }
      // Invoke without an intervening await. A sync preflight rejection or an
      // uncertain POST must never release the permit while a sibling is live.
      const calls = await Promise.allSettled(steps.map(async step => {
        if (performance.now() >= step.queuedAt + GLOBAL_ADMISSION_WAIT_MS)
          return { kind: "check_failed" as const, error: "global admission wait timed out" };
        if (!allowed.has(step.envelope.scope.executionId) || performance.now() >= step.final!.deadline)
          return { kind: "denied" as const, error: withdrawn };
        return { kind: "accepted" as const, value: await step.operation(connection) };
      }));
      return calls.map(call => call.status === "fulfilled" ? call.value :
        { kind: "operation_error", error: call.reason });
    },
    {
      pilotGroup: { requests: steps.map(step => step.envelope.request),
        solverId: owner.solverId, upstream: owner.upstream },
      queuedAt: Math.min(...steps.map(step => step.queuedAt)),
      phase: phase => steps.forEach(step => step.phase(phase)),
      engine: final?.engine,
      beforeSubmit: final && (async (connection, remoteSlots) => {
        // The worker cap is a setting separate from the locked scheduler row.
        // Reconfirm it against the full charge in the post-sample snapshot.
        const ready = await locallyReady(connection, steps, remoteSlots);
        for (const step of steps) {
          const id = step.envelope.scope.executionId;
          if (ready.has(id) && await step.final!.checkpointUnchanged(connection)) allowed.add(id);
        }
        return null;
      }),
    },
  );
  for (const [index, step] of steps.entries()) {
    if (outcome.kind !== "accepted" && outcome.kind !== "accepted_gate_commit_failed") {
      step.resolve(outcome);
      continue;
    }
    const result = outcome.value[index];
    step.resolve(result.kind === "accepted" && outcome.kind === "accepted_gate_commit_failed"
      ? { kind: outcome.kind, value: result.value, error: outcome.error } : result);
  }
}

// A slow owner read or hub response must not hold up the rolling refill.
// Normally the last arrival (or early refusal) releases its siblings at once.
// Partial waves split within the original monotonic admission wait.
class PilotPhase<Value> {
  private readonly pending = new Map<string, WaitingStep<Value>[]>();
  private timer?: ReturnType<typeof setTimeout>;
  private readonly remaining: Set<string>;
  private flushBy = Infinity;

  constructor(private readonly db: DB, ids: readonly string[], private readonly finiteWaitMs = 250) {
    this.remaining = new Set(ids);
  }

  join(key: string, step: StartStep<Value>) {
    return new Promise<GlobalAdmissionResult<Value>>((resolve, reject) => {
      if (!this.remaining.has(step.envelope.scope.executionId))
        throw new Error("Unassigned or repeated dedicated FAST admission");
      const group = this.pending.get(key) ?? [];
      const queuedAt = performance.now();
      group.push({ ...step, queuedAt, resolve, reject });
      this.pending.set(key, group);
      // A split repeats the serialized capacity, disk and engine turns. Absorb
      // brief D owner/probe/grant skew outside the lock. Never defer a short
      // grant, a different family or the final permit beyond its normal wait.
      const wait = step.envelope.fastFiniteD &&
        (step.intentDeadline === undefined || step.intentDeadline - queuedAt >= GLOBAL_ADMISSION_WAIT_MS)
        ? this.finiteWaitMs : 250;
      if (queuedAt + wait < this.flushBy) {
        clearTimeout(this.timer);
        this.flushBy = queuedAt + wait;
        this.timer = setTimeout(() => this.flush(), wait);
      }
      this.leave(step.envelope.scope.executionId);
    });
  }

  leave(id: string) {
    if (this.remaining.delete(id) && !this.remaining.size) this.flush();
  }

  private flush() {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.flushBy = Infinity;
    for (const group of this.pending.values())
      void runTogether(this.db, group).catch(error => group.forEach(step => step.reject(error)));
    this.pending.clear();
  }
}

/** Scoped to one affordable assignment page on one observed dedicated window.
 * Never shared by ticks, engines, ordinary dispatch or candidate fallback. */
export class PilotAdmissionBatch {
  readonly ready: PilotPhase<boolean>;
  readonly intent: PilotPhase<boolean>;
  readonly submit: PilotPhase<JobStatus>;

  constructor(db: DB, ids: readonly string[], readonly owner: PilotOwner) {
    // D owner reads can differ by a second, and independent discovery
    // plus hub authorization by two. A complete group still leaves at once.
    this.ready = new PilotPhase(db, ids, 1_500);
    this.intent = new PilotPhase(db, ids, 2_500);
    this.submit = new PilotPhase(db, ids);
  }

  // Once a group has finished its engine calls, its independent job writes
  // can finish out of order. Avoid turning a small difference into separate
  // refill pages for the rest of the tick. Never wait for an outstanding
  // probe, grant or engine call here, or block refill indefinitely on a write.
  private readonly persisting = new Set<string>();
  private refill?: Promise<void>;
  private release?: () => void;

  beginFiniteDPersist(id: string) {
    this.persisting.add(id);
  }

  leave(id: string) {
    this.ready.leave(id);
    this.intent.leave(id);
    this.submit.leave(id);
  }

  // The controller calls this after its final job write. Releasing lanes in
  // the inner submission would let that later write split the next group.
  finish(id: string, submitted: boolean) {
    if (!this.persisting.delete(id)) return;
    if (!this.persisting.size) {
      this.release?.();
      this.release = undefined;
      this.refill = undefined;
    } else if (submitted) {
      return this.refill ??= new Promise<void>(resolve => {
        const timer = setTimeout(resolve, 1_000);
        this.release = () => { clearTimeout(timer); resolve(); };
      });
    }
  }
}

function pilotKey(envelope: ProgressiveRemoteExecutionEnvelope, window: string, upstream: string) {
  const { scope, request } = envelope;
  if (scope.stage !== 2 || scope.units.length !== 1 || scope.continuation ||
      (request.resources?.solver_processes ?? 1) !== 1) return;
  const family = usesFastFiniteD(request) ? "finite_d" : usesFastGasSelector(request) ? "selector" :
    usesFastRhoTail(request) ? "rho" : isFastWakeRequestV1(request) ? "wake" : undefined;
  if (!family) return;
  return canonicalAnalysisJson([upstream, envelope.solverId, window, family,
    request.solver?.fast_gas_selector_version ?? request.solver?.fast_rho_tail_version ?? 1,
    request.expected_engine, request.expected_execution_pool, ...(envelope.fastFiniteD ? [envelope.fastFiniteD] : [])]);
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
  batch?: PilotAdmissionBatch,
  ordinary?: OrdinaryCompactFence,
): Promise<ProgressiveWorkerSubmitOutcome> {
  const timing = new RemoteStartTiming();
  let outcome: ProgressiveWorkerSubmitOutcome | undefined;
  try {
    outcome = await submitTimedRemoteJob(db, engine, executionId, fetcher, timing, pilotWindowId, batch, ordinary);
    return outcome;
  } finally {
    batch?.leave(executionId);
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
  batch?: PilotAdmissionBatch,
  ordinary?: OrdinaryCompactFence,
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
  const finite = usesFastFiniteD(envelope.request);
  if (finite && (pilotWindowId === undefined || !envelope.fastFiniteD || envelope.fastRhoRollout))
    return { kind: "waiting", reason: "FAST finite D requires a dedicated window and reviewed build" };
  if (usesFastGasSelector(envelope.request) && pilotWindowId === undefined)
    return { kind: "waiting", reason: "FAST gas selector requires a dedicated window" };
  const rollout = envelope.fastRhoRollout;
  if (rollout) {
    if (pilotWindowId !== undefined || batch || !currentCompactFence(ordinary, envelope) ||
        envelope.request.solver?.fast_rho_tail_version !== 2 ||
        envelope.scope.units[0].activeBudgetSeconds !== 900)
      return { kind: "waiting", reason: "Ordinary compact FAST requires its fresh registered fence" };
  } else if (envelope.request.solver?.fast_rho_tail_version === 2 && pilotWindowId === undefined)
    return { kind: "waiting", reason: "Compact FAST rho tail requires a dedicated window" };
  if (pilotWindowId !== undefined && !finite && !usesFastWake(envelope.request) && !usesFastRhoTail(envelope.request) &&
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
  const key = batch && pilotWindowId && !checkpoint.proof && pilotKey(envelope, pilotWindowId, baseUrl);
  const owner = rollout ? ordinary : batch?.owner;
  if (owner && (owner.solverId !== envelope.solverId || owner.upstream !== baseUrl ||
                owner.authToken !== owned.auth_token))
    return { kind: "waiting", reason: rollout
      ? "Ordinary compact FAST worker registration changed" : "Dedicated FAST worker registration changed" };
  const admit = <Value>(phase: PilotPhase<Value> | undefined, step: StartStep<Value>) =>
    key && phase ? phase.join(key, { ...step, owner }) : singlePermit(db, rollout ? { ...step, owner } : step);
  const localSubmissionReady = async (connection: DB) =>
    (await locallyReady(connection, [{ envelope, owner }])).has(executionId);
  const ready = await admit(batch?.ready, {
    envelope, operation: localSubmissionReady, phase: timing.permit("ready"),
  });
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
  if (finite || usesFastGasSelector(envelope.request) || usesFastRhoTail(envelope.request) || usesFastWake(envelope.request))
    timing.enter("capability_preparation");
  if (finite) {
    if (!isFastFiniteDRequest(envelope.request) || envelope.scope.stage !== 2 ||
        envelope.scope.units.length !== 1 || envelope.scope.continuation)
      return { kind: "identity_conflict", reason: "Invalid FAST finite D execution scope" };
    try {
      pilotSubmission = await engine.prepareFastFiniteDSubmission(envelope.request, {
        expectedFiniteDBuild: envelope.fastFiniteD!.engineBuild,
      });
      if (typeof pilotSubmission !== "function")
        return { kind: "waiting", reason: "Selected engine has no FAST finite D preflight" };
    } catch {
      return { kind: "waiting", reason: "Selected engine has not confirmed FAST finite D v1" };
    }
  } else if (usesFastGasSelector(envelope.request)) {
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
      pilotSubmission = rollout
        ? await engine.prepareFastRhoTailSubmission(envelope.request, { expectedRolloutEngineBuild: rollout.engineBuild })
        : await engine.prepareFastRhoTailSubmission(envelope.request);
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
  if (!currentCompactFence(owner, envelope))
    return { kind: "waiting", reason: "Ordinary compact FAST heartbeat expired before authorization" };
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
  const reservation = await admit(batch?.intent, {
    envelope, intentDeadline: deadline, phase: timing.permit("intent"),
    operation: async (connection) => {
      await connection.execute(
        sql`SELECT id FROM sim_jobs WHERE id = ${executionId}::uuid FOR UPDATE`,
      );
      if (
        performance.now() >= deadline ||
        !(await localSubmissionReady(connection)) ||
        performance.now() >= deadline
      )
        return false;
      if (!(await checkpointBindingUnchanged(connection, envelope, checkpoint.proof))) {
        checkpointChanged = true;
        return false;
      }
      if (performance.now() >= deadline || !currentCompactFence(owner, envelope)) return false;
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
  });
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
  const submitted = await admit(batch?.submit, {
    envelope, phase: timing.permit("submit"),
    final: {
      engine, deadline, token, authorization,
      checkpointUnchanged: connection => checkpointBindingUnchanged(connection, envelope, checkpoint.proof),
    },
    operation: () => {
      if (pilotSubmission) {
        const submission = pilotSubmission();
        engineCalled = true;
        return submission;
      }
      engineCalled = true;
      return engine.submitPolar(envelope.request);
    },
  });
  timing.permitResult = submitted.kind;
  if (submitted.kind === "check_failed" ||
      (submitted.kind === "operation_error" && !engineCalled &&
       submitted.error instanceof EngineError && (submitted.error.code === "fast_wake_preflight_expired" ||
         submitted.error.code === "fast_finite_d_preflight_expired" ||
         submitted.error.code === "fast_gas_selector_preflight_expired" ||
         submitted.error.code === "fast_rho_tail_preflight_expired"))) {
    const reason = submitted.kind === "check_failed" ? submitted.error :
      finite ? "FAST finite D readiness expired" :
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
  if (finite && key) batch?.beginFiniteDPersist(executionId);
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
