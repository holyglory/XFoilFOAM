import type { DB } from "@aerodb/db";
import { setTimeout as delay } from "node:timers/promises";
import { sql } from "drizzle-orm";
import { canonicalAnalysisJson } from "@aerodb/db";
import * as submission from "./progressive-remote-submission";
import type { EngineClient } from "@aerodb/engine-client";
import {
  ENGINE_IDENTITY_MISMATCH_CODE,
  EngineError,
  fastFiniteDGatewayReady, fastFiniteDWorkersReady,
  fastRhoTailGatewayReady,
  fastRhoTailWorkersReady,
  fastRhoTailV2GatewayReady,
  fastRhoTailV2WorkersReady,
  fastGasSelectorGatewayReady,
  fastGasSelectorWorkersReady,
  fastGasSelectorV2GatewayReady,
  fastGasSelectorV2WorkersReady,
  fastWakeGatewayReady,
  fastWakeWorkersReady,
  isEngineIdentity,
  isEngineCapabilityDescriptor,
} from "@aerodb/engine-client";
import {
  parseProgressiveRemoteCapabilities,
  type ProgressiveRemoteCapabilities,
} from "./progressive-remote-capabilities";

interface Observation {
  wakeSolverId?: string;
  finiteDSolverId?: string;
  rhoSolverId?: string;
  rhoV2SolverId?: string;
  gasSolverId?: string;
  gasV2SolverId?: string;
  checkedAt: number;
  sampledAt: string;
  capabilities: ProgressiveRemoteCapabilities | null;
  attemptedAt: number;
}

const observations = new WeakMap<DB, Observation>();
const pending = new WeakMap<DB, Promise<void>>();
type ProbeRequests = WeakMap<DB, { solverId: string; requestedAt: number }>;
const wakeRequests: ProbeRequests = new WeakMap();
const finiteDRequests: ProbeRequests = new WeakMap();
const rhoRequests: ProbeRequests = new WeakMap();
const rhoV2Requests: ProbeRequests = new WeakMap();
const gasRequests: ProbeRequests = new WeakMap();
const gasV2Requests: ProbeRequests = new WeakMap();

// A V5-capable engine may still sit behind a pilot-only worker. Require
// the submitting controller itself to advertise the ordinary fence protocol.
// Neither the engine version nor the presence of a reviewed policy implies it.
export function ordinaryCompactProtocol(controller: object, build: unknown) {
  return "FAST_RHO_ROLLOUT_SUBMISSION_VERSION" in controller &&
    controller.FAST_RHO_ROLLOUT_SUBMISSION_VERSION === 1 &&
    typeof build === "string" && /^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(build)
    ? { fastRhoRolloutVersion: 1 as const, fastRhoRolloutEngineBuild: build }
    : {};
}

/** A successful authenticated heartbeat can request observation, never admission.
 * The existing refresh loop owns all broker work. No timer or job is created. */
export function recordFastWakeProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) wakeRequests.set(db, { solverId, requestedAt: performance.now() });
  else {
    wakeRequests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.wakeSolverId;
  }
}

export function recordFastFiniteDProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) finiteDRequests.set(db, { solverId, requestedAt: performance.now() });
  else {
    finiteDRequests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.finiteDSolverId;
  }
}

export function recordFastRhoTailProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) rhoRequests.set(db, { solverId, requestedAt: performance.now() });
  else {
    rhoRequests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.rhoSolverId;
  }
}

export function recordFastRhoTailV2ProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) rhoV2Requests.set(db, { solverId, requestedAt: performance.now() });
  else {
    rhoV2Requests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.rhoV2SolverId;
  }
}

export function recordFastGasSelectorProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) gasRequests.set(db, { solverId, requestedAt: performance.now() });
  else {
    gasRequests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.gasSolverId;
  }
}

export function recordFastGasSelectorV2ProbeRequest(db: DB, solverId: string, requested: boolean) {
  if (requested) gasV2Requests.set(db, { solverId, requestedAt: performance.now() });
  else {
    gasV2Requests.delete(db);
    const observation = observations.get(db);
    if (observation) delete observation.gasV2SolverId;
  }
}

function requested(requests: ProbeRequests, db: DB, solverId: string | null | undefined, now: number) {
  const request = requests.get(db);
  return request != null && request.solverId === solverId &&
    now >= request.requestedAt && now - request.requestedAt < 60_000;
}

export function progressiveWorkerCapabilityMetadata(
  db: DB,
  now = performance.now(),
  solverId?: string | null,
) {
  const observation = observations.get(db);
  const fresh =
    !!observation?.capabilities &&
    now >= observation.checkedAt &&
    now - observation.checkedAt < 60000;
  let progressiveExecution = fresh ? observation.capabilities : null;
  if (progressiveExecution?.fastWakeVersion &&
      (observation?.wakeSolverId !== solverId || !requested(wakeRequests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastWakeVersion;
  }
  if (progressiveExecution?.fastFiniteDVersion &&
      (observation?.finiteDSolverId !== solverId || !requested(finiteDRequests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastFiniteDVersion;
  }
  if (progressiveExecution?.fastRhoTailVersion &&
      (observation?.rhoSolverId !== solverId || !requested(rhoRequests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastRhoTailVersion;
  }
  if (progressiveExecution?.fastRhoTailV2Version &&
      (observation?.rhoV2SolverId !== solverId || !requested(rhoV2Requests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastRhoTailV2Version;
  }
  if (progressiveExecution?.fastGasSelectorVersion &&
      (observation?.gasSolverId !== solverId || !requested(gasRequests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastGasSelectorVersion;
  }
  if (progressiveExecution?.fastGasSelectorV2Version &&
      (observation?.gasV2SolverId !== solverId || !requested(gasV2Requests, db, solverId, now))) {
    progressiveExecution = { ...progressiveExecution };
    delete progressiveExecution.fastGasSelectorV2Version;
  }
  if (progressiveExecution?.fastGasProjectionVersion &&
      !progressiveExecution.fastRhoTailVersion && !progressiveExecution.fastRhoTailV2Version &&
      !progressiveExecution.fastGasSelectorVersion &&
      !progressiveExecution.fastGasSelectorV2Version) {
    delete progressiveExecution.fastGasProjectionVersion;
  }
  return {
    progressiveExecution,
    progressiveExecutionObservedAt: fresh ? observation.sampledAt : null,
  };
}

export async function refreshProgressiveWorkerCapabilities(
  db: DB,
  engine: EngineClient,
  solverId?: string | null,
): Promise<void> {
  const previous = observations.get(db);
  const now = performance.now();
  if (
    previous &&
    now >= previous.attemptedAt &&
    now - previous.attemptedAt < 30000
  )
    return;
  const running = pending.get(db);
  if (running) return running;
  const refresh = async () => {
    const checkedAt = performance.now();
    const sampledAt = new Date().toISOString();
    let capabilities: ProgressiveRemoteCapabilities | null = null;
    let observationCompleted = false;
    let contractMismatch = false;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      const probe = requested(wakeRequests, db, solverId, checkedAt);
      const finiteDProbe = requested(finiteDRequests, db, solverId, checkedAt);
      const rhoProbe = requested(rhoRequests, db, solverId, checkedAt);
      const rhoV2Probe = requested(rhoV2Requests, db, solverId, checkedAt);
      const gasProbe = requested(gasRequests, db, solverId, checkedAt);
      const gasV2Probe = requested(gasV2Requests, db, solverId, checkedAt);
      const [health, inventory, finiteDWorkers, rhoWorkers, rhoV2Workers, gasWorkers, gasV2Workers, workers] = await Promise.race([
        Promise.all([
          engine.healthDetails({ timeoutMs: 5000 }),
          engine.capabilities({ timeoutMs: 5000 }),
          finiteDProbe ? engine.fastFiniteDWorkers({ timeoutMs: 4500 }).catch(() => null) : null,
          rhoProbe ? engine.fastRhoTailWorkers({ timeoutMs: 4500 }).catch(() => null) : null,
          rhoV2Probe ? engine.fastRhoTailV2Workers({ timeoutMs: 4500 }).catch(() => null) : null,
          gasProbe ? engine.fastGasSelectorWorkers({ timeoutMs: 4500 }).catch(() => null) : null,
          gasV2Probe ? engine.fastGasSelectorV2Workers({ timeoutMs: 4500 }).catch(() => null) : null,
          probe ? engine.fastWakeWorkers({ timeoutMs: 4500 }).catch(() => null) : null,
        ]),
        new Promise<never>((_, reject) => {
          timeout = setTimeout(
            () => reject(new Error("Engine capability observation timed out")),
            5000,
          );
        }),
      ]);
      observationCompleted = true;
      const identity = inventory.default_engine;
      if (
        health.status === "ok" &&
        health.solver_budget_version === 2 &&
        inventory.solver_budget_version === 2 &&
        isEngineIdentity(identity) &&
        health.supported_engines?.some(
          (supported) =>
            canonicalAnalysisJson(supported) ===
            canonicalAnalysisJson(identity),
        )
      ) {
        const routes =
          inventory.engines?.filter(
            (route) =>
              isEngineCapabilityDescriptor(route) &&
              canonicalAnalysisJson(route.engine) ===
                canonicalAnalysisJson(identity) &&
              route.steady &&
              route.mesh_evidence,
          ) ?? [];
        capabilities = parseProgressiveRemoteCapabilities({
          version: 1,
          solverBudgetVersion: 2,
          ...(fastFiniteDGatewayReady(health, inventory) ? {
            fastFiniteDGatewayVersion: 1, fastFiniteDEngineBuild: health.build_id,
            ...(finiteDProbe && fastFiniteDWorkersReady(finiteDWorkers) ? {fastFiniteDVersion: 1} : {}),
          } : {}),
          ...(fastRhoTailGatewayReady(health, inventory) ? {
            fastRhoTailGatewayVersion: 1,
            ...(rhoProbe && fastRhoTailWorkersReady(rhoWorkers)
              ? { fastRhoTailVersion: 1, fastGasProjectionVersion: 1 } : {}),
          } : {}),
          ...(fastRhoTailV2GatewayReady(health, inventory) ? {
            fastRhoTailV2GatewayVersion: 2,
            ...ordinaryCompactProtocol(submission, health.build_id),
            ...(rhoV2Probe && fastRhoTailV2WorkersReady(rhoV2Workers)
              ? { fastRhoTailV2Version: 2, fastGasProjectionVersion: 1 } : {}),
          } : {}),
          ...(fastGasSelectorGatewayReady(health, inventory) ? {
            fastGasSelectorGatewayVersion: 1,
            ...(gasProbe && fastGasSelectorWorkersReady(gasWorkers)
              ? { fastGasSelectorVersion: 1, fastGasProjectionVersion: 1 } : {}),
          } : {}),
          ...(fastGasSelectorV2GatewayReady(health, inventory) ? {
            fastGasSelectorV2GatewayVersion: 2,
            ...(gasV2Probe && fastGasSelectorV2WorkersReady(gasV2Workers)
              ? { fastGasSelectorV2Version: 2, fastGasProjectionVersion: 1 } : {}),
          } : {}),
          ...(fastWakeGatewayReady(health, inventory) ? {
            fastWakeGatewayVersion: 1,
            ...(probe && fastWakeWorkersReady(workers) ? { fastWakeVersion: 1 } : {}),
          } : {}),
          ...(health.checkpoint_archive_version === 1 ? { checkpointArchiveVersion: 1 } : {}),
          ...(health.local_time_step_version === 1 &&
          inventory.local_time_step_version === 1
            ? { localTimeStepVersion: 1 }
            : {}),
          meshRecoveryVersion: health.mesh_recovery_version,
          uransRecoveryVersion: routes.every((route) => route.transient)
            ? (health.urans_recovery_version ?? null)
            : null,
          engine: identity,
          executionPools: routes.map((route) => route.routing_key),
        });
      }
    } catch (error) {
      capabilities = null;
      contractMismatch =
        error instanceof EngineError &&
        error.code === ENGINE_IDENTITY_MISMATCH_CODE;
    } finally {
      if (timeout) clearTimeout(timeout);
    }
    if (observationCompleted || contractMismatch || !previous?.capabilities) {
      observations.set(db, {
        checkedAt,
        sampledAt,
        capabilities,
        finiteDSolverId: solverId ?? undefined,
        rhoSolverId: solverId ?? undefined,
        rhoV2SolverId: solverId ?? undefined,
        gasSolverId: solverId ?? undefined,
        gasV2SolverId: solverId ?? undefined,
        wakeSolverId: solverId ?? undefined,
        attemptedAt: checkedAt,
      });
    } else {
      // Retain ordinary heartbeat grace, but withdraw experimental readiness
      // immediately if any probe failed.
      const retained = { ...previous.capabilities };
      delete retained.fastFiniteDVersion;
      delete retained.fastFiniteDGatewayVersion;
      delete retained.fastFiniteDEngineBuild;
      delete retained.fastRhoTailVersion;
      delete retained.fastRhoTailV2Version;
      delete retained.fastRhoRolloutVersion;
      delete retained.fastRhoRolloutEngineBuild;
      delete retained.fastGasSelectorVersion;
      delete retained.fastGasSelectorV2Version;
      delete retained.fastGasProjectionVersion;
      delete retained.fastWakeVersion;
      observations.set(db, { ...previous, capabilities: retained, attemptedAt: checkedAt });
    }
  };
  const operation = refresh();
  pending.set(db, operation);
  try {
    await operation;
  } finally {
    if (pending.get(db) === operation) pending.delete(db);
  }
}

export async function runProgressiveWorkerCapabilityService(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal,
): Promise<void> {
  while (!signal.aborted) {
    try {
      const [settings] = await db.execute(
        sql`SELECT remote_solver_enabled, remote_solver_registered_id FROM sync_api_settings WHERE id = 1`,
      );
      if (signal.aborted) break;
      if (settings?.remote_solver_enabled)
        await refreshProgressiveWorkerCapabilities(db, engine, settings.remote_solver_registered_id as string | null);
      else {
        observations.delete(db);
        wakeRequests.delete(db);
        finiteDRequests.delete(db);
        rhoRequests.delete(db);
        rhoV2Requests.delete(db);
        gasRequests.delete(db);
        gasV2Requests.delete(db);
      }
    } catch (error) {
      observations.delete(db);
      console.error(
        "[sweeper] progressive capability refresh failed:",
        error instanceof Error ? error.message : String(error),
      );
    }
    if (signal.aborted) break;
    try {
      await delay(30000, undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
}
