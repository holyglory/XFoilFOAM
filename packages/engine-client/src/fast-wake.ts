import {
  isEngineCapabilityDescriptor,
  isEngineIdentity,
  OPENCFD_2606_NUMERICS2_ENGINE,
  sameEngineIdentity,
} from "./engine-identity";
import type { EngineCapabilities, EngineHealth, FastWakeWorkerReadiness, MeshParams, PolarRequest } from "./types";

const prefix = "blockmesh-cgrid-fast-wake";
export const FAST_WAKE_MESHER_V1 = prefix + "-v1";
export const FAST_WAKE_POOL = "openfoam-opencfd-2606-numerics-2";

export function isFastWakeEngine(engine: unknown): boolean {
  return isEngineIdentity(engine) &&
    sameEngineIdentity(engine, OPENCFD_2606_NUMERICS2_ENGINE);
}

/** A gateway-wide version cannot authorize a different adapter or route. */
export function fastWakeGatewayReady(health: EngineHealth, inventory: EngineCapabilities): boolean {
  return health.fast_wake_version === 1 && inventory.fast_wake_version === 1 &&
    fastPilotRouteReady(health, inventory);
}

export function fastPilotRouteReady(health: EngineHealth, inventory: EngineCapabilities): boolean {
  if (
    health.status !== "ok" || health.mesh_recovery_version !== 3 ||
    health.solver_budget_version !== 2 || inventory.solver_budget_version !== 2 ||
    !isFastWakeEngine(health.default_engine) || !isFastWakeEngine(inventory.default_engine) ||
    !health.supported_engines?.some(isFastWakeEngine) ||
    !inventory.supported_engines?.some(isFastWakeEngine)
  ) return false;
  const routes = inventory.engines?.filter(route => route?.routing_key === FAST_WAKE_POOL);
  return routes?.length === 1 && isEngineCapabilityDescriptor(routes[0]) &&
    isFastWakeEngine(routes[0].engine) && routes[0].steady && routes[0].mesh_evidence;
}

export function fastWakeWorkersReady(value: unknown): value is FastWakeWorkerReadiness {
  if (value == null || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Partial<FastWakeWorkerReadiness>;
  return proof.fast_wake_version === 1 && proof.execution_pool === FAST_WAKE_POOL &&
    isFastWakeEngine(proof.engine);
}

export function isFastWakeMesher(mesher: unknown): boolean {
  return typeof mesher === "string" && mesher.startsWith(prefix);
}

// Include unknown versions and dormant aliases so they cannot fall through to
// ordinary dispatch. A caller-supplied version is never capability evidence.
export function usesFastWake(request: PolarRequest): boolean {
  return [request.mesh, request.urans_mesh, request.urans_precalc_mesh]
    .some(mesh => isFastWakeMesher(mesh?.mesher));
}

export function isFastWakeRequestV1(request: PolarRequest): boolean {
  const mesh = request.mesh;
  if (mesh?.mesher !== FAST_WAKE_MESHER_V1 ||
      (request.solver && (Object.hasOwn(request.solver, "fast_gas_selector_version") ||
        Object.hasOwn(request.solver, "fast_finite_d_version")))) return false;
  // MeshParams is flat. PostgreSQL jsonb may reorder the alias keys.
  const matches = (alias?: MeshParams) => alias == null ||
    (Object.keys(alias).length === Object.keys(mesh).length &&
      (Object.keys(mesh) as (keyof MeshParams)[]).every(key =>
        Object.hasOwn(alias, key) && alias[key] === mesh[key]));
  return matches(request.urans_mesh) && matches(request.urans_precalc_mesh) &&
    !!request.execution_id && isFastWakeEngine(request.expected_engine) &&
    request.expected_execution_pool === FAST_WAKE_POOL &&
    request.expected_mesh_recovery_version === 3 && request.expected_solver_budget_version === 2 &&
    request.expected_local_time_step_version == null && request.solver?.local_time_step_smoothing == null &&
    request.solver?.flow_solver_family === "simpleFoam" &&
    request.solver.force_transient === false && request.solver.transient_fallback === false &&
    request.continue_from == null && request.budget_override_s == null &&
    request.aoa?.angles?.length === 1 &&
    (request.resources?.solver_processes == null || request.resources.solver_processes === 1);
}
