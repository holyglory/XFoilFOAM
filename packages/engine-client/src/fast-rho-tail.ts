import { FAST_WAKE_POOL, fastPilotRouteReady, isFastWakeEngine, usesFastWake } from "./fast-wake";
import { parseRansHoldCertificate } from "./rans-hold-certificate";
import type { PolarPoint, EngineCapabilities, EngineHealth, FastRhoTailWorkerReadiness, PolarRequest } from "./types";

export const FAST_RHO_TAIL_RECIPE = "openfoam-fast-rho-tail-v1";

export function fastRhoTailGatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_rho_tail_version === 1 && inventory.fast_rho_tail_version === 1 &&
    fastPilotRouteReady(health, inventory);
}

export function fastRhoTailWorkersReady(value: unknown): value is FastRhoTailWorkerReadiness {
  if (value == null || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Partial<FastRhoTailWorkerReadiness>;
  return proof.fast_rho_tail_version === 1 && proof.execution_pool === FAST_WAKE_POOL &&
    isFastWakeEngine(proof.engine);
}

// Only keys emitted by the reviewed steady request composer. Do not silently
// pass through pilot-specific pressure, energy or initialization overrides.
const solverKeys = new Set([
  "flow_solver_family", "fast_rho_tail_version", "turbulence", "turbulent_prandtl",
  "n_iterations", "momentum_scheme", "convergence_tolerance", "warm_start",
  "transient_fallback", "rans_failure_policy", "force_transient", "transient_cycles",
  "transient_discard_fraction", "transient_max_courant", "write_images", "image_zoom_chords",
]);

// An iteration count alone is not a request for this policy. Conversely, an
// unknown marker must never fall back to ordinary engine submission.
export function usesFastRhoTail(request: PolarRequest) {
  return request.solver != null && Object.hasOwn(request.solver, "fast_rho_tail_version");
}

export function isFastRhoTailRequestV1(request: PolarRequest): boolean {
  const { solver, mesh, resources, flow_state: state } = request;
  const gas = request.fluid?.gas;
  const aliases = [request.urans_mesh, request.urans_precalc_mesh];
  return !!request.execution_id && !usesFastWake(request) &&
    isFastWakeEngine(request.expected_engine) && request.expected_execution_pool === FAST_WAKE_POOL &&
    request.expected_mesh_recovery_version === 3 && request.expected_solver_budget_version === 2 &&
    request.expected_urans_recovery_version == null && request.expected_urans_initialization_version == null &&
    request.expected_local_time_step_version == null && request.budget_override_s == null &&
    request.continue_from == null && !Object.hasOwn(request, "corrective_tail_periods") &&
    request.aoa?.angles?.length === 1 &&
    Number.isFinite(request.aoa.angles[0]) && request.aoa.start == null && request.aoa.stop == null &&
    request.aoa.step == null && request.chord_lengths?.length === 1 && request.chord_lengths[0] > 0 &&
    request.speeds?.length === 1 && [90, 166].includes(request.speeds[0]) &&
    state?.temperature_k === 288.15 && state.pressure_pa === 101325 &&
    gas?.heat_capacity_model === "nasa7" && gas.transport_model === "polynomial" &&
    mesh?.mesher === "blockmesh-cgrid" && mesh.n_surface === 84 && mesh.n_radial === 52 &&
    mesh.n_wake === 40 && mesh.first_cell_height_chords == null &&
    (mesh.target_y_plus === 1 || mesh.target_y_plus === 40) && mesh.span_chords === 0.1 &&
    mesh.farfield_radius_chords === 15 && mesh.wake_length_chords === 12 &&
    aliases.every(alias => alias == null || (Object.keys(alias).length === Object.keys(mesh).length &&
      (Object.keys(mesh) as (keyof typeof mesh)[]).every(k => Object.hasOwn(alias,k) && alias[k] === mesh[k]))) &&
    solver?.fast_rho_tail_version === 1 && Object.keys(solver).every(key => solverKeys.has(key)) &&
    solver.flow_solver_family === "rhoSimpleFoam" &&
    solver.n_iterations === 2300 && solver.momentum_scheme === "linearUpwind" &&
    solver.turbulent_prandtl === 0.85 && solver.turbulence?.model === "kOmegaSST" &&
    solver.convergence_tolerance === 1e-4 && solver.force_transient === false &&
    solver.transient_fallback === false && solver.rans_failure_policy === "continue" &&
    solver.warm_start === true &&
    resources?.case_solver_budget_seconds === 900 && resources.case_concurrency === 1 &&
    resources.case_solver_allocations == null && (resources.solver_processes == null || resources.solver_processes === 1);
}

/** Check both attempts and selected points before either host can ingest
 * them. A rejected observation is retained with its original disposition. */
export function assertFastRhoTailEvidence(point: PolarPoint) {
  const proof = point.fast_rho_tail_hold_guard;
  if (!point.converged && point.unsteady === false && proof == null && point.rans_hold_certificate == null)
    return;
  const parsed = parseRansHoldCertificate(point.rans_hold_certificate);
  const budget = point.solver_budget;
  const member = (role: string, path: RegExp, digest?: string) => {
    const matches = point.evidence_artifacts?.filter(entry => path.test(entry.path) &&
      (digest === undefined || entry.sha256 === digest));
    if (matches?.length !== 1) return false;
    const [entry] = matches;
    return entry.role === role && entry.kind === role && /^[0-9a-f]{64}$/.test(entry.sha256) &&
      Number.isSafeInteger(entry.byte_size) && entry.byte_size > 0 &&
      (role !== "log" || entry.path === 'a0/evidence/openfoam/logs/' + point.case_slug + '/log.a0');
  };
  if (!proof || !parsed.ok || Object.keys(proof).length !== 9 ||
      proof.version !== 1 || proof.start_iteration < 1 || proof.end_iteration > 2300 ||
      proof.sample_count !== 200 || proof.k_bound_iterations !== 0 || proof.omega_bound_iterations !== 0 ||
      proof.pressure_limited_iterations !== 0 || proof.end_iteration !== point.iterations ||
      parsed.value.start_iteration !== proof.start_iteration || parsed.value.end_iteration !== proof.end_iteration ||
      parsed.value.sample_count !== 200 || parsed.value.required_sample_count !== 200 ||
      parsed.value.relative_tolerance !== 0.0025 || parsed.value.absolute_floor !== 0.001 ||
      typeof proof.log_sha256 !== "string" || typeof proof.coefficient_sha256 !== "string" ||
      !member("log", /^a0\/evidence\/openfoam\/logs\/[^/.]+\/log\.a0$/, proof.log_sha256) ||
      !member("force_coefficients",
        /^a0\/evidence\/openfoam\/postProcessing\/forceCoeffs1\/[0-9]+\/coefficient\.dat$/, proof.coefficient_sha256) ||
      !member("dictionary", /^a0\/evidence\/openfoam\/constant\/numericalExecution\.json$/) ||
      point.converged !== true || point.unsteady !== false || point.first_order_fallback !== false ||
      !(typeof point.cd === "number" && point.cd > 0) ||
      point.error != null || point.failure_disposition !== "none" || point.fidelity !== "rans" ||
      point.method_key !== "openfoam.rans" || budget?.version !== 1 || budget.scope !== "physical_case_v1" ||
      budget.limit_seconds !== 900 || budget.exhausted !== false || typeof point.solver_active_seconds !== "number" ||
      !(point.solver_active_seconds > 0 && point.solver_active_seconds < 900) ||
      (["cl","cd","cm"] as const).some(key => {
        const actual = point[key], mean = parsed.value[key].mean;
        return typeof actual !== "number" || !Number.isFinite(actual) ||
          Math.abs(actual-mean)>1e-12*Math.max(1,Math.abs(actual),Math.abs(mean));
      }))
    throw new Error("FAST rho tail evidence lacks an exact archived and unlimited final window");
}
