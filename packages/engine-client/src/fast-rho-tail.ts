import { createHash } from "node:crypto";
import { evaluateGasState } from "@aerodb/core";
import { FAST_WAKE_POOL, fastPilotRouteReady, isFastWakeEngine, usesFastWake } from "./fast-wake";
import { ALL_IMAGE_FIELDS, type FastFiniteDWorkerReadiness } from "./types";
import type { EngineCapabilities, EngineHealth, FastRhoTailWorkerReadiness, FastRhoTailV2WorkerReadiness, FastGasSelectorWorkerReadiness,
  FastGasSelectorV2WorkerReadiness, PolarRequest } from "./types";

export const FAST_RHO_TAIL_RECIPE = "openfoam-fast-rho-tail-v1";

export const FAST_RHO_TAIL_RECIPE_V2 = "openfoam-fast-rho-tail-v2";

export function fastRhoTailV2GatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_rho_tail_v2_version === 2 && inventory.fast_rho_tail_v2_version === 2 &&
    fastRhoTailGatewayReady(health, inventory);
}

export function fastRhoTailV2WorkersReady(value: unknown): value is FastRhoTailV2WorkerReadiness {
  return fastRhoTailWorkersReady(value) && (value as Partial<FastRhoTailV2WorkerReadiness>).fast_rho_tail_v2_version === 2;
}

export function fastRhoTailGatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_rho_tail_version === 1 && inventory.fast_rho_tail_version === 1 &&
    health.fast_gas_projection_version === 1 && inventory.fast_gas_projection_version === 1 &&
    fastPilotRouteReady(health, inventory);
}

export function fastRhoTailWorkersReady(value: unknown): value is FastRhoTailWorkerReadiness {
  if (value == null || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Partial<FastRhoTailWorkerReadiness>;
  return proof.fast_rho_tail_version === 1 && proof.fast_gas_projection_version === 1 && proof.execution_pool === FAST_WAKE_POOL &&
    isFastWakeEngine(proof.engine);
}

export const FAST_GAS_SELECTOR_RECIPE = "openfoam-fast-gas-selector-v1";
export const FAST_GAS_SELECTOR_RECIPE_V2 = "openfoam-fast-gas-selector-v2";

export function fastGasSelectorV2GatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_gas_selector_v2_version === 2 && inventory.fast_gas_selector_v2_version === 2 &&
    fastGasSelectorGatewayReady(health, inventory);
}

export function fastGasSelectorV2WorkersReady(value: unknown): value is FastGasSelectorV2WorkerReadiness {
  return fastGasSelectorWorkersReady(value) && (value as Partial<FastGasSelectorV2WorkerReadiness>).fast_gas_selector_v2_version === 2;
}

export function fastGasSelectorGatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_gas_selector_version === 1 && inventory.fast_gas_selector_version === 1 &&
    health.fast_gas_projection_version === 1 && inventory.fast_gas_projection_version === 1 &&
    fastPilotRouteReady(health, inventory);
}

export function fastGasSelectorWorkersReady(value: unknown): value is FastGasSelectorWorkerReadiness {
  if (value == null || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Partial<FastGasSelectorWorkerReadiness>;
  return proof.fast_gas_selector_version === 1 && proof.fast_gas_projection_version === 1 && proof.execution_pool === FAST_WAKE_POOL &&
    isFastWakeEngine(proof.engine);
}

// Only keys emitted by the reviewed steady request composer. Do not silently
// pass through pilot-specific pressure, energy or initialization overrides.
const solverKeys = new Set([
  "flow_solver_family", "turbulence", "turbulent_prandtl",
  "n_iterations", "momentum_scheme", "convergence_tolerance", "warm_start",
  "transient_fallback", "rans_failure_policy", "force_transient", "transient_cycles",
  "transient_discard_fraction", "transient_max_courant", "write_images", "image_zoom_chords",
]);

// An iteration count alone is not a request for this policy. Conversely, an
// unknown marker must never fall back to ordinary engine submission.
export function usesFastRhoTail(request: PolarRequest) {
  return (request.solver != null && (Object.hasOwn(request.solver, "fast_rho_tail_version") ||
    Object.hasOwn(request.solver, "fast_rho_tail_v2_version"))) ||
    [request.mesh, request.urans_mesh, request.urans_precalc_mesh].some(
      mesh => mesh?.mesher === "blockmesh-cgrid-finite-compact-v1");
}

export function isFastRhoTailRequestV1(request: PolarRequest): boolean {
  return steadyGasRequest(request, "fast_rho_tail_version");
}

// Airfoil.from_contour normalizes by the chord from the first minimum-x
// vertex to the midpoint of the two ends. A repeated tip is never finite.
export function finiteRhoGeometry(points: PolarRequest["airfoil"]["points"]) {
  if (!Array.isArray(points) || points.length < 5) return false;
  let nose = points[0];
  for (const point of points) {
    if (!Array.isArray(point) || point.length !== 2 || !Number.isFinite(point[0]) || !Number.isFinite(point[1]))
      return false;
    if (point[0] < nose[0]) nose = point;
  }
  const first = points[0], last = points[points.length - 1];
  const chord = Math.hypot((first[0] + last[0])/2 - nose[0], (first[1] + last[1])/2 - nose[1]);
  const gap = Math.hypot(first[0] - last[0], first[1] - last[1]);
  return Number.isFinite(chord) && chord > 0 && Number.isFinite(gap) && gap / chord > 1e-10;
}

// Same 37 network-order doubles as the native admission check. The fluid
// fields must also agree with this model at the pinned ambient conditions.
function compactAir(fluid: PolarRequest["fluid"], speed = 90) {
  const gas = fluid?.gas;
  if (!fluid || gas?.heat_capacity_model !== "nasa7" || gas.transport_model !== "polynomial" ||
      gas.reference_temperature_k !== 288.15 || fluid.dynamic_viscosity != null) return false;
  try {
    const state = evaluateGasState(gas, 288.15, 101325);
    if (fluid.density !== state.density || fluid.kinematic_viscosity !== state.kinematicViscosity ||
        gas.reference_dynamic_viscosity !== state.dynamicViscosity || !(speed / state.speedOfSound < 0.5)) return false;
    const c = gas.nasa7, t = gas.polynomial_transport;
    const values = [gas.gas_constant, c.minimum_temperature_k, c.common_temperature_k,
      c.maximum_temperature_k, c.entropy_reference_pressure_pa, ...c.low_coefficients, ...c.high_coefficients,
      t.minimum_temperature_k, t.maximum_temperature_k, ...t.dynamic_viscosity_coefficients,
      ...t.thermal_conductivity_coefficients];
    if (values.length !== 37 || !values.every(Number.isFinite)) return false;
    const bytes = Buffer.alloc(37 * 8);
    values.forEach((value,i) => bytes.writeDoubleBE(value!, i*8));
    return createHash("sha256").update(bytes).digest("hex") ===
      "2fc72e3e9208e931ca2acf3143c4e1411a5bddffaea73cf27c6085f8877bfce1";
  } catch {
    return false;
  }
}

export function isFastRhoTailRequestV2(request: PolarRequest): boolean {
  return Array.isArray(request.aoa?.angles) && Array.isArray(request.chord_lengths) &&
    Array.isArray(request.speeds) && typeof request.execution_id === "string" &&
    steadyGasRequest(request, "fast_rho_tail_version", 2) &&
    request.speeds?.[0] === 90 && Number.isFinite(request.chord_lengths?.[0]) &&
    request.mesh?.target_y_plus === 40 && request.roughness?.sand_grain_height === 0 &&
    request.roughness.roughness_constant === 0.5 && request.solver?.turbulence?.intensity === 0.001 &&
    request.solver.turbulence.viscosity_ratio === 10 && request.airfoil?.coordinates == null &&
    finiteRhoGeometry(request.airfoil?.points) && compactAir(request.fluid);
}

// D uses the compact grid but has a different cold start and an independent
// worker probe. A tail or projection capability can never attest to D.
export const FAST_FINITE_D_RECIPE = "openfoam-fast-finite-d-v1";

export function fastFiniteDGatewayReady(health: EngineHealth, inventory: EngineCapabilities) {
  return health.fast_finite_d_version === 1 && inventory.fast_finite_d_version === 1 &&
    fastPilotRouteReady(health, inventory);
}

export function fastFiniteDWorkersReady(value: unknown): value is FastFiniteDWorkerReadiness {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Partial<FastFiniteDWorkerReadiness>;
  return proof.fast_finite_d_version === 1 && proof.execution_pool === FAST_WAKE_POOL &&
    isFastWakeEngine(proof.engine);
}

export function usesFastFiniteD(request: PolarRequest) {
  return request.solver != null && Object.hasOwn(request.solver, "fast_finite_d_version");
}

export function finiteDAirProvenance(value: unknown) {
  return typeof value === "string" && createHash("sha256").update(value).digest("hex") ===
    "a6008a1c73973c7ee7fd4202a9d100ae404c0f12fb24edf5def21b20b430e6e3";
}

export function isFastFiniteDRequest(request: PolarRequest): boolean {
  const { solver, resources } = request;
  return !!solver && !!resources && typeof request.execution_id === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(request.execution_id) &&
    Array.isArray(request.aoa?.angles) && request.aoa.angles[0] === 0 &&
    Array.isArray(request.speeds) && request.speeds[0] === 166 &&
    Array.isArray(request.chord_lengths) && [0.05, 0.1, 0.5, 1].includes(request.chord_lengths[0]) &&
    request.airfoil?.format === "selig" && request.airfoil.coordinates == null &&
    finiteRhoGeometry(request.airfoil.points) && compactAir(request.fluid, 166) &&
    finiteDAirProvenance(request.fluid?.gas?.provenance) &&
    request.mesh?.target_y_plus === 40 && !!request.urans_mesh && !!request.urans_precalc_mesh &&
    request.roughness?.sand_grain_height === 0 && request.roughness.roughness_constant === 0.5 &&
    solver.turbulence?.intensity === 0.001 && solver.turbulence.viscosity_ratio === 10 &&
    solver.compressible_startup === "uniform_freestream" && solver.compressible_transonic === false &&
    solver.transient_cycles === 10 && solver.transient_discard_fraction === 0.4 && solver.transient_max_courant === 4 &&
    solver.image_zoom_chords === 2 && Array.isArray(solver.write_images) &&
    solver.write_images.length === ALL_IMAGE_FIELDS.length && solver.write_images.every((name,i) => name === ALL_IMAGE_FIELDS[i]) &&
    resources.policy === "auto" && resources.queue_pressure == null &&
    ((resources.cpu_budget === 96 && resources.solver_processes == null) ||
      (resources.cpu_budget === 1 && resources.solver_processes === 1)) &&
    steadyGasRequest(request, "fast_finite_d_version");
}

export function usesFastGasSelector(request: PolarRequest) {
  return request.solver != null && Object.hasOwn(request.solver, "fast_gas_selector_version");
}

// Equality on both raw coordinates. A tolerance-based preserved-edge flag
// cannot establish closure, even when the reported vertical gap is zero.
export function closedFastGasGeometry(points: unknown): points is [number, number][] {
  return Array.isArray(points) && points.length >= 3 &&
    points.every(p => Array.isArray(p) && p.length === 2 && Number.isFinite(p[0]) && Number.isFinite(p[1])) &&
    points[0][0] === points[points.length - 1][0] && points[0][1] === points[points.length - 1][1] &&
    // A repeated endpoint can close a finite trailing edge with a vertical
    // segment in either direction. Both surfaces must leave the tip towards
    // the nose. Compare to its actual abscissa, including on nonunit chords.
    points[1][0] < points[0][0] && points[points.length - 2][0] < points[0][0];
}

export function isFastGasSelectorRequestV1(request: PolarRequest): boolean {
  return request.airfoil?.coordinates == null && closedFastGasGeometry(request.airfoil?.points) &&
    Number.isFinite(request.chord_lengths?.[0]) &&
    steadyGasRequest(request, "fast_gas_selector_version");
}

export function isFastGasSelectorRequestV2(request: PolarRequest): boolean {
  return request.airfoil?.coordinates == null && closedFastGasGeometry(request.airfoil?.points) &&
    request.airfoil.points.length >= 5 && Number.isFinite(request.chord_lengths?.[0]) &&
    steadyGasRequest(request, "fast_gas_selector_version", 2);
}

function steadyGasRequest(request: PolarRequest, marker: "fast_rho_tail_version" | "fast_gas_selector_version" | "fast_finite_d_version", version: 1 | 2 = 1) {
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
    solver?.[marker] === version && Object.keys(solver).every(key => key === marker || solverKeys.has(key) ||
      (marker === "fast_finite_d_version" && (key === "compressible_startup" || key === "compressible_transonic"))) &&
    solver.flow_solver_family === "rhoSimpleFoam" &&
    solver.n_iterations === 2300 && solver.momentum_scheme === "linearUpwind" &&
    solver.turbulent_prandtl === 0.85 && solver.turbulence?.model === "kOmegaSST" &&
    solver.convergence_tolerance === 1e-4 && solver.force_transient === false &&
    solver.transient_fallback === false && solver.rans_failure_policy === "continue" &&
    solver.warm_start === true &&
    resources?.case_solver_budget_seconds === 900 && resources.case_concurrency === 1 &&
    resources.case_solver_allocations == null && (resources.solver_processes == null || resources.solver_processes === 1);
}
