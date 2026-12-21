import { OPENCFD_2606_NUMERICS2_ENGINE, type EngineCapabilities, type EngineHealth, type PolarRequest } from "@aerodb/engine-client";

// Pin the gateway and wire literals separately from the controller code.
export function wakeFixture() {
  const engine = { ...OPENCFD_2606_NUMERICS2_ENGINE };
  const pool = "openfoam-opencfd-2606-numerics-2";
  const common = {
    default_engine: engine, supported_engines: [engine],
    solver_budget_version: 2, fast_wake_version: 1,
  };
  const health: EngineHealth = {
    ...common, status: "ok", version: "fixture", mesh_recovery_version: 3,
  };
  const inventory: EngineCapabilities = {
    ...common,
    engines: [{
      engine, routing_key: pool, analysis_methods: ["rans", "urans"],
      steady: true, transient: true, mesh_evidence: true, volume_fields: true,
      stored_media: true, custom_field_rendering: true, multi_element_geometry: false,
      supported_turbulence_models: ["kOmegaSST"], supported_image_fields: ["pressure"],
    }],
  };
  const mesh = {
    mesher: "blockmesh-cgrid-fast-wake-v1", n_surface: 84, n_radial: 52,
    n_wake: 40, target_y_plus: 40, farfield_radius_chords: 15,
    wake_length_chords: 12, span_chords: 0.1,
  };
  const request: PolarRequest = {
    execution_id: "55555555-5555-4555-8555-555555555555",
    expected_engine: engine, expected_execution_pool: pool,
    expected_mesh_recovery_version: 3, expected_solver_budget_version: 2,
    airfoil: { name: "controller fixture" }, chord_lengths: [0.1], speeds: [30],
    aoa: { angles: [0] }, mesh, urans_mesh: { ...mesh }, urans_precalc_mesh: { ...mesh },
    solver: {
      warm_start: true, flow_solver_family: "simpleFoam", force_transient: false,
      transient_fallback: false, rans_failure_policy: "continue", n_iterations: 1500,
      momentum_scheme: "linearUpwind", convergence_tolerance: 1e-4, turbulence: { model: "kOmegaSST" },
    },
    resources: { cpu_budget: 1, case_concurrency: 1, case_solver_budget_seconds: 30 },
  };
  const workers = { engine, execution_pool: pool, fast_wake_version: 1 as const };
  return { health, inventory, workers, request, engine, pool };
}
