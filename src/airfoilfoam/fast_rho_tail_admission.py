"""Cold FAST rhoSimpleFoam v1. The HUB additionally owns the one-use grant."""
from __future__ import annotations

import hashlib
import math
import struct

from .airfoil import Airfoil
from .capabilities import MESH_RECOVERY_VERSION, SOLVER_BUDGET_VERSION
from .models import MeshParams, PolarPoint, PolarRequest, RansFailurePolicy, SolverParams, TurbulenceModel, UransFidelity
from .openfoam.dialects import OPENCFD_2606

FAST_RHO_TAIL_VERSION = 1
# Independent of the request and recipe. Earlier v1 workers could solve
# through a sonic projection and only certify the final window.
FAST_GAS_PROJECTION_VERSION = 1
FAST_RHO_TAIL_ITERATIONS = 2300
FAST_RHO_TAIL_RECIPE = "openfoam-fast-rho-tail-v1"
# Source audit 92e5e597, IEEE-754 network order, same value tuple as the HUB.
AIR_MODEL_SHA256 = "2fc72e3e9208e931ca2acf3143c4e1411a5bddffaea73cf27c6085f8877bfce1"


def rho_tail_available() -> bool:
    # A partial rollout without the archive-bound proof must advertise nothing.
    if "fast_rho_tail_hold_guard" not in PolarPoint.model_fields:
        return False
    try:
        from .openfoam.fast_gas_selector import prepare_rho_tail_projection, verify_rho_tail_projection
        from .openfoam.fast_rho_tail_hold import guard_fast_rho_tail_hold
    except ImportError:
        return False
    return all(callable(f) for f in (prepare_rho_tail_projection, verify_rho_tail_projection, guard_fast_rho_tail_hold))


def require_rho_tail_solver(solver: SolverParams) -> None:
    if solver.fast_rho_tail_version != FAST_RHO_TAIL_VERSION or solver.fast_gas_selector_version is not None:
        raise ValueError("FAST rho tail requires its own exclusive v1 option")
    require_fast_rho_controls(solver)


def require_fast_rho_controls(solver: SolverParams) -> None:
    if (solver.flow_solver_family != "rhoSimpleFoam"
            or solver.n_iterations != FAST_RHO_TAIL_ITERATIONS or solver.momentum_scheme != "linearUpwind"
            or solver.force_transient or solver.transient_fallback or solver.urans_quality_recovery
            or solver.urans_initialization_iterations is not None or solver.local_time_step_smoothing is not None
            or solver.rans_failure_policy != RansFailurePolicy.continue_rans or not solver.warm_start
            or solver.turbulent_prandtl != 0.85 or solver.turbulence.model != TurbulenceModel.k_omega_sst
            or solver.convergence_tolerance != 1e-4 or solver.steady_oscillation_window != 400
            or solver.compressible_farfield_boundary != "static_freestream"
            or solver.compressible_startup != "potential" or solver.compressible_energy_form != "sensibleInternalEnergy"
            or solver.compressible_pressure_solver != "GAMG" or solver.compressible_pressure_consistent
            or solver.compressible_pressure_min_factor is not None or solver.compressible_transonic
            or solver.compressible_density_subsonic or solver.compressible_energy_relaxation != 0.7
            or solver.compressible_energy_advection != "momentum" or solver.compressible_pressure_energy_order != "standard"):
        raise ValueError("FAST rho tail requires the original steady FAST controls and 2300 ceiling")


def validate_fast_rho_tail_request(request: PolarRequest, airfoil: Airfoil) -> bool:
    solver = request.solver
    if solver.fast_rho_tail_version is None:
        if "fast_rho_tail_version" in solver.model_fields_set:
            raise ValueError("FAST rho tail version must be omitted or explicitly v1")
        return False
    require_rho_tail_solver(solver)
    if not airfoil.has_finite_trailing_edge:
        raise ValueError("FAST rho tail requires the unmodified finite-edge FAST grid")
    require_fast_rho_inputs(request)
    if not rho_tail_available():
        raise ValueError("FAST rho tail requires the archived hold validator")
    return True


def require_fast_rho_inputs(request: PolarRequest) -> None:
    """Shared cold execution, grid and gas. Each caller verifies its own geometry."""
    solver = request.solver
    if (not request.execution_id or request.expected_engine != OPENCFD_2606.identity
            or request.expected_execution_pool != OPENCFD_2606.queue_name
            or request.expected_mesh_recovery_version != MESH_RECOVERY_VERSION
            or request.expected_solver_budget_version != SOLVER_BUDGET_VERSION
            or request.expected_urans_initialization_version is not None or request.expected_urans_recovery_version is not None
            or request.expected_local_time_step_version is not None or request.continue_from is not None
            or request.budget_override_s is not None or request.corrective_tail_periods is not None
            or solver.urans_fidelity != UransFidelity.full):
        raise ValueError("FAST rho tail requires a pinned cold OpenCFD 2606 execution")
    if (len(request.chord_lengths) != 1 or len(request.speeds) != 1 or request.speeds[0] not in (90, 166)
            or not math.isfinite(request.chord_lengths[0]) or request.chord_lengths[0] <= 0
            or request.aoa.angles is None or len(request.aoa.angles) != 1
            or not math.isfinite(request.aoa.angles[0])
            or any(v is not None for v in (request.aoa.start, request.aoa.stop, request.aoa.step))
            or request.resources.case_solver_budget_seconds != 900 or request.resources.case_solver_allocations is not None
            or request.resources.case_concurrency != 1 or request.resources.solver_processes not in (None, 1)):
        raise ValueError("FAST rho tail requires one unattempted serial case with its original allocation")
    mesh = request.mesh
    if (any(m is not None and m != mesh for m in (request.urans_mesh, request.urans_precalc_mesh))
            or mesh.target_y_plus not in (1, 40)
            or mesh != MeshParams(mesher="blockmesh-cgrid", n_surface=84, n_radial=52, n_wake=40,
                                  target_y_plus=mesh.target_y_plus, farfield_radius_chords=15,
                                  wake_length_chords=12, span_chords=0.1)):
        raise ValueError("FAST rho tail requires the unmodified finite-edge FAST grid")
    state, gas = request.flow_state, request.fluid.gas
    if (state is None or state.temperature_k != 288.15 or state.pressure_pa != 101325 or gas is None
            or gas.heat_capacity_model != "nasa7" or gas.transport_model != "polynomial"
            or gas.nasa7 is None or gas.polynomial_transport is None
            or not 0 < request.speeds[0] / gas.speed_of_sound(state) < 0.5):
        raise ValueError("FAST rho tail requires the reviewed subsonic air state")
    c, t = gas.nasa7, gas.polynomial_transport
    values = (gas.gas_constant, c.minimum_temperature_k, c.common_temperature_k, c.maximum_temperature_k,
              c.entropy_reference_pressure_pa, *c.low_coefficients, *c.high_coefficients,
              t.minimum_temperature_k, t.maximum_temperature_k, *t.dynamic_viscosity_coefficients,
              *t.thermal_conductivity_coefficients)
    if hashlib.sha256(struct.pack("!37d", *values)).hexdigest() != AIR_MODEL_SHA256:
        raise ValueError("FAST rho tail requires the exact reviewed air coefficients")
