"""The narrow request shape accepted by the gateway and the solving worker.

The controller owns the campaign, prior-failure and pilot limits. This check
covers what the engine can actually establish from the immutable request.
"""
from __future__ import annotations

import math

from .airfoil import Airfoil
from .capabilities import FAST_WAKE_MESHER, MESH_RECOVERY_VERSION, SOLVER_BUDGET_VERSION
from .models import MeshParams, PolarRequest, RansFailurePolicy, TurbulenceModel, UransFidelity
from .openfoam.dialects import OPENCFD_2606


def validate_fast_wake_request(request: PolarRequest, airfoil: Airfoil) -> bool:
    """Return true for an eligible opt-in, false for unrelated meshers."""
    mesh = request.mesh
    aliases = (request.urans_mesh, request.urans_precalc_mesh)
    if not any(m is not None and m.mesher.startswith("blockmesh-cgrid-fast-wake") for m in (mesh, *aliases)):
        return False

    # R82 materializes all three slots from the same sealed mesh. Neither
    # dormant URANS slot may independently opt in or name a different recipe.
    if mesh.mesher != FAST_WAKE_MESHER or any(m is not None and m != mesh for m in aliases):
        raise ValueError("FAST wake requires the exact supported primary mesh and matching aliases")
    if (request.execution_id is None or request.expected_engine != OPENCFD_2606.identity
            or request.expected_execution_pool != OPENCFD_2606.queue_name
            or request.expected_mesh_recovery_version != MESH_RECOVERY_VERSION
            or request.expected_solver_budget_version != SOLVER_BUDGET_VERSION):
        raise ValueError("FAST wake requires a pinned OpenCFD 2606 execution, pool and versions")

    solver = request.solver
    if (solver.flow_solver_family != "simpleFoam" or solver.turbulence.model != TurbulenceModel.k_omega_sst
            or solver.force_transient or solver.transient_fallback or solver.urans_quality_recovery
            or solver.urans_fidelity != UransFidelity.full  # default dormant value on wave 1
            or solver.urans_initialization_iterations is not None or solver.local_time_step_smoothing is not None
            or solver.rans_failure_policy != RansFailurePolicy.continue_rans
            or solver.n_iterations != 1500 or solver.momentum_scheme != "linearUpwind"
            or solver.convergence_tolerance != 1e-4 or solver.steady_oscillation_window != 400
            or request.continue_from is not None or request.budget_override_s is not None
            or request.corrective_tail_periods is not None or request.expected_urans_recovery_version is not None
            or request.expected_urans_initialization_version is not None or request.expected_local_time_step_version is not None
            or request.flow_state is not None or request.fluid.gas is not None):
        raise ValueError("FAST wake requires the steady FAST simpleFoam recipe without continuation")

    budget = request.resources.case_solver_budget_seconds
    if (len(request.chord_lengths) != 1 or len(request.speeds) != 1
            or request.aoa.angles is None or len(request.aoa.angles) != 1
            or any(v is not None for v in (request.aoa.start, request.aoa.stop, request.aoa.step))
            or not math.isfinite(request.aoa.angles[0])
            or budget is None or not 0 < budget <= 900 or request.resources.case_solver_allocations is not None
            or request.resources.solver_processes not in (None, 1)):
        raise ValueError("FAST wake requires one explicit angle, chord, speed and bounded serial allocation")
    if mesh.target_y_plus not in (1, 40) or mesh != MeshParams(
        mesher=FAST_WAKE_MESHER, n_surface=84, n_radial=52, n_wake=40, target_y_plus=mesh.target_y_plus,
        farfield_radius_chords=15, wake_length_chords=12, span_chords=0.1,
    ):
        raise ValueError("FAST wake requires the original FAST grid and native first-height resolution")
    if not airfoil.has_finite_trailing_edge:
        raise ValueError("FAST wake requires a real finite trailing edge")

    from .pipeline import resolve_mesh_params

    (spec,) = request.cases()
    if not all(math.isfinite(x) and x > 0 for x in (spec.chord, spec.speed, request.fluid.nu)):
        raise ValueError("FAST wake requires finite positive physical inputs")
    height = resolve_mesh_params(mesh, spec, request.fluid).first_cell_height_chords
    if (height is None or not math.isfinite(height * spec.chord)
            or height * spec.chord <= request.roughness.sand_grain_height):
        raise ValueError("FAST wake requires the native first cell to exceed the sand-grain height")
    return True
