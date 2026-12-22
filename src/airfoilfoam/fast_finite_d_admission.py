"""Private cold finite-edge method D. The HUB owns the grant and source role.

Neither a tail/selector approval nor a matching physical point authorizes D.
The gateway and every serving worker must opt in independently.
"""
from __future__ import annotations

import hashlib
import math

from .airfoil import Airfoil
from .capabilities import FAST_RHO_COMPACT_CACHE, FAST_RHO_COMPACT_MESHER
from .fast_rho_tail_admission import AIR_MODEL_SHA256, require_fast_rho_inputs
from .models import (
    ALL_IMAGE_FIELDS, AirfoilFormat, PolarPoint, PolarRequest, ResourceParams, SolverParams,
    TurbulenceParams,
)

FAST_FINITE_D_VERSION = 1
FAST_FINITE_D_RECIPE = "openfoam-fast-finite-d-v1"
_AIR_PROVENANCE = "a6008a1c73973c7ee7fd4202a9d100ae404c0f12fb24edf5def21b20b430e6e3"


def finite_d_available(settings) -> bool:
    if getattr(settings, "enable_fast_finite_d", False) is not True:
        return False
    try:
        from .meshing.base import get_mesher
        from .meshing.fast_wake import FastRhoCompactCGrid
        from .openfoam.fast_finite_d import FiniteDRun, guard_finite_d_hold
        from .openfoam.finite_d_access import observer_available

        grid = get_mesher(FAST_RHO_COMPACT_MESHER)
        return (type(grid) is FastRhoCompactCGrid and grid.cache_version == FAST_RHO_COMPACT_CACHE
                and grid.name == FAST_RHO_COMPACT_MESHER and not grid.user_selectable
                and "fast_finite_d_hold_guard" in PolarPoint.model_fields
                and callable(FiniteDRun.prepare) and callable(guard_finite_d_hold) and observer_available())
    except (ImportError, KeyError, ValueError, OSError, AttributeError):
        return False


def finite_d_stamp() -> dict:
    return dict(version=FAST_FINITE_D_VERSION, recipe_id=FAST_FINITE_D_RECIPE,
                maximum_iterations=2300, maximum_solver_seconds=900, air_model_sha256=AIR_MODEL_SHA256,
                pressure_relaxation=0.30, velocity_relaxation=0.45, initialization="cold_streamfunction",
                inner_chords=0.55, outer_chords=8, mesher=FAST_RHO_COMPACT_MESHER,
                cache_version=FAST_RHO_COMPACT_CACHE)


def validate_finite_d_wire(supplied, resolved) -> None:
    """Never silently drop a competing role or coerce a D request's scalar identity."""
    if isinstance(supplied, dict) and isinstance(resolved, dict):
        for key, value in supplied.items():
            if key not in resolved:
                raise ValueError("Unexpected FAST finite D request field")
            validate_finite_d_wire(value, resolved[key])
        return
    if isinstance(supplied, (tuple, list)) and isinstance(resolved, list):
        for value, actual in zip(supplied, resolved, strict=True):
            validate_finite_d_wire(value, actual)
        return
    # A JSON number may represent an integer-valued float. Booleans are distinct.
    if supplied != resolved or isinstance(supplied, bool) != isinstance(resolved, bool):
        raise ValueError("Changed FAST finite D request type or identity")


def require_finite_d_solver(solver: SolverParams) -> None:
    # Validate the complete recipe independently of the two potential-based contracts.
    expected = SolverParams(
        fast_finite_d_version=1, flow_solver_family="rhoSimpleFoam", n_iterations=2300,
        momentum_scheme="linearUpwind", compressible_startup="uniform_freestream", compressible_transonic=False,
        convergence_tolerance=1e-4, turbulence=TurbulenceParams(model="kOmegaSST", intensity=.001, viscosity_ratio=10),
        warm_start=True, force_transient=False, transient_fallback=False, rans_failure_policy="continue",
        transient_cycles=10, transient_discard_fraction=.4, transient_max_courant=4, turbulent_prandtl=.85,
        image_zoom_chords=2, write_images=list(ALL_IMAGE_FIELDS),
    )
    if (type(solver.fast_finite_d_version) is not int or solver != expected
            or {"fast_gas_selector_version", "fast_rho_tail_version"} & solver.model_fields_set):
        raise ValueError("FAST finite D requires its exclusive reviewed 2300-step steady recipe")


def validate_finite_d_request(request: PolarRequest, airfoil: Airfoil) -> bool:
    solver = request.solver
    if solver.fast_finite_d_version is None:
        if "fast_finite_d_version" in solver.model_fields_set:
            raise ValueError("Omit the FAST finite D version unless explicitly requesting v1")
        return False
    require_finite_d_solver(solver)
    require_fast_rho_inputs(request)
    source = request.airfoil
    points = source.points
    if (source.coordinates is not None or source.format != AirfoilFormat.selig or not points
            or not all(math.isfinite(x) and math.isfinite(y) for x, y in points)
            or not airfoil.has_finite_trailing_edge or not airfoil.te_gap_original > 1e-10
            or points[0] == points[-1] or len(points) != len(airfoil.contour)
            or not (Airfoil.from_contour(source.name, points).contour == airfoil.contour).all()):
        raise ValueError("FAST finite D requires original finite-edge points")
    gas, state = request.fluid.gas, request.flow_state
    if ("chord_lengths" not in request.model_fields_set
            or request.speeds != [166.] or request.aoa.angles != [0.]
            or request.chord_lengths[0] not in (.05, .1, .5, 1.)
            or request.mesh.target_y_plus != 40 or request.urans_mesh != request.mesh
            or request.urans_precalc_mesh != request.mesh or request.roughness.sand_grain_height != 0
            or request.roughness.roughness_constant != .5
            or not gas.provenance or hashlib.sha256(gas.provenance.encode()).hexdigest() != _AIR_PROVENANCE
            or gas.reference_temperature_k != state.temperature_k
            or gas.reference_dynamic_viscosity != gas.dynamic_viscosity(state.temperature_k)
            or request.fluid.density != gas.density(state) or request.fluid.dynamic_viscosity is not None
            or request.fluid.nu != gas.reference_dynamic_viscosity / request.fluid.density):
        raise ValueError("FAST finite D requires one 166 m/s zero-incidence smooth y+40 ambient-air case")
    if request.resources not in (
        ResourceParams(cpu_budget=96, case_concurrency=1, case_solver_budget_seconds=900),
        ResourceParams(cpu_budget=1, case_concurrency=1, solver_processes=1, case_solver_budget_seconds=900),
    ):
        raise ValueError("FAST finite D requires one fresh serial case with its original allocation")
    return True
