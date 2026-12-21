"""Cold sharp-edge gas selector. The HUB owns Stage 2 and the single-use grant."""
from __future__ import annotations

import math

from .airfoil import Airfoil
from .fast_rho_tail_admission import AIR_MODEL_SHA256, require_fast_rho_controls, require_fast_rho_inputs
from .meshing.base import get_mesher
from .models import PolarPoint, PolarRequest, SolverParams

FAST_GAS_SELECTOR_VERSION = 1
FAST_GAS_SELECTOR_RECIPE = "openfoam-fast-gas-selector-v1"
FAST_GAS_SELECTOR_V2_VERSION = 2
FAST_GAS_SELECTOR_RECIPE_V2 = "openfoam-fast-gas-selector-v2"
STOCK = "blockmesh-cgrid"
SEGMENTED = "blockmesh-cgrid-segmented-normal-20"
ENTHALPY_REFUSAL = "exceeds_available_stagnation_enthalpy"


def gas_selector_available() -> bool:
    if "fast_gas_selector_hold_guard" not in PolarPoint.model_fields:
        return False
    try:
        from .openfoam.fast_gas_selector import prepare_gas_startup, verify_gas_selection
        from .openfoam.fast_rho_tail_hold import guard_fast_gas_selector_hold
        return (all(callable(f) for f in (prepare_gas_startup, verify_gas_selection, guard_fast_gas_selector_hold))
                and get_mesher(SEGMENTED).name == SEGMENTED)
    except (ImportError, KeyError, ValueError):
        return False


def gas_selector_v2_available() -> bool:
    if not gas_selector_available():
        return False
    try:
        from .models import FastGasSelectorHoldGuardV2
        from .openfoam.fast_gas_selector import verify_gas_start_v2
        return callable(verify_gas_start_v2) and "stock_decision_sha256" in FastGasSelectorHoldGuardV2.model_fields
    except ImportError:
        return False


def require_gas_selector_solver(solver: SolverParams) -> None:
    version = solver.fast_gas_selector_version
    if (type(version) is not int or version not in (FAST_GAS_SELECTOR_VERSION, FAST_GAS_SELECTOR_V2_VERSION)
            or solver.fast_rho_tail_version is not None or "fast_rho_tail_version" in solver.model_fields_set):
        raise ValueError("FAST gas selection requires an exclusive selector version")
    require_fast_rho_controls(solver)


def _sharp(points, airfoil: Airfoil) -> bool:
    # A finite edge can be explicitly closed with one vertical face. Check
    # both orientations before chord alignment can rotate that face away.
    if not points or len(points) < 5 or points[0] != points[-1]:
        return False
    if not all(math.isfinite(x) and math.isfinite(y) for x, y in points):
        return False
    normalized = Airfoil.from_contour(airfoil.name, points)
    if (airfoil.has_finite_trailing_edge or airfoil.te_gap_original != 0
            or normalized.contour.shape != airfoil.contour.shape
            or not (normalized.contour == airfoil.contour).all()):
        return False
    return all(contour[i][0] != contour[0][0]
               for contour in (points, normalized.contour) for i in (1, -2))


def validate_fast_gas_selector_request(request: PolarRequest, airfoil: Airfoil) -> bool:
    solver = request.solver
    if solver.fast_gas_selector_version is None:
        if "fast_gas_selector_version" in solver.model_fields_set:
            raise ValueError("FAST gas selector version must be omitted or explicitly v1 or v2")
        return False
    require_gas_selector_solver(solver)
    require_fast_rho_inputs(request)
    if request.airfoil.coordinates is not None or not _sharp(request.airfoil.points, airfoil):
        raise ValueError("FAST gas selection requires exactly closed source points and sharp geometry")
    from .pipeline import resolve_mesh_params

    spec, = request.cases()
    height = resolve_mesh_params(request.mesh, spec, request.fluid).first_cell_height_chords
    if not height or not math.isfinite(height * spec.chord) or height * spec.chord <= request.roughness.sand_grain_height:
        raise ValueError("FAST gas selection requires the original resolved first cell above the roughness")
    if not (gas_selector_v2_available() if solver.fast_gas_selector_version == 2 else gas_selector_available()):
        raise ValueError("FAST gas selection requires its native startup and archived hold validator")
    return True


def gas_selector_stamp(version: int = FAST_GAS_SELECTOR_VERSION) -> dict:
    if type(version) is not int or version not in (1, 2):
        raise ValueError("Unknown FAST gas selector stamp")
    return {"version": version, "recipe_id": FAST_GAS_SELECTOR_RECIPE_V2 if version == 2 else FAST_GAS_SELECTOR_RECIPE,
            "initialization": "cold_potential", "maximum_iterations": 2300, "maximum_solver_seconds": 900,
            "air_model_sha256": AIR_MODEL_SHA256, "pressure_relaxation": 0.3, "velocity_relaxation": 0.3,
            "stock": STOCK, "trigger": [ENTHALPY_REFUSAL, "stock_sonic"] if version == 2 else ENTHALPY_REFUSAL,
            "replacement": SEGMENTED,
            "replacement_guard": "conserved_total_enthalpy_subsonic_v1"}
