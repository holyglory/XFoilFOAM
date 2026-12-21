from pathlib import Path
import hashlib
import base64
import json
import os
import shutil
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from airfoilfoam import pipeline
from airfoilfoam.airfoil import Airfoil, parse_airfoil
from airfoilfoam.cache import EngineCache
from airfoilfoam.evidence_store import (
    EvidenceIntegrityError, EvidenceStoreError, extract_verified_evidence_archive, verify_local_archive_manifest_members,
)
from airfoilfoam.meshing.base import BoundaryPatch
from airfoilfoam.models import CaseSpec, FailureDisposition, PolarPoint, PolarRequest, SolverParams
from airfoilfoam.openfoam.budget import BudgetedRunner
from airfoilfoam.openfoam.dialects import OPENCFD_2606, dialect_for_runner
from airfoilfoam.openfoam.execution import configure_flow_execution, is_compressible, is_density_based
from airfoilfoam.openfoam import steady_retry
from airfoilfoam.openfoam.rans_hold import root_entry
from airfoilfoam.openfoam.runner import InfrastructureError, MaterialDomainError, RunResult, Runner
from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState
from airfoilfoam.transport import PolynomialTransport


class RecordedRunner(Runner):
    def __init__(self):
        self.settings = SimpleNamespace(engine_identity=lambda: OPENCFD_2606.identity, engine_runtime_identity=lambda: None)
        self.commands = []

    def run(self, case_dir, command, timeout=7200, monitor=None):
        self.commands.append(command)
        return RunResult(command, 0, "")


@pytest.fixture
def request_payload():
    coordinates = (Path(__file__).parents[1] / "packages/db/seed/selig-database/ag24.dat").read_text()
    gas = GasThermodynamics(
        gas_constant=287.05, heat_capacity_cp=1005, transport_model="constant",
        reference_dynamic_viscosity=1.82e-5, reference_temperature_k=298,
        prandtl=0.71, provenance="isolated request-contract regression definition",
    )
    state = ThermodynamicState(temperature_k=298, pressure_pa=100000)
    return {
        "airfoil": {"name": "ag24", "coordinates": coordinates}, "aoa": {"angles": [0, 2]},
        "chord_lengths": [1], "speeds": [0.72 * gas.speed_of_sound(state)],
        "fluid": {"density": gas.density(state), "dynamic_viscosity": gas.dynamic_viscosity(298), "gas": gas.model_dump()},
        "flow_state": state.model_dump(),
        "solver": {"flow_solver_family": "rhoSimpleFoam", "turbulent_prandtl": 0.85, "force_transient": False},
    }


@pytest.mark.parametrize("family,mach", [("rhoSimpleFoam", 0.72), ("rhoPimpleFoam", 0.95), ("rhoCentralFoam", 3)])
def test_explicit_flow_contract_round_trips_and_scopes_commands(request_payload, family, mach):
    request_payload["solver"].update(flow_solver_family=family, force_transient=family != "rhoSimpleFoam")
    request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * mach]
    request = PolarRequest.model_validate(request_payload)
    assert PolarRequest.model_validate_json(request.model_dump_json()) == request
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    assert is_compressible(runner)
    assert is_density_based(runner) == (family == "rhoCentralFoam")
    dialect = dialect_for_runner(runner)
    assert dialect.steady_solver_command == family
    assert dialect.transient_solver_command == ("rhoCentralFoam" if family == "rhoCentralFoam" else "rhoPimpleFoam")
    assert dialect_for_runner(BudgetedRunner(runner, 900)) == dialect
    assert dialect_for_runner(RecordedRunner()) == OPENCFD_2606
    assert OPENCFD_2606.steady_solver_command == "simpleFoam"


@pytest.mark.parametrize("family,mach", [("rhoSimpleFoam", 0.72), ("rhoPimpleFoam", 0.95), ("rhoCentralFoam", 3)])
def test_explicit_variable_calorics_reach_the_request_scoped_execution(request_payload, family, mach):
    gas = GasThermodynamics(**{
        **request_payload["fluid"]["gas"], "heat_capacity_model": "nasa7", "heat_capacity_cp": None,
        "transport_model": "sutherland", "prandtl": None, "sutherland_temperature_k": 110,
        "nasa7": {"minimum_temperature_k": 150, "common_temperature_k": 500, "maximum_temperature_k": 1500,
                  "low_coefficients": [3, 0.001, 0, 0, 0, 0, 0], "high_coefficients": [3, 0.001, 0, 0, 0, 0, 0],
                  "provenance": "Isolated analytic request round-trip test, not air material data"},
    })
    state = ThermodynamicState.model_validate(request_payload["flow_state"])
    request_payload["fluid"]["gas"] = gas.model_dump()
    request_payload["speeds"] = [mach * gas.speed_of_sound(state)]
    request_payload["solver"].update(flow_solver_family=family, force_transient=family != "rhoSimpleFoam")
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    assert runner.flow_execution.gas == gas
    assert runner.flow_execution.gas.heat_capacity_at(800) == pytest.approx(gas.gas_constant * 3.8)
    assert runner.flow_execution.gas.openfoam_dictionary()["thermoType"]["thermo"] == "janaf"
    assert PolarRequest.model_validate_json(request.model_dump_json()) == request


@pytest.mark.parametrize("family,mach", [("rhoSimpleFoam", 0.72), ("rhoPimpleFoam", 0.95), ("rhoCentralFoam", 3)])
def test_source_fitted_requests_keep_the_requested_stock_solver(request_payload, tmp_path, family, mach):
    fixture = json.loads((Path(__file__).parent / "fixtures/air-thermophysics-audit.json").read_text())
    transport = PolynomialTransport.model_validate(fixture["transport"])
    gas = GasThermodynamics(
        gas_constant=fixture["gas_constant"], heat_capacity_model="nasa7", nasa7=fixture["calorics"],
        transport_model="polynomial", polynomial_transport=transport, reference_temperature_k=298,
        reference_dynamic_viscosity=transport.dynamic_viscosity(298),
        provenance="Isolated source-derived request routing regression",
    )
    state = ThermodynamicState.model_validate(request_payload["flow_state"])
    request_payload["fluid"] = {
        "gas": gas.model_dump(), "density": gas.density(state),
        "dynamic_viscosity": gas.dynamic_viscosity(state.temperature_k),
    }
    request_payload["speeds"] = [mach * gas.speed_of_sound(state)]
    request_payload["solver"].update(flow_solver_family=family, force_transient=family != "rhoSimpleFoam")
    runner = RecordedRunner()
    request = PolarRequest.model_validate(request_payload)
    configure_flow_execution(runner, request)
    dialect = dialect_for_runner(runner)
    assert dialect.steady_solver_command == family
    assert dialect.control_solver_value_steady == family
    assert dialect.y_plus_command.startswith(f"{family} ")
    assert dialect.transient_solver_command == ("rhoCentralFoam" if family == "rhoCentralFoam" else "rhoPimpleFoam")
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
               BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")]
    case = pipeline._case_builder(
        runner, airfoil, patches, request.mesh,
        CaseSpec(chord=request.chord_lengths[0], speed=request.speeds[0], aoa_deg=0),
        request.fluid, request.roughness, request.solver,
    )
    case.write(tmp_path)
    assert case.dialect == dialect
    control = " ".join((tmp_path / "system/controlDict").read_text().split())
    assert f"application {family};" in control
    assert "/opt/xfoilfoam-thermophysics/lib/libxfoilfoamThermophysics.so" in control
    thermophysical = (tmp_path / "constant/thermophysicalProperties").read_text()
    assert "janaf" in thermophysical and "muCoeffs<8>" in thermophysical


def test_request_rejects_calorics_that_cover_freestream_but_not_stagnation(request_payload):
    gas = GasThermodynamics(**{
        **request_payload["fluid"]["gas"], "heat_capacity_model": "nasa7", "heat_capacity_cp": None,
        "transport_model": "sutherland", "prandtl": None, "sutherland_temperature_k": 110,
        "nasa7": {"minimum_temperature_k": 150, "common_temperature_k": 350, "maximum_temperature_k": 500,
                  "low_coefficients": [3, 0.001, 0, 0, 0, 0, 0], "high_coefficients": [3, 0.001, 0, 0, 0, 0, 0],
                  "provenance": "Isolated narrow-temperature caloric preflight fixture, not air material data"},
    })
    state = ThermodynamicState.model_validate(request_payload["flow_state"])
    request_payload["fluid"]["gas"] = gas.model_dump()
    request_payload["speeds"] = [0.5 * gas.speed_of_sound(state)]
    assert PolarRequest.model_validate(request_payload).fluid.gas == gas
    request_payload["speeds"] = [3 * gas.speed_of_sound(state)]
    request_payload["solver"].update(flow_solver_family="rhoCentralFoam", force_transient=True)
    with pytest.raises(ValidationError, match="stagnation temperature exceeds"):
        PolarRequest.model_validate(request_payload)


@pytest.mark.parametrize("missing", ["gas", "flow_state", "turbulent_prandtl"])
def test_compressible_request_cannot_silently_drop_required_physics(request_payload, missing):
    target = request_payload["fluid"] if missing == "gas" else request_payload["solver"] if missing == "turbulent_prandtl" else request_payload
    del target[missing]
    with pytest.raises(ValidationError, match="explicit gas"):
        PolarRequest.model_validate(request_payload)


def test_local_density_request_preserves_steady_mode_and_refuses_implicit_urans(request_payload):
    request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * 3]
    request_payload["solver"].update(flow_solver_family="rhoCentralFoam", force_transient=False, transient_fallback=False)
    request = PolarRequest.model_validate(request_payload)
    assert not PolarRequest.model_validate_json(request.model_dump_json()).solver.force_transient
    request_payload["solver"]["transient_fallback"] = True
    with pytest.raises(ValidationError, match="controller-owned"):
        PolarRequest.model_validate(request_payload)


def test_quiescent_initial_velocity_requires_versioned_pressure_transient(request_payload):
    request_payload["solver"].update(
        flow_solver_family="rhoPimpleFoam",
        force_transient=True,
        quiescent_initial_velocity=True,
    )
    with pytest.raises(ValidationError, match="versioned compressible rhoPimpleFoam"):
        PolarRequest.model_validate(request_payload)
    request_payload["expected_urans_initialization_version"] = 1
    request = PolarRequest.model_validate(request_payload)
    assert request.solver.quiescent_initial_velocity is True
    request_payload["solver"]["flow_solver_family"] = "rhoSimpleFoam"
    with pytest.raises(ValidationError, match="versioned compressible rhoPimpleFoam"):
        PolarRequest.model_validate(request_payload)


@pytest.mark.parametrize("seeded", [False, True])
def test_local_density_keeps_iteration_clock_separate_from_physical_startup(
    request_payload, monkeypatch, tmp_path, seeded
):
    request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * 3]
    request_payload["solver"].update(
        flow_solver_family="rhoCentralFoam",
        force_transient=False,
        transient_fallback=False,
    )
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [
        BoundaryPatch("airfoil", "wall"),
        BoundaryPatch("inlet", "inlet"),
        BoundaryPatch("outlet", "outlet"),
        BoundaryPatch("frontAndBack", "empty"),
    ]
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    def unexpected_acoustic(*args):
        raise AssertionError("Physical acoustic deltaT must not replace a local iteration clock")

    monkeypatch.setattr(pipeline, "acoustic_startup_step", unexpected_acoustic)
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)
    monkeypatch.setattr(pipeline, "_try_seed_initial_field", lambda *args, **kwargs: seeded)
    calls = []
    def solve(directory, app, n_proc, timeout, restart=False):
        control = (directory / "system/controlDict").read_text()
        end = int(float(root_entry(control, "endTime")))
        calls.append((end, float(root_entry(control, "deltaT")), restart))
        state = directory / str(end)
        (state / "uniform").mkdir(parents=True, exist_ok=True)
        for name in ("U", "p", "T", "rho", "k", "omega", "nut", "alphat", "rDeltaT"):
            (state / name).write_text("synthetic restart-contract fixture")
        (state / "uniform/time").write_text(f"value {end};\nindex {end};\ndeltaT 1;\ndeltaT0 1;\n")
        return RunResult(app, 0, f"Time = {end}\n")
    monkeypatch.setattr(runner, "solver", solve)
    case_dir = tmp_path / "case"
    result = pipeline._solve_cold_marched(
        case_dir, mesh_dir, airfoil, patches, request.mesh, request.cases()[0], request.fluid,
        request.roughness, request.solver, runner, 30, SimpleNamespace(first_order_fallback=False),
    )
    assert result.ok
    assert calls == ([(request.solver.n_iterations, 1, False)] if seeded else
                     [(50, 1, False), (request.solver.n_iterations, 1, True)])
    control = (case_dir / "system/controlDict").read_text()
    assert float(root_entry(control, "deltaT")) == 1
    assert float(root_entry(control, "endTime")) == request.solver.n_iterations
    assert "localEuler" in (case_dir / "system/fvSchemes").read_text()
    assert "local_pseudo_time_iterations" in (case_dir / "constant/numericalExecution.json").read_text()


@pytest.mark.parametrize("density_based", [True, False])
def test_accepted_density_angle_cannot_contaminate_the_next_cold_start(request_payload, monkeypatch, tmp_path, density_based):
    if density_based:
        request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * 3]
        request_payload["solver"].update(flow_solver_family="rhoCentralFoam", transient_fallback=False)
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    polar_dir = tmp_path / "polar"
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    mesh_file = mesh_dir / "points"
    mesh_file.write_text("shared mesh unit fixture")
    calls = []

    def solve(directory, *args, **kwargs):
        state = directory / "3926"
        if calls:
            assert state.exists() is not density_based
            assert (directory / "a0/evidence/raw.txt").read_text() == "immutable prior-angle fixture"
            assert (directory / "log.a0").read_text().startswith("accepted prior-angle fixture")
        if density_based:
            assert not (directory / "processor0").exists()
            assert not (directory / "postProcessing").exists()
        state.mkdir(exist_ok=True)
        (state / "U").write_text("accepted field unit fixture")
        (directory / "processor0").mkdir(exist_ok=True)
        (directory / "postProcessing").mkdir(exist_ok=True)
        calls.append(directory)
        return RunResult("rhoCentralFoam" if density_based else "rhoSimpleFoam", 0,
                         "accepted prior-angle fixture\nTime = 0\nTime = 50\nTime = 0\nTime = 3926\n")

    def finalize(directory, outcome, *args, **kwargs):
        evidence = directory / f"a{len(calls) - 1}" / "evidence"
        evidence.mkdir(parents=True)
        (evidence / "raw.txt").write_text("immutable prior-angle fixture")
        outcome.cl, outcome.cd, outcome.cm = 0.1, 0.02, 0

    monkeypatch.setattr(pipeline, "_solve_cold_marched", solve)
    monkeypatch.setattr(pipeline, "_solve_warm", solve)
    monkeypatch.setattr(pipeline, "_finalize_outcome", finalize)
    monkeypatch.setattr(pipeline, "_steady_seed_accepted", lambda outcome: outcome.converged)
    monkeypatch.setattr(pipeline, "complete_rans_hold", lambda directory, result, *args: result)
    convergence = lambda *args: SimpleNamespace(converged=True, iterations=3926, final_residual=1e-5)
    monkeypatch.setattr(pipeline, "parse_local_steady_convergence", convergence)
    monkeypatch.setattr(pipeline, "parse_convergence", convergence)
    result = pipeline.solve_polar_marched(
        polar_dir, mesh_dir, airfoil, 1, request.speeds[0], request.fluid,
        request.roughness, request.mesh, request.solver, SimpleNamespace(patches=lambda mesh: []),
        runner, [-4, 13], render_images=False,
    )
    assert len(calls) == 2
    assert len(result.attempts) == 2
    assert all(attempt.outcome.converged and attempt.outcome.error is None for attempt in result.attempts)
    if density_based:
        assert all(attempt.outcome.iterations == 3926 for attempt in result.attempts)
    assert mesh_file.read_text() == "shared mesh unit fixture"
    assert (polar_dir / "a0/evidence/raw.txt").read_text() == "immutable prior-angle fixture"


@pytest.mark.parametrize("change", ["density", "viscosity", "mode", "mach", "low_central", "incompressible_gas", "unknown_family"])
def test_inconsistent_requests_fail_before_case_staging(request_payload, change):
    if change == "density":
        request_payload["fluid"]["density"] *= 2
    elif change == "viscosity":
        request_payload["fluid"]["dynamic_viscosity"] *= 2
    elif change == "mode":
        request_payload["solver"]["force_transient"] = True
    elif change == "mach":
        request_payload["speeds"] = [1500]
    elif change == "low_central":
        request_payload["solver"].update(flow_solver_family="rhoCentralFoam", force_transient=True)
    elif change == "incompressible_gas":
        request_payload["solver"]["flow_solver_family"] = "simpleFoam"
    else:
        request_payload["solver"]["flow_solver_family"] = "guessedSolver"
    with pytest.raises(ValidationError):
        PolarRequest.model_validate(request_payload)


def test_seed_identity_includes_gas_state_and_numerical_family(request_payload):
    request = PolarRequest.model_validate(request_payload)
    with pytest.raises(ValueError, match="thermodynamic state"):
        EngineCache.seed_key("mesh", request.fluid, request.speeds[0])
    original = EngineCache.seed_key("mesh", request.fluid, request.speeds[0], request.flow_state)
    warmer = request.flow_state.model_copy(update={"temperature_k": 310})
    assert EngineCache.seed_key("mesh", request.fluid, request.speeds[0], warmer) != original
    changed = request.fluid.model_copy(update={"gas": request.fluid.gas.model_copy(update={"heat_capacity_cp": 1100})})
    assert EngineCache.seed_key("mesh", changed, request.speeds[0], request.flow_state) != original
    assert EngineCache.solver_signature(request.solver, request.roughness) != EngineCache.solver_signature(SolverParams(), request.roughness)


@pytest.mark.parametrize("family", ["rhoCentralFoam", "rhoPimpleFoam"])
@pytest.mark.parametrize("marched", [False, True])
def test_density_pipeline_skips_pseudo_steady_and_preserves_shared_mesh(request_payload, monkeypatch, tmp_path, family, marched):
    request_payload["solver"].update(flow_solver_family=family, force_transient=True)
    mach = 2 if family == "rhoCentralFoam" else 0.95
    request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * mach]
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"), BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")]
    mesher = SimpleNamespace(patches=lambda _: patches, cell_count=lambda _: 0)
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    linked, finalized = [], []
    monkeypatch.setattr(pipeline, "resolve_mesh_params", lambda mesh, *_: mesh)
    monkeypatch.setattr(pipeline, "_link_mesh", lambda destination, source, _: linked.append((destination, source)))

    def finalizer(case_dir, outcome, *args, **kwargs):
        finalized.append((outcome.spec.aoa_deg, kwargs["shared_mesh_dir"], kwargs.get("steady_field_dir")))
        assert (case_dir / "constant/aerodynamicReference.json").is_file()
        assert (case_dir / "0/T").is_file()
        assert outcome.cl is None and outcome.iterations is None
        raise InfrastructureError("isolated routing fixture ends before physical integration")

    monkeypatch.setattr(pipeline, "_finalize_outcome", finalizer)
    if marched:
        result = pipeline.solve_polar_marched(
            tmp_path / "polar", mesh_dir, airfoil, 1, request.speeds[0], request.fluid,
            request.roughness, request.mesh, request.solver, mesher, runner, [0, 2], render_images=False,
        )
        assert len(result.attempts) == 2
        assert all(item.outcome.error and item.outcome.cl is None and not item.outcome.converged for item in result.points)
    else:
        result = pipeline.run_case(
            tmp_path / "case", airfoil, request.cases()[0], request.fluid, request.roughness,
            request.mesh, request.solver, mesher, runner, mesh_dir=mesh_dir, render_images=False,
        )
        assert result.error and result.cl is None
    assert len(finalized) == (2 if marched else 1)
    assert all(source == mesh_dir for _, source in linked)
    assert all(source == mesh_dir and steady_field is None for _, source, steady_field in finalized)
    assert runner.commands == []


@pytest.mark.parametrize("fidelity", ["precalc", "full"])
@pytest.mark.parametrize("execution", ["forced-single", "forced-marched", "fallback-single"])
@pytest.mark.parametrize("compressible", [False, True])
def test_successful_urans_pipeline_does_not_invent_hard_solver_failure(
    request_payload, monkeypatch, tmp_path, fidelity, execution, compressible
):
    """Exercise the post-finalization diagnostic and its job-point transport.

    Only the numerical stages are fixtures; single/marched dispatch, diagnostic
    assignment and the existing jobs serializer remain real. In particular a
    successful fallback still has force_transient=False on its request.
    """
    from airfoilfoam.jobs import _outcome_to_point

    forced = execution != "fallback-single"
    family = ("rhoPimpleFoam" if forced else "rhoSimpleFoam") if compressible else (
        "pimpleFoam" if forced else "simpleFoam"
    )
    request_payload["solver"].update(
        flow_solver_family=family, force_transient=forced, urans_fidelity=fidelity,
    )
    if not compressible:
        request_payload["fluid"].pop("gas")
        request_payload.pop("flow_state")
        request_payload["solver"].pop("turbulent_prandtl")
        request_payload["speeds"] = [30.0]
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [
        BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
        BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty"),
    ]
    mesher = SimpleNamespace(patches=lambda _: patches, cell_count=lambda _: 321)
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    monkeypatch.setattr(pipeline, "resolve_mesh_params", lambda mesh, *_: mesh)
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)
    monkeypatch.setattr(
        pipeline, "_potential_initialization",
        lambda *_: RunResult("potentialFoam", 0, ""),
    )
    monkeypatch.setattr(
        pipeline, "solve_cold_steady",
        lambda *_args, **_kwargs: RunResult("steady fixture", 0, ""),
    )
    monkeypatch.setattr(
        pipeline, "_solve_cold_marched",
        lambda *_args, **_kwargs: RunResult("steady fixture", 0, ""),
    )
    monkeypatch.setattr(
        pipeline, "_solve_warm",
        lambda *_args, **_kwargs: RunResult("steady fixture", 0, ""),
    )
    monkeypatch.setattr(pipeline, "complete_rans_hold", lambda _case, result, *_args: result)
    finalized = []

    def finalize(_case, outcome, *_args, **_kwargs):
        assert outcome.method_key == ("openfoam.urans" if forced else "openfoam.rans")
        assert not outcome.converged
        # Mirror the finalized provenance of a certified transient. The
        # acceptance calculation itself is outside this diagnostic regression.
        outcome.method_key = "openfoam.urans"
        outcome.fidelity = f"urans_{fidelity}"
        outcome.unsteady = True
        outcome.converged = True
        outcome.cl, outcome.cd, outcome.cm = 0.3, 0.02, -0.01
        finalized.append(outcome)

    monkeypatch.setattr(pipeline, "_finalize_outcome", finalize)
    if execution == "forced-marched":
        result = pipeline.solve_polar_marched(
            tmp_path / "polar", mesh_dir, airfoil, 1, request.speeds[0], request.fluid,
            request.roughness, request.mesh, request.solver, mesher, runner, [-5, -4],
            render_images=False,
        )
        assert not result.promoted_to_urans
        assert result.precalc_promotion is None
        assert [item.outcome for item in result.points] == finalized
        assert [item.outcome for item in result.attempts] == finalized
    else:
        outcome = pipeline.run_case(
            tmp_path / "case", airfoil, request.cases()[0], request.fluid, request.roughness,
            request.mesh, request.solver, mesher, runner, mesh_dir=mesh_dir, render_images=False,
        )
        assert finalized == [outcome]
    assert len(finalized) == (2 if execution == "forced-marched" else 1)
    for outcome in finalized:
        assert outcome.failure_disposition == FailureDisposition.none
        point = _outcome_to_point("diagnostic-fixture", "case", outcome)
        payload = point.model_dump(mode="json")
        assert payload["failure_disposition"] == "none"
        assert payload["error"] is None
        assert payload["converged"] is True and payload["unsteady"] is True
        assert payload["method_key"] == "openfoam.urans"
        assert payload["fidelity"] == f"urans_{fidelity}"
        assert (payload["cl"], payload["cd"], payload["cm"]) == (0.3, 0.02, -0.01)
        assert PolarPoint.model_validate_json(point.model_dump_json()) == point


@pytest.mark.parametrize(
    "changes, expected",
    [
        ({"method_key": "openfoam.rans", "fidelity": "rans", "unsteady": False, "converged": False}, "hard_solver"),
        ({"method_key": None, "fidelity": "rans", "unsteady": False, "converged": False}, "hard_solver"),
        ({"method_key": "openfoam.rans", "fidelity": "rans", "unsteady": True}, "hard_solver"),
        ({"method_key": "openfoam.rans", "fidelity": "rans", "unsteady": False, "cd": -0.01}, "hard_solver"),
        ({"method_key": "openfoam.rans", "fidelity": "rans", "unsteady": False}, "none"),
        ({"converged": False}, "hard_solver"),
        ({"cl": None}, "hard_solver"),
        ({"cd": float("nan")}, "hard_solver"),
        ({"cd": -0.01}, "hard_solver"),
        ({"fidelity": "rans"}, "hard_solver"),
        ({"method_key": None}, "hard_solver"),
        ({"error": "existing failure"}, "none"),
        ({"failure_disposition": FailureDisposition.hard_solver}, "hard_solver"),
        ({"failure_disposition": FailureDisposition.infrastructure}, "infrastructure"),
        ({"failure_disposition": FailureDisposition.deterministic_mesh}, "deterministic_mesh"),
        ({"failure_disposition": FailureDisposition.material_domain}, "material_domain"),
        ({"unsteady": False}, "none"),
    ],
    ids=[
        "nonconverged-rans", "legacy-rans", "unsteady-rans", "invalid-rans-drag", "accepted-rans",
        "nonconverged-urans", "missing-urans-lift", "nonfinite-urans-drag", "invalid-urans-drag",
        "incomplete-fidelity", "incomplete-method", "existing-error",
        "retained-hard-solver", "retained-infrastructure", "retained-mesh", "retained-material",
        "steady-equivalent-urans",
    ],
)
def test_urans_success_diagnostic_exemption_preserves_rejection_provenance(changes, expected):
    """Pin failed/legacy shapes the successful pipeline fixture cannot produce.

    This isolated matrix protects rejection provenance; the scenarios above
    exercise the real diagnostic callers and job-point serialization.
    """
    from airfoilfoam.jobs import _outcome_to_point

    values = dict(
        spec=CaseSpec(chord=1, speed=30, aoa_deg=2), reynolds=2_000_000,
        cl=0.3, cd=0.02, cm=-0.01, unsteady=True, converged=True,
        method_key="openfoam.urans", fidelity="urans_full",
    )
    values.update(changes)
    outcome = pipeline.CaseOutcome(**values)
    pipeline._record_unexceptional_rans_rejection(outcome)
    assert outcome.failure_disposition.value == expected
    payload = _outcome_to_point("diagnostic-fixture", "case", outcome).model_dump(mode="json")
    assert payload["failure_disposition"] == expected
    assert payload["error"] == outcome.error
    assert payload["converged"] == outcome.converged


@pytest.mark.parametrize("budget_override, expected_budget", [(180, 180), (None, 43200)])
def test_fresh_compressible_case_forwards_urans_budget_override(
    request_payload, monkeypatch, tmp_path, budget_override, expected_budget
):
    request_payload["solver"].update(flow_solver_family="rhoPimpleFoam", force_transient=True)
    request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * 0.9]
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [
        BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
        BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty"),
    ]
    mesher = SimpleNamespace(patches=lambda _: patches, cell_count=lambda _: 0)
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)

    def fake_run_transient(case_dir, *args, **kwargs):
        timeout = float(args[8])
        transient_case = Path(case_dir) / "transient"
        transient_case.mkdir(parents=True, exist_ok=True)
        pipeline.write_march_budget_marker(
            transient_case, end_t=1.0, budget_s=timeout, wall_start=0.0
        )
        return None

    monkeypatch.setattr(pipeline, "_run_transient", fake_run_transient)
    outcome = pipeline.run_case(
        tmp_path / "case", airfoil, request.cases()[0], request.fluid, request.roughness,
        request.mesh, request.solver, mesher, runner, mesh_dir=mesh_dir,
        render_images=False, urans_budget_s=budget_override,
    )

    assert outcome.error is not None
    marker = json.loads((tmp_path / "case" / "transient" / "march_budget.json").read_text())
    assert marker["budget_s"] == pytest.approx(expected_budget)
    assert runner.commands == []


def test_density_steady_case_continues_from_uniform_freestream_after_material_seed_rejection(
    request_payload, monkeypatch, tmp_path
):
    request_payload["solver"].update(flow_solver_family="rhoSimpleFoam", force_transient=False)
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [
        BoundaryPatch("airfoil", "wall"),
        BoundaryPatch("inlet", "inlet"),
        BoundaryPatch("outlet", "outlet"),
        BoundaryPatch("frontAndBack", "empty"),
    ]
    mesher = SimpleNamespace(patches=lambda _: patches, cell_count=lambda _: 0)
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    monkeypatch.setattr(pipeline, "resolve_mesh_params", lambda mesh, *_: mesh)
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)
    monkeypatch.setattr(
        pipeline,
        "_potential_initialization",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            MaterialDomainError("isolated material-domain seed rejection")
        ),
    )
    monkeypatch.setattr(
        pipeline,
        "_finalize_outcome",
        lambda case_dir, outcome, *args, **kwargs: setattr(outcome, "cl", 0.1),
    )

    outcome = pipeline.run_case(
        tmp_path / "case",
        airfoil,
        request.cases()[0],
        request.fluid,
        request.roughness,
        request.mesh,
        request.solver,
        mesher,
        runner,
        mesh_dir=mesh_dir,
        render_images=False,
    )

    assert outcome.error is None
    assert outcome.cl == 0.1
    assert runner.commands == ["rhoSimpleFoam"]


@pytest.mark.parametrize("timing", [(None, None), (1e-4, 1e-5)])
@pytest.mark.parametrize("family,fallback,expected", [
    ("rhoPimpleFoam", False, ["potentialFoam -initialiseUBCs -pName pXfoilfoamInitial"]),
    ("rhoPimpleFoam", True, ["potentialFoam -initialiseUBCs -pName pXfoilfoamInitial"]),
    ("rhoCentralFoam", False, []),
])
def test_transient_preparation_preserves_compressible_state_during_velocity_initialization(request_payload, monkeypatch, tmp_path, family, fallback, expected, timing):
    request_payload["solver"].update(flow_solver_family=family, force_transient=True)
    if family == "rhoCentralFoam":
        request_payload["speeds"] = [request_payload["speeds"][0] / 0.72 * 2]
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"), BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")]
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    monkeypatch.setattr(pipeline, "get_mesher", lambda _: SimpleNamespace(patches=lambda _: patches))
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)
    monkeypatch.setattr(pipeline, "shared_mesh_qa_verified", lambda _: True)
    case_dir = tmp_path / "transient"
    pipeline._prepare_transient_case(
        case_dir, airfoil, request.mesh, request.cases()[0], request.fluid, request.roughness,
        request.solver, runner, 1, 30, shared_mesh_dir=mesh_dir, freestream_fallback=fallback,
    )
    assert runner.commands == expected
    builder = pipeline._case_builder(
        runner, airfoil, patches, request.mesh, request.cases()[0], request.fluid, request.roughness,
        request.solver, dialect=dialect_for_runner(runner),
    )
    builder.write_transient(case_dir, 0, 0.02, 1e-7, write_interval=1e-4, max_delta_t=1e-5)
    control = (case_dir / "system/controlDict").read_text()
    assert family in control
    assert "rhoSimpleFoam" not in control
    assert "0.02" in control
    protected = {name: (case_dir / name).read_bytes() for name in ("0/p", "0/T", "constant/thermophysicalProperties")}
    monkeypatch.setattr(pipeline, "acoustic_startup_step", lambda *_: 1e-7)
    monkeypatch.setattr(pipeline, "_make_urans_monitor", lambda *args, **kwargs: None)
    pipeline._run_transient_attempt(
        case_dir, airfoil, request.mesh, patches, request.cases()[0], request.fluid, request.roughness,
        request.solver, runner, 1, 30, run_time=0.02, delta_t=1e-7,
        write_interval=timing[0], max_delta_t=timing[1],
    )
    control = (case_dir / "system/controlDict").read_text()
    expected_cadence = timing[0] or pipeline._period_acquisition_write_interval(
        pipeline.physics.shedding_period(request.speeds[0], 1, strouhal=pipeline.TRANSIENT_INITIAL_STROUHAL)
    )
    assert float(root_entry(control, "writeInterval")) == pytest.approx(expected_cadence)
    assert float(root_entry(control, "maxDeltaT")) == pytest.approx(timing[1] or 2e-7)
    assert all((case_dir / name).read_bytes() == value for name, value in protected.items())
    expected_commands = (
        expected + [dialect_for_runner(runner).transient_solver_command]
        if family == "rhoPimpleFoam"
        else [dialect_for_runner(runner).transient_solver_command]
    )
    assert runner.commands == expected_commands


def test_compressible_steady_material_failure_restarts_from_potential_seed(
    request_payload, monkeypatch, tmp_path
):
    request_payload["solver"].update(
        flow_solver_family="rhoSimpleFoam", force_transient=False
    )
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    patches = [
        BoundaryPatch("airfoil", "wall"),
        BoundaryPatch("inlet", "inlet"),
        BoundaryPatch("outlet", "outlet"),
        BoundaryPatch("frontAndBack", "empty"),
    ]
    mesh_dir = tmp_path / "mesh"
    mesh_dir.mkdir()
    monkeypatch.setattr(
        pipeline,
        "get_mesher",
        lambda _: SimpleNamespace(patches=lambda _: patches),
    )
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *_: None)
    monkeypatch.setattr(pipeline, "shared_mesh_qa_verified", lambda _: True)
    monkeypatch.setattr(
        pipeline,
        "_potential_initialization",
        lambda *_: RunResult("potentialFoam", 0, "potential seed"),
    )
    monkeypatch.setattr(
        pipeline,
        "check_material_domain",
        lambda *_: (_ for _ in ()).throw(
            MaterialDomainError("steady material-domain rejection")
        ),
    )
    quality_warnings = []
    case_dir = tmp_path / "case"

    pipeline._prepare_transient_case(
        case_dir,
        airfoil,
        request.mesh,
        request.cases()[0],
        request.fluid,
        request.roughness,
        request.solver,
        runner,
        1,
        30,
        shared_mesh_dir=mesh_dir,
        quality_warnings=quality_warnings,
    )

    assert runner.commands == ["rhoSimpleFoam"]
    assert (case_dir / "0" / "U").is_file()
    assert (case_dir / "log.simpleFoam.init").is_file()
    assert not (case_dir / ".compressible-potential-seed").exists()
    assert any("restarted from the potential-flow seed" in item for item in quality_warnings)


@pytest.mark.parametrize("marched,failure", [
    (marched, failure) for marched in (False, True)
    for failure in ("nonzero", "timeout", "seal", "verify", "layout-links", "already-upwind",
                    "outer-seal", "outer-verify", "cleanup-interrupt", "loose-extra", "inner-corrupt", "remote-failure")
] + [(False, "material")])
@pytest.mark.usefixtures("strip_archive_scratch")
def test_failed_steady_cold_retry_preserves_bytes_before_starting_clean(
    request_payload, monkeypatch, archive_tmp_path, marched, failure
):
    """Use real case builders and archive custody with a stubbed solver.

    The rejected pass is ahead of the replacement's clock, as in the live
    coefficient.dat/coefficient_0.dat incident. No CFD acceptance is simulated.
    """
    request_payload["solver"].update(transient_fallback=False)
    if failure == "already-upwind":
        request_payload["solver"]["momentum_scheme"] = "upwind"
    request = PolarRequest.model_validate(request_payload)
    runner = RecordedRunner()
    configure_flow_execution(runner, request)
    airfoil = Airfoil.from_contour("ag24", parse_airfoil(request.airfoil.coordinates))
    spec = pipeline._spec_with_airfoil_geometry(request.cases()[0], airfoil)
    patches = [BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
               BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")]
    mesher = SimpleNamespace(patches=lambda _: patches, cell_count=lambda _: 0)
    settings = SimpleNamespace(evidence_zstd_level=1, evidence_bucket=None, evidence_remote_only=False)
    mesh_dir = archive_tmp_path / "mesh"
    mesh_dir.mkdir()
    (mesh_dir / "points").write_bytes(b"shared immutable mesh fixture\n")
    case_dir = archive_tmp_path / "case"
    case_dir.mkdir()
    previous_log = case_dir / "log.a9"
    previous_log.write_bytes(b"previous angle's archived log\n")
    previous_evidence = case_dir / "a9/evidence/pinned.txt"
    previous_evidence.parent.mkdir(parents=True)
    previous_evidence.write_bytes(b"previous angle's immutable evidence\n")
    failed_bytes = {}
    calls = []
    native_stdout = "native failed steady fixture\r\nTime = 1328\n"
    custody_failures = {"seal", "verify"}
    publication_failures = {"outer-seal", "outer-verify", "cleanup-interrupt", "loose-extra", "inner-corrupt"}
    aliased_field = archive_tmp_path / "aliased-initial-field"
    sealed = {}
    expected_links = {}
    original_outer_create = pipeline.create_local_evidence_archive
    original_verify = steady_retry._verify_archive
    original_unlink = Path.unlink

    def link_mesh(directory, *_):
        destination = directory / "constant/polyMesh"
        if not destination.exists():
            destination.symlink_to(mesh_dir, target_is_directory=True)

    def finalize(directory, outcome, *_args, **kwargs):
        pipeline._archive_case_evidence(
            directory, directory, outcome, image_subdir=kwargs.get("image_subdir", ""),
        )

    def solve(directory, app, n_proc, timeout, restart=False):
        assert n_proc == 2 and not restart
        calls.append(app)
        if len(calls) == 1:
            fixtures = {
                "0/failed-only": b"unwritten-by-builder field\x00\n",
                "1328/U": b"rejected high-iteration field\n",
                "1328/uniform/time": b"real-layout iteration-clock fixture\n",
                "processor0/1328/T": b"rejected decomposed field\n",
                "processors2_0-1/1328/U": b"rejected collated field\n",
                "postProcessing/forceCoeffs1/0/coefficient.dat": b"# fixture\n1276 1 2 3\n",
                "postProcessing/yPlus/0/yPlus.dat": b"failed yplus fixture\n",
                "VTK/failed.vtu": b"failed exported field fixture\n",
                "_seed_stage/U": b"failed mutable seed stage\n",
                "system/failed-only": b"failed executed dictionary\n",
                "constant/failed-only": b"failed material dictionary\n",
                "log.localSteadyStartup.fixture": b"failed startup native log\r\n",
                "divergence_condemned.json": b'{"reason":"fixture numerical rejection"}\n',
                "material-domain-diagnostic.json": b'{"fixture":"rejected pass"}\n',
            }
            for name, content in fixtures.items():
                path = directory / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
            os.link(directory / "0/U", aliased_field)
            links = {"processor0/1328/uniform": "../../1328/uniform"}
            if failure == "layout-links":
                links["processor0/1328/outside"] = str(archive_tmp_path / "never-read-external-target")
            for name, target in links.items():
                (directory / name).symlink_to(target, target_is_directory=True)
                expected_links["openfoam/" + name] = os.fsencode(target)
            for name in (*fixtures, "0/U", "system/controlDict", "system/fvSchemes",
                         "system/fvSolution", "constant/numericalExecution.json"):
                failed_bytes[name] = (directory / name).read_bytes()
            return RunResult(app, 0 if failure == "material" else 124 if failure == "timeout" else 1, native_stdout,
                             timed_out=failure == "timeout")

        retained, = (directory / steady_retry.STEADY_RETRY_EVIDENCE_DIR).iterdir()
        sealed["directory"] = retained
        sealed["custody"] = json.loads((retained / "custody.json").read_text())
        assert (retained / "custody.json").is_file()  # custody precedes the second launch
        verify_local_archive_manifest_members(
            retained / "engine_evidence.tar.zst",
            expected_manifest=(retained / "evidence_manifest.json").read_bytes(), level=1,
        )
        assert (retained / "log.solver").read_bytes() == native_stdout.encode()
        for name, content in failed_bytes.items():
            assert (retained / "openfoam" / name).read_bytes() == content
        layout = json.loads((retained / "layout.json").read_text())
        assert {item["path"]: base64.b64decode(item["targetBase64"]) for item in layout["links"]} == expected_links
        for item in layout["links"]:
            held = retained / item["heldPath"]
            assert held.is_symlink() and os.readlink(os.fsencode(held)) == expected_links[item["path"]]
            assert not (retained / item["path"]).exists()
        assert not (retained / "openfoam/constant/polyMesh").exists()
        assert pipeline._latest_time_dir(directory).name == "0"
        for name in ("1328", "processor0", "processors2_0-1", "postProcessing", "VTK", "_seed_stage",
                     "0/failed-only", "system/failed-only", "constant/failed-only",
                     "divergence_condemned.json", "material-domain-diagnostic.json"):
            assert not (directory / name).exists()
        assert b"upwind" in (directory / "system/fvSchemes").read_bytes()
        assert previous_log.read_bytes() == b"previous angle's archived log\n"
        assert previous_evidence.read_bytes() == b"previous angle's immutable evidence\n"
        aliased_field.write_bytes(b"later unrelated alias writer\n")
        assert (retained / "openfoam/0/U").read_bytes() == failed_bytes["0/U"]
        (directory / "200").mkdir()
        (directory / "200/U").write_bytes(b"new lower-iteration field fixture\n")
        coefficients = directory / "postProcessing/forceCoeffs1/0/coefficient.dat"
        coefficients.parent.mkdir(parents=True)
        coefficients.write_bytes(b"# fresh replacement fixture\n200 4 5 6\n")
        if failure == "loose-extra":
            (retained / "unmanifested.bin").write_bytes(b"must remain retained\n")
        elif failure == "inner-corrupt":
            (retained / "engine_evidence.tar.zst").write_bytes(b"corrupt failed-pass archive fixture")
        return RunResult(app, 0, "\nTime = 200\nSIMPLE solution converged in 200 iterations\n")

    monkeypatch.setattr(pipeline, "get_settings", lambda: settings)
    monkeypatch.setattr(pipeline, "resolve_mesh_params", lambda mesh, *_: mesh)
    monkeypatch.setattr(pipeline, "_link_mesh", link_mesh)
    monkeypatch.setattr(pipeline, "_try_seed_initial_field", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(pipeline, "_potential_initialization", lambda *_: RunResult("potentialFoam", 0, ""))
    monkeypatch.setattr(pipeline, "_finalize_outcome", finalize)
    monkeypatch.setattr(runner, "solver", solve)
    if failure == "material":
        def reject_material(directory, result):
            if result.stdout == native_stdout:
                log = directory / "log.material-domain-fixture"
                log.write_bytes(native_stdout.encode())
                failed_bytes[log.name] = log.read_bytes()
                raise MaterialDomainError("fixture native material-domain rejection")
        monkeypatch.setattr(pipeline, "check_material_domain", reject_material)
    if failure in {"seal", "verify"}:
        operation = "create_local_evidence_archive" if failure == "seal" else "verify_local_archive_manifest_members"
        def refuse(*_args, **_kwargs):
            raise EvidenceIntegrityError("fixture custody failure")
        monkeypatch.setattr(steady_retry, operation, refuse)
    if failure == "outer-seal":
        def refuse_outer(*_args, **_kwargs):
            raise EvidenceIntegrityError("fixture outer archive failure")
        monkeypatch.setattr(pipeline, "create_local_evidence_archive", refuse_outer)
    elif failure == "outer-verify":
        def refuse_outer_verification(path, manifest, level):
            if path.parent.name == "evidence":
                raise EvidenceIntegrityError("fixture outer authentication failure")
            return original_verify(path, manifest, level)
        monkeypatch.setattr(steady_retry, "_verify_archive", refuse_outer_verification)
    elif failure == "cleanup-interrupt":
        def interrupt_unlink(path, *args, **kwargs):
            result = original_unlink(path, *args, **kwargs)
            if path.name == "U" and path.parent.name == "1328" and steady_retry.STEADY_RETRY_EVIDENCE_DIR in path.parts:
                raise OSError("fixture interruption after authenticated unlink")
            return result
        monkeypatch.setattr(Path, "unlink", interrupt_unlink)
    elif failure == "remote-failure":
        def refuse_remote(*_args, **_kwargs):
            raise EvidenceStoreError("fixture remote publication unavailable")
        monkeypatch.setattr(pipeline, "publish_evidence_archive", refuse_remote)

    if marched:
        outcome = pipeline.CaseOutcome(spec=spec, reynolds=spec.speed * spec.chord / request.fluid.nu)
        if failure in custody_failures:
            with pytest.raises(InfrastructureError, match="failed-pass custody is incomplete"):
                pipeline._solve_cold_marched(
                    case_dir, mesh_dir, airfoil, patches, request.mesh, spec, request.fluid,
                    request.roughness, request.solver, runner, 30, outcome, n_proc=2,
                )
        else:
            result = pipeline._solve_cold_marched(
                case_dir, mesh_dir, airfoil, patches, request.mesh, spec, request.fluid,
                request.roughness, request.solver, runner, 30, outcome, n_proc=2,
            )
            if result.ok:
                if failure in publication_failures:
                    with pytest.raises((EvidenceStoreError, OSError)):
                        finalize(case_dir, outcome)
                else:
                    finalize(case_dir, outcome)
    else:
        outcome = pipeline.run_case(
            case_dir, airfoil, spec, request.fluid, request.roughness, request.mesh, request.solver,
            mesher, runner, mesh_dir=mesh_dir, render_images=False, n_proc=2,
        )

    assert (mesh_dir / "points").read_bytes() == b"shared immutable mesh fixture\n"
    if failure == "already-upwind":
        assert len(calls) == 1 and not outcome.first_order_fallback
        assert not (case_dir / steady_retry.STEADY_RETRY_EVIDENCE_DIR).exists()
        assert (case_dir / "1328/U").read_bytes() == failed_bytes["1328/U"]
        return
    if failure in custody_failures:
        retained, = (case_dir / steady_retry.STEADY_RETRY_EVIDENCE_DIR).iterdir()
        for name, content in failed_bytes.items():
            assert (retained / "openfoam" / name).read_bytes() == content
        assert len(calls) == 1 and not outcome.first_order_fallback
        assert not (retained / "custody.json").exists()
        if not marched:
            assert outcome.failure_disposition == FailureDisposition.infrastructure
        with pytest.raises(InfrastructureError, match="failed-pass custody is incomplete"):
            pipeline._clear_steady_march_working_state(case_dir)
        # A partial receipt from interrupted publication cannot unlock reuse.
        (retained / "custody.json").write_text("{")
        with pytest.raises(InfrastructureError, match="failed-pass custody is incomplete"):
            pipeline._solve_cold_marched(
                case_dir, mesh_dir, airfoil, patches, request.mesh, spec, request.fluid,
                request.roughness, request.solver, runner, 30, outcome, n_proc=2,
            )
        assert len(calls) == 1
        return
    retained = sealed["directory"]
    if failure in publication_failures:
        assert retained.exists()
        if failure != "cleanup-interrupt":
            for name, content in failed_bytes.items():
                assert (retained / "openfoam" / name).read_bytes() == content
        if failure in {"loose-extra", "inner-corrupt"}:
            if failure == "loose-extra":
                assert (retained / "unmanifested.bin").read_bytes() == b"must remain retained\n"
            else:
                assert (retained / "engine_evidence.tar.zst").read_bytes() == b"corrupt failed-pass archive fixture"
            assert not list(retained.parent.glob("transfer-*.json"))
            return  # Unowned bytes require review; they are never auto-deleted.
        monkeypatch.setattr(pipeline, "create_local_evidence_archive", original_outer_create)
        monkeypatch.setattr(steady_retry, "_verify_archive", original_verify)
        monkeypatch.setattr(Path, "unlink", original_unlink)
        if failure == "cleanup-interrupt":
            assert list(retained.parent.glob("transfer-*.json"))
            before = steady_retry._inventory(retained)
            outer_archive = case_dir / "evidence/engine_evidence.tar.zst"
            valid_bytes = outer_archive.read_bytes()
            outer_archive.write_bytes(b"corrupt outer archive fixture")
            with pytest.raises(EvidenceStoreError):
                steady_retry.recover_steady_retry_transfers(case_dir)
            assert steady_retry._inventory(retained) == before
            outer_archive.write_bytes(valid_bytes)
            steady_retry.recover_steady_retry_transfers(case_dir)
            assert not retained.parent.exists()
        # Retrying finalization must retain the diagnostic even if its loose
        # source was already removed by a completed interrupted handoff.
        finalize(case_dir, outcome)
    assert len(calls) == 2 and outcome.first_order_fallback
    assert not (case_dir / steady_retry.STEADY_RETRY_EVIDENCE_DIR).exists()
    assert pipeline._latest_time_dir(case_dir).name == "200"
    assert [path.name for path in (case_dir / "postProcessing/forceCoeffs1/0").iterdir()] == ["coefficient.dat"]
    if failure == "remote-failure":
        assert any("remote evidence archival pending" in item for item in outcome.quality_warnings)
    custody = sealed["custody"]
    assert custody["accepted"] is False and custody["timedOut"] is (failure == "timeout")
    if failure == "material":
        assert custody["returnCode"] == 0 and custody["retryTriggerReturnCode"] == 1
    manifest = (case_dir / "evidence/evidence_manifest.json").read_bytes()
    outer_archive = case_dir / "evidence/engine_evidence.tar.zst"
    verify_local_archive_manifest_members(outer_archive, expected_manifest=manifest, level=1)
    restored = archive_tmp_path / "restored-complete-fallback"
    extract_verified_evidence_archive(outer_archive, restored, compression="zstd", expected_manifest=manifest)
    final = restored / "openfoam" / steady_retry.STEADY_RETRY_EVIDENCE_DIR / retained.name
    inner_manifest = (final / "failed-pass.manifest.json").read_bytes()
    inner_archive = final / "failed-pass.archive.tar.zst"
    assert hashlib.sha256(inner_archive.read_bytes()).hexdigest() == custody["files"]["engine_evidence.tar.zst"]["sha256"]
    failed = archive_tmp_path / "restored-failed-pass"
    extract_verified_evidence_archive(inner_archive, failed, compression="zstd", expected_manifest=inner_manifest)
    assert (failed / "log.solver").read_bytes() == native_stdout.encode()
    for name, content in failed_bytes.items():
        assert (failed / "openfoam" / name).read_bytes() == content
    layout = json.loads((failed / "layout.json").read_text())
    assert {item["path"]: base64.b64decode(item["targetBase64"]) for item in layout["links"]} == expected_links
    assert not (failed / "link_objects").exists()
    # Storage consumers find exactly one primary manifest/bundle. Diagnostic
    # blobs have ordinary authenticated member roles and cannot claim either.
    assert list((case_dir / "evidence").rglob("evidence_manifest.json")) == [case_dir / "evidence/evidence_manifest.json"]
    assert list((case_dir / "evidence").rglob("engine_evidence.tar.zst")) == [outer_archive]
    assert sum(artifact.kind == "manifest" for artifact in outcome.evidence_artifacts) == 1
    assert sum(artifact.kind == "engine_bundle" for artifact in outcome.evidence_artifacts) == 1
    for artifact in outcome.evidence_artifacts:
        if steady_retry.STEADY_RETRY_EVIDENCE_DIR in Path(artifact.path).parts:
            assert artifact.role == "quality_evidence" and artifact.kind == "field_data"
    # A different angle must not claim this failed pass in its evidence.
    sibling = pipeline.CaseOutcome(
        spec=spec.model_copy(update={"aoa_deg": spec.aoa_deg + 1}), reynolds=outcome.reynolds,
    )
    pipeline._archive_case_evidence(case_dir, case_dir, sibling, image_subdir="a1")
    assert not (case_dir / "a1/evidence/openfoam" / steady_retry.STEADY_RETRY_EVIDENCE_DIR).exists()
    # A completed archive may be finalized again without dropping diagnostics.
    if failure == "nonzero":
        finalize(case_dir, outcome)
        assert not retained.parent.exists()
        payload = case_dir / "evidence/openfoam" / steady_retry.STEADY_RETRY_EVIDENCE_DIR / retained.name / "failed-pass.archive.tar.zst"
        assert hashlib.sha256(payload.read_bytes()).hexdigest() == custody["files"]["engine_evidence.tar.zst"]["sha256"]
    # A complete finalized bundle is not full custody of every live file.
    # Copying the case preserves its original manifest ownership and external
    # mesh link; windowless finalization also leaves the initial fields loose.
    # Full strip must refuse before deleting any original or copied bytes.
    from airfoilfoam.retention import JobRetentionRefused, strip_job_dir
    job = archive_tmp_path / "retention-fixture"
    copied_case = job / "cases/case"
    shutil.copytree(case_dir, copied_case, symlinks=True,
                    ignore=lambda parent, _names: ["a9"] if Path(parent) == case_dir else [])
    copied_manifest = (copied_case / "evidence/evidence_manifest.json").read_bytes()
    copied_archive = copied_case / "evidence/engine_evidence.tar.zst"
    verify_local_archive_manifest_members(copied_archive, expected_manifest=copied_manifest, level=1)
    copied_metadata = json.loads(copied_manifest)
    assert copied_metadata["casePath"] == str(case_dir)
    assert not case_dir.is_relative_to(job)
    assert (copied_case / "constant/polyMesh").is_symlink()
    assert (copied_case / "constant/polyMesh").resolve() == mesh_dir
    assert not mesh_dir.is_relative_to(job)
    assert (copied_case / "0/U").is_file()
    assert not any(item["path"].startswith("time_directories/0/") for item in copied_metadata["files"])

    def retention_snapshot():
        # Include the source case, shared mesh, restored evidence and copied
        # job. Record link objects without following them outside this tree.
        return {
            path.relative_to(archive_tmp_path).as_posix(): (
                ("link", os.readlink(path)) if path.is_symlink()
                else ("directory", None) if path.is_dir()
                else ("file", path.read_bytes())
            )
            for path in archive_tmp_path.rglob("*")
        }

    # The retention lock is operational state, created even for a refusal.
    (job / ".execute.lock").touch()
    before = retention_snapshot()
    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(job)
    assert retention_snapshot() == before
    assert not (job / ".stripped.json").exists()
