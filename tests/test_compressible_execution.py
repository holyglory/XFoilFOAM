from pathlib import Path
import json
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from airfoilfoam import pipeline
from airfoilfoam.airfoil import Airfoil, parse_airfoil
from airfoilfoam.cache import EngineCache
from airfoilfoam.meshing.base import BoundaryPatch
from airfoilfoam.models import CaseSpec, FailureDisposition, PolarPoint, PolarRequest, SolverParams
from airfoilfoam.openfoam.budget import BudgetedRunner
from airfoilfoam.openfoam.dialects import OPENCFD_2606, dialect_for_runner
from airfoilfoam.openfoam.execution import configure_flow_execution, is_compressible, is_density_based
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
