import hashlib
import json
import math
import os
import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from airfoilfoam import pipeline
from airfoilfoam.jobs import _outcome_to_point
from airfoilfoam.models import FastRhoTailHoldGuard, FluidProperties, MeshParams, RoughnessParams, SolverParams
from airfoilfoam.openfoam.budget import BudgetedRunner
from airfoilfoam.openfoam.dialects import OPENCFD_2606, find_force_coefficient_files
from airfoilfoam.openfoam.rans_hold import HOLD_MARKER, atomic_dictionary, complete_rans_hold, hold_dictionaries
from airfoilfoam.openfoam.runner import InfrastructureError, RunResult
from airfoilfoam.postprocess.forces import analyze_rans_hold
from airfoilfoam.pipeline import CaseOutcome, _rans_hold_certificate_from_raw, _steady_seed_accepted


CONTROL = "startFrom startTime;\nstopAt endTime;\nendTime 500;\nwriteControl timeStep;\nwriteInterval 500;\npurgeWrite 3;\nfunctions { forceCoeffs1 { writeInterval 1; } }\n"
SOLUTION = "solvers { p { solver GAMG; } }\nSIMPLE { nNonOrthogonalCorrectors 1; residualControl { p 1e-4; U 1e-4; } }\n"


def coefficient_file(directory, start, iterations, steady=True):
    path = directory / "postProcessing/forceCoeffs1" / str(start) / "coefficient.dat"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = ["# Time Cd Cl CmPitch"]
    for iteration in iterations:
        moment = -0.03 if steady else -0.03 + 0.01 * math.sin(iteration)
        rows.append(f"{iteration} 0.02 0.5 {moment}")
    path.write_text("\n".join(rows) + "\n")
    return path


def named_coefficient_file(
    directory, start, filename, rows=((1, 0.02, 0.5, -0.03),)
):
    path = directory / "postProcessing/forceCoeffs1" / str(start) / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    body = ["# Time Cd Cl CmPitch"]
    body.extend(f"{time} {cd} {cl} {cm}" for time, cd, cl, cm in rows)
    path.write_text("\n".join(body) + "\n")
    return path


class HoldingRunner:
    flow_dialect = OPENCFD_2606
    settings = SimpleNamespace(engine_identity=lambda: OPENCFD_2606.identity)
    external_paths_visible = True

    def __init__(self, steady=True, timed_out=False):
        self.calls = []
        self.steady = steady
        self.timed_out = timed_out

    def solver(self, directory, app, n_proc, timeout, restart=False, monitor=None):
        assert "residualControl {}" in (directory / "system/fvSolution").read_text()
        control = (directory / "system/controlDict").read_text()
        assert "startFrom latestTime;" in control
        assert "forceCoeffs1 { writeInterval 1; }" in control
        end = int(re.search(r"(?m)^endTime (\d+);", control)[1])
        current = max(int(path.name) for path in directory.iterdir() if path.is_dir() and path.name.isdigit())
        self.calls.append({"start": current, "end": end, "restart": restart, "timeout": timeout})
        if self.timed_out:
            return RunResult(app, 124, "Time = 101\n", timed_out=True)
        stored_end = end if "writeControl runTime;" in control else (end // 200) * 200
        target = directory / str(stored_end)
        target.mkdir()
        (target / "U").write_text("retained test field")
        coefficient_file(directory, current, range(current + 1, end + 1), self.steady)
        log = "".join(f"\nTime = {iteration}\n" for iteration in range(current + 1, end + 1))
        return RunResult(app, 0, log)


def fixture(directory, *, steady=True, timed_out=False, current=100, end=500):
    (directory / "system").mkdir()
    (directory / "system/controlDict").write_text(CONTROL.replace("endTime 500;", f"endTime {end};"))
    (directory / "system/fvSolution").write_text(SOLUTION)
    (directory / str(current)).mkdir()
    (directory / str(current) / "U").write_text("retained test field")
    original = coefficient_file(directory, 0, range(1, current + 1), False)
    inner = HoldingRunner(steady, timed_out)
    runner = BudgetedRunner(inner, 10)
    spec = SimpleNamespace(chord=1, speed=30, aoa_deg=2)
    runner.begin_case(spec)
    initial = RunResult("simpleFoam", 0, f"\nTime = {current}\nSIMPLE solution converged in {current} iterations\n")
    return inner, runner, spec, initial, original


def test_native_convergence_is_followed_by_real_hold_samples_and_settings_are_restored(tmp_path):
    inner, runner, spec, initial, original = fixture(tmp_path)
    original_bytes = original.read_bytes()
    result = complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10)
    assert result.ok and HOLD_MARKER in result.stdout
    assert inner.calls == [{"start": 100, "end": 300, "restart": True, "timeout": 10}]
    analysis = analyze_rans_hold(find_force_coefficient_files(tmp_path)[-1])
    assert analysis.certified and analysis.sample_count == 200
    assert (analysis.start_iteration, analysis.end_iteration) == (101, 300)
    assert original.read_bytes() == original_bytes
    assert (tmp_path / "system/controlDict").read_text() == CONTROL
    assert (tmp_path / "system/fvSolution").read_text() == SOLUTION
    assert len(list(tmp_path.glob("log.ransHold.*"))) == 1


def test_unsettled_moment_cannot_get_a_certificate_or_exceed_iteration_cap(tmp_path):
    inner, runner, spec, initial, _ = fixture(tmp_path, steady=False)
    complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10)
    assert [entry["end"] for entry in inner.calls] == [300, 500]
    assert not analyze_rans_hold(find_force_coefficient_files(tmp_path)[-1]).certified


def test_warm_iteration_origin_and_insufficient_remaining_iterations_are_preserved(tmp_path):
    inner, runner, spec, initial, _ = fixture(tmp_path, current=900, end=1250)
    complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10)
    assert inner.calls[0]["end"] == 1100
    assert (tmp_path / "system/controlDict").read_text() == CONTROL.replace("endTime 500;", "endTime 1250;")


def test_non_aligned_checkpoint_does_not_repeat_already_solved_iterations(tmp_path):
    inner, runner, spec, initial, _original = fixture(tmp_path, current=772, end=1500)
    complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10)
    assert [(entry["start"], entry["end"]) for entry in inner.calls] == [(772, 972)]
    assert (tmp_path / "972/U").is_file()


@pytest.mark.parametrize("skip", ["forced-urans", "failed", "not-converged", "budget", "iteration-cap"])
def test_no_unearned_or_out_of_scope_hold_execution(tmp_path, skip):
    inner, runner, spec, initial, _ = fixture(tmp_path, end=150 if skip == "iteration-cap" else 500)
    parameters = SolverParams(force_transient=skip == "forced-urans")
    if skip == "failed":
        initial.returncode = 1
    if skip == "not-converged":
        initial.stdout = "Time = 100\n"
    if skip == "budget":
        runner.consumed = lambda _spec: 10
    assert complete_rans_hold(tmp_path, initial, runner, parameters, spec, 1, 10) is initial
    assert inner.calls == []


def test_timeout_and_cancellation_restore_complete_dictionaries(tmp_path):
    inner, runner, spec, initial, _ = fixture(tmp_path, timed_out=True)
    result = complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10)
    assert result.timed_out and result.returncode == 124
    assert (tmp_path / "system/controlDict").read_text() == CONTROL
    assert (tmp_path / "system/fvSolution").read_text() == SOLUTION
    with pytest.raises(RuntimeError, match="cancelled"):
        complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10,
            lambda: (_ for _ in ()).throw(RuntimeError("cancelled")))
    assert len(inner.calls) == 1


def test_hold_dictionary_preflight_refuses_ambiguous_or_transient_settings():
    with pytest.raises(InfrastructureError, match="one generated root"):
        hold_dictionaries(CONTROL + "endTime 600;\n", SOLUTION, 300, 200)
    with pytest.raises(InfrastructureError, match="steady SIMPLE"):
        hold_dictionaries(CONTROL, SOLUTION.replace("SIMPLE", "PIMPLE"), 300, 200)


def test_force_files_choose_one_numeric_generation_and_keep_continuations(tmp_path):
    old = named_coefficient_file(
        tmp_path, 0, "coefficient.dat", ((1276, 0.2, 8.0, 0.1),)
    )
    current = named_coefficient_file(tmp_path, 0, "coefficient_0.dat")
    later = named_coefficient_file(
        tmp_path, 600, "coefficient.dat", ((601, 0.02, 0.5, -0.03),)
    )
    named_coefficient_file(tmp_path, 1200, "forceCoeffs.dat")
    foundation_current = named_coefficient_file(tmp_path, 1200, "forceCoeffs_0.dat")

    assert find_force_coefficient_files(tmp_path) == [current, later, foundation_current]

    generation_two = named_coefficient_file(tmp_path, 0, "coefficient_2.dat")
    generation_ten = named_coefficient_file(tmp_path, 0, "coefficient_10.dat")
    assert find_force_coefficient_files(tmp_path) == [generation_ten, later, foundation_current]
    assert old.is_file() and generation_two.is_file()


def test_force_files_fail_closed_on_invalid_or_ambiguous_newest(tmp_path):
    old = named_coefficient_file(tmp_path, 0, "coefficient.dat")
    newest = old.with_name("coefficient_0.dat")
    newest.write_text("# Time Cd Cl CmPitch\nnot a coefficient row\n")

    # The malformed current generation remains selected so the RANS reducer
    # reports unavailable evidence instead of borrowing the accepted old pass.
    assert find_force_coefficient_files(tmp_path) == [newest]
    assert analyze_rans_hold(newest) is None

    newest.unlink()
    outside = tmp_path / "outside-coefficient.dat"
    outside.write_text("# Time Cd Cl CmPitch\n1 0.02 0.5 -0.03\n")
    newest.symlink_to(outside)
    assert find_force_coefficient_files(tmp_path) == []

    newest.unlink()
    named_coefficient_file(tmp_path, 0, "coefficient_1.dat")
    named_coefficient_file(tmp_path, 0, "coefficient_01.dat")
    assert find_force_coefficient_files(tmp_path) == []


def test_force_files_skip_nonfinite_and_overlapping_segment_starts(tmp_path):
    first = named_coefficient_file(tmp_path, 0, "coefficient.dat")
    second = named_coefficient_file(
        tmp_path, 600, "coefficient.dat", ((601, 0.02, 0.5, -0.03),)
    )
    named_coefficient_file(tmp_path, "nan", "coefficient.dat")
    named_coefficient_file(tmp_path, "inf", "coefficient.dat")
    assert find_force_coefficient_files(tmp_path) == [first, second]

    alias = named_coefficient_file(tmp_path, "0.0", "coefficient.dat")
    assert find_force_coefficient_files(tmp_path) == [second]
    assert alias.is_file()


@pytest.mark.parametrize("unusable", [
    "segment-alias", "linked-segment", "broken-linked-segment", "segment-file",
    "linked-generation", "broken-linked-generation", "generation-directory",
    "generation-alias", "mixed-dialects", "unsafe-other-dialect", "empty-segment",
])
def test_unusable_newest_force_segment_never_exposes_an_old_certificate(tmp_path, unusable):
    inner, runner, spec, initial, old = fixture(tmp_path, current=200)
    coefficient_file(tmp_path, 0, range(1, 201), True)
    original = old.read_bytes()
    assert analyze_rans_hold(old).certified
    newest = old.parent.parent / "600"
    if unusable == "linked-segment":
        newest.symlink_to(old.parent, target_is_directory=True)
    elif unusable == "broken-linked-segment":
        newest.symlink_to(tmp_path / "absent-segment", target_is_directory=True)
    elif unusable == "segment-file":
        newest.write_text("not a segment directory\n")
    elif unusable == "empty-segment":
        newest.mkdir()
    else:
        named_coefficient_file(tmp_path, 600, "coefficient.dat")
        if unusable == "segment-alias":
            named_coefficient_file(tmp_path, "600.0", "coefficient.dat")
        elif unusable in {"linked-generation", "broken-linked-generation"}:
            target = old if unusable == "linked-generation" else tmp_path / "absent-coefficients"
            (newest / "coefficient_1.dat").symlink_to(target)
        elif unusable == "generation-directory":
            (newest / "coefficient_1.dat").mkdir()
        elif unusable == "generation-alias":
            named_coefficient_file(tmp_path, 600, "coefficient_1.dat")
            named_coefficient_file(tmp_path, 600, "coefficient_01.dat")
        elif unusable == "mixed-dialects":
            named_coefficient_file(tmp_path, 600, "forceCoeffs.dat")
        elif unusable == "unsafe-other-dialect":
            (newest / "forceCoeffs_1.dat").symlink_to(old)

    assert find_force_coefficient_files(tmp_path) == []
    assert complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10) is initial
    assert inner.calls == []
    assert old.read_bytes() == original

    # The same earlier ambiguity cannot hide a genuine later continuation.
    later = coefficient_file(tmp_path, 900, range(901, 1101), True)
    assert find_force_coefficient_files(tmp_path) == [old, later]
    assert analyze_rans_hold(find_force_coefficient_files(tmp_path)[-1]).certified
    assert old.read_bytes() == original


@pytest.mark.parametrize("content", ["# Time Cd Cl CmPitch\nnot a coefficient row\n"])
def test_malformed_latest_force_generation_stays_latest_instead_of_old_certified_pass(tmp_path, content):
    old = coefficient_file(tmp_path, 0, range(1, 201), True)
    stale = coefficient_file(tmp_path, 600, range(601, 801), True)
    newest = stale.with_name("coefficient_1.dat")
    newest.write_text(content)

    assert analyze_rans_hold(old).certified and analyze_rans_hold(stale).certified
    assert find_force_coefficient_files(tmp_path) == [old, newest]
    assert analyze_rans_hold(find_force_coefficient_files(tmp_path)[-1]) is None
    assert old.is_file() and stale.is_file()


def test_existing_certificate_and_density_based_mode_do_not_start_hold_work(tmp_path):
    inner, runner, spec, initial, original = fixture(tmp_path, current=200)
    coefficient_file(tmp_path, 0, range(1, 201), True)
    assert complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10) is initial
    coefficient_file(tmp_path, 0, range(1, 201), False)
    inner.flow_dialect = replace(OPENCFD_2606, steady_solver_command="rhoCentralFoam")
    assert complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10) is initial
    assert inner.calls == []


def test_dictionary_replacement_keeps_original_visible_until_complete_publish(tmp_path, monkeypatch):
    path = tmp_path / "controlDict"
    path.write_text(CONTROL)
    path.chmod(0o640)
    expected, _solution = hold_dictionaries(CONTROL, SOLUTION, 300, 200)
    replace_file = os.replace
    observations = []

    def publish(source, target):
        observations.append(Path(target).read_text())
        assert Path(source).read_text() == expected
        replace_file(source, target)
        observations.append(Path(target).read_text())

    monkeypatch.setattr(os, "replace", publish)
    atomic_dictionary(path, expected)
    assert observations == [CONTROL, expected]
    assert path.stat().st_mode & 0o777 == 0o640


def test_cancellation_after_preparation_does_not_start_a_solver(tmp_path):
    inner, runner, spec, initial, _original = fixture(tmp_path)
    checks = []

    def cancel():
        checks.append(True)
        if len(checks) == 2:
            raise RuntimeError("cancelled after preparation")

    with pytest.raises(RuntimeError, match="after preparation"):
        complete_rans_hold(tmp_path, initial, runner, SolverParams(), spec, 1, 10, cancel)
    assert inner.calls == []
    assert (tmp_path / "system/controlDict").read_text() == CONTROL
    assert (tmp_path / "system/fvSolution").read_text() == SOLUTION


def test_warm_start_requires_held_rans_and_does_not_relabel_provisional_points(tmp_path):
    _, _, spec, _, _original = fixture(tmp_path, current=200)
    outcome = CaseOutcome(spec=spec, reynolds=2000000, n_cells=100, cl=0.5, cd=0.02,
                          cm=-0.03, converged=True, method_key="openfoam.rans", fidelity="rans")
    assert not _steady_seed_accepted(outcome)
    assert outcome.converged
    coefficient_file(tmp_path, 0, range(1, 201), True)
    outcome.rans_hold_certificate = _rans_hold_certificate_from_raw(find_force_coefficient_files(tmp_path)[-1])
    assert _steady_seed_accepted(outcome)
    outcome.method_key = "openfoam.urans"
    assert not _steady_seed_accepted(outcome)
    outcome.method_key = "openfoam.rans"
    outcome.error = "invalid source"
    assert not _steady_seed_accepted(outcome)


def reviewed_rho_air():
    from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState
    from airfoilfoam.transport import PolynomialTransport

    fixture = json.loads((Path(__file__).parent / "fixtures/air-thermophysics-audit.json").read_text())
    transport = PolynomialTransport.model_validate(fixture["transport"])
    state = ThermodynamicState(temperature_k=288.15, pressure_pa=101325)
    gas = GasThermodynamics(
        gas_constant=fixture["gas_constant"], heat_capacity_model="nasa7", nasa7=fixture["calorics"],
        transport_model="polynomial", polynomial_transport=transport, reference_temperature_k=288.15,
        reference_dynamic_viscosity=transport.dynamic_viscosity(288.15), provenance="Isolated solver admission regression",
    )
    return gas, state


def rho_final_fields(target, fault):
    """Model the serial ASCII output. The native archive and hold reader run unchanged."""
    from airfoilfoam.openfoam.foam_dict import foam_file_header

    def write(name, units, value):
        kind = "volVectorField" if name == "U" else "volScalarField"
        header = foam_file_header(kind, name, location=target.name)
        (target / name).write_text(header + f"dimensions [{units}];\ninternalField {value};\n"
                                   "boundaryField { airfoil { type zeroGradient; } }\n")

    gas, _ = reviewed_rho_air()
    sonic = math.sqrt(gas.gamma_at(290) * gas.gas_constant * 290)
    velocity = {
        "final_sonic": f"nonuniform List<vector> 2 ((90 0 0) (0 0 {sonic}))",
        "final_supersonic": f"nonuniform List<vector> 2 ((90 0 0) (0 {1.23 * sonic} 0))",
        "final_cold": "nonuniform List<vector> 2 ((10 0 0) (230 210 0))",
        "final_hot": "nonuniform List<vector> 2 ((360 0 0) (90 0 0))",
        "final_gamma": f"uniform ({0.99 * math.sqrt(1.4 * gas.gas_constant * 1500)} 0 0)",
        "final_nan": "uniform (nan 0 0)", "final_bad_vector": "uniform (1 0)",
        "final_bad_count": "nonuniform List<vector> 1 ((90 0 0))",
        "final_uniform": "uniform (90 0 0)",
    }.get(fault, "nonuniform List<vector> 2 ((90 0 0) (0 250 0))")
    temperature = {
        "final_cold": "nonuniform List<scalar> 2 (500 220)",
        "final_hot": "nonuniform List<scalar> 2 (500 220)",
        "final_material": f"nonuniform List<scalar> 2 (290 {gas.nasa7.minimum_temperature_k - 1})",
        "final_gamma": "uniform 1500", "final_inf": "uniform 1e500",
        "final_bad_scalar": "nonuniform List<scalar> 2 (290)",
    }.get(fault, "uniform 290")
    pressure = -10 if fault == "negative_pressure" else 101300
    write("p", "1 -1 -2 0 0 0 0", f"nonuniform List<scalar> 2 (101325 {pressure})")
    write("T", "0 0 0 1 0 0 0", temperature)
    write("U", "0 1 -1 0 0 0 0", velocity)
    if fault == "final_wrong_time":
        path = target / "U"
        path.write_text(path.read_text().replace('"' + target.name + '"', '"0"'))


class RhoTailRunner:
    """Only substitute native applications. Keep the budget, holds and archive real."""

    flow_dialect = replace(OPENCFD_2606, steady_solver_command="rhoSimpleFoam")
    settings = None
    external_paths_visible = True

    def __init__(self, initial, events, fault):
        self.initial, self.events, self.fault = initial, events, fault
        self.invocations = []

    def run(self, directory, command, **kwargs):
        assert "yPlus" in command
        time = self.invocations[-1][1]
        path = directory / "postProcessing/yPlus/0/yPlus.dat"
        path.parent.mkdir(parents=True)
        patch = "other" if self.fault == "wrong_patch" else "airfoil"
        path.write_text(f"{time} {patch} 1 4 2\n")
        return RunResult(command, int(self.fault == "y_plus_exit"), "")

    def solver(self, directory, app, n_proc, timeout, restart=False, monitor=None):
        if app == "potentialFoam -initialiseUBCs -pName pXfoilfoamInitial":
            assert n_proc == 1 and timeout == 600 and not restart
            peak = 900 if self.fault == "startup_fallback" else 300
            (directory / "0/U").write_text(f"internalField nonuniform List<vector> 2 ((90 0 0) ({peak} 0 0));")
            return RunResult(app, 0, "Calculating potential flow\nEnd\n")
        assert app == "rhoSimpleFoam" and n_proc == 1 and 0 < timeout <= 900
        origin = self.initial if restart else 0
        end = origin + 200 if restart else self.initial
        if restart:
            assert f"endTime {end};" in (directory / "system/controlDict").read_text()
            assert "residualControl {}" in (directory / "system/fvSolution").read_text()
        self.invocations.append((origin, end))
        target = directory / str(end)
        target.mkdir()
        rho_final_fields(target, self.fault)
        path = directory / f"postProcessing/forceCoeffs1/{origin}/coefficient.dat"
        path.parent.mkdir(parents=True)
        rows = ["# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"]
        log = ["Exec   : rhoSimpleFoam\n    thermo janaf;\n    equationOfState perfectGas;\n"
               "    energy sensibleInternalEnergy;\npressureControl\n    pMax 202650\n    pMin 10132.5\n"
               "Selecting RAS turbulence model kOmegaSST\nStarting time loop\n"]
        for i in range(origin+1, end+1):
            cm = -0.03 if restart or self.initial == 260 or self.fault == "stable_primary" else -0.03 + 0.01 * math.sin(i)
            rows.append(f"{i} 0.02 0 0 0.5 0 0 {cm} 0 0 0 0 0")
            log.append(f"\nTime = {i}\n\n")
            for name in ("Ux", "Uy", "e", "p", "p", "omega", "k"):
                if name == "omega":
                    log.append("time step continuity errors : sum local = 1e-06, global = -3e-08, cumulative = 1e-06\n")
                    log.append(self.events.get(i, ""))
                solver = "GAMG" if name == "p" else "DILUPBiCGStab"
                log.append(f"{solver}:  Solving for {name}, Initial residual = 1e-06, Final residual = 1e-08, No Iterations 1\n")
            log.append("ExecutionTime = 6.63 s  ClockTime = 6 s\n")
        if not restart and self.fault != "no_native":
            log.append(f"\nSIMPLE solution converged in {end} iterations\n")
        log.append("\nEnd\n\n")
        path.write_text("\n".join(rows) + "\n")
        text = "".join(log)
        if self.fault == "missing_energy":
            text = text.replace("Solving for e,", "Solving for h,")
        if self.fault == "gap":
            text = text.replace("Time = 43\n", "Time = 44\n")
        if self.fault == "truncated":
            text = text.removesuffix("End\n\n")
        return RunResult(app, 0, text)


def _rho_tail(tmp_path, monkeypatch, *, initial=60, events=None, fault=None, version=1):
    from airfoilfoam.config import Settings
    from airfoilfoam.meshing.base import MeshResult, get_mesher
    from airfoilfoam.openfoam.foam_dict import write_foam_dict

    inner = RhoTailRunner(initial, events or {}, fault)
    inner.settings = Settings(data_dir=tmp_path / "jobs", cache_dir=tmp_path / "cache",
                              cpu_token_state_path=tmp_path / "tokens.json", openfoam_runner="local")

    runner = BudgetedRunner(inner, 900)
    published = []

    def cold(directory, _mesh, _airfoil, _patches, _resolved, spec, _fluid, _roughness,
             _params, runner, timeout, outcome, **kwargs):
        (directory / "system").mkdir()
        (directory / "system/controlDict").write_text(CONTROL.replace("endTime 500;", "endTime 2300;"))
        # Exercise the real generator stamp in the same archive as the hold.
        from airfoilfoam.case.compressible import CompressibleCaseBuilder
        (directory / "constant").mkdir(exist_ok=True)
        CompressibleCaseBuilder._write_numerical_execution(SimpleNamespace(
            solver=_params, solver_family="rhoSimpleFoam", local_steady=False, _p=directory.joinpath,
        ))
        (directory / "system/fvSolution").write_text(SOLUTION)
        from airfoilfoam.openfoam.execution import CompressibleExecution
        from airfoilfoam.physics import freestream_vector

        gas, state = reviewed_rho_air()
        inner.flow_execution = CompressibleExecution("rhoSimpleFoam", gas, state, 0.85)
        vector = freestream_vector(spec.speed, spec.aoa_deg)
        (directory / "0").mkdir()
        (directory / "0/U").write_text(f"internalField uniform ({vector.ux} {vector.uy} {vector.uz});")
        (directory / "0/T").write_text("internalField uniform 288.15;")
        (directory / "0/p").write_text("internalField uniform 101325;")
        write_foam_dict(directory / "constant/thermophysicalProperties", "dictionary",
                        "thermophysicalProperties", gas.openfoam_dictionary())
        poly = directory / "constant/polyMesh"
        poly.mkdir()
        for name in ("points", "faces", "owner", "neighbour", "boundary"):
            (poly / name).write_text(name + " fixture")
        (directory / "system/blockMeshDict").write_text("fixture")
        (directory / "log.blockMesh").write_text("nCells: 2")
        (directory / "log.checkMesh").write_text("cells: 2\nMesh non-orthogonality Max: 36 average: 8\nMesh OK.\n")
        pipeline.write_shared_mesh_qa_marker(directory, pipeline.MeshQaResult(max_non_ortho_deg=36))
        mesh = MeshParams(mesher="blockmesh-cgrid-finite-edge")
        pipeline.write_shared_mesh_evidence(directory, mesh, get_mesher(mesh.mesher), spec.chord,
                                            MeshResult([], mesh.span_chords, 2), [], engine=outcome.engine)
        potential = pipeline._potential_initialization(
            directory, runner, [SimpleNamespace(name="outlet", role="outlet")], inner.flow_dialect, _params,
        )
        # Exercise the late refusal independently for an older fallback solve.
        if version == 1 and fault != "startup_fallback":
            outcome.rho_tail_projection = pipeline.prepare_rho_tail_projection(directory, runner, outcome, potential)
        outcome.first_order_fallback = fault == "upwind"
        return runner.solver(directory, "rhoSimpleFoam", 1, timeout)

    monkeypatch.setattr(pipeline, "_solve_cold_marched", cold)
    if fault in {"swap_log", "bad_request", "wrong_hash", "wrong_mean", "swap_force",
                 "swap_U", "swap_T", "missing_U", "duplicate_T", "swap_mesh", "swap_gas", "bad_U_role"}:
        archive = pipeline._archive_case_evidence

        def altered(directory, post, outcome, **kwargs):
            archive(directory, post, outcome, **kwargs)
            if fault == "swap_log":
                next(directory.glob("log.ransHold.*")).write_text("truncated")
            elif fault == "bad_request":
                next(directory.glob("system/ransHold/*/request.json")).write_text("{}")
            elif fault == "swap_force":
                find_force_coefficient_files(directory)[-1].write_text("changed")
            elif fault == "wrong_mean":
                outcome.cl += 0.1
            elif fault in {"swap_U", "swap_T", "missing_U", "duplicate_T", "bad_U_role"}:
                field = "T" if fault.endswith("_T") else "U"
                path = f"{outcome.iterations}/{field}"
                entry, = [a for a in outcome.evidence_artifacts if a.path == f"a0/evidence/time_directories/{path}"]
                if fault == "missing_U":
                    outcome.evidence_artifacts.remove(entry)
                elif fault == "duplicate_T":
                    outcome.evidence_artifacts.append(entry.model_copy())
                elif fault == "bad_U_role":
                    entry.kind = "dictionary"
                elif fault == "swap_T":
                    (directory / entry.path).write_text("changed")
                else:
                    (directory / path).write_text("changed")
            elif fault == "swap_mesh":
                (directory / "constant/polyMesh/owner").write_text("other mesh")
            elif fault == "swap_gas":
                next(a for a in outcome.evidence_artifacts
                     if a.path == "a0/evidence/openfoam/constant/thermophysicalProperties").sha256 = "e"*64
            else:
                next(a for a in outcome.evidence_artifacts if a.path.endswith("/log.a0")).sha256 = "f"*64

        monkeypatch.setattr(pipeline, "_archive_case_evidence", altered)
    params = SolverParams(flow_solver_family="rhoSimpleFoam", n_iterations=2300, convergence_tolerance=1e-4,
                          transient_fallback=False, rans_failure_policy="continue", write_images=[], warm_start=True)
    if version is not None:
        params = params.model_copy(update={"fast_rho_tail_version": version})
    result = pipeline.solve_polar_marched(
        tmp_path / "steady", tmp_path / "mesh", SimpleNamespace(name="rho hold", contour=[]),
        1.0, 90.0, FluidProperties(density=1.225, kinematic_viscosity=1.5e-5), RoughnessParams(), MeshParams(),
        params, SimpleNamespace(patches=lambda _: []), runner, [3.0], n_cells=2, render_images=False,
        outcome_progress=lambda item, final: published.append(
            json.loads(_outcome_to_point("job", item.slug, item.outcome).model_dump_json())
        ),
    )
    assert len(result.attempts) == 1 and not result.promoted_to_urans and published
    point = published[-1]
    assert all(value == point for value in published)
    assert point["solver_budget"]["limit_seconds"] == 900
    assert "fast_wake_hold_guard" not in point
    assert _steady_seed_accepted(result.attempts[0].outcome) == point["converged"]
    return point, inner.invocations


@pytest.mark.parametrize("initial", [260, 2100])
def test_rho_tail_guard_binds_exact_native_and_continued_holds(tmp_path, monkeypatch, initial):
    end = 260 if initial == 260 else 2300
    point, calls = _rho_tail(tmp_path, monkeypatch, initial=initial, events={end-200: "bounding k, min: -1\n"})
    assert point["converged"] and point["rans_hold_certificate"]["certified"], (
        point["error"], point["quality_warnings"])
    assert calls == ([(0, 260)] if initial == 260 else [(0, 2100), (2100, 2300)])
    case = tmp_path / "steady"
    from test_rans_hold_certificate import assert_signed_pilot_members
    assert_signed_pilot_members(case, point, find_force_coefficient_files(case)[-1], rho=True)
    receipt, = [a for a in point["evidence_artifacts"] if a["path"].endswith("/rho-tail-subsonic-v1.json")]
    assert hashlib.sha256((case / receipt["path"]).read_bytes()).hexdigest() == receipt["sha256"]
    proof = point["fast_rho_tail_hold_guard"]
    assert proof == {
        "version": 1, "start_iteration": end-199, "end_iteration": end, "sample_count": 200,
        "k_bound_iterations": 0, "omega_bound_iterations": 0, "pressure_limited_iterations": 0,
        "log_sha256": hashlib.sha256((case / "log.a0").read_bytes()).hexdigest(),
        "coefficient_sha256": hashlib.sha256(find_force_coefficient_files(case)[-1].read_bytes()).hexdigest(),
    }
    for bad in ({"version": True}, {"pressure_limited_iterations": 1}, {"start_iteration": end-200},
                {"start_iteration": 2102, "end_iteration": 2301}, {"log_sha256": "bad"}, {"extra": 0}):
        with pytest.raises(ValueError):
            FastRhoTailHoldGuard.model_validate({**proof, **bad})


@pytest.mark.parametrize("iteration,line,reason", [
    (1, "pressureControl: p min -2431.8135", "pressure_limited"),
    (60, "pressureControl: p max 224583.15", "pressure_limited"),
    (260, "pressureControl: p max 212333", "pressure_limited"),
    (61, "bounding k, min: -0.02 max: 42 average: 1", "limited k=1 omega=0"),
    (260, "bounding omega, min: -0.01", "limited k=0 omega=1"),
])
def test_rho_tail_refuses_entire_pressure_history_and_final_turbulence(tmp_path, monkeypatch, iteration, line, reason):
    point, _ = _rho_tail(tmp_path, monkeypatch, events={iteration: line + "\n"})
    assert not point["converged"] and point["rans_hold_certificate"] is None
    assert "fast_rho_tail_hold_guard" not in point and point["failure_disposition"] == "hard_solver"
    assert reason in " ".join(point["quality_warnings"])
    assert any(a["path"].endswith("/log.a0") for a in point["evidence_artifacts"])


@pytest.mark.parametrize("fault", [
    "no_native", "gap", "truncated", "missing_energy", "negative_pressure", "wrong_patch", "y_plus_exit",
    "startup_fallback", "upwind", "swap_log", "bad_request", "wrong_hash", "wrong_mean", "swap_force",
    "final_nan", "final_inf", "final_bad_vector", "final_bad_scalar", "final_bad_count", "final_wrong_time",
    "swap_U", "swap_T", "missing_U", "duplicate_T", "swap_mesh", "swap_gas", "bad_U_role",
])
def test_rho_tail_refuses_unproven_or_fallback_evidence(tmp_path, monkeypatch, fault):
    point, _ = _rho_tail(tmp_path, monkeypatch, fault=fault, initial=260 if fault == "no_native" else 60)
    assert not point["converged"] and point["rans_hold_certificate"] is None
    assert "fast_rho_tail_hold_guard" not in point
    expected = "hard_solver" if fault in {"startup_fallback", "upwind"} else "infrastructure"
    assert point["failure_disposition"] == expected
    if fault != "y_plus_exit":
        assert "FAST rho tail guard v1 rejected" in " ".join(point["quality_warnings"])


@pytest.mark.parametrize("fault", ["final_sonic", "final_supersonic", "final_cold", "final_gamma",
                                   "final_hot", "final_uniform", "final_material"])
def test_rho_tail_uses_local_three_component_mach_after_the_last_hold(tmp_path, monkeypatch, fault):
    point, calls = _rho_tail(tmp_path, monkeypatch, fault=fault)
    assert calls == [(0, 60), (60, 260)]
    assert all(any(a["path"] == f"a0/evidence/time_directories/260/{field}" for a in point["evidence_artifacts"])
               for field in ("U", "T", "p"))
    if fault in ("final_hot", "final_uniform"):
        assert point["converged"] and point["fast_rho_tail_hold_guard"], point["quality_warnings"]
    else:
        assert not point["converged"] and point["rans_hold_certificate"] is None
        assert "fast_rho_tail_hold_guard" not in point
        if fault == "final_material":
            assert point["failure_disposition"] == "material_domain"
        else:
            assert point["failure_disposition"] == "hard_solver"
            assert "final_local_mach" in " ".join(point["quality_warnings"])


def test_rho_tail_preserves_native_material_domain_failure(tmp_path, monkeypatch):
    point, _ = _rho_tail(tmp_path, monkeypatch, events={
        3: "attempt to use janafThermo<EquationOfState> out of temperature range 200 -> 6000; T = 190\n",
    })
    assert not point["converged"] and point["failure_disposition"] == "material_domain"
    assert point["rans_hold_certificate"] is None and "fast_rho_tail_hold_guard" not in point
    assert (tmp_path / "steady/material-domain-diagnostic.json").is_file()


@pytest.mark.parametrize("version", [None, True, 2])
def test_rho_tail_is_explicit_and_versioned(tmp_path, monkeypatch, version):
    point, _ = _rho_tail(tmp_path, monkeypatch, version=version, events={1: "pressureControl: p min -1\n"})
    assert "fast_rho_tail_hold_guard" not in point
    if version is None:
        assert point["converged"] and point["rans_hold_certificate"]["certified"]
    else:
        assert not point["converged"] and point["failure_disposition"] == "infrastructure"
