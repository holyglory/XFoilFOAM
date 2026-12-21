"""All-channel raw RANS final-window certificate contract.

These checks deliberately exercise the engine's normal finalizer rather than
constructing a transport payload by hand: an accepted steady point must carry
proof from its real raw coefficient rows, while a converged point with an
unsettled Cm is explicitly null (never a fake legacy certificate).
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from types import SimpleNamespace

import pytest

from airfoilfoam import pipeline
from airfoilfoam.capabilities import FAST_WAKE_MESHER
from airfoilfoam.jobs import _outcome_to_point
from airfoilfoam.models import (
    CaseSpec,
    FailureDisposition,
    FluidProperties,
    MeshParams,
    RoughnessParams,
    SolverParams,
)
from airfoilfoam.openfoam.rans_hold import HOLD_MARKER
from airfoilfoam.openfoam.runner import RunResult
from airfoilfoam.pipeline import CaseOutcome, _finalize_outcome
from airfoilfoam.postprocess.forces import (
    RANS_HOLD_CERTIFICATE_VERSION,
    RANS_HOLD_REQUIRED_SAMPLES,
    analyze_rans_hold,
)


HEADER = "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"


class _FakeRunner:
    def application(self, *_args, **_kwargs):
        return SimpleNamespace(ok=True, check=lambda: None)


def _coeff_path(case_dir: Path) -> Path:
    return case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"


def _write_coefficients(case_dir: Path, *, cm_at, n: int = 260) -> Path:
    path = _coeff_path(case_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [HEADER]
    for iteration in range(1, n + 1):
        # Keep a small finite final-window ripple below 0.25% in every stable
        # channel.  The first 60 rows are intentionally unrelated startup
        # history and must not alter the exact final 200-row proof.
        cl = 0.8 + (0.02 if iteration <= 60 else 2.0e-5 * math.sin(iteration))
        cd = 0.02 + (0.002 if iteration <= 60 else 2.0e-7 * math.cos(iteration))
        cm = cm_at(iteration)
        lines.append(
            f"{iteration} {cd:.12g} 0 0 {cl:.12g} 0 0 {cm:.12g} 0 0 0 0 0"
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _finalize_converged_steady(case_dir: Path) -> CaseOutcome:
    outcome = CaseOutcome(
        spec=CaseSpec(chord=1.0, speed=20.0, aoa_deg=3.0),
        reynolds=1_000_000,
        converged=True,
    )
    _finalize_outcome(
        case_dir,
        outcome,
        airfoil=SimpleNamespace(name="hold-cert airfoil", contour=[]),
        resolved=MeshParams(),
        spec=outcome.spec,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(transient_fallback=True, write_images=[]),
        runner=_FakeRunner(),
        n_proc=1,
        render_images=False,
        solver_timeout=7200,
    )
    return outcome


def test_rans_hold_certificate_uses_exact_raw_final_window_and_serializes(tmp_path: Path):
    case_dir = tmp_path / "steady"
    _write_coefficients(
        case_dir,
        cm_at=lambda iteration: -0.03 + (2.0e-6 * math.sin(iteration)),
    )

    outcome = _finalize_converged_steady(case_dir)

    certificate = outcome.rans_hold_certificate
    assert certificate is not None
    assert certificate.reducer_version == RANS_HOLD_CERTIFICATE_VERSION
    assert certificate.sample_count == certificate.required_sample_count == RANS_HOLD_REQUIRED_SAMPLES
    assert certificate.start_iteration == 61
    assert certificate.end_iteration == 260
    assert certificate.certified is True
    assert certificate.cl.relative_spread <= certificate.relative_tolerance
    assert certificate.cd.relative_spread <= certificate.relative_tolerance
    assert certificate.cm.relative_spread <= certificate.relative_tolerance

    point = _outcome_to_point("job", "case", outcome)
    assert "fast_wake_hold_guard" not in json.loads(point.model_dump_json())
    encoded = json.loads(point.model_dump_json())["rans_hold_certificate"]
    assert set(encoded) == {
        "reducer_version",
        "sample_count",
        "required_sample_count",
        "start_iteration",
        "end_iteration",
        "relative_tolerance",
        "absolute_floor",
        "certified",
        "cl",
        "cd",
        "cm",
    }
    assert set(encoded["cm"]) == {
        "mean",
        "min_value",
        "max_value",
        "peak_to_peak",
        "relative_spread",
    }


def test_unsettled_cm_leaves_current_rans_certificate_explicitly_null(tmp_path: Path):
    case_dir = tmp_path / "cm-drift"
    _write_coefficients(
        case_dir,
        # Cl/Cd are held; Cm remains materially unsettled.  A Cl/Cd-only
        # plateau must never turn that into a certified steady result.
        cm_at=lambda iteration: -0.03 + 0.002 * math.sin(iteration / 3.0),
    )

    raw = analyze_rans_hold(_coeff_path(case_dir))
    assert raw is not None
    assert not raw.certified
    assert "Cm" in raw.reason

    outcome = _finalize_converged_steady(case_dir)
    assert outcome.converged  # producer behavior is unchanged; control plane gates proof.
    assert outcome.rans_hold_certificate is None
    point = _outcome_to_point("job", "case", outcome)
    assert json.loads(point.model_dump_json())["rans_hold_certificate"] is None


def test_rans_hold_refuses_incomplete_or_nonfinite_raw_evidence(tmp_path: Path):
    short = tmp_path / "short"
    _write_coefficients(short, cm_at=lambda _iteration: -0.03, n=199)
    assert analyze_rans_hold(_coeff_path(short)) is None

    nonfinite = tmp_path / "nonfinite"
    path = _write_coefficients(nonfinite, cm_at=lambda _iteration: -0.03)
    lines = path.read_text(encoding="utf-8").splitlines()
    lines[-1] = lines[-1].replace("-0.03 0 0 0 0 0", "nan 0 0 0 0 0")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert analyze_rans_hold(path) is None

    malformed = tmp_path / "malformed"
    malformed_path = _write_coefficients(malformed, cm_at=lambda _iteration: -0.03)
    malformed_path.write_text(
        malformed_path.read_text(encoding="utf-8") + "not-a-coefficient-row\n",
        encoding="utf-8",
    )
    # A permissive display parser may still inspect the earlier rows, but a
    # proof reducer must not skip this final corruption and certify stale data.
    assert analyze_rans_hold(malformed_path) is None


def _simple_log(first, last, events, *, native=True):
    def residual(field):
        solver = "GAMG" if field == "p" else "smoothSolver"
        return (f"{solver}:  Solving for {field}, Initial residual = 2.0e-06, "
                "Final residual = 7.07e-08, No Iterations 1\n")

    step = "".join(map(residual, ("Ux", "Uy", "p", "p", "p")))
    step += "time step continuity errors : sum local = 1e-06, global = -3e-08, cumulative = 0.0007\n"
    step += residual("omega") + residual("k")
    log = "Exec   : simpleFoam\nStarting time loop\n\nforceCoeffs forceCoeffs1:\n    - Lift force: Cl\n"
    for i in range(first, last + 1):
        log += f"\nTime = {i}\n\n" + step + events.get(i, "") + "ExecutionTime = 17.13 s  ClockTime = 17 s\n"
    if native:
        log += f"\nSIMPLE solution converged in {last} iterations\n"
    return log + "\nEnd\n\n"


def _wake_march(tmp_path, monkeypatch, *, events=None, continuations=0, fault=None, pilot=True):
    """Use the real march, archive, progress callback and point serializer."""
    events = events or {}
    published, seeded = [], []

    def cold(directory, _mesh, _airfoil, _patches, _resolved, spec, _fluid, _roughness,
             _params, _runner, _timeout, outcome, **kwargs):
        def moment(i):
            return -0.03 + (0.002 * math.sin(i) if continuations == 2 and i <= 260 else 0)

        path = _write_coefficients(directory, cm_at=moment, n=460 if continuations == 2 else 260)
        if continuations:
            lines = path.read_text().splitlines()
            path.write_text("\n".join(lines[:61]) + "\n")
            log = _simple_log(1, 60, events)
            for start in range(60, 60 + 200 * continuations, 200):
                path = path.parents[1] / str(start) / path.name
                path.parent.mkdir()
                path.write_text("\n".join([HEADER, *lines[start+1:start+201]]) + "\n")
                request = {"version": 1, "kind": "bounded-rans-hold", "start_iteration": start,
                           "requested_end_iteration": start + 200, "maximum_iteration": 1500,
                           "aoa_deg": spec.aoa_deg, "speed": spec.speed, "chord": spec.chord}
                log += f"\n{HOLD_MARKER} {json.dumps(request)}\n"
                log += _simple_log(start + 1, start + 200, events, native=False)
        else:
            log = _simple_log(1, 260, events, native=fault != "no_native")
        if fault == "gap":
            log = log.replace("Time = 142\n", "Time = 141\n")
        if fault == "short":
            log = log.split("\nEnd")[0]
        if fault == "missing_step":
            log = log.replace("Time = 260\n\nsmoothSolver", "Time = 260\n\nbroken solver")
        if fault == "scope":
            log = log.replace('"start_iteration": 60', '"start_iteration": 59')
        if fault == "fallback":
            outcome.first_order_fallback = True
        if fault == "swapped":
            path.write_text(path.read_text().replace("Cd Cd(f)", "Cd(f) Cd"))
        if fault == "wrong_solver":
            log = log.replace("Exec   : simpleFoam", "Exec   : rhoSimpleFoam")
        if fault == "reordered":
            log = log.replace("for omega,", "for tmp,").replace("for k,", "for omega,").replace("for tmp,", "for k,")
        if fault == "invalid_residual":
            log = log.replace("Initial residual = 2.0e-06", "Initial residual = -1")
        return RunResult("simpleFoam", 0, log)

    if fault in ("missing_log", "wrong_hash", "wrong_mean"):
        archive = pipeline._archive_case_evidence

        def altered(directory, post, outcome, **kwargs):
            result = archive(directory, post, outcome, **kwargs)
            if fault == "missing_log":
                (tmp_path / "steady/log.a0").unlink()
            elif fault == "wrong_hash":
                member = next(a for a in outcome.evidence_artifacts if a.role == "log")
                member.sha256 = "a" * 64
            else:
                outcome.cl += 0.01
            return result

        monkeypatch.setattr(pipeline, "_archive_case_evidence", altered)
    monkeypatch.setattr(pipeline, "_solve_cold_marched", cold)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", lambda *a, **k: seeded.append(True))
    result = pipeline.solve_polar_marched(
        tmp_path / "steady", tmp_path / "mesh", SimpleNamespace(name="hold-cert airfoil", contour=[]),
        1.0, 20.0, FluidProperties(density=1.225, kinematic_viscosity=1.5e-5), RoughnessParams(),
        MeshParams(mesher=FAST_WAKE_MESHER) if pilot else MeshParams(),
        SolverParams(flow_solver_family="simpleFoam", n_iterations=1500, convergence_tolerance=1e-4,
                     transient_fallback=False, rans_failure_policy="continue", write_images=[]),
        SimpleNamespace(patches=lambda _: []), _FakeRunner(), [3.0], render_images=False,
        outcome_progress=lambda stored, final: published.append((
            final, _outcome_to_point("job", stored.slug, stored.outcome).model_dump_json()
        )),
    )
    assert not result.promoted_to_urans and len(result.attempts) == 1
    outcome = result.attempts[0].outcome
    assert not outcome.error, outcome.error
    assert result.points == result.attempts
    assert [final for final, _ in published] == [False, True]
    assert published[0][1] == published[1][1]  # No unguarded provisional attempt.
    assert {a.role for a in outcome.evidence_artifacts} >= {"log", "force_coefficients"}
    assert bool(seeded) == outcome.converged
    return json.loads(published[0][1])


def assert_signed_pilot_members(case, point, coefficient, *, rho):
    """The signed report reads the stored JSON, including the worker status stamp."""
    from airfoilfoam.capabilities import MESH_RECOVERY_VERSION
    from airfoilfoam.config import Settings
    from airfoilfoam.models import JobResult, JobState, JobStatus, Polar
    from airfoilfoam.storage import JobStore

    store = JobStore(Settings(data_dir=case.parent / "report"))
    store.write_status(JobStatus(job_id="job", state=JobState.running, mesh_recovery_version=MESH_RECOVERY_VERSION))
    speed = 90 if rho else 20
    polar = Polar(chord=1, speed=speed, reynolds=speed / 1.5e-5, points=[point], attempts=[point])
    store.write_result(JobResult(job_id="job", state=JobState.completed, polars=[polar]))
    stored = json.loads((store.job_dir("job") / "result.json").read_bytes())
    assert stored["mesh_recovery_version"] == 3
    assert stored["polars"][0]["points"] == stored["polars"][0]["attempts"] == [point]
    assert point["case_slug"] == case.name and point["method_key"] == "openfoam.rans"
    assert point["fidelity"] == "rans" and point["failure_disposition"] == "none"
    assert point["unsteady"] is False and point["first_order_fallback"] is False
    assert point["iterations"] == point["rans_hold_certificate"]["end_iteration"]
    proof = point["fast_rho_tail_hold_guard" if rho else "fast_wake_hold_guard"]
    assert ("fast_wake_hold_guard" if rho else "fast_rho_tail_hold_guard") not in point

    def member(name, kind):
        path = f"a0/evidence/{name}"
        entry, = [f for f in point["evidence_artifacts"] if f["path"] == path]
        raw = (case / path).read_bytes()
        assert entry["kind"] == kind and entry["role"] == ("evidence" if kind == "manifest" else kind)
        assert 0 < len(raw) == entry["byte_size"]
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]
        return entry["sha256"]

    member("evidence_manifest.json", "manifest")
    assert member(f"openfoam/logs/{case.name}/log.a0", "log") == proof["log_sha256"]
    assert member(f"openfoam/{coefficient.relative_to(case)}", "force_coefficients") == proof["coefficient_sha256"]
    if rho:
        assert 0 < point["solver_active_seconds"] < 900
        assert point["solver_budget"] == dict(version=1, scope="physical_case_v1", limit_seconds=900, exhausted=False)
        numerical = "openfoam/constant/numericalExecution.json"
        member(numerical, "dictionary")
        stamp = json.loads((case / "a0/evidence" / numerical).read_bytes())["fast_rho_tail"]
        assert stamp["recipe_id"] == "openfoam-fast-rho-tail-v1" and stamp["maximum_iterations"] == 2300


@pytest.mark.parametrize("continuations", [0, 1, 2])
def test_fast_wake_march_binds_clean_exact_hold_and_excludes_earlier_bounds(tmp_path, monkeypatch, continuations):
    end = 460 if continuations == 2 else 260
    point = _wake_march(tmp_path, monkeypatch, events={end - 200: "bounding k, min: -1\n"},
                        continuations=continuations)
    assert point["converged"] and point["rans_hold_certificate"]["certified"], point["quality_warnings"]
    case = tmp_path / "steady"
    origin = end - 200 if continuations else 0
    coefficient = case / "postProcessing/forceCoeffs1" / str(origin) / "coefficient.dat"
    assert_signed_pilot_members(case, point, coefficient, rho=False)
    assert point["fast_wake_hold_guard"] == {
        "version": 1, "start_iteration": end - 199, "end_iteration": end, "sample_count": 200,
        "k_bound_iterations": 0, "omega_bound_iterations": 0, "pressure_limited_iterations": 0,
        "log_sha256": hashlib.sha256((case / "log.a0").read_bytes()).hexdigest(),
        "coefficient_sha256": hashlib.sha256(coefficient.read_bytes()).hexdigest(),
    }


@pytest.mark.parametrize("iteration,line,reason", [
    (61, "bounding k, min: -1 max: 1 average: 0\n", "k=1 omega=0 pressure=0"),
    (260, "bounding omega, min: -1\n", "k=0 omega=1 pressure=0"),
    (190, "pressureControl: p min -1e5\n", "k=0 omega=0 pressure=1"),
    (128, "bounding k, min: -1\nbounding omega, min: -2\n", "k=1 omega=1 pressure=0"),
])
def test_fast_wake_march_withholds_limited_hold(tmp_path, monkeypatch, iteration, line, reason):
    point = _wake_march(tmp_path, monkeypatch, events={iteration: line}, continuations=1)
    assert not point["converged"] and point["rans_hold_certificate"] is None
    assert "fast_wake_hold_guard" not in point and point["failure_disposition"] == FailureDisposition.hard_solver
    assert reason in " ".join(point["quality_warnings"])


@pytest.mark.parametrize("fault", [
    "gap", "short", "missing_step", "no_native", "swapped", "missing_log", "wrong_hash",
    "wrong_mean", "scope", "fallback", "wrong_solver", "reordered", "invalid_residual",
])
def test_fast_wake_march_withholds_unproven_hold(tmp_path, monkeypatch, fault):
    point = _wake_march(tmp_path, monkeypatch, fault=fault, continuations=1 if fault == "scope" else 0)
    assert not point["converged"] and point["rans_hold_certificate"] is None
    assert "fast_wake_hold_guard" not in point
    expected = FailureDisposition.hard_solver if fault == "fallback" else FailureDisposition.infrastructure
    assert point["failure_disposition"] == expected
    assert "FAST wake hold guard v1 rejected" in " ".join(point["quality_warnings"])


def test_ordinary_steady_march_retains_original_contract(tmp_path, monkeypatch):
    point = _wake_march(tmp_path, monkeypatch, pilot=False, events={260: "bounding omega, min: -1\n"})
    assert point["converged"] and point["rans_hold_certificate"]["certified"]
    assert "fast_wake_hold_guard" not in point
