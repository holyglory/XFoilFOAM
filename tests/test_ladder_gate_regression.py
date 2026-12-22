"""Regression pins for the 2026-07-07 ladder-gate stage-1 failure.

Prod incident (campaign a1802299 ladder-gate-20260707, engine job a2379532,
naca-0012 alpha=15 / 25 m/s / 0.1 m): the single steady RANS point ran 600
iterations, produced real force data (cl=0.5174, cd=0.1032) with an honest
oscillating-steady rejection ("Cl half-window means differ by 29.8%"), yet the
job shipped ``points: []`` and FAILED with "All cases failed" — so the node
side could never escalate. Two engine defects are pinned here:

1. A steady case with real force data must NEVER fail (or vanish from the
   polar) for non-convergence: RANS-tier non-converged, non-oscillating
   outcomes ship the honest point — converged=false, final-window
   coefficients, steady_history attached, loud quality note. Case failure is
   reserved for true crashes (no coefficient data at all).
2. The worker-side ``rans_max_iterations`` cap (default 600) must be scoped to
   URANS-init steady stages: a PRIMARY steady RANS solve honors the profile's
   ``n_iterations`` (the gate job's profile shipped 3000 but controlDict got
   endTime=600).

Fixtures are shaped like the real breakage (600-iteration post-stall SIMPLE
force history with a drifting mean), not like the detector's implementation.
No OpenFOAM needed.
"""
import hashlib
import json
import math
import re
import shutil
import signal
from pathlib import Path
from types import SimpleNamespace

import pytest

from airfoilfoam import pipeline
from airfoilfoam.models import (
    CaseSpec,
    FluidProperties,
    MeshParams,
    RoughnessParams,
    SolverParams,
)
from airfoilfoam.pipeline import (
    CaseOutcome,
    _finalize_outcome,
    _steady_rans_params,
    solve_polar_marched,
    steady_outcome_shippable,
)
from airfoilfoam.postprocess.forces import force_is_steady, parse_force_coefficients

HEADER = "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"


def _write_post_stall_600(path: Path) -> None:
    """600-iteration post-stall steady history shaped like the gate failure:
    the Cl mean is still sliding down (separated-flow SIMPLE never settles)
    with a shedding-frequency ripple on top — half-window means differ by
    ~20-30%, so the oscillating-steady detector honestly rejects it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [HEADER]
    for i in range(1, 601):
        cl = 0.95 - 0.45 * i / 600.0 + 0.06 * math.sin(2 * math.pi * i / 41.0)
        cd = 0.16 - 0.06 * i / 600.0 + 0.01 * math.sin(2 * math.pi * i / 41.0 + 0.7)
        lines.append(f"{i} {cd:.8g} 0 0 {cl:.8g} 0 0 -0.05 0 0 0 0 0")
    path.write_text("\n".join(lines) + "\n")


def _case_coeff_path(case_dir: Path) -> Path:
    return case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"


class _FakeRunner:
    def application(self, *_args, **_kwargs):
        return SimpleNamespace(ok=True, check=lambda: None)


RANS_TIER = dict(transient_fallback=False, force_transient=False, write_images=[])


def _finalize_rans_tier(case_dir, monkeypatch, solver_params=None):
    monkeypatch.setattr(
        pipeline,
        "_run_transient",
        lambda *a, **k: pytest.fail("RANS-tier case must never run the URANS transient"),
    )
    outcome = CaseOutcome(spec=CaseSpec(chord=0.1, speed=25.0, aoa_deg=15.0), reynolds=171_000)
    _finalize_outcome(
        case_dir,
        outcome,
        airfoil=SimpleNamespace(name="naca-0012", contour=[]),
        resolved=MeshParams(),
        spec=outcome.spec,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.46e-5),
        roughness=RoughnessParams(),
        solver_params=solver_params or SolverParams(**RANS_TIER),
        runner=_FakeRunner(),
        n_proc=1,
        render_images=False,
        solver_timeout=7200,
    )
    return outcome


# --------------------------------------------------------------------------- #
# 1. Non-converged, non-oscillating RANS-tier steady: point ships, never raises
# --------------------------------------------------------------------------- #


def test_nonconverged_nonoscillating_rans_tier_ships_point_never_raises(tmp_path, monkeypatch):
    """MUST-CATCH (gate incident class): _finalize_outcome on a RANS-tier
    600-iteration post-stall case completes WITHOUT raising and leaves an
    honest, ingestable outcome."""
    case_dir = tmp_path / "case"
    _write_post_stall_600(_case_coeff_path(case_dir))
    assert not force_is_steady(_case_coeff_path(case_dir))  # genuinely unconverged

    outcome = _finalize_rans_tier(case_dir, monkeypatch)

    assert outcome.error is None
    assert not outcome.converged
    assert outcome.fidelity == "rans"
    # Final-window coefficients (parse_force_coefficients tail average — the
    # pre-ladder convention the prod attempt's cl=0.5174/cd=0.1032 came from).
    ref = parse_force_coefficients(_case_coeff_path(case_dir))
    assert outcome.cl == pytest.approx(ref.cl)
    assert outcome.cd == pytest.approx(ref.cd)
    assert outcome.cm == pytest.approx(ref.cm)
    # steady_history evidence ships with the honest rejection verdict.
    sh = outcome.steady_history
    assert sh is not None
    assert not sh.mean_stable
    assert "differ" in sh.note
    assert len(sh.iterations) == 600
    # Loud honest note on the point itself.
    assert any("did not converge" in w for w in outcome.quality_warnings)
    assert any(sh.note in w for w in outcome.quality_warnings)


def test_oscillating_accepted_rans_tier_gets_no_nonconvergence_note(tmp_path, monkeypatch):
    """False-positive guard: a bounded oscillation with a stable mean is still
    ACCEPTED (converged=true, window average) on the RANS tier — no
    'did not converge' note."""
    case_dir = tmp_path / "case"
    coeff = _case_coeff_path(case_dir)
    coeff.parent.mkdir(parents=True, exist_ok=True)
    lines = [HEADER]
    for i in range(1, 1201):
        cl = 1.1 + 0.4 * math.exp(-i / 150.0) + 0.05 * math.sin(2 * math.pi * i / 37.0)
        cd = 0.045 + 0.02 * math.exp(-i / 150.0) + 0.004 * math.sin(2 * math.pi * i / 37.0 + 1.0)
        lines.append(f"{i} {cd:.8g} 0 0 {cl:.8g} 0 0 -0.02 0 0 0 0 0")
    coeff.write_text("\n".join(lines) + "\n")

    outcome = _finalize_rans_tier(case_dir, monkeypatch)

    assert outcome.converged
    assert outcome.steady_history is not None and outcome.steady_history.mean_stable
    assert not any("did not converge" in w for w in outcome.quality_warnings)


def test_true_crash_no_coefficient_data_still_fails_case(tmp_path, monkeypatch):
    """A steady case with NO coefficient data at all is a true crash and still
    raises (the marched loop converts it into an evidence-only attempt)."""
    from airfoilfoam.openfoam.runner import OpenFOAMError

    case_dir = tmp_path / "case"
    case_dir.mkdir()

    with pytest.raises(OpenFOAMError, match="no coefficient.dat"):
        _finalize_rans_tier(case_dir, monkeypatch)


def test_steady_outcome_shippable_classification():
    spec = CaseSpec(chord=0.1, speed=25.0, aoa_deg=15.0)
    ok = CaseOutcome(spec=spec, reynolds=1.0, cl=0.5174, cd=0.1032)
    assert steady_outcome_shippable(ok)
    assert not steady_outcome_shippable(
        CaseOutcome(spec=spec, reynolds=1.0, cl=0.5, cd=0.1, error="OpenFOAMError: boom")
    )
    assert not steady_outcome_shippable(CaseOutcome(spec=spec, reynolds=1.0))
    assert not steady_outcome_shippable(
        CaseOutcome(spec=spec, reynolds=1.0, cl=float("nan"), cd=0.1)
    )


# --------------------------------------------------------------------------- #
# 2. Gate-shaped end-to-end pin: single-point marched polar ships the point
# --------------------------------------------------------------------------- #


def test_gate_shaped_single_point_marched_polar_ships_honest_point(tmp_path, monkeypatch):
    """MUST-CATCH regression pin shaped like job a2379532: ONE marched steady
    point at alpha=15 that runs 600 iterations without converging (real
    coefficient.dat, REAL _finalize_outcome) must ship as an honest point —
    not points=[] ('All cases failed')."""

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True
        # No 'SIMPLE solution converged' line: parse_convergence stays False.
        stdout = "simpleFoam banner\n" + "".join(f"Time = {i}\n" for i in range(1, 601))

        def check(self):
            return self

    polar_dir = tmp_path / "polar"

    def fake_cold(*_args, **_kwargs):
        _write_post_stall_600(_case_coeff_path(polar_dir))
        return FakeRunResult()

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(
        pipeline,
        "_run_transient",
        lambda *a, **k: pytest.fail("RANS-tier marched point must not run the transient"),
    )

    result = solve_polar_marched(
        polar_dir,
        tmp_path / "mesh",
        airfoil=SimpleNamespace(name="naca-0012", contour=[]),
        chord=0.1,
        speed=25.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.46e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(**RANS_TIER),
        mesher=FakeMesher(),
        runner=_FakeRunner(),
        aoas=[15.0],
        render_images=False,
        rans_max_iterations=600,
    )

    assert not result.promoted_to_urans
    assert len(result.points) == 1  # the job-level 'All cases failed' class is gone
    point = result.points[0].outcome
    assert point.error is None
    assert not point.converged
    assert point.iterations == 600
    assert point.cl is not None and point.cd is not None
    assert point.steady_history is not None
    assert not point.steady_history.mean_stable
    assert any("did not converge" in w for w in point.quality_warnings)
    assert len(result.attempts) == 1  # evidence record kept alongside


# --------------------------------------------------------------------------- #
# 3. rans_max_iterations scoping: primary RANS uncapped, URANS-init capped
# --------------------------------------------------------------------------- #


def test_primary_steady_rans_honors_profile_iterations():
    """MUST-CATCH (gate incident: controlDict endTime 600 vs profile 3000):
    the worker cap must NOT touch a primary steady RANS solve."""
    profile = SolverParams(n_iterations=3000, transient_fallback=False, force_transient=False)
    assert _steady_rans_params(profile, 600).n_iterations == 3000
    assert _steady_rans_params(profile, None).n_iterations == 3000


def test_urans_init_steady_stays_capped():
    urans = SolverParams(n_iterations=3000, transient_fallback=True, force_transient=True)
    assert _steady_rans_params(urans, 600).n_iterations == 600
    # Floor and no-op paths unchanged for the URANS-init stage.
    assert _steady_rans_params(urans, 10).n_iterations == 50
    assert _steady_rans_params(SolverParams(n_iterations=400, force_transient=True,
                                            transient_fallback=True), 600).n_iterations == 400
    assert _steady_rans_params(urans, None).n_iterations == 3000


@pytest.mark.parametrize("worker_cap", [None, 50, 600, 3000])
def test_explicit_urans_initializer_is_independent_of_primary_and_worker_limits(worker_cap):
    profile = SolverParams(
        n_iterations=3000, force_transient=True, urans_initialization_iterations=1200
    )
    assert _steady_rans_params(profile, worker_cap).n_iterations == 1200
    assert profile.n_iterations == 3000
    primary = profile.model_copy(update={"force_transient": False})
    assert _steady_rans_params(primary, worker_cap).n_iterations == 3000


@pytest.mark.parametrize("forced,iterations,initializer,worker_cap,expected,fidelity,aoas", [
    # Preserve the original precise JUnit identities as the matrix grows.
    pytest.param(True, 3000, None, 600, 600, "full", [6.0, 7.0], id="True-3000-None-600-600"),
    pytest.param(True, 3000, 1200, 600, 1200, "full", [6.0, 7.0], id="True-3000-1200-600-1200"),
    pytest.param(True, 3000, 1200, None, 1200, "full", [6.0, 7.0], id="True-3000-1200-None-1200"),
    pytest.param(True, 400, None, 600, 400, "full", [6.0, 7.0], id="True-400-None-600-400"),
    pytest.param(True, 3000, None, None, 3000, "full", [6.0, 7.0], id="True-3000-None-None-3000"),
    pytest.param(False, 3000, 1200, 600, 3000, "full", [6.0, 7.0], id="False-3000-1200-600-3000"),
    pytest.param(True, 3000, 1200, 600, 1200, "precalc", [6.0, 7.0], id="precalc-explicit-init-worker-cap"),
    pytest.param(True, 3000, 1200, None, 1200, "precalc", [6.0, 7.0], id="precalc-explicit-init-no-worker-cap"),
    pytest.param(True, 400, None, 600, 400, "precalc", [6.0, 7.0], id="precalc-short-profile"),
    pytest.param(False, 3000, None, 600, 3000, "precalc", [6.0, 7.0], id="precalc-primary-rans-uncapped"),
    pytest.param(True, 3000, None, 600, 600, "precalc", [6.0], id="precalc-single-angle"),
    pytest.param(True, 3000, None, 600, 600, "precalc", [6.0, 6.0], id="precalc-repeated-angle"),
    pytest.param(True, 3000, None, 600, None, "precalc", [6.0, 7.0], id="precalc-default-skips-duplicate-initializer"),
])
def test_marched_initializer_caps_cold_and_warm_without_changing_transient(
    tmp_path, monkeypatch, forced, iterations, initializer, worker_cap, expected, fidelity, aoas,
):
    """Exercise cold/warm launch limits and the default PRECALC outer-stage skip."""
    from airfoilfoam.case.builder import CaseBuilder
    from airfoilfoam.openfoam.runner import RunResult

    profile = SolverParams(
        n_iterations=iterations, force_transient=forced, transient_fallback=True,
        urans_initialization_iterations=initializer, urans_fidelity=fidelity, rans_failure_policy="continue",
        transient_max_courant=4.0, transient_cycles=10, write_images=[],
    )
    original = profile.model_dump(mode="json")
    finalized, published, warm_fields = [], [], []
    shared = tmp_path / "mesh" / "constant" / "polyMesh"
    shared.mkdir(parents=True)
    (shared / "points").write_text("immutable shared mesh fixture")

    class InitializerBuilder(CaseBuilder):
        def __init__(self, _airfoil, _patches, _mesh, _spec, _fluid, _roughness, solver, **kwargs):
            self.solver = solver
            self.dialect = kwargs["dialect"]

        def _force_coeffs_dict(self):
            return {}

        def _turbulence(self):
            return SimpleNamespace(div_schemes={})

        def write(self, directory):
            self._case_dir = Path(directory)
            (self._case_dir / "0").mkdir(parents=True, exist_ok=True)
            self._write_control_dict()
            self._write_fv_schemes(self._turbulence())

    class MarchRunner:
        external_paths_visible = True

        def __init__(self):
            self.solves = []
            self.commands = []

        def application(self, directory, command, *args, **kwargs):
            self.commands.append(command)
            if command.startswith("foamDictionary -entry endTime -set "):
                path = Path(directory) / "system/controlDict"
                path.write_text(re.sub(r"\bendTime\s+[^;]+;", f"endTime {command.split()[4]};", path.read_text()))
            return RunResult(command, 0, "fixture application completed")

        def solver(self, directory, app, n_proc, timeout, **kwargs):
            directory = Path(directory)
            end = int(re.search(r"\bendTime\s+(\d+)\s*;", (directory / "system/controlDict").read_text()).group(1))
            start = int(pipeline._latest_time(directory))
            self.solves.append((app, start, end, n_proc, timeout))
            latest = directory / str(end)
            latest.mkdir(exist_ok=True)
            for name in ("U", "p", "k", "omega", "nut"):
                (latest / name).write_text(f"fixture {name} at iteration {end}")
            return RunResult(app, 0, f"SIMPLE solution converged in {end - start} iterations\n")

    def finalize(directory, outcome, _airfoil, _mesh, _spec, _fluid, _roughness, params, *_args, **kwargs):
        finalized.append(params.model_dump(mode="json"))
        if forced:
            assert params is profile
        # Preserve the deployed inner initializer: do not introduce a seed handoff.
        assert kwargs.get("steady_field_dir") is None
        assert kwargs.get("fresh_precalc_march", False) is (expected is None)
        outcome.converged = True
        outcome.cl, outcome.cd, outcome.cm = 0.2, 0.02, -0.01
        outcome.unsteady = forced
        outcome.fidelity = f"urans_{fidelity}" if forced else "rans"

    runner = MarchRunner()
    monkeypatch.setattr(pipeline, "CaseBuilder", InitializerBuilder)
    monkeypatch.setattr(pipeline, "_potential_initialization", lambda directory, runner, *_args: runner.application(directory, "potentialFoam"))
    monkeypatch.setattr(pipeline, "_rewrite_carried_inlet_velocity", lambda directory, spec, latest, *_args, **_kwargs: warm_fields.append((spec.aoa_deg, latest)))
    monkeypatch.setattr(pipeline, "_finalize_outcome", finalize)
    monkeypatch.setattr(pipeline, "complete_rans_hold", lambda _directory, result, *_args: result)
    monkeypatch.setattr(pipeline, "_steady_seed_accepted", lambda outcome: outcome.converged)
    result = solve_polar_marched(
        tmp_path / "polar", tmp_path / "mesh", SimpleNamespace(name="march-initializer", contour=[]),
        0.1, 25.0, FluidProperties(density=1.225, kinematic_viscosity=1.46e-5),
        RoughnessParams(), MeshParams(), profile, SimpleNamespace(patches=lambda _mesh: {}), runner,
        aoas, n_proc=2, render_images=False, solver_timeout=1234,
        rans_solver_timeout=77, rans_max_iterations=worker_cap,
        outcome_progress=lambda item, accepted: published.append((item.outcome.spec.aoa_deg, accepted, item.outcome.iterations)),
    )
    timeout = 1234 if forced else 77
    if expected is None:
        # Default PRECALC keeps only the real per-angle inner initializer.
        assert runner.solves == runner.commands == warm_fields == []
        assert list((tmp_path / "polar").iterdir()) == []
    else:
        assert runner.solves == [
            ("simpleFoam", index * expected, (index + 1) * expected, 2, timeout)
            for index in range(len(aoas))
        ]
        assert warm_fields == [(aoa, str(index * expected)) for index, aoa in enumerate(aoas) if index]
        assert runner.commands.count("potentialFoam") == 1
        assert (tmp_path / "polar/constant/polyMesh").resolve() == shared
    assert (shared / "points").read_text() == "immutable shared mesh fixture"
    expected_final = original if forced else {**original, "force_transient": False, "transient_fallback": False}
    assert finalized == [expected_final] * len(aoas)
    assert profile.model_dump(mode="json") == original
    assert len(result.points) == len(result.attempts) == len(aoas)
    assert all(item.outcome.error is None for item in result.attempts)
    assert published == [(aoa, accepted, expected) for aoa in aoas for accepted in (False, True)]


@pytest.mark.parametrize("iterations,expected", [(None, 600), (1200, 1200)])
def test_urans_initializer_writes_actual_control_dictionary(tmp_path, monkeypatch, iterations, expected):
    from airfoilfoam.case.builder import CaseBuilder
    from airfoilfoam.openfoam.dialects import OPENCFD_2606

    builder = CaseBuilder.__new__(CaseBuilder)
    builder._case_dir = tmp_path
    builder.dialect = OPENCFD_2606
    builder.solver = _steady_rans_params(SolverParams(
        n_iterations=3000, force_transient=True, urans_initialization_iterations=iterations,
    ), 600)
    monkeypatch.setattr(builder, "_force_coeffs_dict", lambda: {})
    builder._write_control_dict()
    dictionary = (tmp_path / "system" / "controlDict").read_text()
    assert f"endTime {expected};" in " ".join(dictionary.split())
    assert f"writeInterval {expected};" in " ".join(dictionary.split())


def test_steady_controldict_endtime_follows_uncapped_profile(tmp_path):
    """The 600 in prod came from CaseBuilder writing endTime=n_iterations off
    the capped params (case/builder.py). With the cap scoped away from primary
    RANS, run_case's steady params keep the full profile budget end to end."""
    from airfoilfoam.case.builder import CaseBuilder  # noqa: F401 (import guards the path)

    profile = SolverParams(n_iterations=3000, transient_fallback=False, force_transient=False)
    steady = _steady_rans_params(profile, 600)
    assert steady.n_iterations == 3000  # -> controlDict endTime 3000


def _native_solver_exit(case_dir, app, *, monitored=False, disposition="sigfpe"):
    """Produce real OS wait evidence using tiny test executables, never CFD.

    Shared by the pipeline regressions so the real rank classifier is exercised
    without manufacturing a proof, mutating RunResult, or mocking its authority.
    All launches happen only when the owner runs these tests.
    """
    import shlex
    import sys
    import textwrap

    from airfoilfoam.config import Settings
    from airfoilfoam.openfoam.runner import LocalRunner, solver_rank_sigfpe

    tools_dir = case_dir.parent / f"native-tools-{case_dir.name}-{app}"
    tools_dir.mkdir(exist_ok=True)

    def executable(name, body):
        path = tools_dir / name
        path.write_text(f"#!{Path(sys.executable).resolve()}\n" + textwrap.dedent(body))
        path.chmod(0o700)

    executable("mpirun", f"""
        import os, subprocess, sys
        if {disposition!r} == "launcher136":
            sys.exit(136)
        position = sys.argv.index("-np")
        count = int(sys.argv[position + 1])
        command = sys.argv[position + 2:]
        children = [
            subprocess.Popen(command, env={{**os.environ, "OMPI_COMM_WORLD_RANK": str(rank),
                                           "OMPI_COMM_WORLD_SIZE": str(count)}})
            for rank in range(count)
        ]
        codes = [child.wait() for child in children]
        code = next((value for value in codes if value), 0)
        sys.exit(code if code >= 0 else 128 - code)
    """)
    executable("decomposePar", f"import sys\nsys.exit({136 if disposition == 'decompose136' else 0})\n")
    executable("reconstructPar", f"import sys\nsys.exit({136 if disposition == 'reconstruct136' else 0})\n")
    executable(app, f"""
        import os, resource, signal, sys, time
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        # Allow the launch supervisor to authenticate this live child first.
        time.sleep(0.25)
        mode = {disposition!r}
        if mode == "timeout":
            time.sleep(5)
        if mode == "material":
            print("attempt to use janafThermo<EquationOfState> out of temperature range 200 -> 6000; T = -1", flush=True)
        if os.environ["OMPI_COMM_WORLD_RANK"] == "1":
            if mode == "exit136":
                sys.exit(136)
            if mode in {{"sigfpe", "material", "caught"}}:
                if mode == "caught":
                    signal.signal(signal.SIGFPE, lambda *_: None)
                os.kill(os.getpid(), signal.SIGFPE)
        print("Floating point exception (8): diagnostic text only", flush=True)
    """)
    startup = tools_dir / "fixture-startup.sh"
    startup.write_text(f"export PATH={shlex.quote(str(tools_dir))}:/usr/bin:/bin\n")
    from solver_wall_fixture import wall_mesh

    case_dir.mkdir(parents=True, exist_ok=True)
    # Standalone process probes need an admissible wall. A march already
    # owns its shared mesh and must retain it byte for byte.
    if not (case_dir / "constant/polyMesh").exists():
        wall_mesh(case_dir)
    runner = LocalRunner(Settings(
        _env_file=None, worker_cpu_budget=2, openfoam_bashrc=str(startup),
    ))
    result = runner.solver(
        case_dir, app, 2, timeout=1 if disposition == "timeout" else 10,
        monitor=(lambda: None) if monitored else None,
    )
    assert solver_rank_sigfpe(result) is (disposition in {"sigfpe", "material"})
    return result


def _precalc_march_journey(
    tmp_path, monkeypatch, airfoil_text, *, init_failure=None, sparse_frames=False,
    retained_collision=False, fidelity="precalc", outer_failure=None,
):
    """Real march/preparation/transient/grading/archive; only OpenFOAM commands are fixtures.

    Keep this at the existing marcher regression boundary instead of testing a
    predicate alone. These files are synthetic solver output, never live CFD
    evidence. The real graders and archive verifier must accept or reject them.
    """
    from airfoilfoam.airfoil import load_airfoil
    from airfoilfoam.config import Settings
    from airfoilfoam.models import AirfoilFormat
    from airfoilfoam.openfoam.budget import BudgetedRunner
    from airfoilfoam.openfoam.runner import RunResult, Runner

    settings = Settings(
        _env_file=None, data_dir=tmp_path, worker_cpu_budget=2,
        evidence_bucket=None, evidence_remote_only=False,
    )
    monkeypatch.setattr(pipeline, "get_settings", lambda: settings)
    clock = {"now": 0.0}
    monkeypatch.setattr("airfoilfoam.openfoam.budget.time.monotonic", lambda: clock["now"])
    airfoil = load_airfoil("naca0012-regression", airfoil_text, None, AirfoilFormat.auto)
    mesh_dir = tmp_path / "mesh"
    from solver_wall_fixture import wall_mesh

    shared = wall_mesh(mesh_dir)
    for name in ("owner", "neighbour"):
        (shared / name).write_text(f"shared test mesh: {name}\n")
    mesh_bytes = {path.name: path.read_bytes() for path in shared.iterdir()}
    profile = SolverParams(
        n_iterations=3000, force_transient=True, transient_fallback=True,
        urans_fidelity=fidelity, rans_failure_policy="continue",
        flow_solver_family="pimpleFoam", write_images=[], frame_fields=[],
    )
    original = profile.model_dump(mode="json")
    polar_dir = tmp_path / "polar"

    def entry(directory, name):
        control = (directory / "system/controlDict").read_text()
        return re.search(rf"\b{name}\s+([^;]+);", control).group(1).strip()

    class SolverOutputRunner(Runner):
        def __init__(self):
            super().__init__(settings)
            self.commands, self.solves, self.initializers, self.restarts = [], [], [], []
            self.failed_bytes = {}
            self.failed_outer_passes = []
            self.outer_schemes = []
            self.angle = 0
            self.solve_angles = []

        def run(self, case_dir, command, timeout=7200, monitor=None):
            directory = Path(case_dir)
            self.commands.append((directory.name, command))
            if command.startswith("foamDictionary -entry endTime -set "):
                path = directory / "system/controlDict"
                path.write_text(re.sub(r"\bendTime\s+[^;]+;", f"endTime {command.split()[4]};", path.read_text()))
            if command.startswith("foamDictionary") and ".type -value " in command:
                return RunResult(command, 0, "freestream\n")
            if command.startswith("decomposePar"):
                # This check occurs BEFORE decomposePar can replace a failed
                # partition and hide the fact it was still in the live path.
                if "-latestTime" in command:
                    assert not any(b"FAILED_INIT" in path.read_bytes()
                                   for path in directory.glob("processor*/**/U"))
                    self.restarts.append((directory.name, pipeline._latest_time(directory)))
                latest = pipeline._latest_time_dir(directory) if "-latestTime" in command else directory / "0"
                for rank in range(2):
                    partition = directory / f"processor{rank}"
                    shutil.rmtree(partition, ignore_errors=True)
                    shutil.copytree(latest, partition / latest.name)
            elif command.startswith("potentialFoam"):
                with (directory / "0/U").open("a") as stream:
                    stream.write(f"\n// POTENTIAL_{directory.name}\n")
            elif command.startswith("mpirun"):
                outer = directory == polar_dir
                assert directory.name in ("transient_a0", "transient_a1") or (
                    outer and fidelity == "full"
                ), "unused outer solver launched"
                app = "pimpleFoam" if " pimpleFoam -parallel" in command else "simpleFoam"
                duration = min(3.0 if app == "pimpleFoam" else 2.0, float(timeout))
                clock["now"] += duration
                self.solves.append((directory.name, app, duration, timeout))
                self.solve_angles.append(self.angle)
                if app == "simpleFoam":
                    if outer:
                        self.outer_schemes.append((directory / "system/fvSchemes").read_bytes())
                    iterations = int(entry(directory, "endTime"))
                    start_iteration = int(pipeline._latest_time(directory))
                    self.initializers.append((directory.name, iterations))
                    assert iterations == (start_iteration + 50 if outer else 600)
                    shutil.copytree(directory / "0", directory / str(iterations))
                    # OpenFOAM starts a new force-output segment at each
                    # solver restart. A warm angle must retain the previous
                    # segment instead of trying to create its 0/ directory again.
                    seed_coeff = (
                        directory / "postProcessing/forceCoeffs1"
                        / str(start_iteration) / "coefficient.dat"
                    )
                    seed_coeff.parent.mkdir(parents=True)
                    seed_coeff.write_text(HEADER + f"\n{start_iteration + 1} 9 0 0 99 0 0 -9 0 0 0 0 0\n{iterations} 9 0 0 99 0 0 -9 0 0 0 0 0\n")
                    failure = outer_failure if outer and self.angle == 0 else (
                        init_failure if directory.name == "transient_a0" else None
                    )
                    if failure is not None and failure.startswith("recovered-"):
                        failure = failure.removeprefix("recovered-") if not self.failed_outer_passes else None
                    for rank in range(2):
                        shutil.copytree(directory / str(iterations), directory / f"processor{rank}" / str(iterations))
                    if failure is not None:
                        collated = directory / f"processors2_0-1/{iterations}/U"
                        collated.parent.mkdir(parents=True)
                        collated.write_bytes(b"collated failed initializer field")
                        failed_bytes = {}
                        for path in [directory / "0/U", directory / f"{iterations}/U", *directory.glob("processor*/**/U")]:
                            with path.open("a") as stream:
                                stream.write("\n// FAILED_INIT\n")
                            failed_bytes[path.relative_to(directory)] = path.read_bytes()
                        failed_bytes[seed_coeff.relative_to(directory)] = seed_coeff.read_bytes()
                        for processor in directory.glob("processor*"):
                            coeff = processor / "postProcessing/forceCoeffs1/0/coefficient.dat"
                            coeff.parent.mkdir(parents=True)
                            coeff.write_bytes(b"failed rank-local force history")
                            failed_bytes[coeff.relative_to(directory)] = coeff.read_bytes()
                        if outer:
                            self.failed_outer_passes.append(failed_bytes)
                        else:
                            self.failed_bytes = failed_bytes
                        if retained_collision:
                            retained = directory / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR / "processor0"
                            retained.mkdir(parents=True)
                            (retained / "original").write_bytes(b"earlier retained evidence")
                        if failure == "watchdog":
                            pipeline.write_divergence_condemnation(directory, "fixture watchdog divergence")
                            return RunResult(command, 143, "typed watchdog stop\n")
                        if failure == "rank-sigfpe":
                            return _native_solver_exit(directory, app, monitored=monitor is not None)
                        if failure == "material":
                            return RunResult(command, -signal.SIGFPE,
                                             "attempt to use janafThermo<EquationOfState> out of temperature range 200 -> 6000; T = -1")
                        if failure == "timeout":
                            pipeline.write_divergence_condemnation(directory, "stale watchdog")
                            return RunResult(command, 124, "initializer timed out", timed_out=True)
                        code = -signal.SIGFPE if failure == "sigfpe" else 136
                        return RunResult(command, code, "initializer exited\n")
                    return RunResult(command, 0, f"SIMPLE solution converged in {iterations - start_iteration} iterations\n")

                assert entry(directory, "application") == "pimpleFoam"
                start = pipeline._latest_time(directory)
                first_pass = not pipeline._coeff_files(directory)
                if first_pass:
                    expected_start = 0.0 if directory.name == "transient_a0" and (init_failure or outer_failure) else 600.0
                    assert start == expected_start
                    assert b"POTENTIAL_" in (pipeline._latest_time_dir(directory) / "U").read_bytes()
                    assert not pipeline._coeff_files(directory), "SIMPLE force history leaked into URANS"
                end = float(entry(directory, "endTime"))
                assert end > start
                period = pipeline.physics.shedding_period(25.0, 0.1, strouhal=0.2)
                frame_count = math.ceil((end - start) / period * 40)
                sample_count = frame_count * 4
                mean = 0.47 if directory.name == "transient_a0" else 0.49
                rows = [HEADER]
                for index in range(sample_count + 1):
                    timestamp = start + (end - start) * index / sample_count
                    wave = math.sin(2 * math.pi * (timestamp - (0.0 if start < 1 else 600.0)) / period)
                    rows.append(f"{timestamp:.12g} {0.03 + 0.003 * wave:.12g} 0 0 {mean + 0.06 * wave:.12g} 0 0 {-0.02 + 0.002 * wave:.12g} 0 0 0 0 0")
                coefficients = directory / f"postProcessing/forceCoeffs1/{start:.12g}/coefficient.dat"
                coefficients.parent.mkdir(parents=True)
                coefficients.write_text("\n".join(rows) + "\n")
                seed = pipeline._latest_time_dir(directory)
                indices = [frame_count] if sparse_frames else range(1, frame_count + 1)
                for index in indices:
                    timestamp = start + (end - start) * index / frame_count
                    shutil.copytree(seed, directory / f"{timestamp:.12g}")
                return RunResult(command, 124 if sparse_frames else 0,
                                 f"Time = {end:.12g}\nEnd\n", timed_out=sparse_frames)
            clock["now"] += 40.0  # Preparation/postprocessing time is not solver time.
            return RunResult(command, 0, "Mesh non-orthogonality Max: 20 average: 5\nMesh OK.\n")

    inner = SolverOutputRunner()
    runner = BudgetedRunner(inner, 5 if sparse_frames else 60)

    def run(**kwargs):
        observer = kwargs.pop("phase_progress", None)

        def phase(phase, aoa, *args, **details):
            inner.angle = 0 if aoa == 6.0 else 1
            if observer is not None:
                observer(phase, aoa, *args, **details)

        return solve_polar_marched(
            polar_dir, mesh_dir, airfoil, 0.1, 25.0, FluidProperties(), RoughnessParams(),
            MeshParams(), profile, pipeline.get_mesher("blockmesh-cgrid"), runner,
            [6.0, 7.0], n_proc=2, render_images=False, rans_max_iterations=50,
            phase_progress=phase, **kwargs,
        )

    return SimpleNamespace(
        run=run, polar_dir=polar_dir, mesh_dir=mesh_dir, mesh_bytes=mesh_bytes,
        profile=profile, original=original, inner=inner,
    )


@pytest.mark.parametrize("init_failure", [
    pytest.param(None, id="successful-initializers"),
    pytest.param("watchdog", id="watchdog-fallback"),
    pytest.param("sigfpe", id="sigfpe-fallback"),
    pytest.param("rank-sigfpe", id="native-rank-sigfpe-fallback"),
])
@pytest.mark.parametrize("fidelity", ["precalc", "full"])
def test_default_precalc_march_launches_real_per_angle_transients_and_archives(
    tmp_path, monkeypatch, naca0012_selig_text, init_failure, fidelity,
):
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members

    journey = _precalc_march_journey(
        tmp_path, monkeypatch, naca0012_selig_text, init_failure=init_failure, fidelity=fidelity,
    )
    result = journey.run()
    assert journey.inner.initializers == (
        [("transient_a0", 600), ("transient_a1", 600)] if fidelity == "precalc"
        else [("polar", 50), ("transient_a0", 600), ("polar", 100), ("transient_a1", 600)]
    )
    assert len(result.points) == len(result.attempts) == 2
    assert journey.profile.model_dump(mode="json") == journey.original
    for index, item in enumerate(result.attempts):
        outcome = item.outcome
        assert outcome.error is None, outcome.error
        assert outcome.converged and outcome.unsteady and outcome.fidelity == f"urans_{fidelity}"
        assert outcome.cl == pytest.approx(0.47 + 0.02 * index, abs=0.01)
        assert outcome.steady_history is None
        assert outcome.frame_track is not None
        # Preserve the distinct full-tier seven-period integration target and
        # its existing five-clean-cycle publication certificate.
        assert pipeline.apply_urans_fidelity(journey.profile).urans_min_periods == (3 if fidelity == "precalc" else 7)
        # The floating time-span/period ratio may round just below the floor;
        # the integer certificate and per-cycle evidence checks stay strict.
        required_cycles = 3 if fidelity == "precalc" else 5
        assert outcome.frame_track.periods_retained >= required_cycles - 1e-10
        certificate = outcome.urans_cycle_certificate
        assert certificate is not None and certificate.certified
        assert certificate.required_clean_cycles == required_cycles and certificate.terminal_clean_cycles >= required_cycles
        selected = [cycle for cycle in certificate.cycles if cycle.disposition.value == "selected"]
        assert len(selected) >= required_cycles
        assert all(cycle.coefficient_samples >= 20 and cycle.field_frames >= 20 for cycle in selected)
        slug = f"transient_a{index}"
        calls = [call for angle, call in zip(journey.inner.solve_angles, journey.inner.solves) if angle == index]
        assert any(call[1] == "pimpleFoam" for call in calls)
        assert outcome.solver_active_seconds == sum(call[2] for call in calls)
        assert outcome.solver_budget.limit_seconds == 60 and not outcome.solver_budget.exhausted
        assert (journey.polar_dir / slug / "constant/polyMesh").resolve() == journey.mesh_dir / "constant/polyMesh"
        evidence = journey.polar_dir / f"a{index}/evidence"
        manifest_path = evidence / "evidence_manifest.json"
        manifest = json.loads(manifest_path.read_bytes())
        paths = {entry["path"] for entry in manifest["files"]}
        assert "openfoam/transient/system/controlDict" in paths
        assert "openfoam/transient/constant/polyMesh/points" in paths
        assert any(path.endswith("log.simpleFoam.init") for path in paths)
        assert any(path.endswith("log.pimpleFoam") for path in paths)
        assert any(path.startswith("time_directories/") and path.endswith("/U") for path in paths)
        assert any(path.startswith("openfoam/postProcessing/forceCoeffs1/") for path in paths)
        bundle = next(artifact for artifact in outcome.evidence_artifacts if artifact.kind == "engine_bundle")
        record, _ = verify_local_archive_manifest_members(
            journey.polar_dir / bundle.path, expected_manifest=manifest_path.read_bytes(),
        )
        assert record.stored_sha256 == bundle.sha256
        for entry in manifest["files"]:
            content = (evidence / entry["path"]).read_bytes()
            assert len(content) == entry["byteSize"]
            assert hashlib.sha256(content).hexdigest() == entry["sha256"]
    if init_failure:
        retained = journey.polar_dir / "a0/evidence/openfoam/transient" / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR
        for relative, content in journey.inner.failed_bytes.items():
            target = retained / (Path("time") / relative if relative.parts[0] in ("0", "600") else relative)
            assert target.read_bytes() == content
        assert journey.inner.restarts[0] == ("transient_a0", 0.0)
        assert any("potential-flow seed" in warning for warning in result.attempts[0].outcome.quality_warnings)
    for name, content in journey.mesh_bytes.items():
        assert (journey.mesh_dir / "constant/polyMesh" / name).read_bytes() == content


@pytest.mark.parametrize("failure", [
    "sigfpe", "rank-sigfpe", "watchdog", "recovered-sigfpe", "recovered-rank-sigfpe",
])
def test_precise_march_outer_numerical_failure_reaches_urans_without_repeating_seed(
    tmp_path, monkeypatch, naca0012_selig_text, failure,
):
    """Run the real precise marcher through fallback, grading and nested archives."""
    from airfoilfoam.evidence_store import extract_verified_evidence_archive

    journey = _precalc_march_journey(
        tmp_path, monkeypatch, naca0012_selig_text,
        fidelity="full", outer_failure=failure,
    )
    result = journey.run()
    recovered = failure.startswith("recovered-")
    assert journey.inner.initializers == [
        ("polar", 50), ("polar", 50),  # Existing single upwind retry.
        ("polar", 100 if recovered else 50), ("transient_a1", 600),
    ]
    original, retry, following = journey.inner.outer_schemes
    assert b"div(phi,U) bounded Gauss linearUpwind grad(U);" in b" ".join(original.split())
    assert b"div(phi,U) bounded Gauss upwind;" in b" ".join(retry.split())
    assert following == original
    assert not result.attempts[1].outcome.first_order_fallback
    assert not any(slug == "transient_a0" and app == "simpleFoam"
                   for slug, app, *_ in journey.inner.solves)
    assert journey.profile.model_dump(mode="json") == journey.original
    assert not result.promoted_to_urans and result.precalc_promotion is None
    assert len(result.points) == len(result.attempts) == 2
    for index, item in enumerate(result.attempts):
        outcome = item.outcome
        assert outcome.error is None, outcome.error
        assert outcome.converged and outcome.unsteady and outcome.fidelity == "urans_full"
        assert outcome.cl == pytest.approx(0.47 + 0.02 * index, abs=0.01)
        assert outcome.steady_history is None
        certificate = outcome.urans_cycle_certificate
        assert certificate is not None and certificate.certified
        assert pipeline.apply_urans_fidelity(journey.profile).urans_min_periods == 7
        assert certificate.required_clean_cycles == 5 and certificate.terminal_clean_cycles >= 5
        selected = [cycle for cycle in certificate.cycles if cycle.disposition.value == "selected"]
        assert len(selected) >= 5
        assert all(cycle.coefficient_samples >= 20 and cycle.field_frames >= 20 for cycle in selected)
        assert outcome.solver_budget.limit_seconds == 60 and not outcome.solver_budget.exhausted
        calls = [call for angle, call in zip(journey.inner.solve_angles, journey.inner.solves) if angle == index]
        assert outcome.solver_active_seconds == sum(call[2] for call in calls)
    assert result.attempts[0].outcome.first_order_fallback
    assert any("potential-flow seed" in note for note in result.attempts[0].outcome.quality_warnings)
    evidence = journey.polar_dir / "a0/evidence"
    outer_manifest = (evidence / "evidence_manifest.json").read_bytes()
    restored = tmp_path / "restored-precise"
    extract_verified_evidence_archive(
        evidence / "engine_evidence.tar.zst", restored,
        compression="zstd", expected_manifest=outer_manifest,
    )
    manifests = list(restored.rglob("failed-pass.manifest.json"))
    assert len(manifests) == len(journey.inner.failed_outer_passes) == (1 if recovered else 2)
    for number, (path, expected) in enumerate(zip(manifests, journey.inner.failed_outer_passes)):
        manifest_bytes = path.read_bytes()
        manifest = json.loads(manifest_bytes)
        assert manifest["failedPass"]["accepted"] is False
        kind = failure.removeprefix("recovered-")
        assert manifest["failedPass"]["returnCode"] == (-signal.SIGFPE if kind == "sigfpe" else 143 if kind == "watchdog" else 136)
        failed = tmp_path / f"restored-outer-{number}"
        extract_verified_evidence_archive(
            path.with_name("failed-pass.archive.tar.zst"), failed,
            compression="zstd", expected_manifest=manifest_bytes,
        )
        for relative, content in expected.items():
            assert (failed / "openfoam" / relative).read_bytes() == content
    for name, content in journey.mesh_bytes.items():
        assert (journey.mesh_dir / "constant/polyMesh" / name).read_bytes() == content


@pytest.mark.parametrize("failure,disposition", [
    ("mpi136", "infrastructure"), ("timeout", "infrastructure"), ("material", "material_domain"),
])
def test_precise_march_outer_non_numerical_failure_cannot_start_transient(
    tmp_path, monkeypatch, naca0012_selig_text, failure, disposition,
):
    journey = _precalc_march_journey(
        tmp_path, monkeypatch, naca0012_selig_text,
        fidelity="full", outer_failure=failure,
    )
    result = journey.run()
    rejected = result.attempts[0].outcome
    assert rejected.error is not None and not rejected.converged
    assert rejected.failure_disposition.value == disposition
    assert not rejected.first_order_fallback
    assert rejected.solver_active_seconds == 2
    assert not any(slug == "transient_a0" for slug, *_ in journey.inner.solves)
    assert result.attempts[1].outcome.error is None
    assert not result.promoted_to_urans and result.precalc_promotion is None
    assert journey.profile.model_dump(mode="json") == journey.original
    # A later angle can proceed only after the first angle's raw seed has been
    # authenticated; inspect that standalone diagnostic archive as well.
    retained = list((journey.polar_dir / "steady_retry_evidence").glob("*/evidence_manifest.json"))
    assert len(retained) == 1
    from airfoilfoam.evidence_store import extract_verified_evidence_archive

    failed = tmp_path / "refused-outer"
    extract_verified_evidence_archive(
        retained[0].with_name("engine_evidence.tar.zst"), failed,
        compression="zstd", expected_manifest=retained[0].read_bytes(),
    )
    for relative, content in journey.inner.failed_outer_passes[0].items():
        assert (failed / "openfoam" / relative).read_bytes() == content


@pytest.mark.parametrize("contaminant", [
    pytest.param("600/U", id="root-time"),
    pytest.param("processor0/600/U", id="rank-time"),
    pytest.param("processors2_0-1/600/U", id="collated-rank-time"),
    pytest.param("postProcessing/forceCoeffs1/600/coefficient_1.dat", id="root-force-history"),
    pytest.param("transient_a0/600/U", id="transient-time"),
    pytest.param("a1/evidence/evidence_manifest.json", id="angle-evidence"),
])
@pytest.mark.parametrize("fidelity", ["precalc", "full"])
def test_default_precalc_march_refuses_prior_generations_without_mutation(
    tmp_path, monkeypatch, naca0012_selig_text, contaminant, fidelity,
):
    from airfoilfoam.openfoam.runner import InfrastructureError

    journey = _precalc_march_journey(tmp_path, monkeypatch, naca0012_selig_text, fidelity=fidelity)
    path = journey.polar_dir / contaminant
    path.parent.mkdir(parents=True)
    path.write_bytes(b"prior generation must remain immutable")
    with pytest.raises(InfrastructureError, match="requires a fresh polar directory"):
        journey.run()
    assert not journey.inner.commands
    assert path.read_bytes() == b"prior generation must remain immutable"


@pytest.mark.parametrize("contaminant", [
    pytest.param("postProcessing/forceCoeffs1/600/coefficient_1.dat", id="root-force-history"),
    pytest.param("transient_a1/600/U", id="next-transient-time"),
    pytest.param("a1/evidence/evidence_manifest.json", id="next-angle-evidence"),
    pytest.param("processor0/600/U", id="rank-time"),
])
def test_default_precalc_march_refuses_contamination_before_next_angle(
    tmp_path, monkeypatch, naca0012_selig_text, contaminant,
):
    journey = _precalc_march_journey(tmp_path, monkeypatch, naca0012_selig_text)
    path = journey.polar_dir / contaminant
    first_evidence = {}

    def contaminate_after_first(item, accepted):
        if item.outcome.spec.aoa_deg == 6.0 and accepted:
            evidence = journey.polar_dir / "a0/evidence"
            first_evidence.update((p.relative_to(evidence), p.read_bytes())
                                  for p in evidence.rglob("*") if p.is_file())
            path.parent.mkdir(parents=True)
            path.write_bytes(b"foreign generation must not be used or replaced")

    result = journey.run(outcome_progress=contaminate_after_first)
    assert result.attempts[0].outcome.error is None
    rejected = result.attempts[1].outcome
    assert rejected.error is not None and not rejected.converged
    assert rejected.failure_disposition.value == "infrastructure"
    assert not any(slug == "transient_a1" for slug, *_ in journey.inner.solves)
    assert rejected.solver_active_seconds == 0
    assert path.read_bytes() == b"foreign generation must not be used or replaced"
    for relative, content in first_evidence.items():
        assert (journey.polar_dir / "a0/evidence" / relative).read_bytes() == content


@pytest.mark.parametrize("failure", [
    pytest.param("mpi136", id="mpi136"),
    pytest.param("isolation-collision", id="isolation-collision"),
    pytest.param("sparse-frames", id="sparse-frames"),
])
@pytest.mark.parametrize("fidelity", ["precalc", "full"])
def test_default_precalc_march_keeps_failed_evidence_ineligible(
    tmp_path, monkeypatch, naca0012_selig_text, failure, fidelity,
):
    journey = _precalc_march_journey(
        tmp_path, monkeypatch, naca0012_selig_text,
        init_failure="watchdog" if failure == "isolation-collision" else ("mpi136" if failure == "mpi136" else None),
        retained_collision=failure == "isolation-collision", sparse_frames=failure == "sparse-frames",
        fidelity=fidelity,
    )
    result = journey.run()
    rejected = result.attempts[0].outcome
    assert rejected.error is not None and not rejected.converged
    assert rejected.evidence_artifacts, "refusal must keep immutable raw attempt evidence"
    if failure != "sparse-frames":
        assert rejected.failure_disposition.value == "infrastructure"
        assert not any(slug == "transient_a0" and app == "pimpleFoam" for slug, app, *_ in journey.inner.solves)
        assert rejected.solver_active_seconds == (2 if fidelity == "precalc" else 4)
        assert result.attempts[1].outcome.error is None  # Next angle has its own initializer.
        for relative, content in journey.inner.failed_bytes.items():
            assert (journey.polar_dir / "transient_a0" / relative).read_bytes() == content
            if relative.parts[0].startswith("processor"):
                archived = journey.polar_dir / "a0/evidence/openfoam/transient" / relative
                assert archived.read_bytes() == content
        if failure == "isolation-collision":
            retained = journey.polar_dir / "transient_a0" / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR
            assert (retained / "processor0/original").read_bytes() == b"earlier retained evidence"
    else:
        assert all(item.outcome.error is not None and not item.outcome.converged for item in result.attempts)
        assert rejected.solver_active_seconds == rejected.solver_budget.limit_seconds == 5
        assert rejected.solver_budget.exhausted
        assert rejected.urans_cycle_certificate is None or not rejected.urans_cycle_certificate.certified
