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

        def write(self, directory):
            self._case_dir = Path(directory)
            (self._case_dir / "0").mkdir(parents=True, exist_ok=True)
            self._write_control_dict()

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


def _precalc_march_journey(
    tmp_path, monkeypatch, airfoil_text, *, init_failure=None, sparse_frames=False,
    retained_collision=False,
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
    shared = mesh_dir / "constant/polyMesh"
    shared.mkdir(parents=True)
    mesh_bytes = {}
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        mesh_bytes[name] = f"shared test mesh: {name}\n".encode()
        (shared / name).write_bytes(mesh_bytes[name])
    profile = SolverParams(
        n_iterations=3000, force_transient=True, transient_fallback=True,
        urans_fidelity="precalc", rans_failure_policy="continue",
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

        def run(self, case_dir, command, timeout=7200, monitor=None):
            directory = Path(case_dir)
            self.commands.append((directory.name, command))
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
                assert directory.name in ("transient_a0", "transient_a1"), "unused outer solver launched"
                app = "pimpleFoam" if " pimpleFoam -parallel" in command else "simpleFoam"
                duration = 3.0 if app == "pimpleFoam" else 2.0
                clock["now"] += duration
                self.solves.append((directory.name, app, duration, timeout))
                if app == "simpleFoam":
                    iterations = int(entry(directory, "endTime"))
                    self.initializers.append((directory.name, iterations))
                    assert iterations == 600  # The worker's outer cap is 50; inner init is unchanged.
                    shutil.copytree(directory / "0", directory / str(iterations))
                    seed_coeff = _case_coeff_path(directory)
                    seed_coeff.parent.mkdir(parents=True)
                    seed_coeff.write_text(HEADER + "\n1 9 0 0 99 0 0 -9 0 0 0 0 0\n600 9 0 0 99 0 0 -9 0 0 0 0 0\n")
                    failed = directory.name == "transient_a0" and init_failure is not None
                    for rank in range(2):
                        shutil.copytree(directory / str(iterations), directory / f"processor{rank}" / str(iterations))
                    if failed:
                        for path in [directory / "0/U", directory / "600/U", *directory.glob("processor*/**/U")]:
                            with path.open("a") as stream:
                                stream.write("\n// FAILED_INIT\n")
                            self.failed_bytes[path.relative_to(directory)] = path.read_bytes()
                        self.failed_bytes[seed_coeff.relative_to(directory)] = seed_coeff.read_bytes()
                        if retained_collision:
                            retained = directory / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR / "processor0"
                            retained.mkdir(parents=True)
                            (retained / "original").write_bytes(b"earlier retained evidence")
                        if init_failure == "watchdog":
                            pipeline.write_divergence_condemnation(directory, "fixture watchdog divergence")
                            return RunResult(command, 143, "typed watchdog stop\n")
                        code = -signal.SIGFPE if init_failure == "sigfpe" else 136
                        return RunResult(command, code, "initializer exited\n")
                    return RunResult(command, 0, "SIMPLE solution converged in 600 iterations\n")

                assert entry(directory, "application") == "pimpleFoam"
                start = pipeline._latest_time(directory)
                first_pass = not pipeline._coeff_files(directory)
                if first_pass:
                    expected_start = 0.0 if directory.name == "transient_a0" and init_failure else 600.0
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
        return solve_polar_marched(
            polar_dir, mesh_dir, airfoil, 0.1, 25.0, FluidProperties(), RoughnessParams(),
            MeshParams(), profile, pipeline.get_mesher("blockmesh-cgrid"), runner,
            [6.0, 7.0], n_proc=2, render_images=False, rans_max_iterations=50, **kwargs,
        )

    return SimpleNamespace(
        run=run, polar_dir=polar_dir, mesh_dir=mesh_dir, mesh_bytes=mesh_bytes,
        profile=profile, original=original, inner=inner,
    )


@pytest.mark.parametrize("init_failure", [
    pytest.param(None, id="successful-initializers"),
    pytest.param("watchdog", id="watchdog-fallback"),
    pytest.param("sigfpe", id="sigfpe-fallback"),
])
def test_default_precalc_march_launches_real_per_angle_transients_and_archives(
    tmp_path, monkeypatch, naca0012_selig_text, init_failure,
):
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members

    journey = _precalc_march_journey(tmp_path, monkeypatch, naca0012_selig_text, init_failure=init_failure)
    result = journey.run()
    assert journey.inner.initializers == [("transient_a0", 600), ("transient_a1", 600)]
    assert len(result.points) == len(result.attempts) == 2
    assert journey.profile.model_dump(mode="json") == journey.original
    for index, item in enumerate(result.attempts):
        outcome = item.outcome
        assert outcome.error is None, outcome.error
        assert outcome.converged and outcome.unsteady and outcome.fidelity == "urans_precalc"
        assert outcome.cl == pytest.approx(0.47 + 0.02 * index, abs=0.01)
        assert outcome.steady_history is None
        assert outcome.frame_track is not None
        # The raw time-span/period ratio can round just below three; the
        # integer certificate and per-cycle evidence checks below stay strict.
        assert outcome.frame_track.periods_retained >= 3 - 1e-10
        certificate = outcome.urans_cycle_certificate
        assert certificate is not None and certificate.certified
        assert certificate.required_clean_cycles == 3 and certificate.terminal_clean_cycles >= 3
        selected = [cycle for cycle in certificate.cycles if cycle.disposition.value == "selected"]
        assert len(selected) >= 3
        assert all(cycle.coefficient_samples >= 20 and cycle.field_frames >= 20 for cycle in selected)
        slug = f"transient_a{index}"
        calls = [call for call in journey.inner.solves if call[0] == slug]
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


@pytest.mark.parametrize("contaminant", [
    pytest.param("600/U", id="root-time"),
    pytest.param("processor0/600/U", id="rank-time"),
    pytest.param("processors2_0-1/600/U", id="collated-rank-time"),
    pytest.param("postProcessing/forceCoeffs1/600/coefficient_1.dat", id="root-force-history"),
    pytest.param("transient_a0/600/U", id="transient-time"),
    pytest.param("a1/evidence/evidence_manifest.json", id="angle-evidence"),
])
def test_default_precalc_march_refuses_prior_generations_without_mutation(
    tmp_path, monkeypatch, naca0012_selig_text, contaminant,
):
    from airfoilfoam.openfoam.runner import InfrastructureError

    journey = _precalc_march_journey(tmp_path, monkeypatch, naca0012_selig_text)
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
def test_default_precalc_march_keeps_failed_evidence_ineligible(
    tmp_path, monkeypatch, naca0012_selig_text, failure,
):
    journey = _precalc_march_journey(
        tmp_path, monkeypatch, naca0012_selig_text,
        init_failure="watchdog" if failure == "isolation-collision" else ("mpi136" if failure == "mpi136" else None),
        retained_collision=failure == "isolation-collision", sparse_frames=failure == "sparse-frames",
    )
    result = journey.run()
    rejected = result.attempts[0].outcome
    assert rejected.error is not None and not rejected.converged
    assert rejected.evidence_artifacts, "refusal must keep immutable raw attempt evidence"
    if failure != "sparse-frames":
        assert rejected.failure_disposition.value == "infrastructure"
        assert not any(slug == "transient_a0" and app == "pimpleFoam" for slug, app, *_ in journey.inner.solves)
        assert rejected.solver_active_seconds == 2
        assert result.attempts[1].outcome.error is None  # Next angle has its own initializer.
        for relative, content in journey.inner.failed_bytes.items():
            assert (journey.polar_dir / "transient_a0" / relative).read_bytes() == content
        if failure == "isolation-collision":
            retained = journey.polar_dir / "transient_a0" / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR
            assert (retained / "processor0/original").read_bytes() == b"earlier retained evidence"
    else:
        assert all(item.outcome.error is not None and not item.outcome.converged for item in result.attempts)
        assert rejected.solver_active_seconds == rejected.solver_budget.limit_seconds == 5
        assert rejected.solver_budget.exhausted
        assert rejected.urans_cycle_certificate is None or not rejected.urans_cycle_certificate.certified
