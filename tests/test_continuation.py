"""Cross-job URANS continuation (approved design item C).

A URANS transient stopped by the wall-clock budget guard leaves its case dir
intact on the shared volume; a request carrying ``continue_from`` copies that
saved state into the new job, restarts pimpleFoam from latestTime with the
(usually increased) ``budget_override_s`` and merges the coefficient history
across the job boundary — the SAME restart-segment mechanics the in-run
continuation chunks use.

Covers (no real OpenFOAM solves — fake runners shaped like prod output):
  - request contract: continue_from validation, budget_override_s bounds;
  - budget override wiring: urans_budget_seconds, _finalize_outcome,
    run_case, execute_job, celery hard-limit math;
  - staging: state copy (hardlink where safe), skip dirs, honest failures for
    missing/cleaned/unrestartable sources, transient-start recovery;
  - MUST-CATCH resume mechanics: restart from latestTime + merged history
    spanning both segments over a staged fixture case;
  - MUST-CATCH restartability: a timed-out transient leaves a case dir that
    stages successfully for continuation (latestTime fields intact).
"""
import base64
import gzip
import hashlib
import json
import math
import os
import re
import shutil
import tarfile
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pytest

from airfoilfoam import evidence_runtime, jobs, pipeline
from airfoilfoam.airfoil import Airfoil, parse_airfoil
from airfoilfoam.capabilities import URANS_RECOVERY_VERSION
from airfoilfoam.celery_app import TASK_TIME_LIMIT_MARGIN_S, task_hard_time_limit_s
from airfoilfoam.config import get_settings
from airfoilfoam.evidence_store import RemoteEvidencePointer, create_tar_zst
from airfoilfoam.evidence_runtime import (
    EVIDENCE_ARCHIVE_NAME,
    EVIDENCE_POINTER_NAME,
)
from airfoilfoam.models import (
    URANS_BUDGET_OVERRIDE_MAX_S,
    AirfoilInput,
    AoASpec,
    CaseSpec,
    ContinuationFailureKind,
    ContinueFrom,
    EngineIdentity,
    EngineRuntimeIdentity,
    FailureDisposition,
    FluidProperties,
    JobResult,
    JobState,
    MeshParams,
    Polar,
    PolarPoint,
    PolarRequest,
    RoughnessParams,
    SolverParams,
    urans_budget_seconds,
)
from airfoilfoam.meshing.base import BoundaryPatch
from airfoilfoam.openfoam.dialects import (
    OPENCFD_2406_IDENTITY,
    OPENCFD_2606_IDENTITY,
)
from airfoilfoam.openfoam.budget import BudgetedRunner, begin_case_budget, case_solver_seconds
from airfoilfoam.openfoam.runner import InfrastructureError, OpenFOAMError, RunResult, Runner
from airfoilfoam.openfoam.execution import configure_flow_execution
from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState
from airfoilfoam.pipeline import (
    CaseOutcome,
    ContinuationPermanentError,
    ContinuationSource,
    ContinuationTransientError,
    TransientResume,
    _finalize_outcome,
    _run_transient_attempt,
    read_transient_start_marker,
    run_case,
    stage_continuation_case,
    write_transient_start_marker,
)
from airfoilfoam.storage import JobStore

FLUID = FluidProperties(density=1.225, kinematic_viscosity=1.5e-5)
#: Prod campaign class: 0.1 m chord at 25 m/s; shedding at St=0.2 -> 0.02 s
#: period, inside the estimator's Strouhal band (0.05..0.5 -> 0.008..0.08 s).
SPEC = CaseSpec(chord=0.1, speed=25.0, aoa_deg=15.0)
PERIOD_S = 0.02


def _coeff_rows(t_start: float, t_end: float, dt: float = 0.001, cl0: float = 0.7) -> str:
    lines = ["# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"]
    t = t_start
    while t <= t_end + 1e-12:
        cl = cl0 + 0.05 * math.sin(2 * math.pi * t / PERIOD_S)
        cd = 0.2 + 0.01 * math.sin(2 * math.pi * t / PERIOD_S + 0.7)
        row = [t, cd, 0.0, 0.0, cl, 0.0, 0.0, -0.1, 0.0, 0.0, 0.0, 0.0, 0.0]
        # A 600-second initialization coordinate must not round distinct
        # physical samples onto the same millisecond timestamp.
        lines.append(f"{t:.17g} " + " ".join(f"{v:.6g}" for v in row[1:]))
        t = t_start + (len(lines) - 1) * dt
    return "\n".join(lines) + "\n"


def _write_time_dir(case: Path, name: str) -> None:
    d = case / name
    d.mkdir(parents=True, exist_ok=True)
    for field in ("U", "p", "k", "omega", "nut"):
        (d / field).write_text(f"saved {field} at {name}")


def _make_saved_case(
    case_dir: Path,
    *,
    with_marker: bool = True,
    with_init_log: bool = False,
    latest: str = "0.1",
) -> Path:
    """A saved URANS case shaped like a real budget-stopped campaign point:
    steady stage evidence in the case dir, transient/ with mesh, time dirs,
    controlDict and a shedding coefficient segment up to ``latest``."""
    tcase = case_dir / "transient"
    (tcase / "system").mkdir(parents=True)
    (tcase / "system" / "controlDict").write_text(
        'FoamFile { version 2.0; }\napplication pimpleFoam;\n'
        'startFrom       latestTime;\nendTime         0.1;\n'
    )
    for name in ("fvSchemes", "fvSolution"):
        (tcase / "system" / name).write_text(f"FoamFile {{ object {name}; }}\n")
    (tcase / "constant" / "polyMesh").mkdir(parents=True)
    (tcase / "constant" / "polyMesh" / "points").write_text("mesh points")
    for name in ("faces", "owner", "neighbour", "boundary"):
        (tcase / "constant" / "polyMesh" / name).write_text(f"saved mesh {name}")
    (tcase / "constant" / "transportProperties").write_text(
        "FoamFile { object transportProperties; }\n"
    )
    (tcase / "constant" / "turbulenceProperties").write_text(
        "FoamFile { object turbulenceProperties; }\n"
    )
    _write_time_dir(tcase, "0")
    _write_time_dir(tcase, latest)
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    coeff.write_text(_coeff_rows(0.001, float(latest)))
    if with_marker:
        write_transient_start_marker(tcase, 0.0)
    if with_init_log:
        (tcase / "log.simpleFoam.init").write_text("init evidence")
    # Steady-stage evidence in the case dir (copied along, harmless).
    steady_coeff = case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    steady_coeff.parent.mkdir(parents=True)
    steady_coeff.write_text(_coeff_rows(0.001, 0.02))
    # Media/evidence bulk a continuation must NOT drag along.
    (case_dir / "evidence").mkdir()
    (case_dir / "evidence" / "engine_evidence.tar.zst").write_text("bundle")
    (case_dir / "images").mkdir()
    (case_dir / "images" / "vorticity.png").write_text("png")
    (tcase / "VTK").mkdir()
    (tcase / "VTK" / "case_0.vtu").write_text("vtu")
    (tcase / "processor0").mkdir()
    (tcase / "processor0" / "junk").write_text("stale decomposition")
    # A stale divergence verdict must never poison the resumed attempt.
    (tcase / "divergence_condemned.json").write_text('{"reason": "old verdict"}')
    return tcase


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _build_continuation_evidence(
    case_dir: Path,
    *,
    archive_kind: str,
    aoa_deg: float = SPEC.aoa_deg,
    engine_identity: EngineIdentity | None = None,
) -> tuple[Path, object]:
    """Archive a restartable trajectory, then strip every mutable/raw source."""

    tcase = case_dir / "transient"
    evidence = case_dir / "evidence"
    shutil.rmtree(evidence)
    (evidence / "openfoam" / "transient").mkdir(parents=True)
    shutil.copytree(
        tcase / "system",
        evidence / "openfoam" / "transient" / "system",
    )
    shutil.copytree(
        tcase / "constant",
        evidence / "openfoam" / "transient" / "constant",
    )
    shutil.copytree(
        tcase / "postProcessing",
        evidence / "openfoam" / "postProcessing",
    )
    init_log = tcase / "log.simpleFoam.init"
    if init_log.is_file():
        archived_log = (
            evidence
            / "openfoam"
            / "logs"
            / tcase.name
            / "log.simpleFoam.init"
        )
        archived_log.parent.mkdir(parents=True)
        shutil.copy2(init_log, archived_log)
    time_root = evidence / "time_directories"
    for child in sorted(tcase.iterdir()):
        if not child.is_dir():
            continue
        try:
            float(child.name)
        except ValueError:
            continue
        shutil.copytree(child, time_root / child.name)

    entries = []
    for path in sorted(p for p in evidence.rglob("*") if p.is_file()):
        entries.append(
            {
                "path": path.relative_to(evidence).as_posix(),
                "byteSize": path.stat().st_size,
                "sha256": _sha256(path),
                "kind": "test_evidence",
            }
        )
    manifest = {
        "schemaVersion": 2,
        "aoaDeg": aoa_deg,
        "bundleExcludes": [],
        "files": entries,
    }
    if engine_identity is not None:
        manifest["engine"] = engine_identity.model_dump(mode="json")
        manifest["engineNamespace"] = engine_identity.compatibility_key
    (evidence / "evidence_manifest.json").write_text(
        json.dumps(manifest, sort_keys=True),
        encoding="utf-8",
    )

    if archive_kind == "legacy":
        archive = evidence / "openfoam_evidence.tar.gz"
        with tarfile.open(archive, "w:gz") as bundle:
            for child in sorted(evidence.iterdir()):
                if child != archive:
                    bundle.add(child, arcname=child.name, recursive=True)
        archive_record = None
    elif archive_kind in {"canonical", "remote"}:
        archive = evidence / EVIDENCE_ARCHIVE_NAME
        archive_record = create_tar_zst(evidence, archive)
    else:  # pragma: no cover - helper contract
        raise AssertionError(archive_kind)

    shutil.rmtree(evidence / "openfoam")
    shutil.rmtree(evidence / "time_directories")
    shutil.rmtree(tcase)
    shutil.rmtree(case_dir / "postProcessing")
    return archive, archive_record


def _write_source_job_metadata(
    case_dir: Path,
    *,
    engine_identity: EngineIdentity | None,
    aoa_deg: float = SPEC.aoa_deg,
    include_identity: bool = True,
    quality_warnings: list[str] | None = None,
    frame_track: dict[str, object] | None = None,
    continuation_transient_subdir: str | None = None,
    solver: SolverParams | None = None,
) -> None:
    cases_root = next(parent for parent in case_dir.parents if parent.name == "cases")
    job_root = cases_root.parent
    case_slug = case_dir.relative_to(cases_root).as_posix()
    request: dict[str, object] = {
        "solver": (solver or SolverParams(force_transient=True)).model_dump(mode="json")
    }
    status: dict[str, object] = {}
    result: dict[str, object] = {
        "polars": [
            {
                "points": [],
                "attempts": [
                    {
                        "case_slug": case_slug,
                        "aoa_deg": aoa_deg,
                        "evidence_artifacts": [],
                    }
                ],
            }
        ]
    }
    if include_identity:
        assert engine_identity is not None
        identity = engine_identity.model_dump(mode="json")
        request["expected_engine"] = identity
        status["requested_engine"] = identity
        result["requested_engine"] = identity
        result["polars"][0]["attempts"][0]["engine"] = identity
    source_attempt = result["polars"][0]["attempts"][0]
    if quality_warnings is not None:
        source_attempt["quality_warnings"] = quality_warnings
    if frame_track is not None:
        source_attempt["frame_track"] = frame_track
    if continuation_transient_subdir is not None:
        source_attempt["continuation_transient_subdir"] = (
            continuation_transient_subdir
        )
    job_root.mkdir(parents=True, exist_ok=True)
    (job_root / "request.json").write_text(json.dumps(request), encoding="utf-8")
    (job_root / "status.json").write_text(json.dumps(status), encoding="utf-8")
    (job_root / "result.json").write_text(json.dumps(result), encoding="utf-8")


def _write_compressible_time_dir(case: Path, name: str) -> None:
    """A complete native-shaped checkpoint using the generated fixture fields."""
    directory = case / name
    directory.mkdir(exist_ok=True)
    for original in (case / "0").iterdir():
        if original.is_file():
            content = original.read_text().replace('location    "0";', f'location    "{name}";')
            (directory / original.name).write_text(
                content.rstrip() + "\n// ************************************************************************* //\n"
            )


def _make_compressible_saved_case(
    case_dir: Path,
    coordinates: str,
    *,
    family: str = "rhoPimpleFoam",
) -> PolarRequest:
    """Use the production request-scoped builder, without a transportProperties shim."""
    transient = _make_saved_case(case_dir)
    gas = GasThermodynamics(
        gas_constant=287.05, heat_capacity_cp=1005, transport_model="constant",
        reference_dynamic_viscosity=1.82e-5, reference_temperature_k=298,
        prandtl=0.71, provenance="isolated compressible continuation regression",
    )
    state = ThermodynamicState(temperature_k=298, pressure_pa=100000)
    request = PolarRequest(
        airfoil=AirfoilInput(name="n0012", coordinates=coordinates),
        chord_lengths=[SPEC.chord],
        speeds=[3 * gas.speed_of_sound(state) if family == "rhoCentralFoam" else SPEC.speed],
        aoa=AoASpec(angles=[SPEC.aoa_deg]),
        fluid=FluidProperties(density=gas.density(state),
                              dynamic_viscosity=gas.dynamic_viscosity(state.temperature_k), gas=gas),
        flow_state=state,
        # rhoSimpleFoam records a steady request whose fallback produced the
        # saved rhoPimpleFoam trajectory; it is not a forced-transient solver.
        solver=SolverParams(flow_solver_family=family, force_transient=family != "rhoSimpleFoam",
                            turbulent_prandtl=0.85, write_images=[],
                            transient_discard_fraction=0.0, urans_min_periods=7,
                            transient_auto_refine=False),
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    runner = SimpleNamespace()
    configure_flow_execution(runner, request)
    builder = pipeline._case_builder(
        runner, Airfoil.from_contour("n0012", parse_airfoil(coordinates)),
        [BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
         BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")],
        request.mesh, request.cases()[0], request.fluid, request.roughness, request.solver,
    )
    builder.write(transient)
    # Preserve the fixture step and field cadence, with an explicit physical
    # step ceiling instead of relying on an absent builder default.
    builder.write_transient(
        transient, 0.0, 0.1, 1e-5, write_interval=0.001, max_delta_t=1e-5,
    )
    (transient / "constant" / "transportProperties").unlink()
    _write_compressible_time_dir(transient, "0.1")
    _write_source_job_metadata(
        case_dir, engine_identity=OPENCFD_2606_IDENTITY, solver=request.solver,
    )
    (case_dir.parent.parent / "request.json").write_text(request.model_dump_json())
    return request


def _continuation_request(naca0012_selig_text, **overrides) -> PolarRequest:
    kwargs = dict(
        airfoil=AirfoilInput(name="n0012", coordinates=naca0012_selig_text),
        chord_lengths=[SPEC.chord],
        speeds=[SPEC.speed],
        aoa=AoASpec(angles=[SPEC.aoa_deg]),
        solver=SolverParams(force_transient=True, write_images=[]),
        continue_from=ContinueFrom(engine_job_id="a" * 32, case_slug="c0p1_u25_a15"),
        budget_override_s=21600,
        expected_urans_recovery_version=URANS_RECOVERY_VERSION,
    )
    kwargs.update(overrides)
    return PolarRequest(**kwargs)


# --------------------------------------------------------------------------- #
# Request contract
# --------------------------------------------------------------------------- #


def test_continue_from_request_contract(naca0012_selig_text):
    req = _continuation_request(
        naca0012_selig_text,
        corrective_tail_periods=3,
    )
    assert req.continue_from is not None
    assert req.budget_override_s == 21600
    assert req.corrective_tail_periods == 3

    # Nested slug (one level) is a real engine layout: <polar>/urans_aN.
    ContinueFrom(engine_job_id="deadbeef" * 4, case_slug="c0p1_u25/urans_a3")

    # Traversal / unsafe slugs and non-uuid-ish job ids are rejected.
    for bad_slug in ("../other", "a/../b", "a/b/c", "", "cases;rm", "/abs"):
        with pytest.raises(ValueError):
            ContinueFrom(engine_job_id="a" * 32, case_slug=bad_slug)
    for bad_job in ("", "short", "x" * 65, "..", "job/../id", "job id"):
        with pytest.raises(ValueError):
            ContinueFrom(engine_job_id=bad_job, case_slug="c1_u10_a5")

    # continue_from requires a URANS (force_transient) request...
    with pytest.raises(ValueError, match="force_transient"):
        _continuation_request(naca0012_selig_text, solver=SolverParams(write_images=[]))
    # ...and exactly one case.
    with pytest.raises(ValueError, match="exactly one"):
        _continuation_request(naca0012_selig_text, aoa=AoASpec(angles=[10.0, 15.0]))
    # ...and a fail-closed exact recovery capability pin.
    with pytest.raises(ValueError, match="expected_urans_recovery_version"):
        _continuation_request(
            naca0012_selig_text,
            expected_urans_recovery_version=None,
        )

    # Budget override bounds: 24 h cap, sane floor.
    with pytest.raises(ValueError):
        _continuation_request(naca0012_selig_text, budget_override_s=URANS_BUDGET_OVERRIDE_MAX_S + 1)
    with pytest.raises(ValueError):
        _continuation_request(naca0012_selig_text, budget_override_s=10)
    assert (
        _continuation_request(
            naca0012_selig_text, budget_override_s=URANS_BUDGET_OVERRIDE_MAX_S
        ).budget_override_s
        == 86_400
    )

    # The archive reducer may request only a bounded whole-period clean tail;
    # floats/bools must not silently coerce into a physical run instruction.
    for bad_tail in (0, 4, 1.5, True):
        with pytest.raises(ValueError, match="corrective_tail_periods"):
            _continuation_request(
                naca0012_selig_text,
                corrective_tail_periods=bad_tail,
            )
    with pytest.raises(ValueError, match="valid only for an exact continue_from"):
        _continuation_request(
            naca0012_selig_text,
            continue_from=None,
            corrective_tail_periods=1,
        )


def test_urans_budget_seconds_override():
    solver = SolverParams(force_transient=True)
    assert urans_budget_seconds(solver) == 43200  # tier budget untouched
    assert urans_budget_seconds(solver, 21600) == 21600
    assert urans_budget_seconds(SolverParams(urans_fidelity="precalc"), 9000) == 9000
    # Defensive clamp even if a caller bypasses request validation.
    assert urans_budget_seconds(solver, 500_000) == URANS_BUDGET_OVERRIDE_MAX_S
    assert urans_budget_seconds(solver, 1) == 60


def test_task_hard_time_limit_uses_budget_override():
    settings = get_settings()
    base = task_hard_time_limit_s(settings, 1)
    # An override above the tier ceiling raises the celery backstop with it.
    boosted = task_hard_time_limit_s(settings, 1, budget_override_s=86_400)
    assert boosted == int(
        math.ceil(2 * 86_400 + settings.media_budget_seconds() + TASK_TIME_LIMIT_MARGIN_S)
    )
    assert boosted > base
    # A small override never LOWERS the ceiling below the tier maximum.
    assert task_hard_time_limit_s(settings, 1, budget_override_s=7200) == base
    # Defensive clamp mirrors urans_budget_seconds.
    assert task_hard_time_limit_s(settings, 1, budget_override_s=999_999) == boosted


# --------------------------------------------------------------------------- #
# Staging: copy + honest failures + transient-start recovery
# --------------------------------------------------------------------------- #


def test_stage_continuation_copies_state_and_locates_restart(tmp_path):
    # An ancestor's name must not exempt the live case from marker stripping.
    src = tmp_path / "numerical_recovery" / "src_job" / "cases" / "c0p1_u25_a15"
    tcase = _make_saved_case(src)
    observation_state = '{"requested_chunk_s": 0.02}\n'
    (tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).write_text(observation_state)
    marker_names = (
        pipeline.DIVERGENCE_MARKER_FILENAME,
        pipeline.MARCH_BUDGET_MARKER_FILENAME,
        pipeline.MARCH_STOP_MARKER_FILENAME,
    )
    live_dirs = (src, tcase, tcase / "0.1", tcase / "numerical_recovery_live")
    for live_dir in live_dirs:
        live_dir.mkdir(exist_ok=True)
        pipeline.write_divergence_condemnation(live_dir, "old numerical verdict")
        for name in marker_names[1:]:
            (live_dir / name).write_bytes(b'{"stale": true}\r\n')
    # The real writer snapshots complete dictionaries and last-time fields,
    # including nested diagnostics whose names resemble disposable live state.
    for name in ("evidence", "processor_diagnostics"):
        diagnostic = tcase / "system" / name / "receipt.bin"
        diagnostic.parent.mkdir()
        diagnostic.write_bytes(b"\x00failed-pass diagnostic\r\n\xff")
    for live_case in (src, tcase):
        event = pipeline._next_transient_recovery_event(live_case)
        for pass_number in (1, 2):
            pipeline._preserve_transient_failure_evidence(
                live_case,
                event,
                pass_number=pass_number,
                classification="numerical",
                result=SimpleNamespace(
                    command="pimpleFoam", returncode=143, timed_out=False,
                    stdout="Time = 0.1\nFloating point exception\n",
                ),
                failure=pipeline.HardSolverError("old numerical verdict"),
                start_time=0.0,
                target_end_time=0.2,
            )
            receipt = event / f"pass_{pass_number}_numerical" / marker_names[0]
            assert receipt.read_bytes() == (live_case / marker_names[0]).read_bytes()

    def recovery_bytes(case_dir):
        return {
            path.relative_to(case_dir): path.read_bytes()
            for live_case in (case_dir, case_dir / "transient")
            for path in (live_case / pipeline.URANS_NUMERICAL_RECOVERY_DIR).rglob("*")
            if path.is_file()
        }

    original_recovery = recovery_bytes(src)
    dst = tmp_path / "new_job" / "cases" / "c0p1_u25_a15"

    source = stage_continuation_case(src, dst)

    assert source.transient_subdir == "transient"
    assert source.transient_start == 0.0
    assert source.resume_from == pytest.approx(0.1)
    # Restartable state copied: latestTime fields, mesh, controlDict, history.
    assert (dst / "transient" / "0.1" / "U").read_text() == "saved U at 0.1"
    assert (dst / "transient" / "constant" / "polyMesh" / "points").is_file()
    assert (dst / "transient" / "system" / "controlDict").is_file()
    assert (dst / "transient" / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat").is_file()
    assert read_transient_start_marker(dst / "transient") == 0.0
    assert (dst / "transient" / pipeline.URANS_FULL_OBSERVATION_MARKER).read_text() == observation_state
    assert recovery_bytes(dst) == original_recovery
    for rel in original_recovery:
        assert not os.path.samefile(src / rel, dst / rel), (
            f"{rel} is immutable failed-pass evidence and must be a real copy"
        )
    # Bulk field data hardlinks (same volume); mutable files are REAL copies.
    src_u = src / "transient" / "0.1" / "U"
    dst_u = dst / "transient" / "0.1" / "U"
    assert os.stat(src_u).st_ino == os.stat(dst_u).st_ino
    for rel in ("system/controlDict", "postProcessing/forceCoeffs1/0/coefficient.dat"):
        assert (
            os.stat(src / "transient" / rel).st_ino != os.stat(dst / "transient" / rel).st_ino
        ), f"{rel} must be a real copy (rewritten in place by the resumed run)"
    # Derived live media/evidence, VTK, stale decompositions and live markers
    # never travel with a continuation. Historical receipts above do survive.
    assert not (dst / "evidence").exists()
    assert not (dst / "images").exists()
    assert not (dst / "transient" / "VTK").exists()
    assert not (dst / "transient" / "processor0").exists()
    for live_dir in live_dirs:
        for name in marker_names:
            assert not (dst / live_dir.relative_to(src) / name).exists()
            assert (live_dir / name).is_file(), "staging must not disarm the source"
    # Fresh live verdicts and in-place solver writes cannot change either
    # generation's preserved receipts, dictionaries, coefficients or fields.
    for name in marker_names:
        (dst / "transient" / name).write_text('{"reason":"fresh attempt"}\n')
    for rel in ("system/controlDict", "postProcessing/forceCoeffs1/0/coefficient.dat"):
        source_file = tcase / rel
        original = source_file.read_bytes()
        with (dst / "transient" / rel).open("ab") as resumed:
            resumed.write(b"\n// resumed attempt\n")
        assert source_file.read_bytes() == original
    assert recovery_bytes(src) == original_recovery
    assert recovery_bytes(dst) == original_recovery


def test_archived_continuation_restores_recovery_provenance_and_exact_solver_clock(tmp_path):
    src = tmp_path / "source" / "cases" / "saved"
    tcase = _make_saved_case(src)
    _write_source_job_metadata(src, engine_identity=OPENCFD_2606_IDENTITY,
        quality_warnings=[pipeline.URANS_BUDGET_STOP_MARKER], continuation_transient_subdir="transient")
    log_bytes = (
        b"Exec : pimpleFoam\nCreate mesh for time = 0\n"
        b"Time = 0.05\nExecutionTime = 20 s  ClockTime = 100 s\n"
        b"Time = 0.1\nExecutionTime = 40 s  ClockTime = 200 s\n"
    )
    (tcase / "log.pimpleFoam").write_bytes(log_bytes)
    event = tcase / pipeline.URANS_NUMERICAL_RECOVERY_DIR / "v2" / "event_001" / "pass_1_numerical"
    event.mkdir(parents=True)
    event_bytes = b'{"classification":"numerical","startTime":0}\n'
    (event / "failure.json").write_bytes(event_bytes)
    outcome = CaseOutcome(spec=SPEC, reynolds=166666, engine=get_settings().engine_runtime_identity())
    pipeline._archive_case_evidence(src, tcase, outcome)
    archive = src / "evidence" / "engine_evidence.tar.zst"
    protected = _sha256(archive)
    shutil.rmtree(tcase)
    dst = tmp_path / "restored"
    staged = stage_continuation_case(src, dst, aoa_deg=SPEC.aoa_deg,
                                     expected_engine=OPENCFD_2606_IDENTITY)
    assert staged.budget_stopped
    restored = dst / staged.transient_subdir
    assert (restored / "log.pimpleFoam").read_bytes() == log_bytes
    assert (restored / event.relative_to(tcase) / "failure.json").read_bytes() == event_bytes
    resume = TransientResume(staged.transient_start, staged.resume_from,
                             transient_subdir=staged.transient_subdir)
    paths = pipeline._transient_coeff_selection(restored, resume.transient_start)
    assert pipeline._saved_transient_solve_cost(restored, resume, paths) == (0.0, 0.1, 200.0)
    assert _sha256(archive) == protected


@pytest.mark.parametrize("trajectory", ["../transient", "transient/../../other", "/tmp/transient"])
def test_archived_continuation_clock_cannot_escape_selected_trajectory(tmp_path, trajectory):
    with pytest.raises(ContinuationPermanentError, match="unsafe transient trajectory"):
        pipeline._materialize_archived_continuation_case(
            tmp_path / "archive", tmp_path / "staged", trajectory,
        )
    assert not (tmp_path / "staged").exists()


@pytest.mark.parametrize("missing_controls", [False, True])
def test_staged_numerical_recovery_keeps_recorded_active_rung(tmp_path, missing_controls):
    src = tmp_path / "source" / "cases" / "saved"
    original = _make_saved_case(src)
    recovery = original / pipeline.URANS_NUMERICAL_RECOVERY_DIR / "v2" / "event_001"
    recovery.mkdir(parents=True)
    (recovery / "failure.json").write_text('{"classification":"numerical"}\n')
    schemes = "FoamFile { object fvSchemes; }\ndivSchemes { div(phi,U) Gauss upwind; }\n"
    solution = "FoamFile { object fvSolution; }\nPIMPLE { nOuterCorrectors 4; nCorrectors 3; }\n"
    (original / "system" / "fvSchemes").write_text(schemes)
    (original / "system" / "fvSolution").write_text(solution)
    # This older impulse ceiling must not overwrite the later recorded rung.
    (original / pipeline.URANS_IMPULSE_RECOVERY_MARKER).write_text(
        '{"max_courant":0.5,"max_delta_t":0.001}\n'
    )
    control = "application pimpleFoam;\nmaxCo 0.2;\nmaxDeltaT 1e-6;\n"
    if missing_controls:
        control = "application pimpleFoam;\n"
    (original / "system" / "controlDict").write_text(control)
    solver = SolverParams(force_transient=True, urans_fidelity="full", urans_min_periods=7,
        transient_max_courant=4.0, transient_discard_fraction=0.0, transient_auto_refine=False, write_images=[])
    _write_source_job_metadata(src, engine_identity=OPENCFD_2606_IDENTITY, solver=solver,
                              continuation_transient_subdir="transient")
    protected = {p.relative_to(src): _sha256(p) for p in src.rglob("*") if p.is_file()}
    dst = tmp_path / "continued"
    staged = stage_continuation_case(src, dst, aoa_deg=SPEC.aoa_deg, expected_engine=OPENCFD_2606_IDENTITY)
    calls = []

    class Solver:
        def solver(self, case_dir, *args, **kwargs):
            calls.append(case_dir)
            assert (case_dir / "system" / "fvSchemes").read_text() == schemes
            assert (case_dir / "system" / "fvSolution").read_text() == solution
            active = (case_dir / "system" / "controlDict").read_text()
            assert float(pipeline._continuation_control_entry(active, "maxCo")) == 0.2
            assert float(pipeline._continuation_control_entry(active, "maxDeltaT")) <= 1e-6
            assert float(pipeline._continuation_control_entry(active, "deltaT")) <= 1e-6
            _write_time_dir(case_dir, "0.12")
            coeff = case_dir / "postProcessing" / "forceCoeffs1" / "0.1" / "coefficient.dat"
            coeff.parent.mkdir(parents=True)
            coeff.write_text(_coeff_rows(0.1005, 0.12, dt=0.0005))
            return RunResult("pimpleFoam", 124, "Time = 0.12\n", timed_out=True)

    def run():
        return pipeline._run_transient(
            dst, None, MeshParams(), SPEC, FLUID, RoughnessParams(), solver, Solver(), 1, 43200,
            resume=TransientResume(staged.transient_start, staged.resume_from,
                                   transient_subdir=staged.transient_subdir),
        )

    if missing_controls:
        with pytest.raises(InfrastructureError, match="recorded controls"):
            run()
        assert not calls
    else:
        result = run()
        assert len(calls) == 1 and not result.quality.ok
    assert {p.relative_to(src): _sha256(p) for p in src.rglob("*") if p.is_file()} == protected


def test_continuation_uses_bounded_case_metadata_when_batch_result_is_oversized(
    tmp_path,
):
    settings = get_settings().model_copy(update={"data_dir": tmp_path / "data"})
    store = JobStore(settings)
    job_id = "b" * 32
    case_slug = "c0p1_u25_a15"
    src = store.case_dir(job_id, case_slug)
    _make_saved_case(src)
    _write_source_job_metadata(src, engine_identity=OPENCFD_2606_IDENTITY)
    store.write_result(
        JobResult(
            job_id=job_id,
            state=JobState.completed,
            requested_engine=OPENCFD_2606_IDENTITY,
            polars=[
                Polar(
                    speed=SPEC.speed,
                    chord=SPEC.chord,
                    reynolds=SPEC.speed * SPEC.chord / FLUID.kinematic_viscosity,
                    attempts=[
                        PolarPoint(
                            case_slug=case_slug,
                            aoa_deg=SPEC.aoa_deg,
                            fidelity="urans_precalc",
                        )
                    ],
                )
            ],
        )
    )
    # Simulate the production aggregate growing beyond the metadata safety
    # cap. The exact per-case sidecar remains small and authoritative.
    with (store.job_dir(job_id) / "result.json").open("r+b") as oversized:
        oversized.truncate(64 * 1024**2 + 1)

    dst = store.case_dir("c" * 32, case_slug)
    source = stage_continuation_case(
        src,
        dst,
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "U").is_file()


def test_stage_continuation_requires_exact_same_engine_before_live_copy(tmp_path):
    src = tmp_path / "jobs" / ("1" * 32) / "cases" / "same-engine"
    _make_saved_case(src)
    _write_source_job_metadata(
        src,
        engine_identity=OPENCFD_2606_IDENTITY,
    )

    compatible = tmp_path / "jobs" / ("2" * 32) / "cases" / "compatible"
    source = stage_continuation_case(
        src,
        compatible,
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    assert source.resume_from == pytest.approx(0.1)
    assert (compatible / "transient" / "0.1" / "U").is_file()

    incompatible = tmp_path / "jobs" / ("3" * 32) / "cases" / "incompatible"
    with pytest.raises(
        ContinuationPermanentError,
        match="cross-engine field/history merging is forbidden",
    ):
        stage_continuation_case(
            src,
            incompatible,
            aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2406_IDENTITY,
        )
    assert not incompatible.exists()


def test_historical_missing_identity_is_pinned_to_opencfd_2406(tmp_path):
    src = tmp_path / "jobs" / ("4" * 32) / "cases" / "legacy"
    _make_saved_case(src)
    _write_source_job_metadata(
        src,
        engine_identity=None,
        include_identity=False,
    )

    compatible = tmp_path / "jobs" / ("5" * 32) / "cases" / "compatible"
    source = stage_continuation_case(
        src,
        compatible,
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2406_IDENTITY,
    )
    assert source.resume_from == pytest.approx(0.1)

    incompatible = tmp_path / "jobs" / ("6" * 32) / "cases" / "incompatible"
    with pytest.raises(
        ContinuationPermanentError,
        match="source job uses openfoam:opencfd:2406",
    ):
        stage_continuation_case(
            src,
            incompatible,
            aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2606_IDENTITY,
        )
    assert not incompatible.exists()


def test_live_continuation_requires_exact_source_result_aoa(tmp_path):
    src = tmp_path / "jobs" / ("f" * 32) / "cases" / "wrong-point"
    _make_saved_case(src)
    _write_source_job_metadata(
        src,
        engine_identity=OPENCFD_2606_IDENTITY,
        aoa_deg=SPEC.aoa_deg - 1.0,
    )
    dst = tmp_path / "jobs" / ("0" * 32) / "cases" / "wrong-point"

    with pytest.raises(
        ContinuationPermanentError,
        match="has no point at exact AoA",
    ):
        stage_continuation_case(
            src,
            dst,
            aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2606_IDENTITY,
        )
    assert not dst.exists()


@pytest.mark.parametrize("archive_kind", ["legacy", "canonical"])
def test_stage_continuation_restores_stripped_case_from_verified_local_archive(
    tmp_path,
    archive_kind,
):
    src = tmp_path / "src_job" / "cases" / "archived"
    _make_saved_case(src)
    _build_continuation_evidence(src, archive_kind=archive_kind)
    assert not (src / "transient").exists()
    assert not (src / "evidence" / "openfoam").exists()

    dst = tmp_path / "new_job" / "cases" / "archived"
    source = stage_continuation_case(src, dst, settings=get_settings())

    assert source.transient_subdir == "transient"
    assert source.transient_start == 0.0
    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "system" / "controlDict").is_file()
    assert (dst / "transient" / "constant" / "polyMesh" / "points").is_file()
    assert (dst / "transient" / "0.1" / "U").read_text() == "saved U at 0.1"
    assert (
        dst
        / "transient"
        / "postProcessing"
        / "forceCoeffs1"
        / "0"
        / "coefficient.dat"
    ).is_file()
    # The immutable source bundle is not copied into the new mutable case.
    assert not (dst / "evidence").exists()


@pytest.mark.parametrize("drift", [None, "bytes", "signature", "missing-manifest", "other-execution"])
def test_registered_continuation_consumes_only_this_jobs_verified_copy(tmp_path, drift):
    settings = get_settings().model_copy(update={"data_dir": tmp_path})
    src = tmp_path / "jobs" / ("7" * 32) / "cases" / "modern"
    _make_saved_case(src)
    archive, _ = _build_continuation_evidence(
        src, archive_kind="canonical", engine_identity=OPENCFD_2606_IDENTITY,
    )
    _write_source_job_metadata(src, engine_identity=OPENCFD_2606_IDENTITY)
    result_path = src.parents[1] / "result.json"
    result = json.loads(result_path.read_bytes())
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    result["polars"][0]["attempts"][0]["evidence_artifacts"] = [{
        "kind": "engine_bundle",
        "path": archive.relative_to(src).as_posix(),
        "sha256": "0" * 64 if drift == "signature" else digest,
        "byte_size": archive.stat().st_size,
    }]
    result_path.write_text(json.dumps(result), encoding="utf-8")
    execution = "44a27580-03aa-41e6-b755-b49ad705c694"
    child = "9810c4e0-fd1f-48c6-803f-63bc1fcfe68b" if drift == "other-execution" else execution
    staged = tmp_path / ".continuation-inputs" / child / EVIDENCE_ARCHIVE_NAME
    staged.parent.mkdir(parents=True)
    archive.rename(staged)
    manifest = src / "evidence" / "evidence_manifest.json"
    if drift == "missing-manifest":
        manifest.unlink()
    if drift == "bytes":
        staged.write_bytes(b"!" + staged.read_bytes()[1:])
    before = {path.name: path.read_bytes() for path in archive.parent.iterdir() if path.is_file()}
    dst = tmp_path / "jobs" / execution / "cases" / "modern"

    def resume():
        with evidence_runtime.staged_continuation_input(settings, execution) as staged_archive:
            return stage_continuation_case(
                src, dst, settings=settings, aoa_deg=SPEC.aoa_deg,
                staged_archive=staged_archive, expected_engine=OPENCFD_2606_IDENTITY,
            )

    if drift:
        with pytest.raises(OpenFOAMError):
            resume()
        assert not dst.exists()
    else:
        assert resume().resume_from == pytest.approx(0.1)
        assert (dst / "transient" / "0.1" / "U").read_text() == "saved U at 0.1"
    assert staged.exists() == (drift == "other-execution")
    assert before == {path.name: path.read_bytes() for path in archive.parent.iterdir() if path.is_file()}
    assert not archive.exists()


def test_modern_archive_requires_matching_source_engine_and_exact_aoa(tmp_path):
    src = tmp_path / "jobs" / ("7" * 32) / "cases" / "modern"
    _make_saved_case(src)
    _build_continuation_evidence(
        src,
        archive_kind="canonical",
        aoa_deg=SPEC.aoa_deg,
        engine_identity=OPENCFD_2606_IDENTITY,
    )
    _write_source_job_metadata(
        src,
        engine_identity=OPENCFD_2606_IDENTITY,
    )

    dst = tmp_path / "jobs" / ("8" * 32) / "cases" / "modern"
    source = stage_continuation_case(
        src,
        dst,
        settings=get_settings(),
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "p").is_file()

    wrong_aoa_src = tmp_path / "jobs" / ("9" * 32) / "cases" / "wrong-aoa"
    _make_saved_case(wrong_aoa_src)
    _build_continuation_evidence(
        wrong_aoa_src,
        archive_kind="canonical",
        aoa_deg=SPEC.aoa_deg - 1.0,
        engine_identity=OPENCFD_2606_IDENTITY,
    )
    _write_source_job_metadata(
        wrong_aoa_src,
        engine_identity=OPENCFD_2606_IDENTITY,
    )
    wrong_aoa_dst = tmp_path / "jobs" / ("a" * 32) / "cases" / "wrong-aoa"
    with pytest.raises(
        ContinuationPermanentError,
        match="manifest AoA does not match",
    ):
        stage_continuation_case(
            wrong_aoa_src,
            wrong_aoa_dst,
            settings=get_settings(),
            aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2606_IDENTITY,
        )
    assert not wrong_aoa_dst.exists()


def test_continuation_engine_guard_compares_logical_identity_not_build_fingerprint(
    tmp_path,
):
    source_runtime = EngineRuntimeIdentity(
        **OPENCFD_2606_IDENTITY.model_dump(),
        build_id="source-build",
        application_source_sha256="a" * 64,
    )
    archive_runtime = EngineRuntimeIdentity(
        **OPENCFD_2606_IDENTITY.model_dump(),
        build_id="archive-build",
        application_source_sha256="b" * 64,
    )
    src = tmp_path / "jobs" / ("a1" * 16) / "cases" / "runtime-builds"
    _make_saved_case(src)
    _build_continuation_evidence(
        src,
        archive_kind="canonical",
        engine_identity=archive_runtime,
    )
    _write_source_job_metadata(
        src,
        engine_identity=source_runtime,
    )
    dst = tmp_path / "jobs" / ("a2" * 16) / "cases" / "runtime-builds"

    source = stage_continuation_case(
        src,
        dst,
        settings=get_settings(),
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )

    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "U").is_file()


def test_archive_engine_must_match_source_job_before_history_materialization(
    tmp_path,
):
    src = tmp_path / "jobs" / ("b" * 32) / "cases" / "mismatched-archive"
    _make_saved_case(src)
    _build_continuation_evidence(
        src,
        archive_kind="canonical",
        engine_identity=OPENCFD_2406_IDENTITY,
    )
    _write_source_job_metadata(
        src,
        engine_identity=OPENCFD_2606_IDENTITY,
    )
    dst = tmp_path / "jobs" / ("c" * 32) / "cases" / "mismatched-archive"

    with pytest.raises(
        ContinuationPermanentError,
        match="manifest engine disagrees with source job",
    ):
        stage_continuation_case(
            src,
            dst,
            settings=get_settings(),
            aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2606_IDENTITY,
        )
    assert not dst.exists()


def test_stage_continuation_restores_stripped_case_from_pinned_remote_archive(
    tmp_path,
    monkeypatch,
):
    src = tmp_path / "src_job" / "cases" / "remote"
    _make_saved_case(src)
    local_archive, archive_record = _build_continuation_evidence(
        src,
        archive_kind="remote",
    )
    assert archive_record is not None
    remote_archive = tmp_path / "remote-object.tar.zst"
    shutil.copy2(local_archive, remote_archive)
    # A stale/corrupt local archive must not outrank the exact pinned
    # generation. The pointer anchors local identity and forces remote fallback.
    local_archive.write_bytes(b"stale local bytes")
    pointer = RemoteEvidencePointer(
        bucket="test-bucket",
        object_key=f"solver-evidence/v1/{archive_record.stored_sha256}.tar.zst",
        generation=7,
        stored_sha256=archive_record.stored_sha256,
        stored_size=archive_record.stored_size,
        tar_sha256=archive_record.tar_sha256,
        tar_size=archive_record.tar_size,
        crc32c=base64.b64encode(b"\0\0\0\0").decode("ascii"),
        zstd_level=archive_record.zstd_level,
        created_at="2026-07-16T00:00:00+00:00",
    )
    (src / "evidence" / EVIDENCE_POINTER_NAME).write_text(
        json.dumps(pointer.to_dict()),
        encoding="utf-8",
    )

    class FakeRemoteStore:
        used = False

        @contextmanager
        def archive_source(self, requested):
            assert requested == pointer
            self.used = True
            yield remote_archive

    fake_store = FakeRemoteStore()
    monkeypatch.setattr(
        "airfoilfoam.evidence_runtime.evidence_object_store",
        lambda _settings: fake_store,
    )

    dst = tmp_path / "new_job" / "cases" / "remote"
    source = stage_continuation_case(src, dst, settings=get_settings())

    assert fake_store.used
    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "p").is_file()
    assert (
        dst
        / "transient"
        / "postProcessing"
        / "forceCoeffs1"
        / "0"
        / "coefficient.dat"
    ).is_file()


def test_legacy_local_archive_remains_valid_with_unavailable_migration_pointer(
    tmp_path,
    monkeypatch,
):
    src = tmp_path / "jobs" / ("d" * 32) / "cases" / "legacy-pointer"
    _make_saved_case(src)
    _build_continuation_evidence(
        src,
        archive_kind="legacy",
        engine_identity=OPENCFD_2406_IDENTITY,
    )
    pointer = RemoteEvidencePointer(
        bucket="unavailable-bucket",
        object_key="solver-evidence/v1/sha256/00/" + ("0" * 64) + ".tar.zst",
        generation=1,
        stored_sha256="0" * 64,
        stored_size=1,
        tar_sha256="1" * 64,
        tar_size=1024,
        crc32c=base64.b64encode(b"\0\0\0\0").decode("ascii"),
        zstd_level=10,
        created_at="2026-07-16T00:00:00+00:00",
    )
    (src / "evidence" / EVIDENCE_POINTER_NAME).write_text(
        json.dumps(pointer.to_dict()),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "airfoilfoam.evidence_runtime.evidence_object_store",
        lambda _settings: None,
    )

    dst = tmp_path / "jobs" / ("e" * 32) / "cases" / "legacy-pointer"
    source = stage_continuation_case(
        src,
        dst,
        settings=get_settings(),
        aoa_deg=SPEC.aoa_deg,
    )

    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "U").is_file()


def test_stage_continuation_uses_exact_warm_march_evidence_artifact_by_aoa(
    tmp_path,
):
    job_root = tmp_path / "data" / "jobs" / ("b" * 32)
    src = job_root / "cases" / "polar"
    src.mkdir(parents=True)

    target_build = tmp_path / "target-build"
    _make_saved_case(target_build, latest="0.1")
    target_archive, _ = _build_continuation_evidence(
        target_build,
        archive_kind="legacy",
        aoa_deg=15.0,
    )
    target_evidence = src / "a3" / "evidence"
    target_evidence.parent.mkdir(parents=True)
    shutil.move(target_build / "evidence", target_evidence)

    distractor_build = tmp_path / "distractor-build"
    _make_saved_case(distractor_build, latest="0.2")
    distractor_archive, _ = _build_continuation_evidence(
        distractor_build,
        archive_kind="canonical",
        aoa_deg=14.0,
    )
    distractor_evidence = src / "a2" / "evidence"
    distractor_evidence.parent.mkdir(parents=True)
    shutil.move(distractor_build / "evidence", distractor_evidence)

    def point(
        aoa: float,
        evidence_base: str,
        archive: Path,
        kind: str,
    ) -> dict:
        return {
            "case_slug": "polar",
            "aoa_deg": aoa,
            "evidence_artifacts": [
                {
                    "kind": kind,
                    "path": f"{evidence_base}/{archive.name}",
                    "sha256": _sha256(archive),
                    "byte_size": archive.stat().st_size,
                    "metadata": {"evidenceBase": evidence_base},
                }
            ],
        }

    (job_root / "result.json").write_text(
        json.dumps(
            {
                "polars": [
                    {
                        "points": [],
                        "attempts": [
                            point(
                                14.0,
                                "a2/evidence",
                                distractor_evidence / distractor_archive.name,
                                "engine_bundle",
                            ),
                            point(
                                15.0,
                                "a3/evidence",
                                target_evidence / target_archive.name,
                                "openfoam_bundle",
                            ),
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    dst = tmp_path / "new-job" / "cases" / "continued"
    source = stage_continuation_case(
        src,
        dst,
        settings=get_settings(),
        aoa_deg=15.0,
    )

    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "U").is_file()
    assert not (dst / "transient" / "0.2").exists()


@pytest.mark.parametrize(
    ("metadata_key", "invalid_value", "message"),
    [
        ("sha256", "not-a-digest", "invalid evidence archive SHA-256"),
        ("byte_size", -1, "invalid evidence archive byte size"),
    ],
)
def test_stage_continuation_rejects_malformed_recorded_archive_identity(
    tmp_path,
    metadata_key,
    invalid_value,
    message,
):
    job_root = tmp_path / "data" / "jobs" / ("c1" * 16)
    src = job_root / "cases" / "polar"
    src.mkdir(parents=True)
    result = {
        "polars": [
            {
                "points": [],
                "attempts": [
                    {
                        "case_slug": "polar",
                        "aoa_deg": SPEC.aoa_deg,
                        "evidence_artifacts": [
                            {
                                "kind": "engine_bundle",
                                "path": "evidence/engine_evidence.tar.zst",
                                metadata_key: invalid_value,
                            }
                        ],
                    }
                ],
            }
        ]
    }
    (job_root / "result.json").write_text(json.dumps(result), encoding="utf-8")

    with pytest.raises(ContinuationPermanentError, match=message):
        stage_continuation_case(
            src,
            tmp_path / "new-job" / "cases" / "continued",
            settings=get_settings(),
            aoa_deg=SPEC.aoa_deg,
        )


def test_stage_continuation_falls_through_restart_invalid_archive_to_legacy(
    tmp_path,
):
    bad = tmp_path / "bad-build"
    _make_saved_case(bad)
    (bad / "transient" / "0.1" / "U").unlink()
    bad_archive, _ = _build_continuation_evidence(
        bad,
        archive_kind="canonical",
    )

    good = tmp_path / "good-build"
    _make_saved_case(good)
    good_archive, _ = _build_continuation_evidence(
        good,
        archive_kind="legacy",
    )

    src = tmp_path / "src-job" / "cases" / "fallback"
    evidence = src / "evidence"
    evidence.mkdir(parents=True)
    shutil.copy2(bad_archive, evidence / EVIDENCE_ARCHIVE_NAME)
    shutil.copy2(good_archive, evidence / "openfoam_evidence.tar.gz")

    dst = tmp_path / "new-job" / "cases" / "fallback"
    source = stage_continuation_case(src, dst, settings=get_settings())

    assert source.resume_from == pytest.approx(0.1)
    assert (dst / "transient" / "0.1" / "U").is_file()


def test_archived_init_seeded_trajectory_infers_positive_transient_start(tmp_path):
    src = tmp_path / "src-job" / "cases" / "init-seeded"
    tcase = _make_saved_case(
        src,
        with_marker=False,
        with_init_log=True,
        latest="600.05",
    )
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "600" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    coeff.write_text(_coeff_rows(600.001, 600.05))
    _build_continuation_evidence(src, archive_kind="canonical")

    dst = tmp_path / "new-job" / "cases" / "init-seeded"
    source = stage_continuation_case(src, dst, settings=get_settings())

    assert source.transient_start == pytest.approx(600.0)
    assert source.resume_from == pytest.approx(600.05)
    assert read_transient_start_marker(dst / "transient") == pytest.approx(600.0)


def test_archived_continuation_preserves_exact_transient_start_marker(tmp_path):
    """MUST-CATCH: the immutable archive owns the exact coefficient-history
    boundary.  Inferring it after restore can silently merge an in-case steady
    initialization segment into the continued transient.
    """

    src = tmp_path / "src-job" / "cases" / "exact-marker"
    tcase = _make_saved_case(src)
    write_transient_start_marker(tcase, 0.012345)
    observation_state = '{"requested_chunk_s": 0.02}\n'
    (tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).write_text(observation_state)
    early_stop_bytes = (
        '{"period_s": 0.02, "retain_from": 0.25, "reason": "certified"}\n'
    )
    (tcase / pipeline.URANS_EARLY_STOP_MARKER).write_text(early_stop_bytes)
    failed_pass = (
        tcase
        / pipeline.URANS_NUMERICAL_RECOVERY_DIR
        / "v2"
        / "event_001"
        / "pass_1_numerical"
    )
    failed_pass.mkdir(parents=True)
    (failed_pass / "failure.json").write_text(
        '{"classification":"numerical","uransRecoveryVersion":2}\n'
    )
    (failed_pass / "log.pimpleFoam").write_text("first pass divergence\n")
    recovery_checkpoint = tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR
    (recovery_checkpoint / "latest_time").mkdir(parents=True)
    (recovery_checkpoint / "checkpoint.json").write_text(
        '{"uransRecoveryVersion":2,"latestTime":"0"}\n'
    )
    (recovery_checkpoint / "latest_time" / "U").write_text("safe U")
    init_coeff = (
        tcase
        / pipeline.STEADY_INITIALIZATION_EVIDENCE_DIR
        / "postProcessing"
        / "forceCoeffs1"
        / "0"
        / "coefficient.dat"
    )
    init_coeff.parent.mkdir(parents=True)
    init_coeff.write_text(_coeff_rows(1.0, 20.0))
    outcome = CaseOutcome(spec=SPEC, reynolds=166_666, unsteady=True)
    pipeline._archive_case_evidence(src, tcase, outcome)
    manifest = json.loads(
        (src / "evidence" / "evidence_manifest.json").read_text()
    )
    entries = {entry["path"]: entry["role"] for entry in manifest["files"]}
    assert (
        entries["openfoam/transient/transient_start.json"]
        == "continuation_state"
    )
    assert entries["openfoam/transient/urans_full_observation.json"] == "continuation_state"
    assert (
        entries["openfoam/transient/urans_early_stop.json"]
        == "quality_evidence"
    )
    assert entries[
        "openfoam/transient/numerical_recovery/v2/event_001/"
        "pass_1_numerical/failure.json"
    ] == "dictionary"
    assert entries[
        "openfoam/transient/numerical_recovery/v2/event_001/"
        "pass_1_numerical/log.pimpleFoam"
    ] == "log"
    assert entries[
        "openfoam/transient/recovery_checkpoint/checkpoint.json"
    ] == "dictionary"
    assert entries[
        "openfoam/transient/recovery_checkpoint/latest_time/U"
    ] == "time_directory"
    assert entries[
        "openfoam/transient/steady_initialization/postProcessing/"
        "forceCoeffs1/0/coefficient.dat"
    ] == "force_coefficients"
    marker_artifact = next(
        artifact
        for artifact in outcome.evidence_artifacts
        if artifact.path == "evidence/openfoam/transient/transient_start.json"
    )
    assert marker_artifact.kind == "dictionary"
    assert marker_artifact.role == "continuation_state"
    shutil.rmtree(tcase)
    shutil.rmtree(src / "postProcessing")

    dst = tmp_path / "new-job" / "cases" / "exact-marker"
    source = stage_continuation_case(src, dst, settings=get_settings())

    assert source.transient_start == pytest.approx(0.012345)
    assert read_transient_start_marker(dst / "transient") == pytest.approx(
        0.012345
    )
    assert (
        dst / "transient" / pipeline.URANS_EARLY_STOP_MARKER
    ).read_text() == early_stop_bytes
    assert (dst / "transient" / pipeline.URANS_FULL_OBSERVATION_MARKER).read_text() == observation_state
    restored_failure = dst / "transient" / failed_pass.relative_to(tcase)
    assert (restored_failure / "failure.json").read_text() == (
        '{"classification":"numerical","uransRecoveryVersion":2}\n'
    )
    assert (restored_failure / "log.pimpleFoam").read_text() == "first pass divergence\n"


def test_live_continuation_resumes_exact_selected_refined_trajectory(tmp_path):
    """MUST-CATCH: rejected refined FULL evidence must resume the refined
    latestTime, not the older base transient retained beside it."""

    src = tmp_path / "jobs" / ("ab" * 16) / "cases" / "selected-refined"
    base = _make_saved_case(src, latest="0.1")
    refined = src / "transient_refined"
    shutil.copytree(base, refined)
    (refined / "0.2").mkdir()
    (refined / "0.2" / "U").write_text("selected refined latest state")
    (refined / "0.2" / "p").write_text("selected refined pressure state")
    write_transient_start_marker(refined, 0.012345)
    _write_source_job_metadata(
        src,
        engine_identity=OPENCFD_2606_IDENTITY,
        quality_warnings=[
            f"URANS {pipeline.URANS_CONTINUATION_REQUIRED_MARKER}"
        ],
        continuation_transient_subdir="transient_refined",
    )

    dst = tmp_path / "continued-selected-refined"
    source = stage_continuation_case(
        src,
        dst,
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )

    assert source.transient_subdir == "transient_refined"
    assert source.source_refined
    assert source.resume_from == pytest.approx(0.2)
    assert source.transient_start == pytest.approx(0.012345)
    assert (dst / "transient_refined" / "0.2" / "U").read_text() == (
        "selected refined latest state"
    )


def test_refined_trajectory_archive_preserves_exact_start_marker(tmp_path):
    """Archive hydration canonicalises the selected refined child to
    ``transient`` while preserving its exact coefficient merge boundary."""

    src = tmp_path / "jobs" / ("cd" * 16) / "cases" / "archived-refined"
    base = _make_saved_case(src, latest="0.1")
    refined = src / "transient_refined"
    shutil.copytree(base, refined)
    (refined / "0.25").mkdir()
    (refined / "0.25" / "U").write_text("archived refined latest state")
    (refined / "0.25" / "p").write_text("archived refined pressure state")
    write_transient_start_marker(refined, 0.023456)
    runtime = EngineRuntimeIdentity(
        **OPENCFD_2606_IDENTITY.model_dump(),
        build_id="refined-archive-test",
        application_source_sha256="c" * 64,
    )
    outcome = CaseOutcome(
        spec=SPEC,
        reynolds=166_666,
        engine=runtime,
        unsteady=True,
        continuation_transient_subdir="transient_refined",
    )
    pipeline._archive_case_evidence(src, refined, outcome)
    _write_source_job_metadata(
        src,
        engine_identity=runtime,
        quality_warnings=[
            f"URANS {pipeline.URANS_CONTINUATION_REQUIRED_MARKER}"
        ],
        continuation_transient_subdir="transient_refined",
    )
    shutil.rmtree(src / "transient")
    shutil.rmtree(src / "transient_refined")

    dst = tmp_path / "continued-archived-refined"
    source = stage_continuation_case(
        src,
        dst,
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )

    assert source.transient_subdir == "transient"
    assert source.source_refined
    assert source.resume_from == pytest.approx(0.25)
    assert source.transient_start == pytest.approx(0.023456)
    assert read_transient_start_marker(dst / "transient") == pytest.approx(
        0.023456
    )


def test_continuation_source_carries_only_evidence_backed_corrective_tail(tmp_path):
    nonstationary = (
        tmp_path / "jobs" / ("c1" * 16) / "cases" / "nonstationary"
    )
    _make_saved_case(nonstationary)
    _write_source_job_metadata(
        nonstationary,
        engine_identity=OPENCFD_2606_IDENTITY,
        quality_warnings=[
            "URANS window not stationary (precalc established-oscillation test)"
        ],
        frame_track={"stationary": False},
    )
    nonstationary_source = stage_continuation_case(
        nonstationary,
        tmp_path / "continued-nonstationary",
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    assert nonstationary_source.corrective_tail_periods == pytest.approx(
        pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS
    )

    # An authenticated archive reducer is more precise than collapsed source
    # warnings. A damaged terminal period needs the full bounded replacement,
    # while a post-corruption clean suffix can request one period only.
    archive_corrupt_tail = stage_continuation_case(
        nonstationary,
        tmp_path / "continued-nonstationary-archive-corrupt-tail",
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
        corrective_tail_periods=3,
    )
    assert archive_corrupt_tail.corrective_tail_periods == pytest.approx(3.0)
    archive_clean_suffix = stage_continuation_case(
        nonstationary,
        tmp_path / "continued-nonstationary-archive-clean-suffix",
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
        corrective_tail_periods=1,
    )
    assert archive_clean_suffix.corrective_tail_periods == pytest.approx(1.0)

    budget_only = tmp_path / "jobs" / ("c2" * 16) / "cases" / "budget-only"
    _make_saved_case(budget_only)
    _write_source_job_metadata(
        budget_only,
        engine_identity=OPENCFD_2606_IDENTITY,
        quality_warnings=[
            "URANS integration stopped by the wall-clock budget guard"
        ],
        frame_track={"periods_retained": 3, "stationary": True},
    )
    budget_source = stage_continuation_case(
        budget_only,
        tmp_path / "continued-budget",
        aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    assert budget_source.corrective_tail_periods == pytest.approx(1.0)


def test_stage_continuation_rejects_archive_that_disagrees_with_manifest(tmp_path):
    src = tmp_path / "src_job" / "cases" / "corrupt"
    _make_saved_case(src)
    _build_continuation_evidence(src, archive_kind="canonical")
    manifest = src / "evidence" / "evidence_manifest.json"
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    payload["files"][0]["sha256"] = "0" * 64
    manifest.write_text(json.dumps(payload), encoding="utf-8")

    dst = tmp_path / "new_job" / "cases" / "corrupt"
    with pytest.raises(OpenFOAMError, match="manifest"):
        stage_continuation_case(
            src,
            dst,
            settings=get_settings(),
        )
    assert not dst.exists()
    assert not list(dst.parent.glob(f".{dst.name}.continuation-*"))


def test_stage_continuation_bounds_retained_local_manifest(
    tmp_path,
    monkeypatch,
):
    src = tmp_path / "src_job" / "cases" / "oversized-manifest"
    _make_saved_case(src)
    _build_continuation_evidence(src, archive_kind="canonical")
    monkeypatch.setattr(evidence_runtime, "MAX_EVIDENCE_MANIFEST_BYTES", 32)

    with pytest.raises(OpenFOAMError, match="manifest exceeds"):
        stage_continuation_case(
            src,
            tmp_path / "new_job" / "cases" / "oversized-manifest",
            settings=get_settings(),
        )


def test_stage_continuation_missing_or_unrestartable_sources_fail_honestly(tmp_path):
    dst = tmp_path / "dst"

    with pytest.raises(OpenFOAMError, match="not found"):
        stage_continuation_case(tmp_path / "gone" / "cases" / "x", dst)

    empty = tmp_path / "empty_case"
    empty.mkdir()
    with pytest.raises(OpenFOAMError, match="no transient directory"):
        stage_continuation_case(empty, dst)

    no_times = tmp_path / "no_times"
    (no_times / "transient" / "system").mkdir(parents=True)
    with pytest.raises(OpenFOAMError, match="no time directories"):
        stage_continuation_case(no_times, dst)

    no_fields = tmp_path / "no_fields"
    (no_fields / "transient" / "0.2").mkdir(parents=True)
    with pytest.raises(OpenFOAMError, match="missing fields U, p"):
        stage_continuation_case(no_fields, dst)

    no_mesh = tmp_path / "no_mesh"
    _make_saved_case(no_mesh)
    (no_mesh / "transient" / "constant" / "polyMesh" / "points").unlink()
    with pytest.raises(OpenFOAMError, match="mesh is missing"):
        stage_continuation_case(no_mesh, dst)

    no_control = tmp_path / "no_control"
    _make_saved_case(no_control)
    (no_control / "transient" / "system" / "controlDict").unlink()
    with pytest.raises(OpenFOAMError, match="no system/controlDict"):
        stage_continuation_case(no_control, dst)


@pytest.mark.parametrize(
    "missing_dictionary",
    ["transportProperties", "turbulenceProperties"],
)
def test_opencfd_continuation_requires_both_constant_dictionaries_before_solver_launch(
    tmp_path,
    missing_dictionary,
):
    source = (
        tmp_path
        / "jobs"
        / ("d4" * 16)
        / "cases"
        / f"missing-{missing_dictionary}"
    )
    _make_saved_case(source)
    _write_source_job_metadata(
        source,
        engine_identity=OPENCFD_2606_IDENTITY,
    )
    (source / "transient" / "constant" / missing_dictionary).unlink()

    with pytest.raises(
        OpenFOAMError,
        match=rf"missing required constant dictionaries {missing_dictionary}",
    ):
        stage_continuation_case(
            source,
            tmp_path / "never-launched",
            expected_engine=OPENCFD_2606_IDENTITY,
        )


@pytest.mark.parametrize("family", ["rhoSimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"])
@pytest.mark.parametrize("storage", ["live", "canonical", "legacy"])
@pytest.mark.parametrize("compressed", [False, True])
def test_compressible_continuation_preserves_original_restart_inputs(
    tmp_path, naca0012_selig_text, family, storage, compressed,
):
    src = tmp_path / "source" / "cases" / "saved"
    original = _make_compressible_saved_case(src, naca0012_selig_text, family=family)
    transient = src / "transient"
    control = transient / "system" / "controlDict"
    expected_application = "rhoCentralFoam" if family == "rhoCentralFoam" else "rhoPimpleFoam"
    assert re.search(rf"(?m)^application\s+{expected_application};", control.read_text())
    assert float(re.search(r"maxDeltaT\s+([^;]+);", control.read_text()).group(1)) == pytest.approx(1e-5)
    assert float(re.search(r"writeInterval\s+([^;]+);", control.read_text()).group(1)) == pytest.approx(0.001)
    assert original.solver.force_transient is (family != "rhoSimpleFoam")
    assert original.solver.transient_fallback is True
    control.write_text("/* application pimpleFoam; an ignored comment */\n" + control.read_text())
    if compressed:
        for path in (transient / "0.1").iterdir():
            path.with_name(path.name + ".gz").write_bytes(gzip.compress(path.read_bytes()))
            path.unlink()
    protected = {
        path.relative_to(transient): _sha256(path)
        for folder in ("system", "constant", "0", "0.1", "postProcessing")
        for path in (transient / folder).rglob("*") if path.is_file()
    }
    request_path = src.parent.parent / "request.json"
    request_sha = _sha256(request_path)
    archive = None
    if storage != "live":
        archive, _ = _build_continuation_evidence(
            src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY,
        )
        archive_sha = _sha256(archive)
        assert not transient.exists()

    dst = tmp_path / "destination"
    staged = stage_continuation_case(
        src, dst, settings=get_settings(), aoa_deg=SPEC.aoa_deg,
        expected_engine=OPENCFD_2606_IDENTITY,
    )

    assert staged.transient_subdir == "transient"
    assert staged.transient_start == 0.0
    assert staged.resume_from == pytest.approx(0.1)
    assert {name: _sha256(dst / "transient" / name) for name in protected} == protected
    assert _sha256(request_path) == request_sha
    assert json.loads(request_path.read_text())["solver"] == original.solver.model_dump(mode="json")
    assert not (dst / "transient" / "constant" / "transportProperties").exists()
    # Native thermodynamics initializes rho/energy; inventing those fields or
    # demanding an incompressible dictionary would reject this supported layout.
    assert not (dst / "transient" / "0.1" / "rho").exists()
    assert not (dst / "transient" / "0.1" / "e").exists()
    if archive is not None:
        assert _sha256(archive) == archive_sha
    else:
        assert {name: _sha256(transient / name) for name in protected} == protected
    assert not list(dst.parent.glob(f".{dst.name}.continuation-*"))


@pytest.mark.parametrize("storage", ["live", "canonical"])
@pytest.mark.parametrize("missing", [
    "constant/thermophysicalProperties", "constant/turbulenceProperties",
    "system/controlDict", "system/fvSchemes", "system/fvSolution",
    *(f"0.1/{field}" for field in ("U", "p", "T", "k", "omega", "nut", "alphat")),
    *(f"constant/polyMesh/{name}" for name in ("points", "faces", "owner", "neighbour", "boundary")),
])
def test_compressible_continuation_rejects_missing_original_restart_inputs(
    tmp_path, naca0012_selig_text, storage, missing,
):
    src = tmp_path / "source" / "cases" / "incomplete"
    _make_compressible_saved_case(src, naca0012_selig_text)
    (src / "transient" / missing).unlink()
    # An incompressible property file must never fill a missing gas dictionary.
    (src / "transient" / "constant" / "transportProperties").write_text("wrong case properties")
    archive = None
    if storage == "canonical":
        archive, _ = _build_continuation_evidence(
            src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY,
        )
        archive_sha = _sha256(archive)
    dst = tmp_path / "preserved-destination"
    dst.mkdir()
    (dst / "keep").write_text("prior valuable state")

    if missing.startswith("0.1/"):
        message = rf"missing or incomplete fields {re.escape(Path(missing).name)};"
    elif missing == "system/controlDict":
        message = "no system/controlDict"
    elif missing.startswith("system/"):
        message = rf"missing required system dictionaries {re.escape(Path(missing).name)};"
    elif missing.startswith("constant/polyMesh/"):
        message = "mesh is missing"
    else:
        message = rf"missing required constant dictionaries {re.escape(Path(missing).name)};"
    with pytest.raises(ContinuationPermanentError, match=message):
        stage_continuation_case(
            src, dst, settings=get_settings(), aoa_deg=SPEC.aoa_deg,
            expected_engine=OPENCFD_2606_IDENTITY,
        )

    assert (dst / "keep").read_text() == "prior valuable state"
    assert sorted(path.name for path in dst.iterdir()) == ["keep"]
    assert not list(dst.parent.glob(f".{dst.name}.continuation-*"))
    if archive is not None:
        assert _sha256(archive) == archive_sha


@pytest.mark.parametrize("storage", ["live", "canonical"])
@pytest.mark.parametrize("damage", ["wrong-object", "truncated", "truncated-gzip"])
def test_compressible_continuation_rejects_incomplete_checkpoint_fields(
    tmp_path, naca0012_selig_text, storage, damage,
):
    src = tmp_path / "source" / "cases" / "bad-field"
    _make_compressible_saved_case(src, naca0012_selig_text)
    path = src / "transient" / "0.1" / "T"
    original = path.read_bytes()
    if damage == "wrong-object":
        path.write_bytes(re.sub(rb"\bobject\s+T;", b"object p;", original, count=1))
    elif damage == "truncated":
        path.write_bytes(original[:-30])
    else:
        path.with_name("T.gz").write_bytes(gzip.compress(original)[:-8])
        path.unlink()
    if storage == "canonical":
        _build_continuation_evidence(src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY)

    with pytest.raises(ContinuationPermanentError, match="incomplete fields T"):
        stage_continuation_case(src, tmp_path / "never-launched", expected_engine=OPENCFD_2606_IDENTITY)
    assert not (tmp_path / "never-launched").exists()


@pytest.mark.parametrize("storage", ["live", "canonical"])
@pytest.mark.parametrize("control_kind", ["pimpleFoam", "rhoSimpleFoam", "rhoCentralFoam", "comment", "nested", "duplicate"])
def test_compressible_continuation_rejects_wrong_case_solver(
    tmp_path, naca0012_selig_text, storage, control_kind,
):
    src = tmp_path / "source" / "cases" / "wrong-solver"
    _make_compressible_saved_case(src, naca0012_selig_text)
    path = src / "transient" / "system" / "controlDict"
    replacement = {
        "comment": "/* application rhoPimpleFoam; */",
        "nested": "functions { decoy { application rhoPimpleFoam; } }",
        "duplicate": "application rhoPimpleFoam;\napplication rhoPimpleFoam;",
    }.get(control_kind, f"application {control_kind};")
    path.write_text(re.sub(r"(?m)^application\s+[^;]+;", lambda _: replacement, path.read_text()))
    if storage == "canonical":
        _build_continuation_evidence(src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY)
    dst = tmp_path / "never-launched"

    with pytest.raises(ContinuationPermanentError, match="does not match source request solver rhoPimpleFoam"):
        stage_continuation_case(src, dst, aoa_deg=SPEC.aoa_deg, expected_engine=OPENCFD_2606_IDENTITY)
    assert not dst.exists()


@pytest.mark.parametrize("storage", ["live", "canonical"])
@pytest.mark.parametrize("intent", ["missing", "null", "unknown"])
def test_continuation_never_infers_solver_intent_from_case_properties(
    tmp_path, naca0012_selig_text, storage, intent,
):
    src = tmp_path / "source" / "cases" / "missing-intent"
    _make_compressible_saved_case(src, naca0012_selig_text)
    request_path = src.parent.parent / "request.json"
    request = json.loads(request_path.read_text())
    if intent == "missing":
        del request["solver"]
    elif intent == "null":
        request["solver"] = None
    else:
        request["solver"]["flow_solver_family"] = "inventedFoam"
    request_path.write_text(json.dumps(request))
    if storage == "canonical":
        _build_continuation_evidence(src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY)

    with pytest.raises(ContinuationPermanentError, match="resolved solver"):
        stage_continuation_case(src, tmp_path / "never-launched", expected_engine=OPENCFD_2606_IDENTITY)
    assert not (tmp_path / "never-launched").exists()


@pytest.mark.parametrize("storage", ["live", "canonical"])
@pytest.mark.parametrize("key,value", [
    ("solver_family", "rhoSimpleFoam"),
    ("physical_time_history", False),
    ("time_coordinate", "steady_iterations"),
    ("compressible_energy_form", "sensibleEnthalpy"),
])
def test_compressible_continuation_rejects_changed_stage_or_energy_recipe(
    tmp_path, naca0012_selig_text, storage, key, value,
):
    src = tmp_path / "source" / "cases" / "wrong-stage"
    _make_compressible_saved_case(src, naca0012_selig_text)
    path = src / "transient" / "constant" / "numericalExecution.json"
    execution = json.loads(path.read_text())
    execution[key] = value
    path.write_text(json.dumps(execution))
    if storage == "canonical":
        _build_continuation_evidence(src, archive_kind=storage, engine_identity=OPENCFD_2606_IDENTITY)

    with pytest.raises(ContinuationPermanentError, match="saved numerical execution"):
        stage_continuation_case(src, tmp_path / "never-launched", expected_engine=OPENCFD_2606_IDENTITY)
    assert not (tmp_path / "never-launched").exists()


def test_transient_start_recovery_without_marker(tmp_path):
    # Warm-seeded transient (no in-case init log): transient owns segment 0.
    warm = tmp_path / "warm"
    _make_saved_case(warm, with_marker=False)
    src_t = warm / "transient"
    assert read_transient_start_marker(src_t) is None
    source = stage_continuation_case(warm, tmp_path / "warm_dst")
    assert source.transient_start == 0.0
    assert read_transient_start_marker(tmp_path / "warm_dst" / "transient") == 0.0

    # Init-seeded transient: pseudo-time steady segment at 0, transient at the
    # first POSITIVE segment.
    seeded = tmp_path / "seeded"
    tcase = _make_saved_case(seeded, with_marker=False, with_init_log=True, latest="600.05")
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "600" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    coeff.write_text(_coeff_rows(600.001, 600.05))
    source = stage_continuation_case(seeded, tmp_path / "seeded_dst")
    assert source.transient_start == 600.0
    assert source.resume_from == pytest.approx(600.05)


# --------------------------------------------------------------------------- #
# MUST-CATCH: resume restarts from latestTime and merges history across jobs
# --------------------------------------------------------------------------- #


def test_full_resume_cannot_reset_cumulative_clean_cycle_limit(tmp_path):
    case_dir = tmp_path / "continued"
    tcase = _make_saved_case(case_dir, latest="0.3")
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.write_text(_coeff_rows(0.00025, 0.3, dt=0.00025))
    for index in range(1, 600):
        _write_time_dir(tcase, f"{index*0.0005:.17g}")
    solver = SolverParams(force_transient=True, urans_fidelity="full", urans_min_periods=7,
                          transient_discard_fraction=0.4, write_images=[])

    class NoMoreSolver:
        def solver(self, *args, **kwargs):
            raise AssertionError("a new job must not reset the FULL physical-period cap")

    result = pipeline._run_transient(
        case_dir, None, MeshParams(), SPEC, FLUID, RoughnessParams(), solver,
        NoMoreSolver(), 1, 43200,
        resume=TransientResume(0.0, 0.3, budget_stopped=True),
    )
    assert result is not None and not result.quality.ok
    assert "cumulative FULL clean-cycle recovery limit" in result.quality.reason
    assert result.quality.clean_cycle_audit.physical_periods >= 12


def test_full_resume_corrective_tail_only_uses_remaining_measured_period(tmp_path):
    # Eleven whole periods measured from the original start. A corrective
    # request for three more must stop for grading after one.
    latest = 0.235
    tcase = _make_saved_case(tmp_path / "continued", latest=str(latest))
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.write_text(_coeff_rows(0.00025, 0.2, dt=0.00025))
    restarted = coeff.parent.parent / "0.2" / "coefficient.dat"
    restarted.parent.mkdir()
    restarted.write_text(_coeff_rows(0.2, latest, dt=0.00025))
    for index in range(1, 470):
        _write_time_dir(tcase, f"{index*0.0005:.17g}")
    (tcase / "log.pimpleFoam").write_text(
        "Exec : pimpleFoam\nCreate mesh for time = 0.2\n"
        "Time = 0.235\nExecutionTime = 1 s  ClockTime = 100 s\n"
    )
    solver = SolverParams(force_transient=True, urans_fidelity="full", urans_min_periods=7,
                          transient_discard_fraction=0.4, write_images=[])
    resume = TransientResume(0.0, latest, corrective_tail_periods=3, budget_stopped=True)
    now = pipeline.time.monotonic()
    chunk, blocked = pipeline._initial_full_resume_chunk(
        tcase, resume, SPEC, solver, None, proposed_chunk=3 * PERIOD_S,
        initial_period=0.008, period=PERIOD_S, timeout=43200, started=now, deadline=now+43200,
    )
    assert blocked is None
    assert chunk == pytest.approx(PERIOD_S, rel=0.02)
    assert not (tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).exists()


@pytest.mark.parametrize("family", [None, "rhoPimpleFoam"])
@pytest.mark.parametrize("source_storage", ["live", "canonical"])
def test_resume_restarts_from_latest_time_and_merges_both_segments(
    tmp_path, naca0012_selig_text, family, source_storage,
):
    """Real breakage shape: a budget-stopped campaign point (5 shedding periods
    saved, stopped at t=0.1) is continued in a NEW job. The resumed transient
    must restart pimpleFoam from latestTime (restart=True, controlDict
    startTime = saved latest) and grade the history MERGED across the job
    boundary — never re-prepare/wipe the case, never restart physics at 0."""
    solver = SolverParams(
        force_transient=True,
        write_images=[],
        transient_discard_fraction=0.0,
        urans_min_periods=7,
        transient_auto_refine=False,
    )
    case_dir = tmp_path / "original" / "cases" / "saved"
    original_request = None
    if family is None:
        _make_saved_case(case_dir)
        _write_source_job_metadata(case_dir, engine_identity=OPENCFD_2606_IDENTITY, solver=solver)
    else:
        original_request = _make_compressible_saved_case(case_dir, naca0012_selig_text)
    saved_velocity = (case_dir / "transient" / "0.1" / "U").read_bytes()
    archive = None
    if source_storage == "canonical":
        archive, _ = _build_continuation_evidence(
            case_dir, archive_kind=source_storage, engine_identity=OPENCFD_2606_IDENTITY,
        )
        archive_sha = _sha256(archive)
    dst = tmp_path / "staged"
    source = stage_continuation_case(
        case_dir, dst, aoa_deg=SPEC.aoa_deg, expected_engine=OPENCFD_2606_IDENTITY,
    )
    tcase = dst / "transient"
    # This test exercises a seven-period terminal grade.  The production gate
    # now requires 20 *real saved field times* per retained period, so shape
    # both the pre-restart and resumed segments like pimpleFoam's actual
    # write cadence instead of treating four illustrative time dirs as frames.
    write_fields = _write_time_dir if family is None else _write_compressible_time_dir
    for millis in range(1, 100):
        write_fields(tcase, f"{millis / 1_000:g}")

    calls: dict[str, object] = {}

    class FakeRunner:
        def solver(self, cdir, app, n_proc, timeout=None, restart=False, monitor=None):
            calls["app"] = app
            calls["restart"] = restart
            calls["timeout"] = timeout
            calls["n"] = calls.get("n", 0) + 1
            control = (Path(cdir) / "system" / "controlDict").read_text()
            calls["controlDict"] = control
            start = float(re.search(r"startTime\s+([0-9.eE+-]+);", control).group(1))
            end = float(re.search(r"endTime\s+([0-9.eE+-]+);", control).group(1))
            # The continuation segment lands in its OWN forceCoeffs dir named
            # by the restart time (OpenFOAM restart-segment behaviour).
            seg = Path(cdir) / "postProcessing" / "forceCoeffs1" / f"{start:g}" / "coefficient.dat"
            seg.parent.mkdir(parents=True, exist_ok=True)
            # A live force function samples more densely than field output.
            # Keep the split at t=0.1 free of a synthetic 19-sample cycle
            # while the independently-written field dirs remain 20/cycle.
            seg.write_text(_coeff_rows(start + 0.0005, 0.2, dt=0.0005))
            for millis in range(round(start * 1_000) + 1, 201):
                write_fields(Path(cdir), f"{millis / 1_000:g}")
            return SimpleNamespace(ok=True, returncode=0, timed_out=False, stdout="Time = 0.2\n")

        def application(self, *_args, **_kwargs):
            return SimpleNamespace(ok=True, stdout="", check=lambda: None)

    # Full-tier period target (7): the retained integer-period window (0.14 s)
    # can only exist if the history MERGES across the 0.1 s job boundary.
    runner = FakeRunner()
    fluid = FLUID
    airfoil = None
    if original_request is not None:
        configure_flow_execution(runner, original_request)
        solver = original_request.solver
        fluid = original_request.fluid
        airfoil = Airfoil.from_contour("n0012", parse_airfoil(naca0012_selig_text))
    result = pipeline._run_transient(
        dst,
        airfoil=airfoil,
        resolved=MeshParams(),
        spec=SPEC,
        fluid=fluid,
        roughness=RoughnessParams(),
        solver_params=solver,
        runner=runner,
        n_proc=1,
        timeout=21600,
        resume=TransientResume(
            transient_start=source.transient_start, resume_from=source.resume_from
        ),
    )

    assert result is not None
    # One resumed solver run with restart mechanics and the overridden budget.
    assert calls["n"] == 1 and calls["app"] == (family or "pimpleFoam")
    assert calls["restart"] is True
    # The resumed solve shares one monotonic tier deadline, so the subprocess
    # receives the real remaining budget (a few scheduling microseconds below
    # the nominal 21600 s), never a freshly reset full timeout per chunk.
    assert calls["timeout"] == pytest.approx(21600, abs=0.1)
    if family is None:
        assert "latestTime" in calls["controlDict"]
    else:
        assert re.search(r"startFrom\s+startTime;", calls["controlDict"])
    assert re.search(r"startTime\s+0\.1;", calls["controlDict"]), calls["controlDict"]
    max_delta_t = float(re.search(r"maxDeltaT\s+([0-9.eE+-]+);", calls["controlDict"]).group(1))
    write_interval = float(re.search(r"writeInterval\s+([0-9.eE+-]+);", calls["controlDict"]).group(1))
    if family is None:
        assert max_delta_t == pytest.approx(write_interval)
    else:
        assert 0 < max_delta_t <= write_interval
    assert write_interval == pytest.approx(PERIOD_S / pipeline.URANS_FRAME_WRITE_PER_CYCLE, rel=0.05)
    # The saved state was NOT wiped or re-prepared.
    assert (tcase / "0.1" / "U").read_bytes() == saved_velocity
    if archive is not None:
        assert _sha256(archive) == archive_sha
    else:
        assert (case_dir / "transient" / "0.1" / "U").read_bytes() == saved_velocity
    # Merged history: coefficient segments of BOTH jobs feed the grade, and
    # the retained integer-period window CROSSES the job boundary at t=0.1
    # (7 periods x 0.02 s = 0.14 s > the 0.1 s continuation segment alone).
    assert len(result.coeff_paths) == 2
    history = result.force_history
    assert history is not None
    assert history.t[0] < 0.1 < history.t[-1]
    assert history.t[-1] >= 0.19
    # ...and the result grades the WHOLE merged transient window.
    assert result.start_time == source.transient_start
    assert result.end_time == pytest.approx(0.2)
    assert result.run_time == pytest.approx(0.2)
    avg = result.avg
    assert avg.cl == pytest.approx(0.7, abs=0.02)


def test_resume_first_chunk_uses_evidence_backed_corrective_tail_for_both_tiers(
    tmp_path, monkeypatch
):
    """MUST-CATCH: a non-stationary source needs the same meaningful
    three-period correction as the in-run controller.  An
    insufficient-period-only source keeps the smaller deficit-sized chunk so
    the reliability fix cannot create avoidable wall-budget timeouts.
    """

    case_dir = tmp_path / "case"
    _make_saved_case(case_dir, latest="0.1")
    captured: list[float] = []

    monkeypatch.setattr(
        pipeline,
        "get_mesher",
        lambda _name: SimpleNamespace(patches=lambda _mesh: {}),
    )

    def fake_attempt(tcase, *_args, **kwargs):
        captured.append(float(kwargs["run_time"]))
        return pipeline.TransientResult(
            avg=SimpleNamespace(
                cl=0.7,
                cd=0.2,
                cm=-0.1,
                cl_cd=3.5,
                cl_std=0.0,
                cd_std=0.0,
                cm_std=0.0,
            ),
            case_dir=Path(tcase),
            force_history=None,
            quality=pipeline.UransQuality(
                ok=True,
                can_refine=False,
                reason="corrective window accepted",
            ),
            start_time=0.1,
            end_time=0.16,
            run_time=float(kwargs["run_time"]),
        )

    monkeypatch.setattr(pipeline, "_run_transient_attempt", fake_attempt)

    def run(
        target_case: Path,
        resume_from: float,
        corrective_tail_periods: float,
        fidelity: str = "precalc",
    ):
        return pipeline._run_transient(
            target_case,
            airfoil=None,
            resolved=MeshParams(),
            spec=SPEC,
            fluid=FLUID,
            roughness=RoughnessParams(),
            solver_params=SolverParams(
                force_transient=True,
                urans_fidelity=fidelity,
                urans_min_periods=3 if fidelity == "precalc" else 7,
                transient_discard_fraction=0.4,
                transient_auto_refine=False,
            ),
            runner=None,
            n_proc=1,
            timeout=7200,
            resume=TransientResume(
                transient_start=0.0,
                resume_from=resume_from,
                corrective_tail_periods=corrective_tail_periods,
            ),
        )

    assert run(case_dir, 0.1, 1.0) is not None
    assert captured[-1] == pytest.approx(PERIOD_S, rel=0.05)
    assert (
        run(
            case_dir,
            0.1,
            pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS,
        )
        is not None
    )
    assert captured[-1] == pytest.approx(
        pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS * PERIOD_S,
        rel=0.05,
    )

    # Full verification owns the same evidence-backed corrective tail.  The
    # source already satisfies its seven-period retention target, so strict
    # mean drift replaces three measured periods instead of the old one-period
    # continuation that repeatedly returned to the final rejection gate.
    full_case = tmp_path / "full-case"
    _make_saved_case(full_case, latest="0.3")
    assert (
        run(
            full_case,
            0.3,
            pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS,
            "full",
        )
        is not None
    )
    assert captured[-1] == pytest.approx(
        pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS * PERIOD_S,
        rel=0.05,
    )

    # Real short-source shape: K < target also reports stationary=false.  The
    # retained deficit owns sizing until K reaches the target; the corrective
    # three-period tail must not turn this ordinary shortfall into excess work.
    short_case = tmp_path / "short-case"
    short_resume = 0.093333
    _make_saved_case(short_case, latest=f"{short_resume:g}")
    assert (
        run(
            short_case,
            short_resume,
            pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS,
        )
        is not None
    )
    assert captured[-1] == pytest.approx(PERIOD_S, rel=0.08)


# --------------------------------------------------------------------------- #
# Budget override + resume wiring through _finalize_outcome / run_case / jobs
# --------------------------------------------------------------------------- #


def test_finalize_outcome_threads_override_budget_and_resume(tmp_path, monkeypatch):
    captured = {}

    def fake_run_transient(case_dir, airfoil, resolved, spec, fluid, roughness, sp,
                           runner, n_proc, timeout, **kwargs):
        captured["timeout"] = timeout
        captured["resume"] = kwargs.get("resume")
        return None

    monkeypatch.setattr(pipeline, "_run_transient", fake_run_transient)
    outcome = CaseOutcome(spec=SPEC, reynolds=166_666)
    resume = TransientResume(transient_start=0.0, resume_from=0.1)
    with pytest.raises(OpenFOAMError):
        _finalize_outcome(
            tmp_path,
            outcome,
            airfoil=SimpleNamespace(name="n0012", contour=[]),
            resolved=MeshParams(),
            spec=SPEC,
            fluid=FLUID,
            roughness=RoughnessParams(),
            solver_params=SolverParams(force_transient=True, write_images=[]),
            runner=SimpleNamespace(),
            n_proc=1,
            render_images=False,
            solver_timeout=7200,
            resume=resume,
            urans_budget_s=21600,
        )
    assert captured["timeout"] == 21600  # override replaces the 43200 tier budget
    assert captured["resume"] is resume


def test_run_case_resume_skips_mesh_and_steady_stages(tmp_path, monkeypatch):
    captured = {}

    def fake_finalize(case_dir, outcome, *args, **kwargs):
        captured["resume"] = kwargs.get("resume")
        captured["urans_budget_s"] = kwargs.get("urans_budget_s")
        outcome.converged = True

    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)

    class ForbiddenRunner:
        def solver(self, *_args, **_kwargs):
            raise AssertionError("continuation must never run the steady stage")

        def application(self, *_args, **_kwargs):
            raise AssertionError("continuation must never run mesh/init applications")

    class ForbiddenMesher:
        def patches(self, _resolved):
            return {}

        def cell_count(self, _resolved):
            return 4242

        def write_inputs(self, *_args, **_kwargs):
            raise AssertionError("continuation must never write mesh inputs")

        def run_mesh(self, *_args, **_kwargs):
            raise AssertionError("continuation must never build a mesh")

    resume = TransientResume(transient_start=0.0, resume_from=0.1)
    outcome = run_case(
        tmp_path / "case",
        airfoil=SimpleNamespace(name="n0012", contour=[]),
        spec=SPEC,
        fluid=FLUID,
        roughness=RoughnessParams(),
        mesh_params=MeshParams(),
        solver_params=SolverParams(force_transient=True, write_images=[]),
        mesher=ForbiddenMesher(),
        runner=ForbiddenRunner(),
        resume=resume,
        urans_budget_s=13337,
    )

    assert outcome.error is None
    assert outcome.converged
    assert outcome.n_cells == 4242
    assert captured["resume"] is resume
    assert captured["urans_budget_s"] == 13337


def test_execute_job_continuation_wiring(monkeypatch, naca0012_selig_text):
    captured = {}
    completed_count_observations: list[bool] = []
    source = ContinuationSource(
        transient_subdir="transient_a3",
        transient_start=0.42,
        resume_from=1.1,
        corrective_tail_periods=pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS,
        budget_stopped=True,
    )

    def fake_stage(
        src_case,
        dst_case,
        *,
        settings=None,
        aoa_deg=None,
        expected_engine=None,
        corrective_tail_periods=None,
    ):
        captured["src_case"] = src_case
        captured["dst_case"] = dst_case
        captured["settings"] = settings
        captured["aoa_deg"] = aoa_deg
        captured["expected_engine"] = expected_engine
        captured["corrective_tail_periods"] = corrective_tail_periods
        return source

    def fake_run_case(case_dir, airfoil, spec, fluid, roughness, mesh_params, solver_params,
                      mesher, runner, **kwargs):
        captured["case_dir"] = case_dir
        captured["resume"] = kwargs.get("resume")
        captured["urans_budget_s"] = kwargs.get("urans_budget_s")
        return CaseOutcome(
            spec=spec, reynolds=166_666, cl=0.9, cd=0.11, cm=-0.05,
            converged=True, unsteady=True, fidelity="urans_full",
            continuation_transient_subdir="transient_refined",
        )

    def forbid_mesh(*_args, **_kwargs):
        raise AssertionError("continuation jobs must not mesh")

    monkeypatch.setattr(jobs, "stage_continuation_case", fake_stage)
    monkeypatch.setattr(jobs, "run_case", fake_run_case)
    monkeypatch.setattr(jobs, "prepare_mesh_with_recovery", forbid_mesh)

    class ObservingStore(JobStore):
        def write_status(self, status):
            if (
                status.state is JobState.running
                and status.completed_cases == 1
            ):
                partial = self.read_result(status.job_id)
                completed_count_observations.append(
                    partial is not None
                    and partial.state is JobState.running
                    and sum(
                        len(polar.points) for polar in partial.polars
                    )
                    == 1
                )
            super().write_status(status)

    request = _continuation_request(
        naca0012_selig_text,
        corrective_tail_periods=3,
    )
    settings = get_settings()
    store = ObservingStore(settings)
    result = jobs.execute_job("continuation-wiring-test", request, store=store, settings=settings)

    assert result.state.value == "completed"
    cf = request.continue_from
    assert captured["src_case"] == store.cases_dir(cf.engine_job_id) / cf.case_slug
    assert captured["dst_case"] == store.case_dir("continuation-wiring-test", SPEC.slug)
    assert captured["settings"] is settings
    assert captured["aoa_deg"] == SPEC.aoa_deg
    assert captured["expected_engine"] == OPENCFD_2606_IDENTITY
    assert captured["corrective_tail_periods"] == 3
    assert captured["case_dir"] == captured["dst_case"]
    resume = captured["resume"]
    assert isinstance(resume, TransientResume)
    assert resume.transient_start == 0.42 and resume.resume_from == 1.1
    assert resume.transient_subdir == "transient_a3"
    assert resume.budget_stopped
    assert resume.corrective_tail_periods == pytest.approx(
        pipeline.URANS_NONSTATIONARY_EXTENSION_PERIODS
    )
    assert captured["urans_budget_s"] == 21600
    # The continuation point ingests as a NORMAL polar point (same cell).
    assert len(result.polars) == 1
    points = result.polars[0].points
    assert len(points) == 1
    assert points[0].aoa_deg == SPEC.aoa_deg
    assert points[0].case_slug == SPEC.slug
    assert points[0].fidelity == "urans_full"
    assert points[0].continuation_transient_subdir == "transient_refined"
    assert completed_count_observations == [True]


@pytest.mark.parametrize("origin", [0.0, 600.0])
@pytest.mark.parametrize("timed_out", [False, True, "launch-failed"],
                         ids=["new-evidence", "failed-evidence", "early-failure"])
def test_execute_job_selected_trajectory_reaches_solver_grade_and_publication(
    tmp_path, monkeypatch, naca0012_selig_text, origin, timed_out,
):
    """Keep the real staging/job/finalizer/solver adapter/grade/publication chain.

    The process double writes coefficients and fields at the requested time;
    no grade, staging or finalization boundary is mocked. A valid but wrong
    default sibling must neither run nor replace the selected attempt's name.
    """
    settings = get_settings().model_copy(update={
        "data_dir": tmp_path / "data", "cpu_token_state_path": tmp_path / "cpu.json",
        "worker_cpu_budget": 1, "mesh_cpu_budget": 1,
    })
    store = JobStore(settings)
    request = _continuation_request(naca0012_selig_text, solver=SolverParams(
        force_transient=True, urans_fidelity="full", urans_min_periods=7,
        transient_discard_fraction=0.0, transient_auto_refine=False, write_images=[],
    ))
    cf = request.continue_from
    src = store.cases_dir(cf.engine_job_id) / cf.case_slug
    original = _make_saved_case(src)
    for path in list(original.iterdir()):
        if path.is_dir():
            try:
                t = float(path.name)
            except ValueError:
                continue
            if origin:
                path.rename(original / f"{origin+t:.16g}")
    shutil.rmtree(original / "postProcessing")
    coeff = original / "postProcessing" / "forceCoeffs1" / f"{origin:g}" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    coeff.write_text(_coeff_rows(origin+0.00025, origin+0.1, dt=0.00025))
    for index in range(1, 200):
        _write_time_dir(original, f"{origin+index*0.0005:.16g}")
    write_transient_start_marker(original, origin)
    (original / "log.pimpleFoam").write_text(
        f"Exec : pimpleFoam\nCreate mesh for time = {origin:g}\n"
        f"Time = {origin+0.1:.16g}\nExecutionTime = 2 s  ClockTime = 100 s\n"
    )
    selected = src / "transient_a3"
    original.rename(selected)
    shutil.copytree(selected, src / "transient")
    _write_time_dir(src / "transient", f"{origin+0.3:.16g}")
    wrong_refined = src / f"{selected.name}_refined"
    shutil.copytree(selected, wrong_refined)
    (wrong_refined / pipeline.URANS_NUMERICAL_RECOVERY_DIR).mkdir()
    (wrong_refined / pipeline.URANS_NUMERICAL_RECOVERY_DIR / "failure.json").write_text(
        '{"classification":"unrelated sibling failure"}\n'
    )
    _write_source_job_metadata(src, engine_identity=OPENCFD_2606_IDENTITY,
                               solver=request.solver, continuation_transient_subdir=selected.name,
                               quality_warnings=[pipeline.URANS_BUDGET_STOP_MARKER])
    protected = {p.relative_to(src): _sha256(p) for p in src.rglob("*") if p.is_file()}
    calls = []

    class ProcessRunner:
        external_paths_visible = True

        def __init__(self):
            self.settings = settings

        def solver(self, case_dir, app, n_proc, *, restart, **kwargs):
            assert case_dir.name == selected.name and restart and app == "pimpleFoam"
            control = (case_dir / "system" / "controlDict").read_text()
            start = float(re.search(r"\bstartTime\s+([^;]+);", control)[1])
            end = float(re.search(r"\bendTime\s+([^;]+);", control)[1])
            calls.append((case_dir, start, end))
            if timed_out == "launch-failed":
                raise InfrastructureError("isolated process launch failure")
            actual_end = start + (end-start) * (0.25 if timed_out else 1.0)
            segment = case_dir / "postProcessing" / "forceCoeffs1" / f"{start:.17g}" / "coefficient.dat"
            segment.parent.mkdir(parents=True, exist_ok=True)
            segment.write_text(_coeff_rows(start+0.00025, actual_end, dt=0.00025))
            n = max(1, math.ceil((actual_end-start)/0.0005))
            for index in range(1, n+1):
                _write_time_dir(case_dir, f"{start+(actual_end-start)*index/n:.16g}")
            return RunResult(app, 124 if timed_out else 0, f"Time = {actual_end:.17g}\n",
                             timed_out=timed_out)

        def application(self, case_dir, app, **kwargs):
            assert app not in {"blockMesh", "simpleFoam"}
            return RunResult(app, 0, "")

    monkeypatch.setattr(jobs, "get_runner", lambda _settings: ProcessRunner())
    monkeypatch.setattr(pipeline, "get_settings", lambda: settings)
    result = jobs.execute_job("selected-trajectory-job", request, store=store, settings=settings)
    assert calls and calls[0][1] == pytest.approx(origin+0.1)
    assert all(path.name == selected.name for path, _start, _end in calls)
    rows = result.polars[0].attempts if timed_out else result.polars[0].points
    assert len(rows) == 1
    point = rows[0]
    assert point.continuation_transient_subdir == selected.name
    assert point.fidelity == "urans_full"
    if timed_out != "launch-failed":
        assert point.force_history is not None
    assert point.converged is (not timed_out)
    assert bool(point.error) is bool(timed_out)
    assert point.evidence_artifacts
    assert pipeline.read_transient_start_marker(calls[0][0]) == origin
    assert {p.relative_to(src): _sha256(p) for p in src.rglob("*") if p.is_file()} == protected
    persisted = store.read_result(result.job_id)
    assert persisted is not None and persisted.model_dump() == result.model_dump()


@pytest.mark.parametrize("source_metadata", [False, True], ids=["missing-job", "missing-case"])
def test_execute_job_continuation_missing_source_fails_honestly(
    tmp_path, monkeypatch, naca0012_selig_text, source_metadata,
):
    """A missing saved case fails without inventing a fresh CFD execution."""

    def forbid(*_args, **_kwargs):
        raise AssertionError("must not solve when the continuation source is missing")

    monkeypatch.setattr(jobs, "run_case", forbid)
    monkeypatch.setattr(jobs, "prepare_mesh_with_recovery", forbid)
    request = _continuation_request(
        naca0012_selig_text,
        continue_from=ContinueFrom(engine_job_id="f" * 32, case_slug="never_existed"),
        expected_engine=OPENCFD_2606_IDENTITY,
    )
    settings = get_settings().model_copy(update={"data_dir": tmp_path / "data"})
    store = JobStore(settings)
    source = store.case_dir(request.continue_from.engine_job_id, request.continue_from.case_slug)
    if source_metadata:
        # Valid job provenance must let a cleaned case reach the missing
        # checkpoint gate, rather than fail at the earlier solver gate.
        _write_source_job_metadata(
            source, engine_identity=OPENCFD_2606_IDENTITY, solver=request.solver,
        )
    assert not source.exists()
    result = jobs.execute_job("continuation-missing-src", request, store=store, settings=settings)

    assert result.state.value == "failed"
    assert result.failure_disposition is None
    assert result.continuation_failure_kind == ContinuationFailureKind.permanent
    assert "continuation failed" in (result.message or "")
    expected_message = "not found" if source_metadata else "no resolved solver request"
    assert expected_message in (result.message or "")
    assert not store.case_dir("continuation-missing-src", SPEC.slug).exists()
    assert result.polars == [] or all(not polar.points for polar in result.polars)
    status = store.read_status("continuation-missing-src")
    assert status is not None and status.state.value == "failed"
    assert status.continuation_failure_kind == ContinuationFailureKind.permanent


def test_execute_job_continuation_transient_storage_failure_is_typed(
    monkeypatch,
    naca0012_selig_text,
):
    def transient_stage(*_args, **_kwargs):
        raise ContinuationTransientError(
            "continuation_source_transient: insufficient safe free space"
        )

    def forbid(*_args, **_kwargs):
        raise AssertionError("must not solve after continuation staging fails")

    monkeypatch.setattr(jobs, "stage_continuation_case", transient_stage)
    monkeypatch.setattr(jobs, "run_case", forbid)
    monkeypatch.setattr(jobs, "prepare_mesh_with_recovery", forbid)

    request = _continuation_request(naca0012_selig_text)
    settings = get_settings()
    store = JobStore(settings)
    result = jobs.execute_job(
        "continuation-transient-storage",
        request,
        store=store,
        settings=settings,
    )

    assert result.state.value == "failed"
    assert result.failure_disposition == FailureDisposition.infrastructure
    assert result.continuation_failure_kind == ContinuationFailureKind.transient
    assert "insufficient safe free space" in (result.message or "")


# --------------------------------------------------------------------------- #
# MUST-CATCH: a timed-out transient leaves restartable state (continuable)
# --------------------------------------------------------------------------- #


def test_timed_out_transient_leaves_restartable_state_for_continuation(tmp_path, monkeypatch):
    """Real breakage shape: pimpleFoam killed by the wall-clock budget after
    writing fields at t=0.05. The budget-stop path must leave the case dir
    intact (latestTime fields written, controlDict/mesh present) so the SAME
    case stages successfully for a cross-job continuation."""

    class FakeCaseBuilder:
        def __init__(self, *_args, **_kwargs):
            pass

        def write_transient(self, *_args, **_kwargs) -> None:
            pass

    class TimeoutRunner:
        def solver(self, cdir, *_args, monitor=None, **_kwargs):
            seg = Path(cdir) / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
            seg.parent.mkdir(parents=True, exist_ok=True)
            seg.write_text(_coeff_rows(0.001, 0.05))
            _write_time_dir(Path(cdir), "0.05")  # last complete write before SIGTERM
            return SimpleNamespace(
                ok=False, returncode=124, timed_out=True,
                stdout="deltaT = 1e-06\nTime = 0.05\nCommand timed out after 7200s",
            )

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)

    case_dir = tmp_path / "case"
    tcase = case_dir / "transient"
    (tcase / "system").mkdir(parents=True)
    (tcase / "system" / "controlDict").write_text("startFrom latestTime;\n")
    (tcase / "constant" / "polyMesh").mkdir(parents=True)
    (tcase / "constant" / "polyMesh" / "points").write_text("mesh points")
    (tcase / "constant" / "transportProperties").write_text(
        "FoamFile { object transportProperties; }\n"
    )
    (tcase / "constant" / "turbulenceProperties").write_text(
        "FoamFile { object turbulenceProperties; }\n"
    )
    _write_time_dir(tcase, "0")
    write_transient_start_marker(tcase, 0.0)
    dirs_before = {d.name for d in tcase.iterdir()}

    result = _run_transient_attempt(
        tcase,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=SPEC,
        fluid=FLUID,
        roughness=RoughnessParams(),
        solver_params=SolverParams(force_transient=True, urans_min_periods=7),
        runner=TimeoutRunner(),
        n_proc=1,
        timeout=7200,
        run_time=0.3,
        delta_t=1e-5,
        coeff_start_time=0.0,
    )

    # Honest partial grade — and NOTHING deleted by the budget-stop path.
    assert result is not None
    assert not result.quality.ok and not result.quality.can_refine
    assert "timed out" in result.quality.reason
    # MUST-CATCH (cross-runtime recall): the timed-out grade carries the pinned
    # continuable marker, so the node predicate offers CONTINUE — not only a
    # from-scratch requeue — for a solve killed mid-chunk by the wall clock.
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert dirs_before <= {d.name for d in tcase.iterdir()}
    latest = tcase / "0.05"
    assert (latest / "U").is_file() and (latest / "p").is_file()

    # The timed-out case IS continuable: staging succeeds and resumes from the
    # fields the killed run left at latestTime.
    source = stage_continuation_case(case_dir, tmp_path / "staged")
    assert source.transient_subdir == "transient"
    assert source.transient_start == 0.0
    assert source.resume_from == pytest.approx(0.05)
    assert (tmp_path / "staged" / "transient" / "0.05" / "U").is_file()



@pytest.fixture
def precise_mpi_publication(tmp_path, monkeypatch, naca0012_selig_text):
    """Drive the real budget adapter, transient orchestration and staging seam."""
    clock = [100.0]
    monkeypatch.setattr(pipeline.time, "monotonic", lambda: clock[0])

    class PublicationBuilder:
        def write_transient(self, *_args, **_kwargs):
            pass

    def make(*, family="pimpleFoam", fidelity="full", mode="saved",
             budgeted=True, n_proc=2, budget_seconds=10.0, resume=True,
             checkpoint_count=1, reconstruction_seconds=None, history_damage=None):
        case_dir = Path(scratch) / "source" / "cases" / "publication"
        if family == "rhoPimpleFoam":
            request = _make_compressible_saved_case(case_dir, naca0012_selig_text)
            solver = SolverParams.model_validate({**request.solver.model_dump(), "urans_fidelity": fidelity})
            fluid = request.fluid
        else:
            _make_saved_case(case_dir)
            request = None
            solver = SolverParams(
                flow_solver_family=family, force_transient=True,
                urans_fidelity=fidelity, transient_discard_fraction=0.0,
                transient_auto_refine=False, write_images=[],
            )
            fluid = FLUID
        tcase = case_dir / "transient"
        monkeypatch.setattr(pipeline, "_case_builder", lambda *_args, **_kwargs: PublicationBuilder())
        # For a fresh attempt, the existing prepare seam supplies this already
        # staged mesh/state; the repair itself neither remeshes nor alters it.
        monkeypatch.setattr(pipeline, "_prepare_transient_case", lambda *_a, **_k: (MeshParams(), {}))
        controls_before = {p.name: p.read_bytes() for p in (tcase / "system").iterdir() if p.is_file()}
        solver_before = solver.model_dump()
        fields = {
            p.name.removesuffix(".gz") for p in (tcase / "0.1").iterdir()
            if p.is_file() and not p.name.startswith(".")
        } | {"U", "p", "phi"}
        if family == "rhoPimpleFoam":
            fields |= {"T", "rho"}
        commands, solver_timeouts, reconstruction_timeouts = [], [], []
        cancelled = [False]
        checkpoint_names = (
            [f"{0.1 + i * 0.0004:.8g}" for i in range(1, 117)]
            if mode == "many-times"
            else [f"{0.1 + 0.05 * i / checkpoint_count:.12g}" for i in range(1, checkpoint_count)]
        ) + ["0.15"]

        def native_time(directory, name):
            saved = directory / name
            saved.mkdir(parents=True, exist_ok=True)
            for field in sorted(fields):
                field_class = (
                    "volVectorField" if field == "U"
                    else "surfaceScalarField" if field == "phi" else "volScalarField"
                )
                value = "(1 0 0)" if field == "U" else "1"
                (saved / field).write_text(
                    f"FoamFile {{ version 2.0; format ascii; class {field_class}; object {field}; }}\n"
                    f"dimensions [0 0 0 0 0 0 0];\ninternalField uniform {value};\nboundaryField {{}}\n"
                    "// ************************************************************************* //\n"
                )

        def damage_gzip(field, kind):
            data = field.read_bytes()
            # Valid gzip header, reserved DEFLATE block type: a real zlib.error,
            # distinct from an invalid gzip header or a truncated trailer.
            corrupt_deflate = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x07" + b"\x00" * 8
            if kind == "incomplete-gzip":
                payload = gzip.compress(data)[:-8]
            elif kind == "late-corrupt-gzip":
                # A valid first member passes the initial read. The verifier
                # must still consume the rest and reject the damaged member.
                payload = gzip.compress(
                    data + b" " * 8192 + b"\n// ************************************************************************* //\n"
                ) + corrupt_deflate
            elif kind == "partial-plain-valid-gzip":
                payload = gzip.compress(data)
                field.write_bytes(data[:-30])
            else:
                payload = corrupt_deflate
            (field.parent / (field.name + ".gz")).write_bytes(payload)
            if kind not in {"partial-plain-valid-gzip", "valid-plain-corrupt-gzip"}:
                field.unlink()

        class PublicationRunner(Runner):
            external_paths_visible = False
            settings = SimpleNamespace(
                engine_identity=lambda: OPENCFD_2606_IDENTITY,
                resolved_worker_cpu_budget=lambda: 4,
            )

            def run(self, root, command, timeout=7200, monitor=None):
                commands.append((command, timeout))
                if command.startswith("decomposePar") and " && " not in command:
                    return RunResult(command, 0, "decomposed initial fields")
                if command.startswith("reconstructPar"):
                    reconstruction_timeouts.append(timeout)
                    # All failures keep the exact native log for diagnosis.
                    publication_seconds = (
                        reconstruction_seconds if reconstruction_seconds is not None
                        else 0.5 if mode == "healthy" else 4.0
                    )
                    clock[0] += min(publication_seconds, timeout)
                    if mode == "cancel-during-reconstruction":
                        cancelled[0] = True
                    if mode == "bad-reconstruction":
                        return RunResult(command, 1, "native reconstructPar parse failure")
                    if mode == "partial-reconstruction-timeout":
                        for name in checkpoint_names[:206]:
                            native_time(root, name)
                        # Even a complete latest restart cannot turn an interrupted
                        # reconstructPar into a successful publication.
                        native_time(root, "0.15")
                    if mode in {"reconstruction-timeout", "timeout-returncode", "partial-reconstruction-timeout"} or timeout < publication_seconds:
                        return RunResult(
                            command, 124, "native reconstructPar timeout",
                            timed_out=mode != "timeout-returncode",
                        )
                    if mode != "missing-root":
                        for name in checkpoint_names[:-1]:
                            native_time(root, name)
                        native_time(root, "0.16" if mode == "different-root-time" else "0.15")
                        if mode == "incomplete-root":
                            field = root / "0.15" / "omega"
                            field.write_bytes(field.read_bytes()[:-30])
                        elif mode == "corrupt-deflate-root":
                            damage_gzip(root / "0.15" / "omega", "corrupt-deflate")
                        elif mode in {"newer-partial-root", "newer-complete-root"}:
                            native_time(root, "0.16")
                            if mode == "newer-partial-root":
                                (root / "0.16" / "omega").unlink()
                    return RunResult(command, 0, "native reconstructed time 0.15")

                assert family in command, command
                assert "stopAtWriteNowSignal" not in command
                solver_timeouts.append(timeout)
                clock[0] += min(2.0 if mode == "healthy" else 10.0, timeout)
                segment = root / "postProcessing/forceCoeffs1/0.1/coefficient.dat"
                segment.parent.mkdir(parents=True, exist_ok=True)
                segment.write_text(_coeff_rows(0.1005, 0.15, dt=0.0005))
                roots = [root / f"processor{rank}" for rank in range(n_proc)] if n_proc > 1 else [root]
                for rank, rank_root in enumerate(roots):
                    native_time(rank_root, "0.1")
                    if history_damage == "initial-times":
                        for i in range(1, 301):
                            native_time(rank_root, f"{i / 10000:.6g}")
                    for name in checkpoint_names[:-1]:
                        native_time(rank_root, name)
                    if history_damage is not None:
                        for name in checkpoint_names[:150]:
                            if history_damage == "missing-rank" and rank == n_proc - 1:
                                shutil.rmtree(rank_root / name)
                            elif history_damage == "incomplete-field" and rank == 0:
                                field = rank_root / name / "omega"
                                field.write_bytes(field.read_bytes()[:-30])
                            elif history_damage == "corrupt-gzip" and rank == 0:
                                damage_gzip(rank_root / name / "omega", "late-corrupt-gzip")
                            elif history_damage == "duplicate-times":
                                shutil.copytree(rank_root / name, rank_root / (name + "0"))
                    if mode == "no-evolved-fields" or (mode == "missing-rank" and rank == n_proc - 1):
                        continue
                    saved_time = "0.16" if mode == "different-rank-times" and rank == n_proc - 1 else "0.15"
                    native_time(rank_root, saved_time)
                    if rank == 0:
                        if mode in {"missing-omega", "missing-phi", "missing-rho"}:
                            (rank_root / saved_time / mode.removeprefix("missing-")).unlink()
                        elif mode == "incomplete-rank":
                            field = rank_root / saved_time / "U"
                            field.write_bytes(field.read_bytes()[:-30])
                        elif mode in {
                            "incomplete-gzip", "corrupt-deflate", "late-corrupt-gzip",
                            "partial-plain-valid-gzip", "valid-plain-corrupt-gzip",
                        }:
                            damage_gzip(rank_root / saved_time / "omega", mode)
                        elif mode in {"newer-partial-rank", "newer-complete-rank"}:
                            native_time(rank_root, "0.16")
                            if mode == "newer-partial-rank":
                                (rank_root / "0.16" / "omega").unlink()
                if mode == "cancel-after-solve":
                    cancelled[0] = True
                if mode == "march-stop":
                    pipeline.write_march_stop(root, "march-rate guard: checkpoint status is unverified")
                    return RunResult(command, 143, "Time = 0.15\nmarch stopped\n")
                if mode == "healthy":
                    return RunResult(command, 0, "Time = 0.15\nEnd\n")
                return RunResult(command, 124, "Time = 0.15\nsolver timeout\n", timed_out=True)

        inner = PublicationRunner()
        if request is not None:
            configure_flow_execution(inner, request)
        runner = BudgetedRunner(inner, budget_seconds) if budgeted else inner
        begin_case_budget(runner, SPEC)
        if mode in {"cancel-during-proof", "cancel-during-history-proof"}:
            original_verify = pipeline._complete_march_field

            def cancel_after_field_read(path, name):
                valid = original_verify(path, name)
                if mode == "cancel-during-proof" or path.parent.name != "0.15":
                    cancelled[0] = True
                return valid

            monkeypatch.setattr(pipeline, "_complete_march_field", cancel_after_field_read)

        def cancel_check():
            if cancelled[0]:
                raise pipeline.JobCancelled("publication cancelled")

        def call(*, outer_deadline=None):
            if outer_deadline is not None:
                return _run_transient_attempt(
                    tcase, None, MeshParams(), {}, SPEC, fluid, RoughnessParams(),
                    solver, runner, n_proc, 10.0, run_time=0.2, delta_t=1e-5,
                    coeff_start_time=0.0, cancel_check=cancel_check,
                    deadline=outer_deadline, solver_deadline=110.0,
                )
            return pipeline._run_transient(
                case_dir, None, MeshParams(), SPEC, fluid, RoughnessParams(),
                solver, runner, n_proc, 10.0, cancel_check=cancel_check,
                resume=TransientResume(transient_start=0.0, resume_from=0.1) if resume else None,
            )

        return SimpleNamespace(
            call=call, case_dir=case_dir, tcase=tcase, runner=runner, solver=solver,
            commands=commands, solver_timeouts=solver_timeouts,
            reconstruction_timeouts=reconstruction_timeouts, clock=clock,
            controls_before=controls_before, solver_before=solver_before,
            restart_fields=fields, checkpoint_names=checkpoint_names,
        )

    # Each parameter can create over 100,000 real field files. Release this
    # fixture's tree at teardown instead of retaining every rank until pytest exits.
    with TemporaryDirectory(dir=tmp_path, prefix="mpi-") as scratch:
        yield make


@pytest.mark.parametrize("family", ["pimpleFoam", "rhoPimpleFoam"])
@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("budget_seconds", [10.0, 12.0])
def test_precise_mpi_spent_solver_deadline_publishes_restart_without_more_solver_time(
    precise_mpi_publication, tmp_path, family, resume, budget_seconds,
):
    """Must catch the zero-before-start incident through the real orchestration."""
    case = precise_mpi_publication(family=family, resume=resume, budget_seconds=budget_seconds)
    result = case.call()

    assert result is not None and not result.quality.ok and not result.quality.can_refine
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert case.solver_timeouts == [10.0]
    assert case.reconstruction_timeouts == [300.0]  # Independent, finite non-solver allowance.
    assert case.clock[0] == 114.0
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    assert case.runner.progress("publication").cases[0].solver_running is False
    assert case.solver.model_dump() == case.solver_before
    assert {p.name: p.read_bytes() for p in (case.tcase / "system").iterdir() if p.is_file()} == case.controls_before

    # Staging uses reconstructed root fields, conserves their bytes and leaves
    # every source rank and native log in place. Repeated staging is lossless.
    fields_before = {p.relative_to(case.tcase): _sha256(p) for p in case.tcase.glob("processor*/0.15/*")}
    root_before = {p.name: _sha256(p) for p in (case.tcase / "0.15").iterdir()}
    for name in ("staged", "staged-again"):
        staged = tmp_path / name
        source = stage_continuation_case(case.case_dir, staged)
        assert source.resume_from == pytest.approx(0.15)
        assert {p.name: _sha256(p) for p in (staged / "transient/0.15").iterdir()} == root_before
        assert not list((staged / "transient").glob("processor*"))
    assert fields_before == {p.relative_to(case.tcase): _sha256(p) for p in case.tcase.glob("processor*/0.15/*")}
    assert "native reconstructed time 0.15" in (case.tcase / "log.reconstructPar").read_text()
    assert "solver timeout" in (case.tcase / "log.pimpleFoam").read_text()
    assert not (case.tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR).exists()

    # Even when the physical allocation has two seconds left, publication
    # cannot reset the original tier deadline or launch another solver.
    commands_before = list(case.commands)
    with pytest.raises(pipeline.TransientTimeoutError, match="before the next same-case chunk"):
        _run_transient_attempt(
            case.tcase, None, MeshParams(), {}, SPEC, FLUID, RoughnessParams(),
            case.solver, case.runner, 2, 10.0, run_time=0.2, delta_t=1e-5,
            solver_deadline=110.0,
        )
    assert case.commands == commands_before
    assert case_solver_seconds(case.runner, SPEC) == 10.0


@pytest.mark.parametrize("checkpoint_count,expected_timeout,publication_seconds", [
    (240, 300.0, 4.0),
    (241, 301.0, 300.5),
    (461, 521.0, 220.0),
    (1054, 1114.0, 700.0),
    (2000, 1800.0, 1799.0),
], ids=["small", "first-scaled", "TEMPEST3", "S4095", "capped"])
def test_precise_mpi_publication_scales_only_with_complete_common_output(
    precise_mpi_publication, monkeypatch, checkpoint_count, expected_timeout, publication_seconds,
):
    """Real time folders, native fields and the real budget/stopped-publication seam."""
    case = precise_mpi_publication(
        family="rhoPimpleFoam", n_proc=4, checkpoint_count=checkpoint_count,
        reconstruction_seconds=publication_seconds,
    )
    original_verify = pipeline._complete_march_field
    verified = []

    def verify(path, name):
        valid = original_verify(path, name)
        verified.append((path, valid))
        return valid

    monkeypatch.setattr(pipeline, "_complete_march_field", verify)
    result = case.call()
    assert result is not None and not result.quality.ok and not result.quality.can_refine
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert case.reconstruction_timeouts == [expected_timeout]
    assert case.clock[0] == 110.0 + publication_seconds
    assert case.solver_timeouts == [10.0]
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    assert case.runner.progress("publication").cases[0].solver_running is False
    assert case.solver.model_dump() == case.solver_before
    assert {p.name: p.read_bytes() for p in (case.tcase / "system").iterdir() if p.is_file()} == case.controls_before
    # All fields authorizing a larger allowance are actually streamed. The
    # selected latest restart is reused, and proof stops once the cap is earned.
    proven_times = min(checkpoint_count, 1740) if checkpoint_count > 240 else 1
    for rank in range(4):
        root = case.tcase / f"processor{rank}"
        rank_fields = [path for path, _valid in verified if path.parent.parent == root]
        assert len(rank_fields) == proven_times * len(case.restart_fields)
        assert len(set(rank_fields)) == len(rank_fields)
        assert pipeline._numeric_time_names(root) == ["0.1", *case.checkpoint_names]
        for time_name in (case.checkpoint_names[0], "0.15"):
            for field in case.restart_fields:
                assert (root / time_name / field).read_bytes() == (case.tcase / time_name / field).read_bytes()
    assert all(valid for _path, valid in verified)
    assert "native reconstructed time 0.15" in (case.tcase / "log.reconstructPar").read_text()
    assert not (case.tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR).exists()


@pytest.mark.parametrize("damage,checkpoint_count,expected_timeout", [
    ("missing-rank", 461, 371.0),
    ("incomplete-field", 461, 371.0),
    ("corrupt-gzip", 461, 371.0),
    ("duplicate-times", 461, 521.0),
    ("initial-times", 117, 300.0),
])
def test_precise_mpi_publication_counts_only_distinct_evolved_complete_common_times(
    precise_mpi_publication, damage, checkpoint_count, expected_timeout,
):
    case = precise_mpi_publication(
        family="rhoPimpleFoam", checkpoint_count=checkpoint_count, history_damage=damage,
    )
    result = case.call()
    assert result is not None and not result.quality.ok and not result.quality.can_refine
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert case.reconstruction_timeouts == [expected_timeout]
    assert case.solver_timeouts == [10.0]
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    damaged = case.tcase / "processor0" / case.checkpoint_names[0]
    if damage == "incomplete-field":
        assert not pipeline._complete_march_field(damaged / "omega", "omega")
    elif damage == "corrupt-gzip":
        assert (damaged / "omega.gz").is_file()
        assert not pipeline._complete_march_field(damaged / "omega.gz", "omega")
    elif damage == "missing-rank":
        assert damaged.is_dir()
        assert not (case.tcase / "processor1" / case.checkpoint_names[0]).exists()
    elif damage == "duplicate-times":
        assert (case.tcase / "processor0" / (case.checkpoint_names[0] + "0") / "U").is_file()
    else:
        assert (case.tcase / "processor0/0.0001/U").is_file()


@pytest.mark.parametrize("proof_seconds,outer_deadline,expected_timeout", [
    (300.0, None, 221.0),
    (500.0, 610.0, None),
    (1800.0, None, None),
])
def test_precise_mpi_publication_proof_consumes_allowance_and_obeys_deadlines(
    precise_mpi_publication, monkeypatch, proof_seconds, outer_deadline, expected_timeout,
):
    case = precise_mpi_publication(
        family="rhoPimpleFoam", checkpoint_count=461, reconstruction_seconds=220.0,
    )
    original_verify = pipeline._complete_march_field
    delayed = [False]

    def verify(path, name):
        valid = original_verify(path, name)
        if path.parent.name != "0.15" and not delayed[0]:
            case.clock[0] += proof_seconds
            delayed[0] = True
        return valid

    monkeypatch.setattr(pipeline, "_complete_march_field", verify)
    if expected_timeout is None:
        with pytest.raises(InfrastructureError, match="MPI reconstruction.*publication deadline"):
            case.call(outer_deadline=outer_deadline)
        assert case.reconstruction_timeouts == []
        assert case.clock[0] == 110.0 + proof_seconds
    else:
        result = case.call()
        assert result is not None and not result.quality.ok and not result.quality.can_refine
        assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
        assert case.reconstruction_timeouts == [expected_timeout]
        assert case.clock[0] == 110.0 + proof_seconds + 220.0
    assert delayed[0]
    assert case.solver_timeouts == [10.0]
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    assert (case.tcase / "processor1/0.15/U").is_file()
    assert not (case.tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR).exists()


@pytest.mark.parametrize("checkpoint_count", [1, 461])
def test_healthy_precise_mpi_keeps_its_existing_shared_timing(precise_mpi_publication, checkpoint_count):
    case = precise_mpi_publication(mode="healthy", checkpoint_count=checkpoint_count)
    result = case.call(outer_deadline=110.0)
    assert result is not None
    assert pipeline.URANS_BUDGET_STOP_MARKER not in result.quality.reason
    # The real adapter's latestTime reconstruction precedes the pipeline's
    # newTimes publication. Neither gets a fresh timeout on a healthy solve.
    assert case.reconstruction_timeouts == [10.0, 7.5]
    assert case.clock[0] == 103.0
    assert case_solver_seconds(case.runner, SPEC) == 2.0


@pytest.mark.parametrize("mode", [
    "no-evolved-fields", "missing-rank", "different-rank-times", "missing-omega",
    "missing-phi", "missing-rho", "incomplete-rank", "incomplete-gzip",
    "corrupt-deflate", "late-corrupt-gzip", "corrupt-deflate-root",
    "partial-plain-valid-gzip", "valid-plain-corrupt-gzip",
    "newer-partial-rank", "newer-complete-rank",
    "newer-partial-root", "newer-complete-root",
    "missing-root", "incomplete-root", "different-root-time",
])
def test_precise_mpi_publication_requires_complete_matching_rank_and_root_fields(
    precise_mpi_publication, mode,
):
    case = precise_mpi_publication(family="rhoPimpleFoam", mode=mode)
    with pytest.raises(pipeline.TransientTimeoutError) as caught:
        case.call()
    assert caught.value.restartable is False
    assert pipeline.URANS_BUDGET_STOP_MARKER not in str(caught.value)
    root_failure = mode in {
        "missing-root", "incomplete-root", "different-root-time", "corrupt-deflate-root",
        "newer-partial-root", "newer-complete-root",
    }
    assert case.reconstruction_timeouts == ([300.0] if root_failure else [])
    expected_reason = "no evolved reconstructed checkpoint" if root_failure else "no evolved checkpoint"
    assert expected_reason in str(caught.value)
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    assert not (case.tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR).exists()
    assert (case.tcase / "processor0/0.1/U").is_file()  # Original/rank evidence retained.
    if mode.startswith("newer-"):
        retained = case.tcase if root_failure else case.tcase / "processor0"
        assert (retained / "0.15" / "omega").is_file()  # Older complete data cannot mask latestTime.
        assert (retained / "0.16" / "U").is_file()  # Newer forensic state also stays untouched.
    if mode == "corrupt-deflate-root":
        # The independent continuation consumer uses the same integrity reader;
        # corrupt DEFLATE is a truthful unavailable source, never an escaping
        # low-level zlib exception or an accepted restart.
        with pytest.raises(OpenFOAMError, match="missing or incomplete fields"):
            stage_continuation_case(case.case_dir, case.case_dir.parent / "corrupt-stage")


@pytest.mark.parametrize("n_proc", [2, 4])
def test_precise_mpi_streams_every_selected_restart_field_without_rereading_116_older_times(
    precise_mpi_publication, monkeypatch, n_proc,
):
    case = precise_mpi_publication(family="rhoPimpleFoam", mode="many-times", n_proc=n_proc)
    original_verify = pipeline._complete_march_field
    verified = []

    def verify(path, name):
        valid = original_verify(path, name)
        verified.append((path, valid))
        return valid

    monkeypatch.setattr(pipeline, "_complete_march_field", verify)
    result = case.call()
    assert result is not None and not result.quality.ok
    selected_roots = [case.tcase] + [case.tcase / f"processor{rank}" for rank in range(n_proc)]
    relied_on = {
        directory / "0.15" / name
        for directory in selected_roots for name in case.restart_fields
    }
    assert {path for path, _valid in verified} == relied_on
    assert len(verified) == len(relied_on)  # One full EOF/CRC proof for every selected field.
    assert all(valid for _path, valid in verified)
    assert case.reconstruction_timeouts == [300.0]
    for directory in selected_roots:
        assert (directory / "0.1004" / "U").is_file()
        assert (directory / "0.1464" / "U").is_file()


@pytest.mark.parametrize("mode,checkpoint_count", [
    ("bad-reconstruction", 1), ("reconstruction-timeout", 1), ("timeout-returncode", 1),
    ("partial-reconstruction-timeout", 1054),
])
def test_precise_mpi_independent_publication_failure_never_claims_continuation(
    precise_mpi_publication, mode, checkpoint_count,
):
    case = precise_mpi_publication(mode=mode, checkpoint_count=checkpoint_count)
    with pytest.raises(InfrastructureError, match="MPI reconstruction") as caught:
        case.call()
    assert pipeline.URANS_BUDGET_STOP_MARKER not in str(caught.value)
    assert case.reconstruction_timeouts == [1114.0 if checkpoint_count == 1054 else 300.0]
    assert case_solver_seconds(case.runner, SPEC) == 10.0
    assert "native reconstructPar" in (case.tcase / "log.reconstructPar").read_text()
    assert (case.tcase / "processor1/0.15/U").is_file()
    assert not (case.tcase / pipeline.URANS_RECOVERY_CHECKPOINT_DIR).exists()
    if mode == "partial-reconstruction-timeout":
        assert (case.tcase / "0.15/U").is_file()
        assert not (case.tcase / case.checkpoint_names[206]).exists()


@pytest.mark.parametrize("checkpoint_count,outer_deadline,expected_timeout", [
    (1, 110.0, None), (1, 111.5, 1.5), (1054, 110.0, None), (1054, 610.0, 500.0),
])
def test_precise_mpi_publication_never_extends_explicit_infrastructure_deadline(
    precise_mpi_publication, checkpoint_count, outer_deadline, expected_timeout,
):
    case = precise_mpi_publication(
        checkpoint_count=checkpoint_count,
        reconstruction_seconds=700.0 if checkpoint_count > 1 else 4.0,
    )
    with pytest.raises(InfrastructureError, match="MPI reconstruction"):
        case.call(outer_deadline=outer_deadline)
    assert case.reconstruction_timeouts == ([] if expected_timeout is None else [expected_timeout])
    assert case.clock[0] <= outer_deadline
    assert case_solver_seconds(case.runner, SPEC) == 10.0


@pytest.mark.parametrize("checkpoint_count,mode", [
    (count, mode) for count in (1, 461)
    for mode in ("cancel-after-solve", "cancel-during-proof", "cancel-during-reconstruction")
] + [(461, "cancel-during-history-proof")])
def test_precise_mpi_publication_preserves_cancellation(
    precise_mpi_publication, checkpoint_count, mode,
):
    case = precise_mpi_publication(mode=mode, checkpoint_count=checkpoint_count)
    with pytest.raises(pipeline.JobCancelled):
        case.call()
    expected_timeout = 521.0 if checkpoint_count == 461 else 300.0
    assert case.reconstruction_timeouts == ([expected_timeout] if mode == "cancel-during-reconstruction" else [])
    assert case_solver_seconds(case.runner, SPEC) == 10.0


@pytest.mark.parametrize("fidelity,budgeted", [("precalc", True), ("full", False)])
@pytest.mark.parametrize("checkpoint_count", [1, 461])
def test_fast_and_unbudgeted_mpi_keep_the_original_shared_deadline(
    precise_mpi_publication, fidelity, budgeted, checkpoint_count,
):
    case = precise_mpi_publication(fidelity=fidelity, budgeted=budgeted, checkpoint_count=checkpoint_count)
    with pytest.raises(InfrastructureError, match="could not start before the shared tier deadline"):
        case.call()
    assert case.reconstruction_timeouts == []
    assert case.solver_timeouts == [10.0]


def test_precise_serial_does_not_acquire_an_mpi_publication_stage(precise_mpi_publication):
    case = precise_mpi_publication(n_proc=1)
    result = case.call()
    assert result is not None and not result.quality.ok
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert case.reconstruction_timeouts == []
    assert case_solver_seconds(case.runner, SPEC) == 10.0


def test_precise_mpi_march_stop_keeps_signal_policy_and_requires_saved_rank_fields(
    precise_mpi_publication, tmp_path,
):
    case = precise_mpi_publication(mode="march-stop")
    result = case.call()
    assert result is not None and not result.quality.ok
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert case.reconstruction_timeouts == [300.0]
    marker = pipeline.read_march_budget_marker(case.tcase)
    assert "write_stop_signal" not in marker  # No new native opt-in or signal behavior.
    assert all("stopAtWriteNowSignal" not in command for command, _timeout in case.commands)
    assert stage_continuation_case(case.case_dir, tmp_path / "continued").resume_from == pytest.approx(0.15)


@pytest.mark.parametrize("with_coefficients", [True, False])
@pytest.mark.parametrize("timeout_attr", [True, False])
def test_mpi_reconstruction_timeout_fails_without_false_continuation_marker(
    tmp_path, monkeypatch, with_coefficients, timeout_attr
):
    """A reconstruction timeout never proves a safely published checkpoint.

    Real MPI writes live under ``processor*`` until reconstruction succeeds.
    The continuation copier deliberately excludes those directories and can
    resume only reconstructed root fields, so a reconstruction timeout is not
    safely continuable.  It must fail truthfully without the wall-budget
    continuation marker, even when real coefficients were already written.
    """

    class FakeCaseBuilder:
        def __init__(self, *_args, **_kwargs):
            pass

        def write_transient(self, *_args, **_kwargs) -> None:
            pass

    class ReconstructionTimeoutRunner:
        def solver(self, cdir, *_args, **_kwargs):
            if with_coefficients:
                seg = (
                    Path(cdir)
                    / "postProcessing"
                    / "forceCoeffs1"
                    / "0"
                    / "coefficient.dat"
                )
                seg.parent.mkdir(parents=True, exist_ok=True)
                seg.write_text(_coeff_rows(0.0, 0.3, dt=0.0005))
                # Real parallel-output shape: fields exist only in processor
                # directories until reconstructPar publishes root times.
                for i in range(601):
                    time_dir = Path(cdir) / "processor0" / f"{i * 0.0005:.8g}"
                    time_dir.mkdir(parents=True, exist_ok=True)
                    (time_dir / "U").write_text("decomposed U")
                    (time_dir / "p").write_text("decomposed p")
            return SimpleNamespace(
                ok=True,
                returncode=0,
                timed_out=False,
                stdout="pimpleFoam completed",
            )

        def application(self, _cdir, app, timeout=None):
            assert app == "reconstructPar -newTimes"
            assert timeout is not None and timeout > 0
            return SimpleNamespace(
                ok=False,
                returncode=124,
                timed_out=timeout_attr,
                stdout="Command timed out during reconstruction",
            )

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    def call():
        return _run_transient_attempt(
            tcase,
            airfoil=None,
            tmesh=None,
            patches={},
            spec=SPEC,
            fluid=FLUID,
            roughness=RoughnessParams(),
            solver_params=SolverParams(
                force_transient=True,
                urans_fidelity="full",
                urans_min_periods=7,
                transient_discard_fraction=0.0,
            ),
            runner=ReconstructionTimeoutRunner(),
            n_proc=2,
            timeout=120,
            run_time=0.3,
            delta_t=1e-5,
            coeff_start_time=0.0,
        )

    with pytest.raises(OpenFOAMError, match="reconstruct") as caught:
        call()
    message = str(caught.value)
    assert "not safely continuable" in message
    assert pipeline.URANS_BUDGET_STOP_MARKER not in message


def test_mpi_reconstruction_non_timeout_failure_remains_a_real_failure(
    tmp_path, monkeypatch
):
    class FakeCaseBuilder:
        def __init__(self, *_args, **_kwargs):
            pass

        def write_transient(self, *_args, **_kwargs) -> None:
            pass

    class ReconstructionFailureRunner:
        def solver(self, *_args, **_kwargs):
            return SimpleNamespace(
                ok=False,
                returncode=124,
                timed_out=True,
                stdout="pimpleFoam timed out",
            )

        def application(self, *_args, **_kwargs):
            return SimpleNamespace(
                ok=False,
                returncode=1,
                timed_out=False,
                stdout="reconstructPar parse failure",
            )

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    with pytest.raises(InfrastructureError, match="MPI reconstruction failed"):
        _run_transient_attempt(
            tcase,
            airfoil=None,
            tmesh=None,
            patches={},
            spec=SPEC,
            fluid=FLUID,
            roughness=RoughnessParams(),
            solver_params=SolverParams(force_transient=True),
            runner=ReconstructionFailureRunner(),
            n_proc=2,
            timeout=120,
            run_time=0.3,
            delta_t=1e-5,
            coeff_start_time=0.0,
        )


# --------------------------------------------------------------------------- #
# Cross-runtime marker pin: the continuable-grade phrase is a contract
# --------------------------------------------------------------------------- #


def test_budget_stop_marker_literal_is_pinned_on_the_engine_side():
    """packages/core/src/urans-quality.ts URANS_BUDGET_STOP_MARKER matches the
    engine's quality warnings by SUBSTRING. Both sides pin the identical
    literal: rewording the engine phrasing must fail HERE, loudly, instead of
    silently zeroing the node continuable predicate (recall guardrail)."""
    assert pipeline.URANS_BUDGET_STOP_MARKER == "stopped by the wall-clock budget guard"
