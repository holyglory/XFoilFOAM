"""Shared-mesh quality gating and bounded deterministic recovery.

These fixtures model the production failure shape: one shared mesh fans out to
many AoAs. A bad mesh must be rejected before cache publication/fan-out, while
an unavailable diagnostic must never be mistaken for a deterministic geometry
failure.
"""
from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from airfoilfoam import pipeline, tasks
from airfoilfoam.airfoil import load_airfoil
from airfoilfoam.cache import EngineCache
from airfoilfoam.cancellation import JobCancelled
from airfoilfoam.config import Settings
from airfoilfoam.meshing.base import BoundaryPatch, Mesher, MeshResult, list_meshers
from airfoilfoam.models import (
    AoASpec,
    AirfoilFormat,
    CaseSpec,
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
)
from airfoilfoam.openfoam.runner import (
    DeterministicMeshError,
    InfrastructureError,
    RunResult,
    Runner,
)
from airfoilfoam.storage import JobStore
from airfoilfoam.openfoam.rans_hold import root_entry


FLUID = FluidProperties(density=1.225, dynamic_viscosity=1.81e-5)


def _airfoil(text: str):
    return load_airfoil("naca0012", text, None, AirfoilFormat.auto)


def _fake_polymesh(base: Path, marker: str) -> None:
    poly = base / "constant" / "polyMesh"
    poly.mkdir(parents=True, exist_ok=True)
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        (poly / name).write_text(f"{name} {marker}\n")


class CountingMesher(Mesher):
    name = "test-shared-mesh"

    def __init__(
        self,
        name: str = "test-shared-mesh",
        events: list[tuple[str, float | None]] | None = None,
    ) -> None:
        self.name = name
        self.cache_version = f"{name}-test-v1"
        self.runs = 0
        self.events = events

    def write_inputs(self, case_dir, airfoil, params, chord) -> None:
        (case_dir / "system").mkdir(parents=True, exist_ok=True)
        (case_dir / "system" / "blockMeshDict").write_text("// test\n")
        if self.name == "cartesian2d-external-boundary-layer":
            from airfoilfoam.meshing.cartesian2d import Cartesian2DExternalMesh

            Cartesian2DExternalMesh().write_inputs(case_dir, airfoil, params, chord)

    def patches(self, params):
        return [
            BoundaryPatch("airfoil", "wall"),
            BoundaryPatch("inlet", "inlet"),
            BoundaryPatch("outlet", "outlet"),
            BoundaryPatch("frontAndBack", "empty"),
        ]

    def run_mesh(self, case_dir, params, runner):
        self.runs += 1
        if self.events is not None:
            self.events.append((self.name, params.first_cell_height_chords))
        from solver_wall_fixture import wall_mesh

        _fake_polymesh(case_dir, f"build-{self.runs}")
        wall_mesh(case_dir, marker=f"build-{self.runs}")
        if self.name == "cartesian2d-external-boundary-layer":
            (case_dir / "log.cartesian2DMesh").write_text("isolated counting-mesher fixture\n")
        return MeshResult(
            self.patches(params),
            params.span_chords,
            n_cells=7600,
            log=f"nCells: 7600\nmesher: {self.name}\n",
        )


class NoopRunner(Runner):
    external_paths_visible = True

    def run(self, case_dir, command, timeout=7200, monitor=None):
        return RunResult(command=command, returncode=0, stdout="")


def _cache(tmp_path: Path) -> EngineCache:
    return EngineCache(tmp_path / "cache", max_bytes=1024**3)


def _ladder_meshers(monkeypatch, events: list[tuple[str, float | None]]):
    names = (
        pipeline.MESH_RECOVERY_PUBLIC_MESHER,
        "blockmesh-cgrid-finite-edge",
        *pipeline.MESH_RECOVERY_MESHER_CANDIDATES,
    )
    meshers = {name: CountingMesher(name, events) for name in names}
    monkeypatch.setattr(
        pipeline,
        "BlockMeshCGrid",
        lambda **_: meshers["blockmesh-cgrid-finite-edge"],
    )
    monkeypatch.setattr(pipeline, "get_mesher", lambda name: meshers[name])
    return meshers[pipeline.MESH_RECOVERY_PUBLIC_MESHER], meshers


@pytest.mark.parametrize("source", ["clear", "crossed"])
@pytest.mark.parametrize("cached", [False, True])
def test_archived_airfoil_wall_before_mesh_admission(
    tmp_path, sharp_naca0012_selig_text, source, cached
):
    """Use one recipe for both pinned walls. A prior cache hash proves bytes only."""
    from solver_wall_fixture import archived_wall, wall_mesh

    points, faces = archived_wall(source)

    class ArchivedMesh(CountingMesher):
        def run_mesh(self, case_dir, params, runner):
            result = super().run_mesh(case_dir, params, runner)
            wall_mesh(case_dir, points=points, faces=faces)
            return result

    airfoil = _airfoil(sharp_naca0012_selig_text)
    resolved = MeshParams(first_cell_height_chords=0.002)
    mesher, cache = ArchivedMesh(), _cache(tmp_path)
    key = cache.mesh_key(airfoil, 1.0, resolved, mesher=mesher)
    if cached:
        origin = tmp_path / "previous"
        mesher.run_mesh(origin, resolved, NoopRunner())
        assert cache.publish_mesh(key, origin / "constant/polyMesh", n_cells=7600)
    checked = []

    def prepare():
        return pipeline.prepare_mesh(
            tmp_path / "next", airfoil, resolved, 1.0, mesher, NoopRunner(), cache=cache,
            validate=lambda directory, _: checked.append(directory) is None,
        )

    if source == "crossed":
        with pytest.raises(DeterministicMeshError, match="airfoil wall.*cross") as failure:
            prepare()
        assert tasks._terminal_failure_disposition(failure.value) == FailureDisposition.deterministic_mesh
        assert not (cache.mesh_root / key).exists()
        assert not checked
    else:
        assert prepare().extra["meshCacheHit"] is cached
        assert checked == [tmp_path / "next"]
    assert mesher.runs == 1


def _extruded_wall(directory, bottom, top=None):
    from solver_wall_fixture import wall_mesh

    points = [f"({x} {y} {z})" for z, side in (("0", bottom), ("0.01", top or bottom)) for x, y in side]
    n = len(bottom)
    faces = [[i, (i + 1) % n, n + (i + 1) % n, n + i] for i in range(n)]
    # Native face order is not the contour traversal order.
    return wall_mesh(directory, points=points, faces=faces[::2] + faces[1::2])


@pytest.mark.parametrize("plane", ["top", "bottom"])
def test_wall_checks_each_plane_at_decimal_precision(tmp_path, plane):
    from airfoilfoam.meshing.wall import verify_airfoil_wall

    # These endpoints coincide after rounding to double precision. Only one
    # edge strictly crosses its opposite, very close to the finite closure.
    sound = [(0, 1), (1, 1), (1, "1.00000000000000000000000000001"), (0, 2)]
    crossed = [*sound[:2], (1, "0.99999999999999999999999999999"), sound[3]]
    _extruded_wall(tmp_path, sound)
    verify_airfoil_wall(tmp_path)
    _extruded_wall(tmp_path, *([sound, crossed] if plane == "top" else [crossed, sound]))
    with pytest.raises(DeterministicMeshError, match=plane + " crossing"):
        verify_airfoil_wall(tmp_path)


@pytest.mark.parametrize(("outline", "issue"), [
    ([(1, 0), (0, 1), (0, -1)], None),  # sharp, one shared tip ID
    ([(1, 1), (0, 1), (0, 0), (0, -1), (1, -1)], None),  # finite, adjacent straight panels
    ([(1, 0), (0, 1), (0, -1), (1, 0)], "coincident"),  # different IDs at the same tip
    ([(0, 0), (2, 0), (2, 1), (1, 0), (0, 1)], "nonadjacent contact"),
    ([(2, 0), (0, 0), (1, 0), (1, 1), (2, 1)], "overlap"),
])
def test_wall_preserves_actual_closure_and_distinguishes_contact(tmp_path, outline, issue):
    from airfoilfoam.meshing.wall import verify_airfoil_wall

    poly = _extruded_wall(tmp_path, outline)
    for name in ("faces", "points", "boundary"):
        source = poly / name
        source.with_suffix(".gz").write_bytes(gzip.compress(source.read_bytes()))
        source.unlink()
    if issue:
        with pytest.raises(DeterministicMeshError, match=issue):
            verify_airfoil_wall(tmp_path)
    else:
        verify_airfoil_wall(tmp_path)


def test_wall_rejects_malformed_extrusion_and_ambiguous_restart(tmp_path):
    from airfoilfoam.meshing.wall import verify_airfoil_wall
    from solver_wall_fixture import wall_mesh

    points = [f"({x + shift} {y} {z})" for z in (0, 1) for shift in (-2, 2)
              for x, y in ((0, 0), (1, 1), (1, -1))]
    faces = [[i, j, j + 6, i + 6] for i, j in enumerate((1, 2, 0, 4, 5, 3))]
    wall_mesh(tmp_path, points=points, faces=faces)
    with pytest.raises(DeterministicMeshError, match="disconnected loops"):
        verify_airfoil_wall(tmp_path)
    wall_mesh(tmp_path, faces=[[0, 4, 1, 3], [1, 2, 5, 4], [2, 0, 3, 5]])
    with pytest.raises(DeterministicMeshError, match="inconsistent extrusion"):
        verify_airfoil_wall(tmp_path)
    wall_mesh(tmp_path, faces=[[0, 1, 4, 3], [1, 2, 5, 4], [2, 0, 3, 6]])
    with pytest.raises(DeterministicMeshError, match="index"):
        verify_airfoil_wall(tmp_path)
    poly = wall_mesh(tmp_path)
    (poly / "faces.gz").write_bytes(gzip.compress((poly / "faces").read_bytes()))
    with pytest.raises(InfrastructureError, match="ambiguous"):
        verify_airfoil_wall(tmp_path)
    (poly / "faces.gz").unlink()
    shadow = tmp_path / "4.2e-6/polyMesh"
    (shadow / "sets").mkdir(parents=True)
    verify_airfoil_wall(tmp_path)
    (shadow / "points").write_bytes((poly / "points").read_bytes())
    with pytest.raises(InfrastructureError, match="time-specific"):
        verify_airfoil_wall(tmp_path)


@pytest.mark.parametrize(("app", "ranks", "restart", "budgeted"), [
    ("simpleFoam", 1, False, False),
    ("rhoSimpleFoam", 1, True, True),
    ("rhoCentralFoam", 1, False, True),
    ("pimpleFoam", 2, True, True),
    ("rhoPimpleFoam", 2, True, False),
    ("potentialFoam -initialiseUBCs", 1, False, True),
    ("/opt/xfoilfoam-thermophysics/bin/xfoilfoamAcousticStartup", 1, True, True),
])
@pytest.mark.parametrize("local", [True, False])
def test_crossed_reattachment_stops_before_solver_or_decomposition(
    tmp_path, monkeypatch, app, ranks, restart, budgeted, local
):
    from airfoilfoam.openfoam.budget import BudgetedRunner
    from airfoilfoam.openfoam.runner import DockerRunner, LocalRunner
    from solver_wall_fixture import archived_wall, wall_mesh

    case = tmp_path / "case"
    mesh = tmp_path / "shared"
    inner = (LocalRunner if local else DockerRunner)(Settings(_env_file=None, worker_cpu_budget=2))
    runner = BudgetedRunner(inner, 60) if budgeted else inner
    spec = CaseSpec(chord=1, speed=30, aoa_deg=1)
    if budgeted:
        runner.begin_case(spec)

    def launched(*args, **kwargs):
        pytest.fail("No solver, preparation or Docker command may start for a crossed wall")

    monkeypatch.setattr(inner, "run", launched)
    monkeypatch.setattr(inner, "_parallel_solver", launched)
    points, faces = archived_wall("clear")
    wall_mesh(mesh, points=points, faces=faces)
    pipeline._link_mesh(case, mesh, runner)
    # A prior QA success for the recipe cannot vouch for a changed attachment.
    points, faces = archived_wall("crossed")
    wall_mesh(case, points=points, faces=faces)
    with pytest.raises(DeterministicMeshError, match=r"bottom crossing at faces 1 and 258"):
        if app.startswith(("potentialFoam", "/opt/")):
            runner.application(case, app)
        else:
            runner.solver(case, app, ranks, restart=restart)
    if budgeted:
        assert runner.consumed(spec) == 0


def test_shared_mesh_is_validated_before_publish_and_revalidated_on_cache_hit(
    tmp_path, sharp_naca0012_selig_text
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    resolved = MeshParams(first_cell_height_chords=0.002)
    cache = _cache(tmp_path)
    mesher = CountingMesher()
    checked: list[Path] = []

    def validate(mesh_dir: Path, actual: MeshParams) -> bool:
        assert actual == resolved
        assert (mesh_dir / "constant" / "polyMesh" / "points").is_file()
        assert root_entry((mesh_dir / "system/controlDict").read_text(), "writePrecision") == "17"
        checked.append(mesh_dir)
        return True

    pipeline.prepare_mesh(
        tmp_path / "job-1", airfoil, resolved, 1.0, mesher, NoopRunner(),
        cache=cache, validate=validate,
    )
    pipeline.prepare_mesh(
        tmp_path / "job-2", airfoil, resolved, 1.0, mesher, NoopRunner(),
        cache=cache, validate=validate,
    )

    assert mesher.runs == 1
    assert checked == [tmp_path / "job-1", tmp_path / "job-2"]
    key = EngineCache.mesh_key(airfoil, 1.0, resolved, mesher=mesher)
    assert (cache.mesh_root / key / "manifest.json").is_file()


def test_deterministic_rejection_of_cached_mesh_evicts_it(
    tmp_path, sharp_naca0012_selig_text
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    resolved = MeshParams(first_cell_height_chords=0.002)
    cache = _cache(tmp_path)
    mesher = CountingMesher()
    first_dir = tmp_path / "first"
    pipeline.prepare_mesh(first_dir, airfoil, resolved, 1.0, mesher, NoopRunner(), cache=cache)
    key = EngineCache.mesh_key(airfoil, 1.0, resolved, mesher=mesher)
    assert (cache.mesh_root / key).is_dir()

    def reject(_mesh_dir: Path, _actual: MeshParams) -> bool:
        raise DeterministicMeshError("checkMesh reported negative-volume cells")

    with pytest.raises(DeterministicMeshError, match="negative-volume"):
        pipeline.prepare_mesh(
            tmp_path / "second", airfoil, resolved, 1.0, mesher, NoopRunner(),
            cache=cache, validate=reject,
        )

    assert mesher.runs == 1  # a known-bad cache hit is not rebuilt unchanged
    assert not (cache.mesh_root / key).exists()


def test_unavailable_quality_probe_neither_publishes_nor_triggers_recovery(
    tmp_path, sharp_naca0012_selig_text
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    resolved = MeshParams(first_cell_height_chords=0.02)
    cache = _cache(tmp_path)
    mesher = CountingMesher()

    result, actual, recovered = pipeline.prepare_mesh_with_recovery(
        tmp_path / "unknown",
        airfoil,
        resolved,
        1.0,
        mesher,
        NoopRunner(),
        cache=cache,
        validate=lambda _mesh, _resolved: False,
    )

    key = EngineCache.mesh_key(airfoil, 1.0, resolved, mesher=mesher)
    assert result.n_cells == 7600
    assert actual == resolved
    assert recovered is False
    assert mesher.runs == 1
    assert not (cache.mesh_root / key).exists()


@pytest.mark.parametrize(
    "result",
    [
        RunResult(
            command="checkMesh -time 0",
            returncode=1,
            stdout="Mesh non-orthogonality Max: 10 average: 1\nMesh OK.\n",
        ),
        RunResult(
            command="checkMesh -time 0",
            returncode=124,
            stdout="Mesh non-orthogonality Max: 10 average: 1\nMesh OK.\n",
            timed_out=True,
        ),
    ],
    ids=["benign-nonzero", "timeout-with-benign-partial-output"],
)
def test_failed_checkmesh_process_neither_marks_nor_caches_mesh(
    tmp_path, sharp_naca0012_selig_text, result
):
    """Process failure must not become a verified/cached geometry verdict."""
    airfoil = _airfoil(sharp_naca0012_selig_text)
    resolved = MeshParams(first_cell_height_chords=0.002)
    cache = _cache(tmp_path)
    mesher = CountingMesher()
    runner = NoopRunner()
    runner.run = lambda *_args, **_kwargs: result
    mesh_dir = tmp_path / "failed-probe"

    def validate(actual_dir: Path, _actual: MeshParams) -> bool:
        return pipeline._run_transient_mesh_qa_gate(actual_dir, runner, []) is not None

    with pytest.raises(InfrastructureError):
        pipeline.prepare_mesh(
            mesh_dir,
            airfoil,
            resolved,
            1.0,
            mesher,
            runner,
            cache=cache,
            validate=validate,
        )

    key = EngineCache.mesh_key(airfoil, 1.0, resolved, mesher=mesher)
    assert not (mesh_dir / pipeline.SHARED_MESH_QA_MARKER).exists()
    assert not (cache.mesh_root / key).exists()


@pytest.mark.parametrize("failed_checks", [None, {}, [], "0", True, -1])
def test_malformed_shared_mesh_qa_marker_is_unverified(tmp_path, failed_checks):
    """Corrupt marker fields fail closed instead of crashing cache validation."""
    marker = {
        "schemaVersion": 1,
        "maxNonOrthogonalityDeg": 10.0,
        "failedChecks": failed_checks,
        "negativeVolume": False,
    }
    (tmp_path / pipeline.SHARED_MESH_QA_MARKER).write_text(json.dumps(marker))

    assert pipeline.shared_mesh_qa_verified(tmp_path) is False


@pytest.mark.parametrize("finite_trailing_edge", [False, True])
def test_recovery_tries_segmented_candidates_in_order_and_stops_on_early_success(
    tmp_path, sharp_naca0012_selig_text, naca0012_selig_text, monkeypatch, finite_trailing_edge
):
    airfoil = _airfoil(naca0012_selig_text if finite_trailing_edge else sharp_naca0012_selig_text)
    expected_mesher = "blockmesh-cgrid-finite-edge" if finite_trailing_edge else pipeline.MESH_RECOVERY_MESHER_CANDIDATES[0]
    initial = MeshParams(first_cell_height_chords=0.01575)
    cache = _cache(tmp_path)
    events: list[tuple[str, float | None]] = []
    mesher, meshers = _ladder_meshers(monkeypatch, events)
    warnings: list[str] = []

    def validate(_mesh_dir: Path, actual: MeshParams) -> bool:
        if actual.mesher == pipeline.MESH_RECOVERY_PUBLIC_MESHER:
            raise DeterministicMeshError("legacy four-block fold")
        return True

    result, actual, recovered = pipeline.prepare_mesh_with_recovery(
        tmp_path / "mesh",
        airfoil,
        initial,
        0.05,
        mesher,
        NoopRunner(),
        cache=cache,
        validate=validate,
        quality_warnings=warnings,
    )

    assert result.n_cells == 7600
    assert recovered is True
    assert actual.mesher == expected_mesher
    assert actual.first_cell_height_chords == pytest.approx(0.01575)
    assert events == [
        (pipeline.MESH_RECOVERY_PUBLIC_MESHER, 0.01575),
        (expected_mesher, 0.01575),
    ]
    assert any(actual.mesher in warning for warning in warnings)
    initial_key = EngineCache.mesh_key(airfoil, 0.05, initial, mesher=mesher)
    repaired_key = EngineCache.mesh_key(
        airfoil, 0.05, actual, mesher=meshers[actual.mesher]
    )
    assert not (cache.mesh_root / initial_key).exists()
    assert (cache.mesh_root / repaired_key / "manifest.json").is_file()


def test_recovery_retries_each_candidate_at_bounded_wall_height_only_after_typed_failure(
    tmp_path, sharp_naca0012_selig_text, monkeypatch
):
    """Production-shaped recall: low-speed 20-32C needed the 0.006c cap."""
    airfoil = _airfoil(sharp_naca0012_selig_text)
    initial = MeshParams(first_cell_height_chords=0.01575)
    events: list[tuple[str, float | None]] = []
    mesher, _meshers = _ladder_meshers(monkeypatch, events)
    first_candidate = pipeline.MESH_RECOVERY_MESHER_CANDIDATES[0]

    def validate(_mesh_dir: Path, actual: MeshParams) -> bool:
        if actual.mesher == pipeline.MESH_RECOVERY_PUBLIC_MESHER:
            raise DeterministicMeshError("legacy four-block fold")
        if (
            actual.mesher == first_candidate
            and actual.first_cell_height_chords
            > pipeline.MESH_RECOVERY_MAX_FIRST_CELL_HEIGHT_CHORDS
        ):
            raise DeterministicMeshError("low-speed first-wall skew")
        return True

    _result, actual, recovered = pipeline.prepare_mesh_with_recovery(
        tmp_path / "mesh",
        airfoil,
        initial,
        0.05,
        mesher,
        NoopRunner(),
        validate=validate,
    )

    assert recovered is True
    assert actual.mesher == first_candidate
    assert actual.first_cell_height_chords == pytest.approx(0.006)
    assert events == [
        (pipeline.MESH_RECOVERY_PUBLIC_MESHER, 0.01575),
        (first_candidate, 0.01575),
        (first_candidate, 0.006),
    ]


def test_recovered_mesh_evidence_is_checksummed_cached_and_archived_per_point(
    tmp_path, sharp_naca0012_selig_text, monkeypatch
):
    """A repaired point retains exact setup, QA, and failed-attempt proof."""
    airfoil = _airfoil(sharp_naca0012_selig_text)
    initial = MeshParams(first_cell_height_chords=0.01575)
    events: list[tuple[str, float | None]] = []
    mesher, meshers = _ladder_meshers(monkeypatch, events)
    cache = _cache(tmp_path)
    mesh_dir = tmp_path / "mesh"

    def validate(actual_dir: Path, actual: MeshParams) -> bool:
        if actual.mesher == pipeline.MESH_RECOVERY_PUBLIC_MESHER:
            (actual_dir / "log.checkMesh").write_text(
                "Mesh non-orthogonality Max: 94 average: 30\n"
                "*** negative volume cells\nFailed 1 mesh checks.\n"
            )
            raise DeterministicMeshError("checkMesh reported negative-volume cells")
        qa = pipeline.MeshQaResult(
            max_non_ortho_deg=54.0,
            failed_checks=0,
            negative_volume=False,
        )
        (actual_dir / "log.checkMesh").write_text(
            "Mesh non-orthogonality Max: 54 average: 18\nMesh OK.\n"
        )
        pipeline.write_shared_mesh_qa_marker(actual_dir, qa)
        return True

    result, actual, recovered = pipeline.prepare_mesh_with_recovery(
        mesh_dir,
        airfoil,
        initial,
        0.05,
        mesher,
        NoopRunner(),
        cache=cache,
        validate=validate,
    )

    assert recovered is True and result.n_cells == 7600
    assert pipeline.shared_mesh_evidence_verified(mesh_dir)
    evidence_dir = mesh_dir / pipeline.SHARED_MESH_EVIDENCE_DIR
    manifest_path = evidence_dir / pipeline.SHARED_MESH_EVIDENCE_MANIFEST
    manifest = json.loads(manifest_path.read_text())
    expected_digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    checksum = evidence_dir / pipeline.SHARED_MESH_EVIDENCE_CHECKSUM
    assert checksum.read_text().split()[0] == expected_digest
    assert manifest["meshRecoveryVersion"] == 3
    assert manifest["status"] == "verified"
    assert manifest["actualMesh"]["params"]["mesher"] == actual.mesher
    assert manifest["actualMesh"]["params"]["first_cell_height_chords"] == pytest.approx(
        actual.first_cell_height_chords
    )
    assert manifest["actualMesh"]["mesher"] == {
        "name": actual.mesher,
        "cacheVersion": meshers[actual.mesher].cache_version,
    }
    identity = manifest["resolvedMeshIdentity"]
    assert identity["schemaVersion"] == 1
    assert len(identity["contentSha256"]) == 64
    assert len(identity["recipeSha256"]) == 64
    assert identity["fileCount"] == 5
    assert identity["logicalByteSize"] > 0
    assert manifest["qaVerdict"]["maxNonOrthogonalityDeg"] == pytest.approx(54.0)
    assert manifest["attempts"][0]["disposition"] == "deterministic_mesh"
    assert manifest["attempts"][0]["mesher"]["name"] == pipeline.MESH_RECOVERY_PUBLIC_MESHER
    assert "negative-volume" in manifest["attempts"][0]["error"]["message"]
    assert "94" in manifest["attempts"][0]["files"]["checkMeshLog"]["tail"]
    assert manifest["attempts"][-1]["disposition"] == "accepted"
    assert all(
        manifest["artifacts"][name] is not None
        for name in ("blockMeshDict", "blockMeshLog", "checkMeshLog", "qaMarker")
    )

    cache_key = EngineCache.mesh_key(
        airfoil,
        0.05,
        actual,
        mesher=meshers[actual.mesher],
    )
    cached_entry = cache.mesh_root / cache_key
    assert (cached_entry / "meshEvidence" / "manifest.json").is_file()
    cached_manifest = json.loads((cached_entry / "manifest.json").read_text())
    assert cached_manifest["resolvedMeshIdentity"] == identity

    point_case = tmp_path / "point"
    pipeline._link_mesh(point_case, mesh_dir, NoopRunner())
    outcome = pipeline.CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=30.0, aoa_deg=7.0),
        reynolds=100_000.0,
    )
    pipeline._archive_case_evidence(
        point_case,
        point_case,
        outcome,
        requested_fields=[],
    )
    archived_manifest = (
        point_case
        / "evidence"
        / "openfoam"
        / "mesh_evidence"
        / pipeline.SHARED_MESH_EVIDENCE_MANIFEST
    )
    assert archived_manifest.read_bytes() == manifest_path.read_bytes()
    point_evidence = json.loads(
        (point_case / "evidence" / "evidence_manifest.json").read_text()
    )
    archived_paths = {entry["path"] for entry in point_evidence["files"]}
    assert "openfoam/mesh_evidence/manifest.json" in archived_paths
    assert "openfoam/mesh_evidence/manifest.sha256" in archived_paths


def test_resolved_mesh_identity_hashes_logical_gzip_members(tmp_path):
    """Compression metadata must not turn the same OpenFOAM mesh into a new series."""
    mesh_dir = tmp_path / "mesh"
    _fake_polymesh(mesh_dir, "v1")
    resolved = MeshParams(first_cell_height_chords=0.002)
    mesher = CountingMesher()

    raw = pipeline.resolved_mesh_identity(mesh_dir, resolved, mesher, 1.0)

    points = mesh_dir / "constant" / "polyMesh" / "points"
    points_bytes = points.read_bytes()
    points.unlink()
    # Different gzip metadata is intentionally irrelevant: identity is over
    # the logical decompressed member and the normalized suffix-free path.
    (points.with_suffix(".gz")).write_bytes(gzip.compress(points_bytes, mtime=1))
    compressed = pipeline.resolved_mesh_identity(mesh_dir, resolved, mesher, 1.0)

    assert compressed["contentSha256"] == raw["contentSha256"]
    assert compressed["recipeSha256"] == raw["recipeSha256"]
    assert compressed["fileCount"] == raw["fileCount"]
    assert compressed["logicalByteSize"] == raw["logicalByteSize"]

    changed_recipe = pipeline.resolved_mesh_identity(
        mesh_dir,
        resolved.model_copy(update={"first_cell_height_chords": 0.004}),
        mesher,
        1.0,
    )
    assert changed_recipe["contentSha256"] == raw["contentSha256"]
    assert changed_recipe["recipeSha256"] != raw["recipeSha256"]


def test_link_mesh_replaces_stale_evidence_symlink_with_verified_copy(tmp_path):
    """Point provenance cannot remain linked to mutable shared job storage."""
    source = tmp_path / "source"
    source_evidence = source / pipeline.SHARED_MESH_EVIDENCE_DIR
    source_evidence.mkdir(parents=True)
    manifest = {
        "schemaVersion": pipeline.SHARED_MESH_EVIDENCE_SCHEMA_VERSION,
        "artifacts": {},
    }
    manifest_path = source_evidence / pipeline.SHARED_MESH_EVIDENCE_MANIFEST
    manifest_path.write_text(json.dumps(manifest))
    digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    (source_evidence / pipeline.SHARED_MESH_EVIDENCE_CHECKSUM).write_text(
        f"{digest}  {pipeline.SHARED_MESH_EVIDENCE_MANIFEST}\n"
    )
    _fake_polymesh(source, "source")

    mutable_old = tmp_path / "mutable-old"
    mutable_old.mkdir()
    point = tmp_path / "point"
    point.mkdir()
    (point / pipeline.SHARED_MESH_EVIDENCE_DIR).symlink_to(
        mutable_old,
        target_is_directory=True,
    )

    pipeline._link_mesh(point, source, NoopRunner())

    copied = point / pipeline.SHARED_MESH_EVIDENCE_DIR
    assert copied.is_dir() and not copied.is_symlink()
    assert pipeline.shared_mesh_evidence_verified(point)
    assert (
        copied / pipeline.SHARED_MESH_EVIDENCE_MANIFEST
    ).read_bytes() == manifest_path.read_bytes()


def test_all_deterministic_candidates_exhaust_in_exact_order_with_real_diagnostics(
    tmp_path, sharp_naca0012_selig_text, monkeypatch
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    initial = MeshParams(first_cell_height_chords=0.01575)
    events: list[tuple[str, float | None]] = []
    mesher, _meshers = _ladder_meshers(monkeypatch, events)

    def reject(mesh_dir: Path, actual: MeshParams) -> bool:
        (mesh_dir / "log.checkMesh").write_text(
            f"real-log-{actual.mesher}-{actual.first_cell_height_chords}\n"
        )
        raise DeterministicMeshError(f"typed rejection for {actual.mesher}")

    with pytest.raises(DeterministicMeshError) as raised:
        pipeline.prepare_mesh_with_recovery(
            tmp_path / "mesh",
            airfoil,
            initial,
            0.05,
            mesher,
            NoopRunner(),
            validate=reject,
        )

    expected = [(pipeline.MESH_RECOVERY_PUBLIC_MESHER, 0.01575)]
    for name in pipeline.MESH_RECOVERY_MESHER_CANDIDATES:
        expected.extend(((name, 0.01575), (name, 0.006)))
        if name in pipeline.MESH_RECOVERY_FINE_WALL_MESHERS:
            expected.append((name, 0.003))
    assert events == expected
    message = str(raised.value)
    assert f"exhausted after {len(expected)} deterministic attempts" in message
    assert "real-log-blockmesh-cgrid-0.01575" in message
    assert (
        f"real-log-{pipeline.MESH_RECOVERY_MESHER_CANDIDATES[-1]}-0.003"
        in message
    )
    for name in (pipeline.MESH_RECOVERY_PUBLIC_MESHER, *pipeline.MESH_RECOVERY_MESHER_CANDIDATES):
        assert f"mesher={name}" in message


def test_infrastructure_failure_stops_ladder_without_cap_or_next_candidate(
    tmp_path, sharp_naca0012_selig_text, monkeypatch
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    initial = MeshParams(first_cell_height_chords=0.01575)
    events: list[tuple[str, float | None]] = []
    mesher, _meshers = _ladder_meshers(monkeypatch, events)

    def validate(_mesh_dir: Path, actual: MeshParams) -> bool:
        if actual.mesher == pipeline.MESH_RECOVERY_PUBLIC_MESHER:
            raise DeterministicMeshError("legacy four-block fold")
        raise InfrastructureError("checkMesh launcher unavailable")

    with pytest.raises(InfrastructureError, match="launcher unavailable"):
        pipeline.prepare_mesh_with_recovery(
            tmp_path / "mesh",
            airfoil,
            initial,
            0.05,
            mesher,
            NoopRunner(),
            validate=validate,
        )

    assert events == [
        (pipeline.MESH_RECOVERY_PUBLIC_MESHER, 0.01575),
        (pipeline.MESH_RECOVERY_MESHER_CANDIDATES[0], 0.01575),
    ]


@pytest.mark.parametrize(
    ("failure", "expected_disposition"),
    [
        (
            DeterministicMeshError(
                "blockMesh segmented topology preflight failed: recovery exhausted "
                "after "
                f"{1 + 2 * len(pipeline.MESH_RECOVERY_MESHER_CANDIDATES) + len(pipeline.MESH_RECOVERY_FINE_WALL_MESHERS)} "
                "deterministic attempts"
            ),
            FailureDisposition.deterministic_mesh,
        ),
        (
            InfrastructureError(
                "blockMesh process disappeared before topology preflight completed"
            ),
            FailureDisposition.infrastructure,
        ),
        (RuntimeError("unexpected worker wrapper failure"), None),
    ],
    ids=("preflight-exhausted", "infrastructure", "untyped"),
)
def test_terminal_pre_angle_failure_serializes_typed_job_disposition_without_points(
    tmp_path, monkeypatch, failure, expected_disposition
):
    settings = Settings(data_dir=tmp_path / "data")
    store = JobStore(settings)
    request = PolarRequest(
        airfoil={
            "name": "typed-job-failure",
            "points": [[1, 0], [0.5, 0.1], [0, 0], [0.5, -0.1], [1, 0]],
        },
        aoa=AoASpec(angles=[-5.0, 0.0, 5.0]),
    )
    job_id = f"job-{type(failure).__name__}"
    store.create(job_id, request)
    monkeypatch.setattr(tasks, "get_settings", lambda: settings)
    monkeypatch.setattr(tasks, "install_subprocess_signal_handlers", lambda: None)

    def fail_before_angle_fanout(*_args, **_kwargs):
        raise failure

    monkeypatch.setattr(tasks, "execute_job", fail_before_angle_fanout)

    with pytest.raises(type(failure), match=str(failure)):
        tasks.run_polar(job_id, request.model_dump_json())

    status = store.read_status(job_id)
    result = store.read_result(job_id)
    assert status is not None
    assert result is not None
    assert status.failure_disposition == expected_disposition
    assert result.failure_disposition == expected_disposition
    assert result.polars == []
    status_payload = json.loads((store.job_dir(job_id) / "status.json").read_text())
    result_payload = json.loads((store.job_dir(job_id) / "result.json").read_text())
    expected_wire_value = (
        expected_disposition.value if expected_disposition is not None else None
    )
    assert status_payload["failure_disposition"] == expected_wire_value
    assert result_payload["failure_disposition"] == expected_wire_value


def test_worker_cancellation_preserves_incrementally_published_cases(
    tmp_path, monkeypatch
):
    settings = Settings(data_dir=tmp_path / "data")
    store = JobStore(settings)
    request = PolarRequest(
        airfoil={
            "name": "cancelled-partial",
            "points": [[1, 0], [0.5, 0.1], [0, 0], [0.5, -0.1], [1, 0]],
        },
        aoa=AoASpec(angles=[9.0, 10.0]),
    )
    job_id = "cancelled-partial-worker"
    store.create(job_id, request)
    monkeypatch.setattr(tasks, "get_settings", lambda: settings)
    monkeypatch.setattr(tasks, "install_subprocess_signal_handlers", lambda: None)

    completed_case = PolarPoint(
        case_slug="c1_u30_a9",
        aoa_deg=9.0,
        cl=0.9,
        cd=0.03,
        cm=-0.02,
        cl_cd=30.0,
        converged=True,
        unsteady=True,
        fidelity="urans_precalc",
    )

    def publish_then_cancel(*_args, **_kwargs):
        store.write_result(
            JobResult(
                job_id=job_id,
                state=JobState.running,
                polars=[
                    Polar(
                        speed=30.0,
                        chord=1.0,
                        reynolds=2_000_000.0,
                        points=[completed_case],
                    )
                ],
            )
        )
        raise JobCancelled("cancelled after partial publication")

    monkeypatch.setattr(tasks, "execute_job", publish_then_cancel)

    assert tasks.run_polar(job_id, request.model_dump_json()) == {
        "job_id": job_id,
        "state": "cancelled",
    }

    result = store.read_result(job_id)
    assert result is not None
    assert result.state is JobState.cancelled
    assert result.message == "cancelled"
    assert [point.case_slug for point in result.polars[0].points] == ["c1_u30_a9"]


def test_non_default_mesher_deterministic_failure_does_not_change_user_strategy(
    tmp_path, sharp_naca0012_selig_text, monkeypatch
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    actual = MeshParams(mesher="custom-public", first_cell_height_chords=0.01575)
    events: list[tuple[str, float | None]] = []
    mesher = CountingMesher("custom-public", events)
    monkeypatch.setattr(
        pipeline,
        "get_mesher",
        lambda _name: pytest.fail("custom mesher failure must not enter blockMesh recovery"),
    )

    with pytest.raises(DeterministicMeshError, match="custom deterministic failure"):
        pipeline.prepare_mesh_with_recovery(
            tmp_path / "mesh",
            airfoil,
            actual,
            0.05,
            mesher,
            NoopRunner(),
            validate=lambda _mesh, _actual: (_ for _ in ()).throw(
                DeterministicMeshError("custom deterministic failure")
            ),
        )

    assert events == [("custom-public", 0.01575)]


def test_cached_candidate_rejection_evicts_only_that_candidate(
    tmp_path, sharp_naca0012_selig_text
):
    airfoil = _airfoil(sharp_naca0012_selig_text)
    cache = _cache(tmp_path)
    first_name, other_name = pipeline.MESH_RECOVERY_MESHER_CANDIDATES[:2]
    first = CountingMesher(first_name)
    other = CountingMesher(other_name)
    first_params = MeshParams(mesher=first_name, first_cell_height_chords=0.006)
    other_params = MeshParams(mesher=other_name, first_cell_height_chords=0.006)

    pipeline.prepare_mesh(
        tmp_path / "first-source", airfoil, first_params, 0.05, first, NoopRunner(), cache=cache
    )
    pipeline.prepare_mesh(
        tmp_path / "other-source", airfoil, other_params, 0.05, other, NoopRunner(), cache=cache
    )
    first_key = EngineCache.mesh_key(airfoil, 0.05, first_params, mesher=first)
    other_key = EngineCache.mesh_key(airfoil, 0.05, other_params, mesher=other)

    with pytest.raises(DeterministicMeshError, match="cached candidate invalid"):
        pipeline.prepare_mesh(
            tmp_path / "first-consumer",
            airfoil,
            first_params,
            0.05,
            first,
            NoopRunner(),
            cache=cache,
            validate=lambda _mesh, _actual: (_ for _ in ()).throw(
                DeterministicMeshError("cached candidate invalid")
            ),
        )

    assert not (cache.mesh_root / first_key).exists()
    assert (cache.mesh_root / other_key / "manifest.json").is_file()


def test_public_mesher_registry_hides_internal_recovery_candidates():
    assert MeshParams().mesher == pipeline.MESH_RECOVERY_PUBLIC_MESHER
    assert pipeline.MESH_RECOVERY_PUBLIC_MESHER in list_meshers()
    for name in pipeline.MESH_RECOVERY_MESHER_CANDIDATES:
        assert name not in list_meshers()
        assert name in list_meshers(include_internal=True)


def test_verified_shared_mesh_skips_per_angle_checkmesh(tmp_path, monkeypatch):
    """A 26-angle fan-out must not execute the same mesh QA 26 times."""
    shared = tmp_path / "shared"
    shared.mkdir()
    pipeline.write_shared_mesh_qa_marker(
        shared,
        pipeline.MeshQaResult(max_non_ortho_deg=64.0),
    )
    calls: list[str] = []

    class FakeCaseBuilder:
        def __init__(self, *args, **kwargs):
            pass

        def write(self, case_dir):
            (Path(case_dir) / "0").mkdir(parents=True, exist_ok=True)

    class FakeRunner:
        def application(self, _case_dir, command, *args, **kwargs):
            calls.append(command)
            if command.startswith("checkMesh"):
                raise AssertionError("verified shared mesh must not be checked per angle")
            return SimpleNamespace(
                ok=True,
                stdout=f"{command} ok",
                check=lambda: SimpleNamespace(stdout=f"{command} ok"),
            )

        def solver(self, _case_dir, application, *args, **kwargs):
            calls.append(application)
            return SimpleNamespace(
                ok=True,
                stdout=f"{application} ok",
                check=lambda: SimpleNamespace(stdout=f"{application} ok"),
            )

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)
    monkeypatch.setattr(pipeline, "_link_mesh", lambda *args, **kwargs: None)

    pipeline._prepare_transient_case(
        tmp_path / "angle",
        airfoil=SimpleNamespace(name="test", contour=[]),
        resolved=MeshParams(first_cell_height_chords=0.006),
        spec=CaseSpec(chord=0.05, speed=30.0, aoa_deg=10.0),
        fluid=FLUID,
        roughness=RoughnessParams(),
        solver_params=SolverParams(force_transient=True),
        runner=FakeRunner(),
        n_proc=1,
        timeout=60,
        shared_mesh_dir=shared,
    )

    assert not any(command.startswith("checkMesh") for command in calls)
