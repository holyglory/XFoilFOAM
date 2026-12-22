"""Persistent mesh cache + solution-seed cache: keys, atomicity, LRU, seeding."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from airfoilfoam import cache as cache_module
from airfoilfoam import physics
from airfoilfoam.openfoam.dialects import OPENCFD_2606_IDENTITY
from airfoilfoam.airfoil import load_airfoil
from airfoilfoam.cache import MANIFEST_NAME, EngineCache
from airfoilfoam.meshing.blockmesh import BlockMeshCGrid
from airfoilfoam.meshing.base import BoundaryPatch, Mesher, MeshResult, get_mesher
from airfoilfoam.models import (
    AirfoilFormat,
    CaseSpec,
    FluidProperties,
    MeshParams,
    RoughnessParams,
    SolverParams,
    TurbulenceModel,
    TurbulenceParams,
    EngineIdentity,
)
from airfoilfoam.openfoam.runner import Runner, RunResult
from airfoilfoam.pipeline import (
    CaseOutcome,
    _publish_steady_seed,
    _solve_cold_marched,
    _try_seed_initial_field,
    prepare_mesh,
    resolve_mesh_params,
)

FLUID = FluidProperties(density=1.225, kinematic_viscosity=1.5e-5)

# The explicit solver-admission page is bounded independently of ordinary HZ
# parking.  32,000 entries also bounds the per-member ZIP-header/proof work
# (the current mesh shape has seven payload members plus its manifest) before
# any retirement.
SOLVER_ADMISSION_MAX_BYTES = 60 * 1024**3
SOLVER_ADMISSION_MAX_ENTRIES = 32_000


def _airfoil(text: str, name: str = "naca0012"):
    return load_airfoil(name, text, None, AirfoilFormat.auto)


def _resolved(chord: float = 1.0, speed: float = 50.0, **overrides) -> MeshParams:
    return resolve_mesh_params(
        MeshParams(**overrides), CaseSpec(chord=chord, speed=speed, aoa_deg=0.0), FLUID
    )


def _cache(tmp_path: Path, max_bytes: int = 10 * 1024**3) -> EngineCache:
    return EngineCache(tmp_path / "cache", max_bytes=max_bytes, engine_identity=OPENCFD_2606_IDENTITY)


def _fake_polymesh(base: Path, marker: str = "v1") -> Path:
    pm = base / "constant" / "polyMesh"
    pm.mkdir(parents=True, exist_ok=True)
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        (pm / name).write_text(f"fake {name} {marker}\n")
    return pm


def _fake_time_dir(base: Path, name: str = "600", marker: str = "donor") -> Path:
    td = base / name
    td.mkdir(parents=True, exist_ok=True)
    for field in ("U", "p", "phi", "k", "omega", "nut"):
        (td / field).write_text(f"fake {field} field from {marker}\n")
    # non-field content that must NOT be carried into seeds
    (td / "uniform").mkdir(exist_ok=True)
    (td / "uniform" / "time").write_text("time data\n")
    return td


class CountingMesher(Mesher):
    """blockMesh stand-in that writes a fake polyMesh and counts invocations."""

    name = "counting"

    def __init__(self):
        self.mesh_runs = 0

    def write_inputs(self, case_dir: Path, airfoil, params: MeshParams, chord: float) -> None:
        path = case_dir / "system" / "blockMeshDict"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"// fake blockMeshDict chord={chord:g}\n")

    def patches(self, params: MeshParams) -> list[BoundaryPatch]:
        return [
            BoundaryPatch("airfoil", "wall"),
            BoundaryPatch("inlet", "inlet"),
            BoundaryPatch("outlet", "outlet"),
            BoundaryPatch("frontAndBack", "empty"),
        ]

    def run_mesh(self, case_dir: Path, params: MeshParams, runner: Runner) -> MeshResult:
        self.mesh_runs += 1
        from solver_wall_fixture import wall_mesh

        _fake_polymesh(case_dir, marker=f"build{self.mesh_runs}")
        wall_mesh(case_dir, marker=f"build{self.mesh_runs}")
        return MeshResult(patches=self.patches(params), span_chords=params.span_chords, n_cells=1234)


class FakeRunner(Runner):
    """Records every OpenFOAM command instead of executing it."""

    external_paths_visible = True

    def __init__(self):
        super().__init__()
        self.commands: list[str] = []

    def run(self, case_dir: Path, command: str, timeout: int = 7200, monitor=None) -> RunResult:
        self.commands.append(command)
        if "boundaryField.inlet.type -value" in command:
            return RunResult(command=command, returncode=0, stdout="fixedValue\n")
        if "boundaryField.outlet.type -value" in command:
            return RunResult(command=command, returncode=0, stdout="inletOutlet\n")
        return RunResult(command=command, returncode=0, stdout="")

    def count(self, prefix: str) -> int:
        return sum(1 for c in self.commands if c.startswith(prefix))


def _minimal_cache_manifest(entry: Path, *, kind: str, size: int, namespace: str) -> None:
    entry.mkdir(parents=True, exist_ok=True)
    (entry / MANIFEST_NAME).write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "engineNamespace": namespace,
                "kind": kind,
                "key": entry.name,
                "byteSize": size,
                "files": [{"path": "unused", "sha256": "0" * 64, "byteSize": size}],
            }
        )
    )


def _raw_deflate_level1(data: bytes) -> bytes:
    import zlib

    compressor = zlib.compressobj(level=1, method=zlib.DEFLATED, wbits=-15)
    return compressor.compress(data) + compressor.flush()


def _expected_solver_admission_proof(entry: Path, item: dict) -> dict:
    """Build the independent level-1 raw-deflate and ZIP-header expectation."""
    import hashlib
    import struct
    import zipfile
    import zlib

    members = {}
    rows = []
    offset = 0
    headers = hashlib.sha256()
    for name in sorted(item["files"]):
        raw = (entry / name).read_bytes()
        compressed = _raw_deflate_level1(raw)
        crc32 = zlib.crc32(raw) & 0xFFFFFFFF
        members[name] = {
            "compressedBytes": len(compressed),
            "compressedSha256": hashlib.sha256(compressed).hexdigest(),
            "crc32": crc32,
        }
        encoded = name.encode("ascii")
        local = struct.pack(
            "<4s5H3I2H",
            b"PK\x03\x04", 45, 0, zipfile.ZIP_DEFLATED, 0, 33,
            crc32, 0xFFFFFFFF, 0xFFFFFFFF, len(encoded), 20,
        ) + encoded + struct.pack("<HHQQ", 1, 16, len(raw), len(compressed))
        central = struct.pack(
            "<4s6H3I5H2I",
            b"PK\x01\x02", (3 << 8) | 45, 45, 0, zipfile.ZIP_DEFLATED, 0, 33,
            crc32, len(compressed), len(raw), len(encoded), 0, 0, 0, 0,
            0o600 << 16, offset,
        ) + encoded
        headers.update(local)
        rows.append((local, compressed, central))
        offset += len(local) + len(compressed)
    central_size = sum(len(row[2]) for row in rows)
    trailer = struct.pack(
        "<4s4H2IH", b"PK\x05\x06", 0, 0, len(rows), len(rows), central_size, offset, 0,
    )
    for row in rows:
        headers.update(row[2])
    headers.update(trailer)
    return {
        "members": members,
        "zipBytes": offset + central_size + len(trailer),
        "headersSha256": headers.hexdigest(),
    }


# --------------------------------------------------------------------------- #
# Keys
# --------------------------------------------------------------------------- #
def test_cache_cap_and_stats_are_global_across_engine_namespaces(tmp_path):
    shared = tmp_path / "cache"
    foundation_identity = EngineIdentity(
        family="openfoam",
        distribution="foundation",
        version="14",
        numerics_revision="1",
        adapter_contract_version=1,
    )
    foundation_root = shared / "engines" / foundation_identity.compatibility_key.replace(":", "_")
    legacy_entry = shared / "mesh" / ("a" * 64)
    foundation_entry = foundation_root / "seed" / ("b" * 64) / "a0_adapter"
    _minimal_cache_manifest(
        legacy_entry,
        kind="mesh",
        size=100,
        namespace="openfoam:opencfd:2406:numerics-1",
    )
    _minimal_cache_manifest(
        foundation_entry,
        kind="seed",
        size=100,
        namespace=foundation_identity.compatibility_key,
    )
    os.utime(legacy_entry / MANIFEST_NAME, (1, 1))
    os.utime(foundation_entry / MANIFEST_NAME, (2, 2))

    foundation_cache = EngineCache(
        foundation_root,
        max_bytes=150,
        engine_identity=foundation_identity,
        shared_root=shared,
    )
    foundation_cache.evict_to_cap()

    assert not legacy_entry.exists()
    assert foundation_entry.exists()
    stats = EngineCache(shared, max_bytes=150).stats()
    assert stats["mesh_entries"] == 0
    assert stats["seed_entries"] == 1
    assert stats["total_bytes"] == 100
    assert stats["namespaces"][foundation_identity.compatibility_key]["total_bytes"] == 100


def test_mesh_key_stable_for_identical_inputs(naca0012_selig_text):
    af1 = _airfoil(naca0012_selig_text)
    af2 = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    assert EngineCache.mesh_key(af1, 1.0, resolved) == EngineCache.mesh_key(af2, 1.0, resolved)


def test_mesh_key_changes_with_chord_params_and_geometry(naca0012_selig_text, naca2412_points, monkeypatch):
    af = _airfoil(naca0012_selig_text)
    other = load_airfoil("naca2412", None, naca2412_points, AirfoilFormat.auto)
    resolved = _resolved()
    base = EngineCache.mesh_key(af, 1.0, resolved)
    assert EngineCache.mesh_key(af, 0.5, resolved) != base
    assert EngineCache.mesh_key(af, 1.0, resolved.model_copy(update={"n_surface": 131})) != base
    assert EngineCache.mesh_key(other, 1.0, resolved) != base
    # resolved first-cell height (sized from y+/speed) is part of the key
    finer = _resolved(speed=25.0)
    assert EngineCache.mesh_key(af, 1.0, finer) != base
    monkeypatch.setattr(cache_module, "MESH_WRITE_PRECISION", 6)
    rounded = EngineCache.mesh_key(af, 1.0, resolved)
    assert rounded != base
    assert EngineCache.seed_key(rounded, FLUID, 50.0) != EngineCache.seed_key(base, FLUID, 50.0)


def test_mesh_key_changes_with_mesher_topology_version(naca0012_selig_text):
    """Legacy four-block meshes/seeds must not cross into repaired topology.

    The params and real geometry are intentionally byte-identical: only a
    mesher implementation version bump differentiates the cached evidence.
    """
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    legacy = BlockMeshCGrid()
    next_version = BlockMeshCGrid()
    next_version.cache_version = "must-catch-next-topology"
    base_mesh = EngineCache.mesh_key(af, 1.0, resolved, mesher=legacy)
    base_seed = EngineCache.seed_key(base_mesh, FLUID, 50.0)

    repaired_mesh = EngineCache.mesh_key(af, 1.0, resolved, mesher=next_version)
    repaired_seed = EngineCache.seed_key(repaired_mesh, FLUID, 50.0)

    assert repaired_mesh != base_mesh
    assert repaired_seed != base_seed


def test_mesh_key_uses_actual_mesher_even_when_params_still_name_public_default(
    naca0012_selig_text,
):
    """A recovery build must never inherit the request mesher's cache identity."""
    af = _airfoil(naca0012_selig_text)
    request_level = _resolved()
    public = get_mesher("blockmesh-cgrid")
    recovery_20 = get_mesher("blockmesh-cgrid-segmented-normal-20")
    recovery_24 = get_mesher("blockmesh-cgrid-segmented-normal-24")

    public_key = EngineCache.mesh_key(af, 1.0, request_level, mesher=public)
    recovery_20_key = EngineCache.mesh_key(
        af, 1.0, request_level, mesher=recovery_20
    )
    recovery_24_key = EngineCache.mesh_key(
        af, 1.0, request_level, mesher=recovery_24
    )

    assert len({public_key, recovery_20_key, recovery_24_key}) == 3


def test_seed_key_scopes_fluid_and_speed(naca0012_selig_text):
    af = _airfoil(naca0012_selig_text)
    mesh_key = EngineCache.mesh_key(af, 1.0, _resolved())
    base = EngineCache.seed_key(mesh_key, FLUID, 50.0)
    assert EngineCache.seed_key(mesh_key, FLUID, 50.0) == base
    assert EngineCache.seed_key(mesh_key, FLUID, 40.0) != base
    thick = FluidProperties(density=1000.0, kinematic_viscosity=1.0e-6)
    assert EngineCache.seed_key(mesh_key, thick, 50.0) != base
    # nu given as mu/rho vs kinematic: same physical fluid -> same key
    same = FluidProperties(density=1.225, dynamic_viscosity=1.5e-5 * 1.225)
    assert EngineCache.seed_key(mesh_key, same, 50.0) == base


def test_solver_signature_tracks_bc_relevant_fields(monkeypatch):
    base = EngineCache.solver_signature(SolverParams(), RoughnessParams())
    other_model = SolverParams(turbulence=TurbulenceParams(model=TurbulenceModel.spalart_allmaras))
    assert EngineCache.solver_signature(other_model, RoughnessParams()) != base
    rough = RoughnessParams(sand_grain_height=5e-4)
    assert EngineCache.solver_signature(SolverParams(), rough) != base
    # iteration/scheme knobs do not change the 0/ boundary conditions
    more_iters = SolverParams(n_iterations=5000, momentum_scheme="upwind")
    assert EngineCache.solver_signature(more_iters, RoughnessParams()) == base
    assert EngineCache.solver_signature(
        SolverParams(compressible_startup="uniform_freestream"), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_farfield_boundary="total_inlet_static_outlet"), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_energy_form="sensibleEnthalpy"), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_pressure_consistent=True), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_pressure_solver="PBiCGStab"), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_pressure_min_factor=0.1), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_transonic=True), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_energy_advection="upwind"), RoughnessParams()
    ) != base
    assert EngineCache.solver_signature(
        SolverParams(compressible_pressure_energy_order="pressure_first"), RoughnessParams()
    ) != base
    # A solver-march policy change invalidates old accepted-looking fields: a
    # cache entry can be byte-perfect yet come from the alternate A18 branch.
    monkeypatch.setattr(cache_module, "STEADY_RANS_MARCHER_SEED_VERSION", "legacy-march")
    assert EngineCache.solver_signature(SolverParams(), RoughnessParams()) != base


# --------------------------------------------------------------------------- #
# Mesh store: publish/fetch, atomicity, corruption
# --------------------------------------------------------------------------- #
def test_mesh_publish_fetch_roundtrip(tmp_path):
    cache = _cache(tmp_path)
    src = _fake_polymesh(tmp_path / "built")
    assert cache.publish_mesh("k" * 64, src, n_cells=4321)
    assert not any((cache.tmp_root).iterdir())  # staging cleaned up

    dest = tmp_path / "job2" / "constant" / "polyMesh"
    manifest = cache.fetch_mesh("k" * 64, dest)
    assert manifest is not None and manifest["nCells"] == 4321
    assert (dest / "points").read_text() == (src / "points").read_text()


def test_mesh_fetch_misses_and_removes_corrupt_entry(tmp_path):
    cache = _cache(tmp_path)
    src = _fake_polymesh(tmp_path / "built")
    key = "c" * 64
    assert cache.publish_mesh(key, src, n_cells=100)
    entry = cache.mesh_root / key
    # same size, different bytes -> sha256 mismatch
    points = entry / "polyMesh" / "points"
    points.write_text("fake points XX\n")
    assert cache.fetch_mesh(key, tmp_path / "dest") is None
    assert not entry.exists()


def test_partial_entry_without_manifest_is_ignored_and_removed(tmp_path):
    cache = _cache(tmp_path)
    key = "d" * 64
    partial = cache.mesh_root / key / "polyMesh"
    partial.mkdir(parents=True)
    (partial / "points").write_text("half-written\n")
    assert cache.fetch_mesh(key, tmp_path / "dest") is None
    assert not (cache.mesh_root / key).exists()


def test_lru_eviction_respects_cap(tmp_path):
    payload = tmp_path / "payload"
    payload.mkdir()
    (payload / "blob").write_bytes(b"x" * 1000)
    cache = _cache(tmp_path, max_bytes=2500)
    for key, age_s in (("a" * 64, 300), ("b" * 64, 200)):
        assert cache.publish_mesh(key, payload, n_cells=1)
        manifest = cache.mesh_root / key / MANIFEST_NAME
        stat = manifest.stat()
        os.utime(manifest, (stat.st_atime - age_s, stat.st_mtime - age_s))
    # a hit refreshes recency: entry "a" becomes newer than "b"
    assert cache.fetch_mesh("a" * 64, tmp_path / "dest") is not None
    assert cache.publish_mesh("c" * 64, payload, n_cells=1)  # pushes total over cap
    assert cache.total_bytes() <= 2500
    assert (cache.mesh_root / ("a" * 64)).exists()
    assert (cache.mesh_root / ("c" * 64)).exists()
    assert not (cache.mesh_root / ("b" * 64)).exists()  # least recently used


# --------------------------------------------------------------------------- #
# Seed store: nearest-angle selection
# --------------------------------------------------------------------------- #
def test_find_seed_nearest_angle_and_two_degree_boundary(tmp_path):
    cache = _cache(tmp_path)
    donor = _fake_time_dir(tmp_path / "case")
    key, sig = "s" * 64, "sig0123456789ab"
    for angle in (3.0, 6.0):
        assert cache.publish_seed(key, angle, sig, donor, solver="simpleFoam", speed=50.0, fluid=FLUID)

    assert cache.find_seed(key, 4.0, sig).aoa_deg == 3.0
    assert cache.find_seed(key, 5.5, sig).aoa_deg == 6.0
    assert cache.find_seed(key, 8.0, sig).aoa_deg == 6.0  # exactly 2.0 deg away: allowed
    assert cache.find_seed(key, 8.5, sig) is None  # 2.5 deg away: too far
    assert cache.find_seed(key, 0.5, sig) is None


def test_find_seed_scopes_key_and_solver_signature(tmp_path):
    cache = _cache(tmp_path)
    donor = _fake_time_dir(tmp_path / "case")
    assert cache.publish_seed("s" * 64, 4.0, "sigA", donor, solver="simpleFoam", speed=50.0, fluid=FLUID)
    assert cache.find_seed("t" * 64, 4.0, "sigA") is None  # other (mesh,fluid,speed) key
    assert cache.find_seed("s" * 64, 4.0, "sigB") is None  # incompatible solver signature


def test_publish_seed_takes_only_field_files(tmp_path):
    cache = _cache(tmp_path)
    donor = _fake_time_dir(tmp_path / "case")
    key = "u" * 64
    assert cache.publish_seed(key, 2.0, "sig", donor, solver="simpleFoam", speed=50.0, fluid=FLUID)
    hit = cache.find_seed(key, 2.0, "sig")
    copied = cache.materialize_seed(hit, tmp_path / "zero")
    assert "U" in copied and "p" in copied and "phi" in copied
    assert "uniform" not in copied
    manifest = json.loads((hit.entry_dir / MANIFEST_NAME).read_text())
    assert manifest["aoaDeg"] == 2.0
    assert manifest["solver"] == "simpleFoam"
    assert manifest["sourceTime"] == "600"
    assert all(f["byteSize"] > 0 for f in manifest["files"])


# --------------------------------------------------------------------------- #
# Seeding a case: inlet rewrite for the new angle
# --------------------------------------------------------------------------- #
def _seed_context(tmp_path, naca0012_selig_text, aoa_donor: float = 4.0):
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    donor_case = tmp_path / "donor"
    _fake_time_dir(donor_case)
    _publish_steady_seed(
        cache, donor_case, af, 1.0, resolved,
        CaseSpec(chord=1.0, speed=50.0, aoa_deg=aoa_donor), FLUID,
        RoughnessParams(), SolverParams(),
    )
    return af, resolved, cache


def test_seed_apply_rewrites_inlet_velocity_for_new_angle(tmp_path, naca0012_selig_text):
    af, resolved, cache = _seed_context(tmp_path, naca0012_selig_text)
    runner = FakeRunner()
    case_dir = tmp_path / "case_new"
    (case_dir / "0").mkdir(parents=True)
    (case_dir / "0" / "U").write_text("builder U\n")
    spec = CaseSpec(chord=1.0, speed=50.0, aoa_deg=5.0)

    assert _try_seed_initial_field(
        case_dir, af, 1.0, resolved, spec, FLUID, RoughnessParams(), SolverParams(), runner, cache
    )
    # donor fields replaced the cold-start 0/ fields
    assert (case_dir / "0" / "U").read_text() == "fake U field from donor\n"
    assert (case_dir / "0" / "p").read_text() == "fake p field from donor\n"
    assert not (case_dir / "_seed_stage").exists()
    # the inlet/outlet velocity was rewritten for THIS angle (not the donor's)
    fv = physics.freestream_vector(50.0, 5.0)
    expected = f"uniform ({fv.ux:.10g} {fv.uy:.10g} 0)"
    rewrites = [c for c in runner.commands if c.startswith("foamDictionary")]
    assert any("boundaryField.inlet.value" in c and expected in c for c in rewrites)
    assert any("boundaryField.outlet.value" in c and expected in c for c in rewrites)
    assert all("_seed_stage/U" in c for c in rewrites)  # staged before touching 0/


def test_seed_apply_misses_beyond_two_degrees(tmp_path, naca0012_selig_text):
    af, resolved, cache = _seed_context(tmp_path, naca0012_selig_text, aoa_donor=4.0)
    runner = FakeRunner()
    case_dir = tmp_path / "case_far"
    (case_dir / "0").mkdir(parents=True)
    (case_dir / "0" / "U").write_text("builder U\n")
    spec = CaseSpec(chord=1.0, speed=50.0, aoa_deg=6.5)

    assert not _try_seed_initial_field(
        case_dir, af, 1.0, resolved, spec, FLUID, RoughnessParams(), SolverParams(), runner, cache
    )
    assert (case_dir / "0" / "U").read_text() == "builder U\n"
    assert runner.commands == []


def test_negative_steady_seed_is_not_published_or_consumed(tmp_path, naca0012_selig_text):
    """MUST-CATCH A18: a numerically accepted negative branch is not reusable."""
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    donor = tmp_path / "negative-donor"
    donor_time = _fake_time_dir(donor)
    negative_spec = CaseSpec(chord=1.0, speed=50.0, aoa_deg=-1.0)

    # Production code refuses to admit the negative state at all.
    _publish_steady_seed(
        cache, donor, af, 1.0, resolved, negative_spec, FLUID, RoughnessParams(), SolverParams()
    )
    mesh_key = EngineCache.mesh_key(af, 1.0, resolved)
    seed_key = EngineCache.seed_key(mesh_key, FLUID, 50.0)
    signature = EngineCache.solver_signature(SolverParams(), RoughnessParams())
    assert cache.find_seed(seed_key, -1.0, signature) is None

    # Defensive read-side gate: even a manually retained/current-signature
    # negative entry must not be consumed by a fresh case.
    assert cache.publish_seed(
        seed_key, -1.0, signature, donor_time, solver="simpleFoam", speed=50.0, fluid=FLUID
    )
    runner = FakeRunner()
    target = tmp_path / "target"
    (target / "0").mkdir(parents=True)
    (target / "0" / "U").write_text("cold field\n")
    assert not _try_seed_initial_field(
        target,
        af,
        1.0,
        resolved,
        CaseSpec(chord=1.0, speed=50.0, aoa_deg=-1.0),
        FLUID,
        RoughnessParams(),
        SolverParams(),
        runner,
        cache,
    )
    assert (target / "0" / "U").read_text() == "cold field\n"
    assert runner.commands == []


# --------------------------------------------------------------------------- #
# Fake-solver pipeline: cross-job mesh reuse + seeding
# --------------------------------------------------------------------------- #
def test_second_job_reuses_cached_mesh_without_blockmesh(tmp_path, naca0012_selig_text):
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    mesher = CountingMesher()
    runner = FakeRunner()

    first = prepare_mesh(tmp_path / "job1" / "mesh", af, resolved, 1.0, mesher, runner, cache=cache)
    assert mesher.mesh_runs == 1
    assert first.n_cells == 1234

    second = prepare_mesh(tmp_path / "job2" / "mesh", af, resolved, 1.0, mesher, runner, cache=cache)
    assert mesher.mesh_runs == 1  # no second blockMesh invocation
    assert second.n_cells == 1234
    assert (tmp_path / "job2" / "mesh" / "constant" / "polyMesh" / "points").read_text() == (
        tmp_path / "job1" / "mesh" / "constant" / "polyMesh" / "points"
    ).read_text()
    # a different chord is a different mesh and must rebuild
    other = resolve_mesh_params(MeshParams(), CaseSpec(chord=0.5, speed=50.0, aoa_deg=0.0), FLUID)
    prepare_mesh(tmp_path / "job3" / "mesh", af, other, 0.5, mesher, runner, cache=cache)
    assert mesher.mesh_runs == 2


def test_second_job_nearby_angle_is_seeded_without_potentialfoam(tmp_path, naca0012_selig_text):
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    mesher = CountingMesher()
    runner = FakeRunner()
    patches = mesher.patches(resolved)
    solver = SolverParams(transient_fallback=False, write_images=[])
    mesh_dir = tmp_path / "shared_mesh"
    prepare_mesh(mesh_dir, af, resolved, 1.0, mesher, runner, cache=cache)

    # job 1: first angle of a polar cold-starts with potentialFoam
    polar1 = tmp_path / "job1" / "polar"
    spec1 = CaseSpec(chord=1.0, speed=50.0, aoa_deg=4.0)
    outcome1 = CaseOutcome(spec=spec1, reynolds=physics.reynolds(50.0, 1.0, FLUID.nu))
    res = _solve_cold_marched(
        polar1, mesh_dir, af, patches, resolved, spec1, FLUID, RoughnessParams(),
        solver, runner, 600, outcome1, cache=cache,
    )
    assert res.ok
    assert runner.count("potentialFoam") == 1
    # the solve "converged": its latest-time fields become a cross-job seed
    _fake_time_dir(polar1, name="600", marker="job1")
    _publish_steady_seed(cache, polar1, af, 1.0, resolved, spec1, FLUID, RoughnessParams(), solver)

    # job 2: nearby angle at the same mesh/fluid/speed seeds from job 1
    polar2 = tmp_path / "job2" / "polar"
    spec2 = CaseSpec(chord=1.0, speed=50.0, aoa_deg=5.0)
    outcome2 = CaseOutcome(spec=spec2, reynolds=physics.reynolds(50.0, 1.0, FLUID.nu))
    res2 = _solve_cold_marched(
        polar2, mesh_dir, af, patches, resolved, spec2, FLUID, RoughnessParams(),
        solver, runner, 600, outcome2, cache=cache,
    )
    assert res2.ok
    assert runner.count("potentialFoam") == 1  # no second potentialFoam call
    assert (polar2 / "0" / "U").read_text() == "fake U field from job1\n"
    fv = physics.freestream_vector(50.0, 5.0)
    expected = f"uniform ({fv.ux:.10g} {fv.uy:.10g} 0)"
    assert any("boundaryField.inlet.value" in c and expected in c for c in runner.commands)

    # job 3: same speed but a far angle cold-starts again
    polar3 = tmp_path / "job3" / "polar"
    spec3 = CaseSpec(chord=1.0, speed=50.0, aoa_deg=12.0)
    outcome3 = CaseOutcome(spec=spec3, reynolds=physics.reynolds(50.0, 1.0, FLUID.nu))
    _solve_cold_marched(
        polar3, mesh_dir, af, patches, resolved, spec3, FLUID, RoughnessParams(),
        solver, runner, 600, outcome3, cache=cache,
    )
    assert runner.count("potentialFoam") == 2


def test_seed_is_speed_scoped_in_pipeline(tmp_path, naca0012_selig_text):
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    donor_case = tmp_path / "donor"
    _fake_time_dir(donor_case)
    _publish_steady_seed(
        cache, donor_case, af, 1.0, resolved,
        CaseSpec(chord=1.0, speed=50.0, aoa_deg=4.0), FLUID, RoughnessParams(), SolverParams(),
    )
    runner = FakeRunner()
    case_dir = tmp_path / "case_other_speed"
    (case_dir / "0").mkdir(parents=True)
    spec = CaseSpec(chord=1.0, speed=30.0, aoa_deg=4.0)  # same angle, other speed
    assert not _try_seed_initial_field(
        case_dir, af, 1.0, resolved, spec, FLUID, RoughnessParams(), SolverParams(), runner, cache
    )


def test_publish_steady_seed_skips_unsolved_cases(tmp_path, naca0012_selig_text):
    """A case whose only time dir is 0/ (never solved) must not publish a seed."""
    af = _airfoil(naca0012_selig_text)
    resolved = _resolved()
    cache = _cache(tmp_path)
    case_dir = tmp_path / "unsolved"
    (case_dir / "0").mkdir(parents=True)
    (case_dir / "0" / "U").write_text("initial only\n")
    spec = CaseSpec(chord=1.0, speed=50.0, aoa_deg=4.0)
    _publish_steady_seed(cache, case_dir, af, 1.0, resolved, spec, FLUID, RoughnessParams(), SolverParams())
    mesh_key = EngineCache.mesh_key(af, 1.0, resolved)
    seed_key = EngineCache.seed_key(mesh_key, FLUID, 50.0)
    sig = EngineCache.solver_signature(SolverParams(), RoughnessParams())
    assert cache.find_seed(seed_key, 4.0, sig) is None


# Exercise the maintenance operator through the same on-disk manifests, mesh
# materializer and seed lookup as a running worker. The two filesystems are real;
# only the capacity input is isolated from other tests using the same volume.
@pytest.fixture
def parking_case(tmp_path, monkeypatch):
    import importlib.util
    import tempfile
    from types import SimpleNamespace

    script = Path(__file__).parents[1] / "scripts/deploy/park-hz-engine-cache.py"
    spec = importlib.util.spec_from_file_location("hz_parking", script)
    op = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(op)
    with tempfile.TemporaryDirectory(dir="/dev/shm") as scratch:
        base = Path(scratch)
        assert base.stat().st_dev != tmp_path.stat().st_dev
        root = base / "cache"
        ns = root / op.NAMESPACE.parent
        cache = EngineCache(ns, 100 * 1024**3, engine_identity=OPENCFD_2606_IDENTITY, shared_root=root)
        key = "a" * 64
        src = _fake_polymesh(tmp_path / "original")
        (src / "points").write_bytes(b"original mesh\n" * 20000)
        sides = tmp_path / "sidecars"
        sides.mkdir()
        (sides / "force-evidence").write_bytes(b"unique original evidence\n")
        (sides / "logs").mkdir()
        (sides / "logs/checkMesh.log").write_bytes(b"original mesh verification\n")
        assert cache.publish_mesh(key, src, n_cells=4321, evidence_dir=sides)
        entry = ns / "mesh" / key
        epoch_ns = 1234567890123456789
        for number, member in enumerate(sorted(p for p in entry.rglob("*") if p.is_file())):
            os.chmod(member, 0o640)
            os.utime(member, ns=(epoch_ns + number, epoch_ns + number))
        os.utime(entry / "manifest.json", ns=(epoch_ns, epoch_ns))
        item = op.inventory(entry)

        seed_key = cache.seed_key(key, FLUID, 50.0)
        signature = cache.solver_signature(SolverParams(), RoughnessParams())
        seed_source = _fake_time_dir(tmp_path / "seed-source")
        assert cache.publish_seed(seed_key, 0.0, signature, seed_source,
                                  solver="simpleFoam", speed=50.0, fluid=FLUID)
        jobs = base / "jobs/retained"
        jobs.mkdir(parents=True)
        for name in ("result.json", "status.json", "checkpoint", "raw-evidence"):
            (jobs / name).write_bytes(("retained fixture " + name).encode())

        # A half-entry gap cannot be based on global /dev/shm free space: a
        # concurrent test can erase it (skipping retirement) or enlarge it beyond
        # the sealed page. Model a private capacity using actual allocated blocks,
        # including held originals, restore staging and reader-fence metadata.
        # All files, hashes, device checks, renames and worker RPCs remain real.
        space = {"capacity": 16 * 1024**2, "total": 16 * 1024**2, "fragment": 1}
        real_free = op.free
        real_statvfs = os.statvfs

        def private_free(path):
            path = Path(path)
            if path == base or base in path.parents:
                allocated = base.stat().st_blocks * 512
                allocated += sum(p.lstat().st_blocks * 512 for p in base.rglob("*"))
                available = max(0, space["capacity"] - allocated)
                return available // space["fragment"] * space["fragment"]
            if "parking" in space and (path == tmp_path or tmp_path in path.parents):
                allocated = tmp_path.stat().st_blocks * 512
                allocated += sum(p.lstat().st_blocks * 512 for p in tmp_path.rglob("*"))
                return max(0, space["parking"] - allocated)
            return real_free(path)

        def private_statvfs(path):
            path = Path(path)
            if path == base or base in path.parents:
                # Deliberately distinguish unprivileged availability from all
                # free blocks and the fundamental block size from f_bsize.
                # Device/inode identities and all payload I/O remain real.
                available = private_free(path)
                fragment = space["fragment"]
                return SimpleNamespace(f_frsize=fragment, f_bsize=fragment * 8, f_blocks=space["total"] // fragment,
                                       f_bavail=available // fragment, f_bfree=available // fragment + 1024)
            return real_statvfs(path)

        operator_os = SimpleNamespace(**vars(os))
        operator_os.statvfs = private_statvfs
        monkeypatch.setattr(op, "os", operator_os)
        monkeypatch.setattr(op, "free", private_free)

        class Case:
            def set_space(self, available, total=None):
                space["capacity"] += available - op.free(root)
                if total is not None:
                    space["total"] = total

            def set_parking_space(self, available):
                space["parking"] += available - op.free(tmp_path)

            def set_fragment_size(self, fragment):
                space["fragment"] = fragment

            def block_admission(self):
                total = 64 * 1024**2
                self.set_space(total // 20 - self.item["allocated"] // 4, total)

            def snapshot(self, paths):
                return {str(p): (op.identity(p.lstat()), op.meta(p), p.read_bytes() if p.is_file() else None)
                        for top in paths for p in (top, *sorted(top.rglob("*")))}

            def assert_preserved(self):
                assert self.snapshot(self.retained_paths) == self.retained_snapshot

            def add_mesh(self, other_key, *, mtime_ns=epoch_ns):
                assert cache.publish_mesh(other_key, src, n_cells=4321, evidence_dir=sides)
                other = ns / "mesh" / other_key
                os.utime(other / "manifest.json", ns=(mtime_ns, mtime_ns))
                return op.inventory(other)

            def admission_cli(self, action, *options):
                import io
                import sys
                from contextlib import redirect_stdout

                args = [str(script), action, "--solver-admission", "--run-dir", str(self.run), *map(str, options)]
                output = io.StringIO()
                old_umask = os.umask(0o077)
                try:
                    with monkeypatch.context() as invocation, redirect_stdout(output):
                        invocation.setattr(sys, "argv", args)
                        op.main()
                finally:
                    os.umask(old_umask)
                return json.loads(output.getvalue())

            def setup_admission(self):
                # Only deployment discovery is substituted. Copying, locks,
                # device/inode checks, hashing, ZIP readback and restore use
                # the same disposable real filesystems as the legacy journey.
                self.owner = {"container": "f" * 64, "hostname": "parking-fixture", "init": os.getpid(),
                              "started": "2026-12-17T00:00:00.000000000Z"}
                self.scope = {"meshKeys": [], "tasks": 0, "masterPid": os.getpid()}
                self.observed_owners = []

                def worker_call(owner, action, prior=None):
                    assert owner == self.owner and action == "inspect"
                    self.observed_owners.append(dict(owner))
                    return dict(self.scope)

                def worker_storage(owner):
                    assert owner == self.owner
                    return {name: {"id": [path.stat().st_dev, path.stat().st_ino], "totalBytes": space["total"]}
                            for name, path in {"volume": base, "cache": root, "namespace": root / op.NAMESPACE}.items()}

                def host_path(value):
                    return {"/var/tmp": tmp_path, "/var/lib/docker": base,
                            "/tmp/airfoils-pro-deploy.lock": tmp_path / "deploy.lock"}.get(str(value), Path(value))

                def no_host_command(*args, **kwargs):
                    pytest.fail("Disposable admission tests must not invoke a host command")

                space["parking"] = 64 * 1024**3
                monkeypatch.setattr(op, "Path", host_path)
                monkeypatch.setattr(op, "VOLUME", base)
                monkeypatch.setattr(op, "engine", lambda: dict(self.owner))
                monkeypatch.setattr(op, "worker_call", worker_call)
                monkeypatch.setattr(op, "worker_admission_storage", worker_storage)
                monkeypatch.setattr(op, "docker", no_host_command)
                import subprocess
                operator_subprocess = SimpleNamespace(**vars(subprocess))
                operator_subprocess.run = no_host_command
                monkeypatch.setattr(op, "subprocess", operator_subprocess)
                monkeypatch.setattr(op, "master", lambda owner, child: os.getpid())
                readers = op.open_cache_readers
                monkeypatch.setattr(op, "open_cache_readers", lambda keys: readers(keys, [Path("/proc/self")]))
                monkeypatch.setattr(op, "live_fence", lambda run, keys, admission=None: _isolated_parking_fence(keys))
                self.attestation_file = tmp_path / "admission-attestation.json"
                self.admission_options = ["--margin-bytes", "65536", "--max-bytes", str(SOLVER_ADMISSION_MAX_BYTES),
                                          "--max-entries", str(SOLVER_ADMISSION_MAX_ENTRIES), "--min-age-days", "30",
                                          "--parking-reserve-bytes", str(48 * 1024**3)]

            def admission_attest(self):
                attestation = self.admission_cli("attest", *self.admission_options)
                with open(self.attestation_file, "x", opener=lambda p, flags: os.open(p, flags, 0o600)) as out:
                    json.dump(attestation, out)
                return attestation

            def admission_action(self, action, *options):
                return self.admission_cli(action, "--attestation", self.attestation_file,
                                          *self.admission_options, *options)

            def plan(self, wanted=None, protected=()):
                if wanted is None:
                    wanted = item["allocated"] // 2
                total = op.free(root) + wanted
                guard = {"role": "remote-solver", "target": "public.progressive_worker_reports", "touched": [],
                         "worker": {"disk": {"source": "/dev/md4"}},
                         "workspace": {"replacementBytes": total - 4, "indexScratchBytes": 1, "additionalWalBytes": 1,
                                       "externalGrowthBytes": 1, "stopFreeBytes": 1, "requiredBytes": total}}
                return op.select_entries(root, tmp_path, guard, 0, 65536, 8 * 1024**2, 3, 14, protected)

        case = Case()
        case.op, case.cache, case.root, case.key = op, cache, root, key
        case.entry, case.src, case.item, case.run = entry, src, item, tmp_path / "parking"
        case.seed_key, case.seed_signature = seed_key, signature
        case.retained_paths = [cache.seed_root, jobs]
        case.retained_snapshot = case.snapshot(case.retained_paths)
        yield case


def _isolated_parking_fence(keys):
    from contextlib import nullcontext
    return nullcontext(lambda: None)


def _assert_solver_admission_zip(archive_path: Path, entry: Path, item: dict, proof: dict) -> int:
    """Authenticate final deflate bytes and every preflight-proven ZIP header."""
    import hashlib
    import struct
    import zipfile
    import zlib

    assert proof == _expected_solver_admission_proof(entry, item)
    compressed_bytes = 0
    rows = []
    with zipfile.ZipFile(archive_path, "r") as archive:
        infos = {info.filename: info for info in archive.infolist()}
        assert set(infos) == set(item["files"])
        assert [info.filename for info in archive.infolist()] == sorted(item["files"])
        assert archive.testzip() is None
        for name in sorted(item["files"]):
            expected = item["files"][name]
            raw = (entry / name).read_bytes()
            compressed = _raw_deflate_level1(raw)
            info = infos[name]
            assert info.compress_type == zipfile.ZIP_DEFLATED
            assert info.file_size == len(raw) == expected["id"][4]
            assert info.compress_size == len(compressed)
            assert info.CRC == zlib.crc32(raw) & 0xFFFFFFFF
            assert hashlib.sha256(raw).hexdigest() == expected["sha"]
            assert info.header_offset >= 0
            assert proof["members"][name] == {
                "compressedBytes": len(compressed),
                "compressedSha256": hashlib.sha256(compressed).hexdigest(),
                "crc32": zlib.crc32(raw) & 0xFFFFFFFF,
            }
            with archive.open(info, "r") as source:
                assert source.read() == raw
            compressed_bytes += info.compress_size
            rows.append((name, info, raw, compressed))

    # Reconstruct the exact headers independently of ZipFile's decompressor.
    # The operator's proof covers local headers, central headers, and end
    # records, while the member digest above covers every retained deflate byte.
    headers = hashlib.sha256()
    offset = 0
    with archive_path.open("rb") as archive:
        central_headers = []
        for name, info, raw, compressed in rows:
            encoded = name.encode("ascii")
            member = proof["members"][name]
            local = struct.pack(
                "<4s5H3I2H",
                b"PK\x03\x04", 45, 0, zipfile.ZIP_DEFLATED, 0, 33,
                member["crc32"], 0xFFFFFFFF, 0xFFFFFFFF, len(encoded), 20,
            ) + encoded + struct.pack("<HHQQ", 1, 16, len(raw), len(compressed))
            assert info.header_offset == offset
            assert archive.read(len(local)) == local
            headers.update(local)
            assert archive.read(len(compressed)) == compressed
            central_headers.append(
                struct.pack(
                    "<4s6H3I5H2I",
                    b"PK\x01\x02", (3 << 8) | 45, 45, 0, zipfile.ZIP_DEFLATED, 0, 33,
                    member["crc32"], len(compressed), len(raw), len(encoded), 0, 0, 0, 0,
                    0o600 << 16, offset,
                ) + encoded
            )
            offset += len(local) + len(compressed)
        central_offset = offset
        assert archive.tell() == central_offset
        for central in central_headers:
            assert archive.read(len(central)) == central
            headers.update(central)
        trailer = struct.pack(
            "<4s4H2IH", b"PK\x05\x06", 0, 0, len(rows), len(rows),
            sum(map(len, central_headers)), central_offset, 0,
        )
        assert archive.read(len(trailer)) == trailer
        headers.update(trailer)
        assert archive.read(1) == b""

    assert proof["zipBytes"] == archive_path.stat().st_size == offset + sum(map(len, central_headers)) + len(trailer)
    assert proof["headersSha256"] == headers.hexdigest()

    return compressed_bytes


def test_parking_roundtrip_budget_and_scientific_sidecars(parking_case, tmp_path):
    import tempfile
    import zipfile

    c = parking_case
    p = c.plan()
    assert [i["key"] for i in p["entries"]] == [c.key]
    prior = c.op.free(c.root)
    # Competing writers on the real shared filesystem must not alter this
    # fixture's capacity boundary in either direction.
    with tempfile.TemporaryFile(dir=c.root.parent.parent) as competing:
        competing.write(b"x" * (2 * c.item["allocated"]))
        competing.flush()
        assert c.op.free(c.root) == prior
        competing.truncate(0)
        assert c.op.free(c.root) == prior
    c.op.prepare(c.run, p)
    c.assert_preserved()
    c.op.exact(c.entry, c.item, hashes=True)
    with zipfile.ZipFile(c.run / (c.key + ".zip")) as archive:
        assert set(archive.namelist()) == set(c.item["files"])
        assert all(m.compress_type == zipfile.ZIP_STORED for m in archive.infolist())
    receipt = c.op.read(c.run / "prepared.json")
    assert receipt["verifiedPayloadBytes"] == c.item["payload"]
    assert receipt["verifiedPayloadMembers"] == len(c.item["files"]) - 1
    assert receipt["dataDevice"] == c.root.stat().st_dev
    assert receipt["parkingDevice"] == c.run.stat().st_dev != receipt["dataDevice"]
    sealed = (c.run / "prepared.json").read_bytes()
    assert c.op.prepare(c.run, p)["reusedSealedCopy"] and (c.run / "prepared.json").read_bytes() == sealed
    with pytest.raises(ValueError, match="falls short"):
        c.plan(protected={c.key})
    # Genuine growth inside the fixture still invalidates an undersized page.
    pressure = c.root.parent / "local-growth"
    try:
        pressure.write_bytes(b"x" * (2 * c.item["allocated"]))
        with pytest.raises(ValueError, match="Fresh data-volume gap exceeds prepared page"):
            c.op.park(c.run, _isolated_parking_fence)
        c.op.same_restored(c.entry, c.item)
        assert not (c.run / "retiring.json").exists()
    finally:
        pressure.unlink()
    parked = c.op.park(c.run, _isolated_parking_fence)
    assert parked["parkedEntries"] == 1 and parked["meetsRequiredBytes"]
    assert parked["sourceAllocatedBytes"] == c.item["allocated"]
    assert not c.entry.exists() and c.op.free(c.root) > prior
    c.assert_preserved()
    assert c.op.park(c.run, _isolated_parking_fence) == parked
    restored = c.op.restore(c.run, 65536, _isolated_parking_fence)
    assert restored["restoredEntries"] == 1
    assert c.op.restore(c.run, 65536, _isolated_parking_fence) == restored
    c.op.same_restored(c.entry, c.item)
    c.assert_preserved()
    assert (c.entry / "manifest.json").stat().st_mtime_ns == c.item["lru"]
    assert c.cache.fetch_mesh(c.key, tmp_path / "case-mesh", tmp_path / "case-evidence")["nCells"] == 4321
    assert (tmp_path / "case-mesh/points").read_bytes() == (c.src / "points").read_bytes()
    assert (tmp_path / "case-evidence/force-evidence").read_bytes() == b"unique original evidence\n"
    assert (tmp_path / "case-evidence/logs/checkMesh.log").read_bytes() == b"original mesh verification\n"
    hit = c.cache.find_seed(c.seed_key, 0.0, c.seed_signature)
    assert hit is not None
    assert c.cache.materialize_seed(hit, tmp_path / "restored-seed")
    assert (tmp_path / "restored-seed/U").read_bytes() == b"fake U field from donor\n"


def test_parking_refuses_real_reader_between_hash_and_copy(parking_case, tmp_path, monkeypatch):
    import threading
    c = parking_case
    c.op.prepare(c.run, c.plan())
    hit = threading.Event()
    release = threading.Event()
    original = c.cache._verified_manifest

    def verified(entry):
        manifest = original(entry)
        hit.set()
        assert release.wait(8)
        return manifest

    monkeypatch.setattr(c.cache, "_verified_manifest", verified)
    result = []
    t = threading.Thread(target=lambda: result.append(c.cache.fetch_mesh(c.key, tmp_path / "flight")))
    t.start()
    try:
        assert hit.wait(8)
        monkeypatch.setattr(c.op, "VOLUME", c.root.parent)
        monkeypatch.setattr(c.op, "engine", lambda: {})
        monkeypatch.setattr(c.op, "worker_call", lambda owner, action: {"meshKeys": [c.key]})
        with pytest.raises(ValueError, match="Active solver"):
            c.op.park(c.run, lambda keys: c.op.live_fence(c.run, keys))
        assert c.entry.is_dir() and not (c.run / "reader-state.json").exists()
    finally:
        release.set()
        t.join(8)
    assert result[0] and (tmp_path / "flight/points").read_bytes() == (c.src / "points").read_bytes()
    with pytest.raises(ValueError, match="changed"):
        c.op.park(c.run, _isolated_parking_fence)


def test_parking_corruption_crash_and_regenerated_generation(parking_case, monkeypatch):
    c = parking_case
    c.op.prepare(c.run, c.plan())
    z = c.run / (c.key + ".zip")
    data = z.read_bytes()
    z.write_bytes(data + b"trailing change")
    with pytest.raises(ValueError, match="Sealed parking ZIP"):
        c.op.prepare(c.run, c.op.load_prepared(c.run))
    z.write_bytes(data[:-3])
    with pytest.raises(ValueError, match="ZIP changed"):
        c.op.park(c.run, _isolated_parking_fence)
    c.op.same_restored(c.entry, c.item)
    z.write_bytes(data)
    real = c.op.noreplace

    def interrupted(a, b):
        real(a, b)
        raise RuntimeError("interrupted after atomic rename")

    monkeypatch.setattr(c.op, "noreplace", interrupted)
    with pytest.raises(RuntimeError, match="interrupted"):
        c.op.park(c.run, _isolated_parking_fence)
    assert not c.entry.exists()
    monkeypatch.setattr(c.op, "noreplace", real)
    assert c.op.park(c.run, _isolated_parking_fence)["parkedEntries"] == 1
    with pytest.raises(ValueError, match="reserve"):
        c.op.restore(c.run, c.op.free(c.root) + 1, _isolated_parking_fence)
    (c.src / "points").write_bytes(b"changed generation")
    assert c.cache.publish_mesh(c.key, c.src, n_cells=2)
    conflict = c.op.restore(c.run, 65536, _isolated_parking_fence)
    assert conflict["restoredEntries"] == 0 and conflict["conflicts"][0]["key"] == c.key
    assert (c.entry / "polyMesh/points").read_bytes() == b"changed generation"
    c.op.verified_zip(z, c.item)


def test_parking_excludes_links_and_preserves_already_sufficient_volume(parking_case):
    c = parking_case
    assert c.plan(0)["entries"] == []
    (c.entry / "unexpected").symlink_to(c.src / "points")
    with pytest.raises(ValueError, match="Linked or special"):
        c.plan()


def test_parking_solver_admission_cli_roundtrip(parking_case, tmp_path):
    import hashlib

    c = parking_case
    c.setup_admission()
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    attestation = c.admission_attest()
    assert not c.run.exists(), "Read-only attestation must allow a not-yet-created run directory"
    assert attestation["issues"] == []
    assert attestation["limits"]["maxBytes"] == SOLVER_ADMISSION_MAX_BYTES
    assert attestation["limits"]["maxEntries"] == SOLVER_ADMISSION_MAX_ENTRIES
    assert attestation["limits"]["minAgeDays"] == 30
    binding = attestation["guard"]["binding"]
    assert binding["worker"] == c.owner
    for name, path in {"volume": c.root.parent, "cache": c.root, "namespace": c.root / c.op.NAMESPACE}.items():
        assert binding["storage"][name] == {"path": str(path), "id": [path.stat().st_dev, path.stat().st_ino], "totalBytes": total}
    assert binding["storage"]["parking"]["id"] == [tmp_path.stat().st_dev, tmp_path.stat().st_ino]
    assert attestation["sourceCompletedBytes"] == attestation["allSourceMemberBytesRead"] == sum(f["id"][4] for f in c.item["files"].values())
    assert attestation["payloadBytes"] == c.item["payload"]
    assert attestation["entryCount"] == len(attestation["entries"]) == 1
    assert attestation["memberCount"] == len(c.item["files"])
    assert attestation["compression"]["method"] == "ZIP_DEFLATED"
    assert attestation["compression"]["level"] == 1
    assert attestation["compression"]["wbits"] == -15
    attested = attestation["entries"][0]
    assert attested["entry"] == str(c.op.NAMESPACE / c.key)
    assert attested["manifestSha256"] == hashlib.sha256((c.entry / "manifest.json").read_bytes()).hexdigest()
    assert attested["inventory"] == c.item
    assert attested["memberCount"] == len(c.item["files"])
    assert set(attestation["zipProofs"]) == {c.key}
    admission_proof = attestation["zipProofs"][c.key]
    assert set(admission_proof) == {"members", "zipBytes", "headersSha256"}
    assert set(admission_proof["members"]) == set(c.item["files"])
    assert admission_proof == _expected_solver_admission_proof(c.entry, c.item)
    assert attestation["compressedZipBytes"] == admission_proof["zipBytes"]
    assert attestation["parkingCeiling"] > admission_proof["zipBytes"]
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()

    planned = c.admission_action("plan")
    assert planned["entries"] == 1 and not c.run.exists()
    assert planned["required"] == total // 20 + 1 + 65536
    prepared = c.admission_action("prepare")
    assert prepared["verifiedEntries"] == 1
    plan = c.op.load_prepared(c.run)
    assert "dbIdentity" not in plan
    assert "progressive_worker_reports" not in json.dumps(plan)
    assert "solver-admission" in json.dumps(plan)
    assert plan["entries"] == [c.item]
    assert plan["attestation"] == hashlib.sha256(c.attestation_file.read_bytes()).hexdigest()
    assert plan["compression"] == attestation["compression"]
    assert plan["zipProofs"][c.key] == admission_proof
    assert c.run.stat().st_dev != c.root.stat().st_dev
    archive = c.run / (c.key + ".zip")
    compressed_bytes = _assert_solver_admission_zip(archive, c.entry, c.item, admission_proof)
    assert compressed_bytes < c.item["payload"]
    receipt = c.op.read(c.run / "prepared.json")
    assert admission_proof["zipBytes"] == receipt["zipBytes"] == archive.stat().st_size
    assert receipt["zipBytes"] >= compressed_bytes
    assert plan["parkingCeiling"] >= receipt["zipBytes"]
    original_receipt = (c.run / "prepared.json").read_bytes()
    assert c.admission_action("prepare")["reusedSealedCopy"]
    assert (c.run / "prepared.json").read_bytes() == original_receipt
    c.assert_preserved()

    parked = c.admission_action("park")
    assert parked["parkedEntries"] == 1 and parked["meetsRequiredBytes"]
    assert parked["requiredBytes"] == total // 20 + 1 + 65536
    assert parked["sourceAllocatedBytes"] == c.item["allocated"]
    assert parked["netDataVolumeAvailableChange"] > 0 and not c.entry.exists()
    assert c.admission_action("park")["parkedEntries"] == 1
    c.assert_preserved()
    assert c.admission_action("restore", "--restore-reserve-bytes", 65536)["restoredEntries"] == 1
    c.op.same_restored(c.entry, c.item)
    c.assert_preserved()
    assert c.observed_owners and all(owner == c.owner for owner in c.observed_owners)
    assert c.cache.fetch_mesh(c.key, tmp_path / "admission-mesh", tmp_path / "admission-evidence")["nCells"] == 4321
    assert (tmp_path / "admission-mesh/points").read_bytes() == (c.src / "points").read_bytes()
    assert (tmp_path / "admission-evidence/logs/checkMesh.log").read_bytes() == b"original mesh verification\n"


@pytest.mark.parametrize("clearance", [0, 1, 65536])
@pytest.mark.parametrize("total", [20 * 4 * 1024**2, 20 * 4 * 1024**2 + 7])
def test_parking_solver_admission_strict_95_percent_and_no_warm_copy(parking_case, clearance, total):
    c = parking_case
    c.setup_admission()
    c.set_space(total // 20 + clearance, total)
    c.admission_attest()
    planned = c.admission_action("plan")
    expected_count = 1 if clearance == 0 else 0
    assert planned["entries"] == expected_count
    prepared = c.admission_action("prepare", "--all-attested")
    assert prepared["verifiedEntries"] == expected_count
    assert len(list(c.run.glob("*.zip"))) == expected_count
    if expected_count:
        assert c.op.load_prepared(c.run)["expectedReturn"] == c.item["allocated"]
    else:
        assert not c.run.exists(), "Clear admission must not create even an empty parking run"
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


@pytest.mark.parametrize("option,value", [
    ("--margin-bytes", 12 * 1024**3 + 1),
    ("--max-bytes", SOLVER_ADMISSION_MAX_BYTES + 1),
    ("--max-entries", SOLVER_ADMISSION_MAX_ENTRIES + 1),
    ("--min-age-days", 29.999),
    ("--parking-reserve-bytes", 48 * 1024**3 - 1),
])
def test_parking_solver_admission_refuses_outside_operator_bounds(parking_case, option, value):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    with pytest.raises(ValueError):
        c.admission_cli("attest", *c.admission_options, option, value)
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


@pytest.mark.parametrize("member", [
    "polyMesh/points", "polyMesh/faces", "polyMesh/owner", "polyMesh/neighbour", "polyMesh/boundary",
    "meshEvidence/force-evidence", "meshEvidence/logs/checkMesh.log",
])
def test_parking_solver_admission_attests_actual_bytes_of_every_member(parking_case, member):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    path = c.entry / member
    original = path.read_bytes()
    prior = path.stat()
    changed = bytes([original[0] ^ 1]) + original[1:]
    path.write_bytes(changed)
    os.utime(path, ns=(prior.st_atime_ns, prior.st_mtime_ns))
    # A same-length corruption with the original mtime must fail the full
    # checksum pass before a usable source attestation can be emitted.
    with pytest.raises(ValueError):
        c.admission_cli("attest", *c.admission_options)
    assert not c.run.exists() and path.read_bytes() == changed
    c.assert_preserved()


@pytest.mark.parametrize("action", ["plan", "prepare", "park"])
@pytest.mark.parametrize("change", ["container", "started", "total", "namespace"])
def test_parking_solver_admission_rechecks_deployment_and_storage(parking_case, action, change):
    c = parking_case
    c.setup_admission()
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    c.admission_attest()
    assert c.admission_action("plan")["entries"] == 1
    if action == "park":
        assert c.admission_action("prepare")["verifiedEntries"] == 1
    original_entry = c.entry
    if change == "container":
        c.owner["container"] = "e" * 64
    elif change == "started":
        c.owner["started"] = "2026-12-17T00:01:00.000000000Z"
    elif change == "total":
        c.set_space(c.op.free(c.root), total * 2)
    else:
        namespace = c.root / c.op.NAMESPACE
        held = namespace.with_name("original-mesh-namespace")
        namespace.rename(held)
        namespace.mkdir()
        original_entry = held / c.key
    with pytest.raises(ValueError):
        c.admission_action(action)
    c.op.exact(original_entry, c.item, hashes=True)
    c.assert_preserved()
    assert not (c.run / "retiring.json").exists()


@pytest.mark.parametrize("action", ["attest", "plan", "prepare"])
def test_parking_solver_admission_refuses_a_real_open_reader(parking_case, action):
    c = parking_case
    c.setup_admission()
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    if action != "attest":
        c.admission_attest()
        assert c.admission_action("plan")["entries"] == 1
    with (c.entry / "meshEvidence/force-evidence").open("rb") as reader:
        if action == "attest":
            with pytest.raises(ValueError):
                c.admission_cli("attest", *c.admission_options)
        else:
            with pytest.raises(ValueError):
                c.admission_action(action)
        assert reader.read() == b"unique original evidence\n"
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()
    assert not (c.run / "retiring.json").exists()


def test_parking_solver_admission_excludes_active_and_young_meshes(parking_case):
    import time

    c = parking_case
    c.setup_admission()
    young = c.add_mesh("b" * 64, mtime_ns=time.time_ns() - 29 * 86400 * 10**9)
    eligible = c.add_mesh("c" * 64, mtime_ns=c.item["lru"] + 1)
    c.scope.update(meshKeys=[c.key], tasks=1)
    total = 64 * 1024**2
    c.set_space(total // 20 - eligible["allocated"] // 4, total)
    attestation = c.admission_attest()
    assert [Path(a["entry"]).name for a in attestation["entries"]] == [eligible["key"]]
    assert c.admission_action("prepare")["verifiedEntries"] == 1
    assert [q["key"] for q in c.op.load_prepared(c.run)["entries"]] == [eligible["key"]]
    assert c.admission_action("park")["parkedEntries"] == 1
    c.op.exact(c.entry, c.item, hashes=True)
    c.op.exact(c.root / c.op.NAMESPACE / young["key"], young, hashes=True)
    c.assert_preserved()
    assert c.admission_action("restore", "--restore-reserve-bytes", 65536)["restoredEntries"] == 1
    c.op.same_restored(c.root / c.op.NAMESPACE / eligible["key"], eligible)


def test_parking_solver_admission_refuses_when_no_mesh_is_eligible(parking_case):
    c = parking_case
    c.setup_admission()
    active = c.add_mesh("b" * 64, mtime_ns=c.item["lru"] + 1)
    c.scope.update(meshKeys=[c.key, active["key"]], tasks=1)
    c.block_admission()
    with pytest.raises(ValueError):
        c.admission_attest()
    assert not c.run.exists() and not c.attestation_file.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.op.exact(c.root / c.op.NAMESPACE / active["key"], active, hashes=True)
    c.assert_preserved()


def test_parking_solver_admission_refuses_a_partial_cold_page(parking_case):
    c = parking_case
    c.setup_admission()
    active = c.add_mesh("b" * 64, mtime_ns=c.item["lru"] + 1)
    c.scope.update(meshKeys=[active["key"]], tasks=1)
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] - 65536, total)
    with pytest.raises(ValueError):
        c.admission_attest()
    assert not c.run.exists() and not c.attestation_file.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.op.exact(c.root / c.op.NAMESPACE / active["key"], active, hashes=True)
    c.assert_preserved()


def test_parking_solver_admission_all_attested_retires_only_the_fresh_prefix(parking_case):
    c = parking_case
    c.setup_admission()
    second = c.add_mesh("b" * 64, mtime_ns=c.item["lru"] + 1)
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    assert c.admission_attest()["entryCount"] == 2
    assert c.admission_action("plan")["entries"] == 1
    assert c.admission_action("plan", "--all-attested")["entries"] == 2
    assert not c.run.exists()
    assert c.admission_action("prepare", "--all-attested")["verifiedEntries"] == 2
    assert {p.stem for p in c.run.glob("*.zip")} == {c.key, second["key"]}
    plan = c.op.load_prepared(c.run)
    spare_archive = c.run / (second["key"] + ".zip")
    spare_bytes = spare_archive.read_bytes()
    spare_archive.write_bytes(spare_bytes + b"unproved trailing bytes")
    with pytest.raises(ValueError):
        c.admission_action("park")
    assert c.entry.exists() and (c.root / c.op.NAMESPACE / second["key"]).exists()
    assert not (c.run / "retiring.json").exists()
    spare_archive.write_bytes(spare_bytes)
    for item in (c.item, second):
        _assert_solver_admission_zip(
            c.run / (item["key"] + ".zip"),
            c.root / c.op.NAMESPACE / item["key"],
            item,
            plan["zipProofs"][item["key"]],
        )
    c.scope.update(meshKeys=[second["key"]], tasks=1)
    # A spare can join the prefix during verification if usage grows. Never
    # let even an unneeded member of this page be active during that check.
    with pytest.raises(ValueError, match="attested mesh is active"):
        c.admission_action("park")
    assert not (c.run / "retiring.json").exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.op.exact(c.root / c.op.NAMESPACE / second["key"], second, hashes=True)
    c.scope.update(meshKeys=[], tasks=0)
    assert c.admission_action("park")["parkedEntries"] == 1
    assert not c.entry.exists()
    c.op.exact(c.root / c.op.NAMESPACE / second["key"], second, hashes=True)
    c.assert_preserved()
    assert c.admission_action("restore", "--restore-reserve-bytes", 65536)["restoredEntries"] == 1
    c.op.same_restored(c.entry, c.item)
    c.op.exact(c.root / c.op.NAMESPACE / second["key"], second, hashes=True)


@pytest.mark.parametrize("action", ["prepare", "park"])
def test_parking_solver_admission_stops_when_new_capacity_clears_admission(parking_case, action):
    c = parking_case
    c.setup_admission()
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    c.admission_attest()
    if action == "park":
        assert c.admission_action("prepare")["verifiedEntries"] == 1
    c.set_space(total // 20 + 1)
    if action == "prepare":
        assert c.admission_action(action, "--all-attested")["verifiedEntries"] == 0
        assert not list(c.run.glob("*.zip"))
    else:
        result = c.admission_action(action)
        assert result["parkedEntries"] == 0 and result["meetsRequiredBytes"]
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


@pytest.mark.parametrize("action", ["prepare", "park"])
def test_parking_solver_admission_preserves_48_gib_parking_floor(parking_case, action):
    c = parking_case
    c.setup_admission()
    total = 64 * 1024**2
    c.set_space(total // 20 - c.item["allocated"] // 4, total)
    c.admission_attest()
    if action == "park":
        assert c.admission_action("prepare")["verifiedEntries"] == 1
    c.set_parking_space(48 * 1024**3 - 1)
    with pytest.raises(ValueError):
        c.admission_action(action)
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()
    assert not (c.run / "retiring.json").exists()


def test_parking_solver_admission_refuses_a_compressed_page_over_the_parking_ceiling(parking_case):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    c.admission_attest()
    planned = c.admission_action("plan")
    assert planned["entries"] == 1 and planned["parkingCeiling"] > 0
    c.set_parking_space(48 * 1024**3 + planned["parkingCeiling"] - 1)
    with pytest.raises(ValueError):
        c.admission_action("prepare", "--all-attested")
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


@pytest.mark.parametrize(
    "change",
    ["entry-count", "member-count", "bytes-read", "manifest-sha", "issues", "legacy-kind",
     "compression", "compressed-bytes", "headers-sha"],
)
def test_parking_solver_admission_refuses_incomplete_or_unbound_attestation(parking_case, change):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    attestation = c.admission_attest()
    assert c.admission_action("plan")["entries"] == 1
    if change == "entry-count":
        attestation["entryCount"] += 1
    elif change == "member-count":
        attestation["memberCount"] -= 1
    elif change == "bytes-read":
        attestation["allSourceMemberBytesRead"] -= 1
    elif change == "manifest-sha":
        attestation["entries"][0]["manifestSha256"] = "0" * 64
    elif change == "issues":
        attestation["issues"] = ["incomplete source"]
    elif change == "legacy-kind":
        attestation["kind"] = "report-rewrite-source-attestation"
    elif change == "compression":
        attestation["compression"]["level"] = 9
    elif change == "compressed-bytes":
        member = next(iter(attestation["zipProofs"][c.key]["members"].values()))
        member["compressedBytes"] += 1
    else:
        attestation["zipProofs"][c.key]["headersSha256"] = "0" * 64
    c.attestation_file.write_text(json.dumps(attestation))
    with pytest.raises(ValueError):
        c.admission_action("prepare")
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


def test_parking_solver_admission_attestation_respects_the_real_eviction_lock(parking_case):
    import fcntl

    c = parking_case
    c.setup_admission()
    c.block_admission()
    with (c.root / ".evict.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            c.admission_cli("attest", *c.admission_options)
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "undeclared", "missing"])
def test_parking_solver_admission_refuses_incomplete_or_linked_source(parking_case, kind):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    target = c.entry / "meshEvidence/force-evidence"
    if kind == "symlink":
        (c.entry / "linked").symlink_to(target)
    elif kind == "hardlink":
        os.link(target, c.entry / "linked")
    elif kind == "undeclared":
        (c.entry / "undeclared").write_bytes(b"not in the manifest")
    else:
        target.unlink()
    with pytest.raises(ValueError):
        c.admission_cli("attest", *c.admission_options)
    assert not c.run.exists() and not c.attestation_file.exists()
    c.assert_preserved()


@pytest.mark.parametrize("mode", [0o644, 0o400])
def test_parking_solver_admission_requires_a_private_attestation(parking_case, mode):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    c.admission_attest()
    os.chmod(c.attestation_file, mode)
    with pytest.raises(ValueError, match="private 0600"):
        c.admission_action("plan")
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


def test_parking_solver_admission_refuses_same_device_and_a_rewrite_guard(parking_case):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    c.admission_attest()
    with pytest.raises(ValueError, match="not a PostgreSQL rewrite guard"):
        c.admission_action("plan", "--guard", c.attestation_file)
    c.run = c.root.parent / "illegal-parking"
    with pytest.raises(ValueError, match="independent HZ root and results mounts"):
        c.admission_cli("attest", *c.admission_options)
    assert not c.run.exists()
    c.op.exact(c.entry, c.item, hashes=True)
    c.assert_preserved()


def test_parking_solver_admission_uses_statvfs_fragment_and_available_blocks(parking_case):
    c = parking_case
    c.setup_admission()
    c.set_fragment_size(4096)
    total = 20 * 4 * 1024**2
    c.set_space(total // 20, total)
    attestation = c.admission_attest()
    assert attestation["guard"]["disk"] == {
        "total_bytes": total, "free_bytes": total // 20, "used_pct": 95.0,
        "requiredFreeBytes": total // 20 + 1, "shortfallBytes": 1,
    }
    assert c.admission_action("plan")["required"] == total // 20 + 1 + 65536
    assert c.admission_action("prepare")["verifiedEntries"] == 1
    assert c.admission_action("park")["meetsRequiredBytes"]
    assert c.admission_action("restore", "--restore-reserve-bytes", 65536)["restoredEntries"] == 1
    c.op.same_restored(c.entry, c.item)
    c.assert_preserved()


def test_parking_solver_admission_refuses_growth_beyond_the_sealed_page(parking_case):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    c.admission_attest()
    assert c.admission_action("prepare")["verifiedEntries"] == 1
    pressure = c.root.parent / "concurrent-growth"
    try:
        pressure.write_bytes(b"x" * (2 * c.item["allocated"]))
        with pytest.raises(ValueError, match="gap exceeds"):
            c.admission_action("park")
        c.op.exact(c.entry, c.item, hashes=True)
        c.assert_preserved()
        assert not (c.run / "retiring.json").exists()
    finally:
        pressure.unlink()


def test_parking_solver_admission_corruption_crash_and_regenerated_generation(parking_case, monkeypatch):
    c = parking_case
    c.setup_admission()
    c.block_admission()
    c.admission_attest()
    assert c.admission_action("prepare")["verifiedEntries"] == 1
    archive = c.run / (c.key + ".zip")
    original_zip = archive.read_bytes()
    archive.write_bytes(original_zip + b"trailing corruption")
    with pytest.raises(ValueError, match="Sealed parking ZIP"):
        c.admission_action("prepare")
    archive.write_bytes(original_zip[:-3])
    with pytest.raises(ValueError, match="ZIP changed"):
        c.admission_action("park")
    c.op.exact(c.entry, c.item, hashes=True)
    assert not (c.run / "retiring.json").exists()
    archive.write_bytes(original_zip)
    real_rename = c.op.noreplace

    def interrupted(source, dest):
        real_rename(source, dest)
        raise RuntimeError("interrupted after original rename")

    with monkeypatch.context() as fault:
        fault.setattr(c.op, "noreplace", interrupted)
        with pytest.raises(RuntimeError, match="interrupted"):
            c.admission_action("park")
    assert not c.entry.exists()
    c.op.same_restored(c.op.hold_for(c.root, c.op.load_prepared(c.run)) / c.key, c.item)
    assert c.admission_action("park")["parkedEntries"] == 1
    with pytest.raises(ValueError, match="reserve"):
        c.admission_action("restore", "--restore-reserve-bytes", c.op.free(c.root) + 1)
    (c.src / "points").write_bytes(b"new independently regenerated mesh")
    assert c.cache.publish_mesh(c.key, c.src, n_cells=2)
    with pytest.raises(SystemExit) as conflict:
        c.admission_action("restore", "--restore-reserve-bytes", 65536)
    assert conflict.value.code == 2
    receipt = c.op.read(c.run / "restore-conflicts.json")
    assert receipt["restoredEntries"] == 0 and [r["key"] for r in receipt["conflicts"]] == [c.key]
    assert (c.entry / "polyMesh/points").read_bytes() == b"new independently regenerated mesh"
    assert archive.read_bytes() == original_zip
    c.op.verified_admission_zip(c.run, c.op.load_prepared(c.run), c.item)
    c.assert_preserved()


@pytest.mark.parametrize("solver_admission", [False, True], ids=["rewrite", "solver-admission"])
def test_parking_recovers_admission_with_real_prefork_worker(parking_case, tmp_path, monkeypatch, naca0012_selig_text, solver_admission, request):
    import importlib.util
    import signal
    import socket
    import subprocess
    import sys
    import time
    from types import SimpleNamespace
    import airfoilfoam.celery_app as production_celery
    import airfoilfoam.config as config
    from airfoilfoam.models import PolarRequest

    c = parking_case
    fixture = Path(__file__).parent / "fixtures"
    broker = tmp_path / "broker"
    for p in [broker, broker / "queue", broker / "bindings"]:
        p.mkdir()
    monkeypatch.setenv("HZ_PARKING_TEST_DIR", str(broker))
    monkeypatch.syspath_prepend(str(fixture))
    import hz_cache_celery_app as service
    # Python caches the module across both parameters, including its initial
    # filesystem broker. Bind this client to the same fresh queue as the child.
    client_app = service.make_app()
    request.addfinalizer(client_app.close)
    monkeypatch.setattr(service, "app", client_app)
    assert client_app.conf.broker_transport_options["data_folder_in"] == str(broker / "queue")
    with client_app.connection_for_write() as connection:
        assert connection.get_transport_cls() is service.ParkingTransport
    worker_env = {**os.environ, "PYTHONPATH": str(fixture) + os.pathsep + str(Path(__file__).parents[1] / "src")}
    node = "celery@" + socket.gethostname()
    proc = subprocess.Popen([sys.executable, "-m", "celery", "-A", "hz_cache_celery_app:app", "worker", "-n", node,
                             "-P", "prefork", "-c", "1", "--without-mingle", "--without-gossip", "--without-heartbeat",
                             "-l", "WARNING"], cwd=broker, env=worker_env, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True)
    src = Path(c.op.__file__).with_name("hz_cache_reader_scope.py")
    spec = importlib.util.spec_from_file_location("parking_test_scope", src)
    reader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reader)
    monkeypatch.setattr(production_celery, "celery_app", service.app)
    monkeypatch.setattr(config, "get_settings", lambda: SimpleNamespace(celery_queue="openfoam-opencfd-2606-numerics-2", resolved_cache_dir=lambda: Path("/data/airfoilfoam/cache"), engine_identity=lambda: OPENCFD_2606_IDENTITY))
    from airfoilfoam import jobs, pipeline
    import hashlib, inspect
    monkeypatch.setattr(reader, "PINS", {fn.__name__: hashlib.sha256(inspect.getsource(fn).encode()).hexdigest()
                        for fn in (jobs.execute_job, pipeline.prepare_mesh, pipeline.prepare_mesh_with_recovery)})
    owner = {"container": "f" * 64, "init": os.getpid(), "started": "fixture"}
    real_readers, real_fence = c.op.open_cache_readers, c.op.live_fence
    if solver_admission:
        c.setup_admission()
        c.owner = owner
        c.block_admission()
        monkeypatch.setattr(c.op, "live_fence", real_fence)
    monkeypatch.setattr(c.op, "VOLUME", c.root.parent)
    monkeypatch.setattr(c.op, "engine", lambda: owner)
    monkeypatch.setattr(reader, "RESULTS_ROOT", c.root.parent)
    monkeypatch.setattr(c.op, "open_cache_readers", lambda keys: real_readers(keys, [Path("/proc/self")]))
    monkeypatch.setattr(c.op, "master", lambda owner, child: proc.pid if proc.pid == child else pytest.fail("foreign worker"))
    epochs = []
    def rpc(owner, action, prior=None):
        if action == "fence":
            epochs.append(dict(prior))
        # Production runs each reader RPC in a fresh interpreter. In particular,
        # the forked recovery watchdog must not reuse its parent's broker reply
        # mailbox or connection pool. Keep the actual filesystem transport and
        # prefork worker, with a separate real client for every operator call.
        with service.make_app() as client, monkeypatch.context() as rpc_patch:
            rpc_patch.setattr(production_celery, "celery_app", client)
            try:
                return reader.control(action, prior)
            except BaseException:
                # live_fence's watchdog exits without propagating its exception;
                # retain the real cause in pytest's captured stderr as well.
                import traceback
                traceback.print_exc()
                raise
    monkeypatch.setattr(c.op, "worker_call", rpc)
    deadline = time.monotonic() + 20
    try:
        while not service.app.control.ping(destination=[node], timeout=0.5):
            assert proc.poll() is None and time.monotonic() < deadline
        req = PolarRequest.model_validate({"airfoil": {"name": "0012", "coordinates": naca0012_selig_text},
                                           "chord_lengths": [1], "speeds": [30], "aoa": {"angles": [0]}})
        service.app.send_task("airfoilfoam.run_polar", args=["fixture", req.model_dump_json()])
        while not (broker / "reader-started").is_file():
            assert time.monotonic() < deadline
            time.sleep(0.04)
        prior = reader.control("inspect")
        assert prior["tasks"] == 1 and prior["meshKeys"] and prior["bindings"]
        if solver_admission:
            c.admission_attest()
            assert c.admission_action("prepare")["verifiedEntries"] == 1
        else:
            c.op.prepare(c.run, c.plan())

        def live(keys):
            return c.op.live_fence(c.run, keys, admission=c.op.load_prepared(c.run).get("admissionGuard"))

        with pytest.raises(ValueError, match="Active solver"):
            with live({prior["meshKeys"][0]}):
                pytest.fail("Active mesh must stay accessible")
        with (c.entry / "polyMesh/points").open("rb"):
            with pytest.raises(ValueError, match="external process"):
                with live({c.key}):
                    pytest.fail("A live file handle must veto retirement")
        with live({c.key}) as check:
            check()
            assert c.op.proc(proc.pid)[0] == "T"
            # The actual solver pool child keeps executing while the consumer master holds admission.
            t = (broker / "solver-progress").stat().st_mtime_ns
            time.sleep(0.12)
            assert (broker / "solver-progress").stat().st_mtime_ns > t
        assert reader.control("inspect")["bindings"] == prior["bindings"]
        assert c.op.proc(proc.pid)[0] != "T" and not (c.run / "reader-state.json").exists()
        if solver_admission:
            assert c.admission_action("park")["parkedEntries"] == 1
            assert c.admission_action("restore", "--restore-reserve-bytes", 65536)["restoredEntries"] == 1
        else:
            assert c.op.park(c.run, live)["parkedEntries"] == 1
            assert c.op.restore(c.run, 65536, live)["restoredEntries"] == 1
        c.op.same_restored(c.entry, c.item)
        c.assert_preserved()

        service.app.control.cancel_consumer(prior["queue"], destination=[node], reply=True, timeout=4)
        assert not reader.control("inspect")["bindings"]
        with live({c.key}) as check:
            check()
        assert not reader.control("inspect")["bindings"]
        service.app.control.add_consumer(prior["queue"], destination=[node], reply=True, timeout=4)
        with pytest.raises(ValueError, match="revoked"):
            reader.control("fence", epochs[-1])
        assert reader.control("inspect")["bindings"] == prior["bindings"]

        # Kill the foreground operator inside the hard fence. Its independent watchdog
        # restores the same live master and the original real broker binding.
        rd, wr = os.pipe()
        child = os.fork()
        if child == 0:
            os.close(rd)
            try:
                with live({c.key}):
                    os.write(wr, b"R")
                    time.sleep(30)
            finally:
                os._exit(2)
        os.close(wr)
        import select
        try:
            assert select.select([rd], [], [], 15)[0] and os.read(rd, 1) == b"R"
        finally:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)
            os.close(rd)
        end = time.monotonic() + 12
        while (c.run / "reader-state.json").exists() and time.monotonic() < end:
            time.sleep(0.05)
        assert not (c.run / "reader-state.json").exists()
        assert reader.control("inspect")["bindings"] == prior["bindings"]
    finally:
        (broker / "reader-finished").touch()
        if proc.poll() is None:
            os.kill(proc.pid, signal.SIGCONT)
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)


@pytest.mark.parametrize("geometry", ["naca0012_selig_text", "sharp_naca0012_selig_text"])
def test_parking_protects_the_actual_mesh_recovery_ladder(tmp_path, monkeypatch, request, geometry):
    import importlib.util
    from airfoilfoam import jobs, pipeline as p
    from airfoilfoam.models import PolarRequest
    path = Path(__file__).parents[1] / "scripts/deploy/hz_cache_reader_scope.py"
    spec = importlib.util.spec_from_file_location("mesh_scope_ladder", path)
    reader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reader)
    req = PolarRequest.model_validate({"airfoil": {"name": geometry, "coordinates": request.getfixturevalue(geometry)},
                                       "chord_lengths": [1], "speeds": [30], "aoa": {"angles": [0]}})
    airfoil = jobs.load_airfoil(req.airfoil.name, req.airfoil.coordinates, req.airfoil.points, req.airfoil.format)
    base, _ = jobs.effective_mesh_params_for_airfoil(req.mesh, req.solver, airfoil, urans_mesh=req.urans_mesh,
                                                    urans_precalc_mesh=req.urans_precalc_mesh)
    resolved = jobs.resolve_mesh_params(base, CaseSpec(chord=1, speed=30, aoa_deg=0), req.fluid)
    seen = set()

    def rejected(mesh_dir, geometry, actual, chord, actual_mesher, runner, **kwargs):
        seen.add(EngineCache.mesh_key(geometry, chord, actual, mesher=actual_mesher))
        raise p.DeterministicMeshError("exercise the next registered recovery candidate")

    monkeypatch.setattr(p, "prepare_mesh", rejected)
    monkeypatch.setattr(p, "capture_mesh_attempt_diagnostic", lambda *args, **kwargs: {"message": "fixture"})
    monkeypatch.setattr(p, "format_mesh_attempt_diagnostic", lambda item: "fixture")
    with pytest.raises(p.DeterministicMeshError):
        p.prepare_mesh_with_recovery(tmp_path / "mesh", airfoil, resolved, 1.0, jobs.get_mesher(resolved.mesher), None)
    assert len(seen) >= 2 and seen <= reader.mesh_keys(req.model_dump_json())
