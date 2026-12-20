import hashlib
import math
from pathlib import Path
import re

import numpy as np
import pytest

from airfoilfoam.airfoil import Airfoil, load_airfoil
from airfoilfoam.meshing import get_mesher, list_meshers
from airfoilfoam.meshing.blockmesh import (
    SEGMENTED_CAMBER_VARIANTS,
    SEGMENTED_NORMAL_COUNTS,
    SEGMENTED_TE_NORMAL_COUNTS,
    SURFACE_BLOCK_SEGMENTS,
    BlockMeshCGrid,
    FINITE_EDGE_TOPOLOGY,
    _normal_aligned_outer_angles,
    solve_expansion,
)
from airfoilfoam.models import AirfoilFormat, MeshParams
from airfoilfoam.openfoam.runner import (
    DeterministicMeshError,
    InfrastructureError,
    RunResult,
)


SELIG_SEED_DIR = Path(__file__).resolve().parents[1] / "packages/db/seed/selig-database"
SEGMENTED_CANDIDATES = (
    *(BlockMeshCGrid.segmented_normal(value) for value in SEGMENTED_NORMAL_COUNTS),
    *(
        BlockMeshCGrid.segmented_te_normal(value)
        for value in SEGMENTED_TE_NORMAL_COUNTS
    ),
    *(BlockMeshCGrid.segmented_camber(value) for value in SEGMENTED_CAMBER_VARIANTS),
)
SEGMENTED_CANDIDATE_IDS = (
    *(f"normal-{value}" for value in SEGMENTED_NORMAL_COUNTS),
    *(f"te-normal-{value}" for value in SEGMENTED_TE_NORMAL_COUNTS),
    *(f"camber-{value}" for value in SEGMENTED_CAMBER_VARIANTS),
)


def test_mesher_registered():
    assert "blockmesh-cgrid" in list_meshers()
    legacy = get_mesher("blockmesh-cgrid")
    assert isinstance(legacy, BlockMeshCGrid)
    assert legacy.topology == "legacy"
    assert legacy.user_selectable is True
    finite_edge = get_mesher("blockmesh-cgrid-finite-edge")
    assert isinstance(finite_edge, BlockMeshCGrid)
    assert finite_edge.topology == FINITE_EDGE_TOPOLOGY
    assert finite_edge.user_selectable is False
    assert finite_edge.name not in list_meshers()
    assert finite_edge.name in list_meshers(include_internal=True)
    for segments in SEGMENTED_NORMAL_COUNTS:
        name = f"blockmesh-cgrid-segmented-normal-{segments}"
        candidate = get_mesher(name)
        assert isinstance(candidate, BlockMeshCGrid)
        assert candidate.topology == "segmented-normal"
        assert candidate.surface_segments == segments
        assert candidate.user_selectable is False
        assert candidate.cache_version != legacy.cache_version
        assert name not in list_meshers()
        assert name in list_meshers(include_internal=True)
    for segments in SEGMENTED_TE_NORMAL_COUNTS:
        name = f"blockmesh-cgrid-segmented-te-normal-{segments}"
        candidate = get_mesher(name)
        assert isinstance(candidate, BlockMeshCGrid)
        assert candidate.topology == "segmented-te-normal"
        assert candidate.surface_segments == segments
        assert candidate.user_selectable is False
        assert candidate.cache_version != legacy.cache_version
        assert name not in list_meshers()
        assert name in list_meshers(include_internal=True)
    for variant, (_center_x, _angle_deg, segments) in SEGMENTED_CAMBER_VARIANTS.items():
        name = f"blockmesh-cgrid-segmented-camber-{variant}"
        candidate = get_mesher(name)
        assert isinstance(candidate, BlockMeshCGrid)
        assert candidate.topology == "segmented-camber"
        assert candidate.surface_segments == segments
        assert candidate.camber_variant == variant
        assert candidate.user_selectable is False
        assert candidate.cache_version != legacy.cache_version
        assert name not in list_meshers()
        assert name in list_meshers(include_internal=True)


@pytest.mark.parametrize("mesher", [BlockMeshCGrid(), *SEGMENTED_CANDIDATES])
def test_structured_mesh_refuses_to_collapse_a_real_finite_trailing_edge(mesher):
    airfoil = load_airfoil("sg6051", (SELIG_SEED_DIR / "sg6051.dat").read_text(), None, AirfoilFormat.auto)
    with pytest.raises(DeterministicMeshError, match="must not be pinched"):
        mesher.build_dict(airfoil, MeshParams(first_cell_height_chords=0.003), chord=0.1)


def test_candidate_constructor_rejects_unfingerprinted_variants():
    with pytest.raises(ValueError, match="must be one of"):
        BlockMeshCGrid.segmented_normal(21)
    with pytest.raises(ValueError, match="must be one of"):
        BlockMeshCGrid.segmented_te_normal(21)
    with pytest.raises(ValueError, match="must be one of"):
        BlockMeshCGrid.segmented_camber("unfingerprinted")
    with pytest.raises(ValueError, match="does not accept"):
        BlockMeshCGrid(surface_segments=20)
    with pytest.raises(ValueError, match="does not accept"):
        BlockMeshCGrid(camber_variant="c150-a200-s5")
    with pytest.raises(ValueError, match="does not accept"):
        BlockMeshCGrid(topology=FINITE_EDGE_TOPOLOGY, surface_segments=24)


@pytest.mark.parametrize("name", ["ag24", "sg6051"])
@pytest.mark.parametrize("reverse", [False, True])
def test_finite_edge_trial_preserves_both_endpoints_and_closes_the_base(name, reverse):
    airfoil = load_airfoil(name, (SELIG_SEED_DIR / f"{name}.dat").read_text(), None, AirfoilFormat.auto)
    if reverse:
        airfoil = Airfoil.from_contour(name, airfoil.contour[::-1])
    mesh = MeshParams(n_surface=140, n_radial=60, n_wake=50, first_cell_height_chords=1e-4)
    mesher = BlockMeshCGrid(topology=FINITE_EDGE_TOPOLOGY)
    text = mesher.build_dict(airfoil, mesh, chord=0.1)
    vertices_body = re.search(r"vertices\s*\((.*?)\);", text, re.S)[1]
    vertices = np.array([[float(value) for value in match.split()]
                         for match in re.findall(r"\(([^()]+)\)", vertices_body)])
    surfaces = airfoil.resampled_surfaces(mesh.n_surface)
    upper, lower = sorted(surfaces, key=lambda surface: float(np.mean(surface[:, 1])), reverse=True)
    np.testing.assert_allclose(vertices[0, :2], upper[-1], atol=1e-10, rtol=0)
    np.testing.assert_allclose(vertices[61, :2], lower[-1], atol=1e-10, rtol=0)
    np.testing.assert_allclose(vertices[[83, 84], 1], [upper[-1, 1], lower[-1, 1]], atol=1e-10, rtol=0)
    assert "(61 0 86 147)" in text
    assert "(84 83 169 170)" in text
    assert "wakeUpper" not in text and "wakeLower" not in text
    assert text.count("hex (") == 43
    edge_cells = math.ceil((upper[-1, 1] - lower[-1, 1]) / mesh.first_cell_height_chords)
    assert f"hex (61 84 83 0 147 170 169 86) (50 {edge_cells} 1)" in text
    assert mesher.cache_version == "finite-edge-central-wake-v1"
    assert mesher.user_selectable is False
    assert mesher.name in list_meshers(include_internal=True)


def test_finite_edge_trial_refuses_a_zero_thickness_wake(sharp_naca0012_selig_text):
    airfoil = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    with pytest.raises(DeterministicMeshError, match="requires a real trailing-edge gap"):
        BlockMeshCGrid(topology=FINITE_EDGE_TOPOLOGY).build_dict(airfoil, MeshParams(), 1)


# Full dictionary digests from the SHA-verified offline compact generator
# at a5f0e7d9. n0012 is normal, sg6051 and ag24 have tilted finite edges.
@pytest.mark.parametrize("name,target,expected", [
    ("n0012", 1, "d71b942a157f96bb5ee5f3638b2ce185aba449b935ca72b9e3d9c99294e97f42"),
    ("n0012", 40, "1085d038fcf7d59e55b2355628245362002a081a31a398875697ad374241e2b5"),
    ("sg6051", 1, "6400c441e3f79c275b24a13d31166e407d8d4f5f3cfc2502bee72f68161c57ed"),
    ("sg6051", 40, "7e47da3e870077e6b97b3cfe21f2e6c1da39e5930653e972da1224a6a0203535"),
    ("ag24", 1, "87d7df61619462e9a5f3a760941753541c054f20cc07a4f48ea97c5daccc5427"),
    ("ag24", 40, "e6061ac4e86ff05345083bdb9f423bd1b91410e2abcf3d9a1f9b26f4351d5d49"),
])
def test_fast_wake_compact_preserves_finite_edge_and_native_spacing(name, target, expected):
    from airfoilfoam.cache import EngineCache
    from airfoilfoam.models import CaseSpec, FluidProperties
    from airfoilfoam.pipeline import resolve_mesh_params

    foil = load_airfoil(name, (SELIG_SEED_DIR / f"{name}.dat").read_text(), None, AirfoilFormat.auto)
    spec = CaseSpec(chord=0.05, speed=30, aoa_deg=-5)
    native = get_mesher("blockmesh-cgrid-finite-edge")
    wake = get_mesher("blockmesh-cgrid-fast-wake-v1")
    assert wake.name not in list_meshers() and wake.cache_version != native.cache_version
    mesh = MeshParams(n_surface=84, n_radial=52, n_wake=40, target_y_plus=target, mesher=native.name)
    original = resolve_mesh_params(mesh, spec, FluidProperties(kinematic_viscosity=1.5e-5))
    resolved = original.model_copy(update={"mesher": wake.name})
    assert EngineCache.mesh_key(foil, spec.chord, resolved) != EngineCache.mesh_key(foil, spec.chord, original)
    assert wake.patches(resolved) == native.patches(original)
    base = native.build_dict(foil, original, spec.chord)
    text = wake.build_dict(foil, resolved, spec.chord)
    assert hashlib.sha256(text.encode()).hexdigest() == expected

    def vertices(blocks):
        body = re.search(r"vertices\s*\((.*?)\);", blocks, re.S)[1]
        return np.array([list(map(float, s.split())) for s in re.findall(r"\(([^()]+)\)", body)])

    a, b = vertices(base), vertices(text)
    np.testing.assert_array_equal(a[:82], b[:82])
    np.testing.assert_array_equal(a[86:168], b[86:168])
    assert base.split("edges\n")[1].split("blocks\n")[0] == text.split("edges\n")[1].split("blocks\n")[0]
    assert [s for s in base.splitlines() if re.search(r"// (UA|LA)\d+$", s)] == [
        s for s in text.splitlines() if re.search(r"// (UA|LA)\d+$", s)
    ]
    assert base.split("    airfoil\n")[1].split("    inlet\n")[0] == text.split("    airfoil\n")[1].split("    inlet\n")[0]
    assert text.count("hex (") == 40 + 3 * mesh.n_wake
    columns = re.findall(r"hex \(([0-9 ]+)\) \(1 (\d+) 1\) simpleGrading .* // CW\d+", text)
    assert len(columns) == mesh.n_wake
    rows = [int(n) for _, n in columns]
    assert rows[0] == math.ceil((a[0, 1] - a[61, 1]) / original.first_cell_height_chords)
    ratio = float(re.search(r"\(40 " + str(rows[0]) + r" 1\) simpleGrading \(([^ ]+)", base)[1])
    first = 1 / sum(ratio ** (i / 39) for i in range(40))
    for source, right in zip((61, 0), map(int, columns[0][0].split()[1:3])):
        assert b[right, 0] == pytest.approx(a[source, 0] + first * (a[83, 0] - a[source, 0]), abs=1e-14)
        assert b[right, 1] == a[source, 1]
    assert b[83, 1] > a[83, 1] and b[84, 1] < a[84, 1]
    for i, (fine, coarse) in enumerate(zip(rows, rows[1:]), 1):
        if fine != coarse:
            assert fine > 12 and coarse == fine // 2
            assert f"(wakeFine{i} wakeCoarse{i})" in text
    assert rows[-1] <= 12


@pytest.mark.parametrize("momentum", ["linearUpwind", "upwind"])
def test_fast_wake_changes_no_case_or_force_dictionaries(tmp_path, naca0012_selig_text, momentum):
    from airfoilfoam.case.builder import CaseBuilder
    from airfoilfoam.models import CaseSpec, FluidProperties, RoughnessParams, SolverParams
    from airfoilfoam.pipeline import resolve_mesh_params

    foil = load_airfoil("n12", naca0012_selig_text, None, AirfoilFormat.auto)
    spec = CaseSpec(chord=0.05, speed=90, aoa_deg=-5)
    fluid = FluidProperties(kinematic_viscosity=1.5e-5)
    rough = RoughnessParams(sand_grain_height=1e-6, roughness_constant=0.5)
    solver = SolverParams(flow_solver_family="simpleFoam", n_iterations=1500, convergence_tolerance=1e-4,
                          momentum_scheme=momentum, transient_fallback=False, rans_failure_policy="continue")

    def dictionaries(name):
        mesher = get_mesher(name)
        params = MeshParams(mesher=name, n_surface=84, n_radial=52, n_wake=40, target_y_plus=40)
        resolved = resolve_mesh_params(params, spec, fluid)
        case = tmp_path / name
        CaseBuilder(foil, mesher.patches(resolved), resolved, spec, fluid, rough, solver).write(case)
        return {p.relative_to(case).as_posix(): p.read_bytes() for p in case.rglob("*") if p.is_file()}

    generated = dictionaries("blockmesh-cgrid-fast-wake-v1")
    assert {"system/fvSolution", "system/controlDict", "system/fvSchemes", "0/U", "0/nut", "0/p"} <= generated.keys()
    assert generated == dictionaries("blockmesh-cgrid-finite-edge")


def test_finite_edge_cell_counts_come_from_the_generated_mesh(tmp_path):
    mesher = BlockMeshCGrid(topology=FINITE_EDGE_TOPOLOGY)
    mesh = MeshParams()
    with pytest.raises(ValueError, match="requires the source geometry"):
        mesher.cell_count(mesh)
    missing_count = _BlockMeshResultRunner(RunResult("blockMesh", 0, "End\n"))
    with pytest.raises(InfrastructureError, match="actual cell count"):
        mesher.run_mesh(tmp_path, mesh, missing_count)
    measured_count = _BlockMeshResultRunner(RunResult("blockMesh", 0, "nCells: 24150\nEnd\n"))
    assert mesher.run_mesh(tmp_path, mesh, measured_count).n_cells == 24150


def test_solve_expansion_reproduces_length():
    d, L, n = 1e-4, 10.0, 80
    g = solve_expansion(d, L, n)
    # reconstruct per-cell ratio from last/first = r**(n-1)
    r = g ** (1.0 / (n - 1))
    total = d * (r**n - 1) / (r - 1)
    assert total == pytest.approx(L, rel=1e-3)
    assert g > 1.0


def test_default_build_dict_preserves_legacy_four_block_structure(sharp_naca0012_selig_text):
    af = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    mp = MeshParams(n_surface=60, n_radial=50, n_wake=40, first_cell_height_chords=1e-4)
    text = BlockMeshCGrid().build_dict(af, mp, chord=0.5)

    assert "scale 0.5;" in text
    assert text.count("hex (") == 4
    for block in ("UA", "LA", "UW", "LW"):
        assert f"// {block}" in text
    assert "// UA00" not in text
    assert "( (0.5 0.5 6.0) (0.5 0.5 0.16666666666666666) )" in text
    for patch in ("airfoil", "inlet", "outlet", "frontAndBack", "wakeUpper", "wakeLower"):
        assert patch in text
    assert "(wakeUpper wakeLower)" in text


@pytest.mark.parametrize("segments", SEGMENTED_NORMAL_COUNTS)
def test_segmented_candidate_structure_is_explicit_and_fingerprinted(
    sharp_naca0012_selig_text, segments
):
    af = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    mp = MeshParams(n_surface=65, n_radial=40, n_wake=30, first_cell_height_chords=1e-4)
    mesher = BlockMeshCGrid.segmented_normal(segments)
    text = mesher.build_dict(af, mp, chord=0.5)

    assert text.count("hex (") == 2 * segments + 2
    for side in ("UA", "LA"):
        for segment in range(segments):
            assert f"// {side}{segment:02d}" in text
    assert "// UW" in text
    assert "// LW" in text
    for patch in ("airfoil", "inlet", "outlet", "frontAndBack", "wakeUpper", "wakeLower"):
        assert patch in text
    assert "(wakeUpper wakeLower)" in text
    assert "spline 0 1" in text
    assert text.count("spline ") >= 2 * segments
    assert mesher.cache_version == f"segmented-normal-{segments}-v1"


@pytest.mark.parametrize("segments", SEGMENTED_TE_NORMAL_COUNTS)
def test_te_centered_candidate_preserves_upstream_extent_and_rectangular_wake(
    sharp_naca0012_selig_text, segments
):
    af = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    mp = MeshParams(
        farfield_radius_chords=15,
        n_surface=65,
        n_radial=40,
        n_wake=30,
        first_cell_height_chords=1e-4,
    )
    mesher = BlockMeshCGrid.segmented_te_normal(segments)
    text = mesher.build_dict(af, mp, chord=1.0)

    assert text.count("hex (") == 2 * segments + 2
    assert "(-15 1.959434879e-15 0)" in text
    assert "(1 16 0)" in text
    assert "(13 16 0)" in text
    assert mesher.cache_version == f"segmented-te-normal-{segments}-v1"


@pytest.mark.parametrize(
    ("variant", "center_x", "le_angle_deg", "segments"),
    (
        (variant, center_x, le_angle_deg, segments)
        for variant, (center_x, le_angle_deg, segments) in SEGMENTED_CAMBER_VARIANTS.items()
    ),
)
def test_camber_candidate_is_explicit_shifted_and_fingerprinted(
    sharp_naca0012_selig_text,
    variant,
    center_x,
    le_angle_deg,
    segments,
):
    af = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    mp = MeshParams(
        farfield_radius_chords=15,
        n_surface=65,
        n_radial=40,
        n_wake=30,
        first_cell_height_chords=1e-4,
    )
    mesher = BlockMeshCGrid.segmented_camber(variant)
    text = mesher.build_dict(af, mp, chord=1.0)
    radius = 15 + center_x
    seam_x = center_x + radius * math.cos(math.radians(le_angle_deg))
    seam_y = radius * math.sin(math.radians(le_angle_deg))

    assert text.count("hex (") == 2 * segments + 2
    assert f"({center_x:.10g} {radius:.10g} 0)" in text
    assert f"(13 {radius:.10g} 0)" in text
    assert f"({seam_x:.10g} {seam_y:.10g} 0)" in text
    assert mesher.name == f"blockmesh-cgrid-segmented-camber-{variant}"
    assert mesher.cache_version == f"segmented-camber-{variant}-v1"


@pytest.mark.parametrize(
    "candidate",
    SEGMENTED_CANDIDATES,
    ids=SEGMENTED_CANDIDATE_IDS,
)
@pytest.mark.parametrize("n_surface", [40, 61, 130])
def test_segmented_surface_blocks_conserve_requested_cells(
    sharp_naca0012_selig_text, n_surface, candidate
):
    """A topology repair must not silently add/drop streamwise cells.

    The non-divisible 61-cell case is a false-positive guard against assuming
    every real mesh count is an exact multiple of the topology segment count.
    """
    af = load_airfoil("naca0012", sharp_naca0012_selig_text, None, AirfoilFormat.auto)
    mp = MeshParams(
        n_surface=n_surface,
        n_radial=40,
        n_wake=30,
        first_cell_height_chords=1e-4,
    )
    text = candidate.build_dict(af, mp, chord=1.0)

    counts: dict[str, list[int]] = {"UA": [], "LA": []}
    for line in text.splitlines():
        for side in counts:
            if f"// {side}" in line:
                divisions = [
                    int(value)
                    for value in line.split(") (", 1)[1].split(")", 1)[0].split()[:2]
                ]
                counts[side].append(next(value for value in divisions if value != 40))

    expected_segments = min(candidate.surface_segments, n_surface)
    assert len(counts["UA"]) == expected_segments
    assert len(counts["LA"]) == expected_segments
    assert sum(counts["UA"]) == n_surface
    assert sum(counts["LA"]) == n_surface
    assert min(counts["UA"]) >= 1
    assert counts["UA"] == counts["LA"]


@pytest.mark.parametrize("name", ["2032c", "n0012", "clarky", "s1223", "sd8020"])
def test_normal_aligned_outer_angles_preserve_c_grid_order_for_real_airfoils(name):
    """Normal alignment must never cross radial interfaces on unusual shapes.

    20-32C is the inverted-cell must-catch. The other real seed profiles guard
    against fixing that cambered nose by destabilising ordinary symmetric,
    classic cambered, concave-cove, or low-camber geometries.
    """
    path = SELIG_SEED_DIR / f"{name}.dat"
    af = load_airfoil(name, path.read_text(), None, AirfoilFormat.auto)
    upper, lower = af.resampled_surfaces(65)
    segments = min(SURFACE_BLOCK_SEGMENTS, 65)
    cuts = [round(i * 65 / segments) for i in range(segments + 1)]

    upper_angles = _normal_aligned_outer_angles(upper[::-1], cuts, 0.5 * math.pi, math.pi)
    lower_angles = _normal_aligned_outer_angles(lower, cuts, math.pi, 1.5 * math.pi)

    for angles, start, end in (
        (upper_angles, 0.5 * math.pi, math.pi),
        (lower_angles, math.pi, 1.5 * math.pi),
    ):
        assert len(angles) == segments + 1
        assert angles[0] == pytest.approx(start)
        assert angles[-1] == pytest.approx(end)
        assert all(b > a for a, b in zip(angles, angles[1:]))


@pytest.mark.parametrize("segments", SEGMENTED_NORMAL_COUNTS)
@pytest.mark.parametrize("name", ["naca1", "ua79sfm"])
def test_segmented_preflight_rejects_authoritative_open_catalog_contours(name, segments):
    """Must-catch unsupported open records before OpenFOAM sees a folded block.

    naca1 is a one-sided cowl curve and ua79sfm is an isolated main element.
    Both records are authoritative source data, but neither supplies a closed
    exterior airfoil for this solver.  The mesher must reject the resulting
    non-convex passage instead of inventing the absent surface/component.
    """
    af = load_airfoil(
        name,
        (SELIG_SEED_DIR / f"{name}.dat").read_text(),
        None,
        AirfoilFormat.auto,
    )
    mp = MeshParams(n_surface=65, n_radial=40, n_wake=30, first_cell_height_chords=0.003)

    with pytest.raises(DeterministicMeshError, match="must not be pinched"):
        BlockMeshCGrid.segmented_normal(segments).build_dict(af, mp, chord=0.05)


@pytest.mark.parametrize(
    "candidate",
    SEGMENTED_CANDIDATES,
    ids=SEGMENTED_CANDIDATE_IDS,
)
def test_segmented_preflight_scans_every_seed_without_silent_fold(candidate):
    """Full 1,621-profile regression: emit a preflighted mesh or reject it.

    The healthy set spans the production incident, corrected E850, symmetric,
    classic-camber, concave-cove, and low-camber shapes.  The two authoritative
    but open records are must-catches.  The test intentionally executes the
    same candidate on every real seed rather than fixtures shaped like the
    implementation.
    """
    paths = sorted(SELIG_SEED_DIR.glob("*.dat"))
    assert len(paths) == 1621
    mesher = candidate
    mp = MeshParams(n_surface=65, n_radial=40, n_wake=30, first_cell_height_chords=0.003)
    emitted: set[str] = set()
    rejected: set[str] = set()
    finite_edges: set[str] = set()

    for path in paths:
        af = load_airfoil(path.stem, path.read_text(), None, AirfoilFormat.auto)
        if af.has_finite_trailing_edge:
            finite_edges.add(path.stem)
        try:
            text = mesher.build_dict(af, mp, chord=0.05)
        except DeterministicMeshError as exc:
            assert ("must not be pinched" if af.has_finite_trailing_edge else "segmented topology preflight failed") in str(exc)
            rejected.add(path.stem)
        else:
            assert text.count("hex (") == 2 * candidate.surface_segments + 2
            emitted.add(path.stem)

    assert emitted.isdisjoint(rejected)
    assert emitted | rejected == {path.stem for path in paths}
    # Later candidates are deliberately specialised fallbacks and need not
    # accept every profile that an earlier ladder rung already handles. They
    # must still remain usable for the representative closed geometries below.
    assert finite_edges <= rejected
    assert {"naca1", "ua79sfm"} <= rejected
    assert {"2032c", "n0012", "clarky", "s1223", "sd8020"} <= emitted | finite_edges


def test_cell_count(sharp_naca0012_selig_text):
    mp = MeshParams(n_surface=100, n_radial=60, n_wake=40)
    assert BlockMeshCGrid().cell_count(mp) == 2 * 100 * 60 + 2 * 40 * 60


def test_patches_roles():
    mp = MeshParams()
    patches = BlockMeshCGrid().patches(mp)
    roles = {p.role for p in patches}
    assert roles == {"wall", "inlet", "outlet", "empty"}


class _BlockMeshResultRunner:
    def __init__(self, result: RunResult):
        self.result = result

    def application(self, _case_dir, command, *args, **kwargs):
        assert command == "blockMesh"
        return self.result


@pytest.mark.parametrize("returncode", [137, 143, -9, -15])
def test_blockmesh_process_kill_is_infrastructure(tmp_path, returncode):
    """MUST-CATCH: worker/process kills must never advance geometry recovery."""
    runner = _BlockMeshResultRunner(
        RunResult(
            command="blockMesh",
            returncode=returncode,
            stdout="process terminated while allocating mesh\n",
        )
    )

    with pytest.raises(InfrastructureError, match="terminated by the execution environment"):
        BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)


def test_blockmesh_timeout_is_infrastructure(tmp_path):
    runner = _BlockMeshResultRunner(
        RunResult(
            command="blockMesh",
            returncode=124,
            stdout="Command timed out after 300s\n",
            timed_out=True,
        )
    )

    with pytest.raises(InfrastructureError, match="timed out"):
        BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)


@pytest.mark.parametrize("returncode", [125, 126, 127])
def test_blockmesh_launch_failure_is_infrastructure(tmp_path, returncode):
    runner = _BlockMeshResultRunner(
        RunResult(
            command="blockMesh",
            returncode=returncode,
            stdout="blockMesh: command unavailable\n",
        )
    )

    with pytest.raises(InfrastructureError, match="unavailable in the execution environment"):
        BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)


def test_blockmesh_oom_signature_is_infrastructure(tmp_path):
    runner = _BlockMeshResultRunner(
        RunResult(
            command="blockMesh",
            returncode=1,
            stdout="Out of memory: Killed process 123 (blockMesh)\n",
        )
    )

    with pytest.raises(InfrastructureError, match="out-of-memory"):
        BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)


def test_blockmesh_real_geometry_rejection_remains_deterministic(tmp_path):
    """False-positive guard: an ordinary blockMesh fatal stays repairable."""
    runner = _BlockMeshResultRunner(
        RunResult(
            command="blockMesh",
            returncode=1,
            stdout=(
                "FOAM FATAL ERROR: Inconsistent point locations between block pair\n"
            ),
        )
    )

    with pytest.raises(DeterministicMeshError, match="rejected the requested geometry"):
        BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)


def test_blockmesh_success_persists_real_stdout(tmp_path):
    runner = _BlockMeshResultRunner(
        RunResult(command="blockMesh", returncode=0, stdout="nCells: 7600\nEnd\n")
    )

    result = BlockMeshCGrid().run_mesh(tmp_path, MeshParams(), runner)

    assert result.n_cells == 7600
    assert (tmp_path / "log.blockMesh").read_text() == "nCells: 7600\nEnd\n"
