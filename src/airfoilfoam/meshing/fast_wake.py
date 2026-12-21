"""Opt-in compact finite-edge wake for a single cold FAST RANS attempt.

Only the compact arm of a5f0e7d9's fast_research.py is included here
(sha256 83c365a2e93423711b333506e724b3967228f164bb7b0a7c4c4a401fa3adc5a5).
The native finite-edge generator owns the surface, first height, physical
trailing-edge face and all upstream blocks. This version changes only the
downstream wake assembly. It is never a rung of default mesh recovery.
"""
from __future__ import annotations

import math
import re
from pathlib import Path

from ..capabilities import FAST_RHO_COMPACT_CACHE, FAST_RHO_COMPACT_MESHER, FAST_WAKE_MESHER
from ..openfoam.dialects import OPENCFD_2606, dialect_for_runner
from ..openfoam.execution import is_compressible
from ..openfoam.runner import DeterministicMeshError, InfrastructureError
from .base import register_mesher
from .blockmesh import BlockMeshCGrid, FINITE_EDGE_TOPOLOGY, solve_expansion


def _fraction(ratio: float, cells: int, i: int) -> float:
    """Fraction traversed after i cells of a native last/first expansion."""
    if ratio == 1 or cells == 1:
        return i / cells
    log_step = math.log(ratio) / (cells - 1)
    return math.expm1(i * log_step) / math.expm1(cells * log_step)


def _row_grading(rows: int, stride: int) -> str:
    """Nested cell groups anchored at both edges, including odd and prime row counts.

    Group the remainder into the middle cell so it never produces a thin sliver.
    Each doubling merges exactly two or three of the preceding intervals.
    """
    count, remainder = divmod(rows, stride)
    if remainder == 0:
        return "1"
    left = count // 2
    right = count - left - 1
    return f"(({left * stride} {left} 1) ({stride + remainder} 1 1) ({right * stride} {right} 1))"


def _strides(rows: int, nx: int, ratio: float) -> list[int]:
    """Coarsen only where streamwise cells have grown by another factor of two."""
    stride = 1
    result = []
    for i in range(nx):
        if rows // stride > 12 and ratio ** (i / (nx - 1)) >= 2 * stride:
            stride *= 2
        result.append(stride)
    return result


def _radial_grading(first, last, station, start_grade: float, end_grade: float, nr: int) -> str:
    """Intersect the transverse cut with straight near-to-outlet grid lines.

    Fit each station to the same lines instead of independently re-solving a
    geometric series there. This keeps intermediate rows from suddenly turning
    as the first wake spacing relaxes. Each edge section has one radial cell.
    """
    def point(side, fraction):
        (x, y), (xf, yf) = side
        return x + (xf - x) * fraction, y + (yf - y) * fraction

    (x, y), (xf, yf) = station
    prev = 0.0
    pieces = []
    for j in range(1, nr + 1):
        xa, ya = point(first, _fraction(start_grade, nr, j))
        xb, yb = point(last, _fraction(end_grade, nr, j))
        dx, dy = xb - xa, yb - ya
        cross = (xf - x) * dy - (yf - y) * dx
        if not math.isfinite(cross) or cross == 0 or dx <= 0:
            raise DeterministicMeshError("Degenerate wake connector")
        f = ((xa - x) * dy - (ya - y) * dx) / cross if j < nr else 1.0
        if not prev < f <= 1:
            raise DeterministicMeshError("Folded wake connector")
        pieces.append(f"({f - prev:.17g} 1 1)")
        prev = f
    return "(" + " ".join(pieces) + ")"


def _native_hex(line: str, label: str):
    body, _, comment = line.partition("//")
    match = re.fullmatch(r"\s*hex \(([0-9 ]+)\) \(([0-9 ]+)\) simpleGrading \(([0-9.eE+ -]+)\)\s*", body)
    if not match or comment.strip() != label:
        raise ValueError(f"Unexpected native block format for {label or 'central wake'}")
    return (tuple(map(int, match[1].split())), tuple(map(int, match[2].split())), match[3].split())


def _opposed(a, b):
    # OpenCFD hexCell: x edges 01, 32, 76, 45, y edges 03, 12, 56, 47.
    return f"{a} {b} {b} {a}"


class _CompactWakeGrid(BlockMeshCGrid):
    """Reuse the actual finite-edge generator up to its final assembly step."""

    def __init__(self) -> None:
        super().__init__(topology=FINITE_EDGE_TOPOLOGY)

    @staticmethod
    def _boundary_block(airfoil, inlet, outlet, front_back, wake_upper, wake_lower):
        if wake_upper or wake_lower:
            raise ValueError("Unexpected sharp-edge wake")
        return airfoil, inlet, outlet, front_back

    def _assemble(self, chord, vert_lines, edge_lines, block_lines, boundary, *, merge_wake=True):
        wall, inlet, outlet, planes = boundary
        upper, (nx, nr, _), (gw, gr, _) = _native_hex(block_lines[-3], "UW")
        lower, lower_div, lower_g = _native_hex(block_lines[-2], "LW")
        center, (_, rows, _), center_g = _native_hex(block_lines[-1], "")
        off = len(vert_lines) // 2
        start = (upper[3], upper[0], lower[0], lower[1])
        end = (upper[2], upper[1], lower[3], lower[2])
        if (merge_wake or lower_div != (nr, nx, 1) or lower_g != [gr, gw, "1"]
                or center[:4] != (start[2], end[2], end[1], start[1]) or center_g != [gw, "1", "1"]
                or any(v[4:] != tuple(i + off for i in v[:4]) for v in (upper, lower, center))):
            raise ValueError("Unexpected native finite-edge wake layout")

        def vertex(idx):
            return tuple(map(float, vert_lines[idx].strip()[1:-1].split()))

        span = vertex(off)[2]
        initial = [vertex(v)[:2] for v in start]
        final = [vertex(v)[:2] for v in end]
        radius = initial[0][1]
        length = final[0][0] - initial[0][0]
        gap = initial[1][1] - initial[2][1]
        gw_value, gr_value = float(gw), float(gr)
        first_x = _fraction(gw_value, nx, 1)
        if min(gap, radius, length, first_x) <= 0 or first_x >= 1:
            raise DeterministicMeshError("Invalid native wake dimensions")

        strides = _strides(rows, nx, gw_value)
        # Widen only downstream of the first column. Limit each half-angle
        # to ~1.8 degrees and the core to a tenth of each half-domain.
        desired = min(length / (4 * nx), radius / (2 * nr))
        delta = min(length * (1 - first_x) / 32, radius / 10,
                    max(0.0, (desired * (rows // strides[-1]) - gap) / 2))
        for idx, sign in ((1, 1), (2, -1)):
            x, y = final[idx]
            final[idx] = x, y + sign * delta
            for v in (end[idx], end[idx] + off):
                xx, _, z = vertex(v)
                vert_lines[v] = f"    ({xx:.17g} {final[idx][1]:.17g} {z:.17g})"

        def outer_grade(v, neighbor, label, line):
            _, counts, _ = _native_hex(line, label)
            cells = counts[0] * counts[1] // nr
            # The adjacent arc and the mean downstream spacing bound the
            # new outer step. Never squeeze the far edge below the native one.
            distance = math.dist(vertex(v), vertex(neighbor))
            arc = 2 * radius * math.asin(min(1.0, distance / (2 * radius)))
            step = max(first_x * length, min(arc / cells, length / nx))
            return solve_expansion(step, length, nx)

        top = outer_grade(start[0], start[0] + 1, "UA00", block_lines[0])
        bottom = outer_grade(start[3], start[3] - 1, f"LA{self.surface_segments - 1:02d}", block_lines[-4])

        def station(i):
            f = _fraction(gw_value, nx, i)
            widening = max(0.0, (f - first_x) / (1 - first_x))
            p = []
            for side, (a, b) in enumerate(zip(initial, final)):
                t = _fraction(top if side == 0 else bottom, nx, i) if side in (0, 3) else f
                p.append((a[0] + t * (b[0] - a[0]), a[1] + widening * (b[1] - a[1])))
            return p

        def side(p, index):
            return (p[1], p[0]) if index == 0 else (p[2], p[3])

        first = station(1)
        outlet_step = (final[1][1] - final[2][1]) / (rows // strides[-1])

        def radial(i, index):
            if i <= 1:
                return gr
            last = side(final, index)
            width = abs(last[0][1] - last[1][1])
            target = min(width / nr, max(width * _fraction(gr_value, nr, 1), outlet_step))
            grade = solve_expansion(target, width, nr)
            if i == nx:
                return f"{grade:.17g}"
            return _radial_grading(side(first, index), last, side(station(i), index), gr_value, grade, nr)

        def add_cut(i):
            bottom_ids = []
            for x, y in station(i):
                bottom_ids.append(len(vert_lines))
                for z in (0.0, span):
                    vert_lines.append(f"    ({x:.17g} {y:.17g} {z:.17g})")
                above[bottom_ids[-1]] = bottom_ids[-1] + 1
            return tuple(bottom_ids)

        def face(a, b):
            return f"            ({a} {b} {above[b]} {above[a]})"

        def add_hex(quad, counts, grading, label):
            top_quad = [above[v] for v in quad]
            floor = " ".join(map(str, quad))
            roof = " ".join(map(str, top_quad))
            blocks.append(f"    hex ({floor} {roof}) ({counts} 1) {grading}  // {label}")
            empty.extend((f"            ({floor})", f"            ({roof})"))

        # Only the native UW/LW and center blocks are replaced. Keep every
        # upstream vertex, surface spline, arc, block and wall face unchanged.
        above = {i: i + off for i in range(off)}
        blocks, far, empty = block_lines[:-3], inlet[:-2], planes[:-6]
        join_patches, joins = [], []
        left, rad = start, (gr, gr)
        for i in range(nx):
            if i and strides[i] != strides[i - 1]:
                # Distinct but coincident stations. Merge upstream (master)
                # fine faces into the downstream coarse cut as internal faces.
                right = add_cut(i)
                for name, ids in ((f"wakeFine{i}", left[::-1]), (f"wakeCoarse{i}", right)):
                    faces = "\n".join(face(a, b) for a, b in zip(ids, ids[1:]))
                    join_patches.append(f"    {name}\n    {{\n        type patch;\n        faces\n        (\n{faces}\n        );\n    }}\n")
                joins.append(f"    (wakeFine{i} wakeCoarse{i})")
                left = right

            right = end if i == nx - 1 else add_cut(i + 1)
            next_rad = radial(i + 1, 0), radial(i + 1, 1)
            # One column per block makes the two specified radial edges
            # authoritative at every station, including on both extrusion planes.
            one = "1 1 1 1"
            upper_grade = _opposed(rad[0], next_rad[0])
            lower_grade = _opposed(rad[1], next_rad[1])
            add_hex([left[1], right[1], right[0], left[0]], f"1 {nr}",
                    f"edgeGrading ({one} {upper_grade} {one})", f"UW{i}")
            add_hex([left[2], left[3], right[3], right[2]], f"{nr} 1",
                    f"edgeGrading ({lower_grade} {one} {one})", f"LW{i}")
            add_hex([left[2], right[2], right[1], left[1]], f"1 {rows // strides[i]}",
                    f"simpleGrading (1 {_row_grading(rows, strides[i])} 1)", f"CW{i}")
            far.extend((face(left[0], right[0]), face(left[3], right[3])))
            left, rad = right, next_rad

        patches = BlockMeshCGrid._boundary_block(wall, far, outlet, empty, [], [])
        text = BlockMeshCGrid._assemble(
            chord, vert_lines, edge_lines, blocks, patches + "".join(join_patches), merge_wake=False,
        )
        if joins:
            if text.count("mergePatchPairs ();") != 1:
                raise ValueError("Unexpected native merge syntax")
            text = text.replace("mergePatchPairs ();", "mergePatchPairs\n(\n" + "\n".join(joins) + "\n);")
        return text


class FastWakeCGrid(_CompactWakeGrid):
    def __init__(self) -> None:
        super().__init__()
        self.name = FAST_WAKE_MESHER
        self.cache_version = "finite-edge-fast-wake-compact-v1"

    def run_mesh(self, case_dir, params, runner):
        if is_compressible(runner) or dialect_for_runner(runner) != OPENCFD_2606:
            raise ValueError("Expected the original incompressible OpenCFD 2606 runner")
        result = super().run_mesh(case_dir, params, runner)
        if result.n_cells <= 0:
            raise InfrastructureError("Compact wake requires a positive measured cell count")
        verify_wake_boundary(case_dir)
        return result


class FastRhoCompactCGrid(_CompactWakeGrid):
    """Same assembly, independently named and restricted to the gas tail v2."""

    def __init__(self) -> None:
        super().__init__()
        self.name = FAST_RHO_COMPACT_MESHER
        self.cache_version = FAST_RHO_COMPACT_CACHE

    def run_mesh(self, case_dir, params, runner):
        if (not is_compressible(runner) or runner.flow_execution.family != "rhoSimpleFoam"
                or dialect_for_runner(runner).identity != OPENCFD_2606.identity
                or params.mesher != self.name or params.target_y_plus != 40):
            raise ValueError("Compact FAST gas requires the reviewed steady OpenCFD 2606 runner")
        result = super().run_mesh(case_dir, params, runner)
        verify_rho_compact_boundary(case_dir, result.n_cells)
        return result


def verify_rho_compact_boundary(case_dir: Path, cells: int) -> None:
    """Check all four physical patches and the two empty faces per extruded cell."""
    verify_wake_boundary(case_dir)
    path = case_dir / "constant/polyMesh/boundary"
    text = re.sub(r"/\*.*?\*/|//[^\n]*", " ", path.read_text(), flags=re.S)
    match = re.fullmatch(r"\s*FoamFile\s*\{[^{}]*\}\s*4\s*\((.*)\)\s*", text, re.S)
    if not match or not re.fullmatch(r"(?:\s*\w+\s*\{[^{}]*\}){4}\s*", match[1]):
        raise DeterministicMeshError("Malformed compact wake boundary")
    stop = None
    for name, body in re.findall(r"(\w+)\s*\{([^{}]*)\}", match[1]):
        sizes = re.findall(r"\bnFaces\s+(\d+)\s*;", body)
        starts = re.findall(r"\bstartFace\s+(\d+)\s*;", body)
        if (len(starts) != 1 or len(sizes) != 1 or not 0 < int(sizes[0])
                or (stop is not None and int(starts[0]) != stop)
                or (name == "frontAndBack" and int(sizes[0]) != 2 * cells)):
            raise DeterministicMeshError("Invalid compact wake face partition")
        stop = int(starts[0]) + int(sizes[0])


def verify_wake_boundary(case_dir: Path) -> None:
    """Require every internal join to have closed, including on cache hits."""
    try:
        boundary = (case_dir / "constant/polyMesh/boundary").read_text()
    except (OSError, UnicodeError) as exc:
        raise InfrastructureError("Cannot verify compact wake boundary") from exc
    physical = {"airfoil": "wall", "inlet": "patch", "outlet": "patch", "frontAndBack": "empty"}
    records = re.findall(r"(\w+)\s*\{([^{}]*)\}", boundary)
    patches = [(name, fields) for name, fields in records if name != "FoamFile"]
    if (len(patches) != len(physical) or {k for k, _ in patches} != physical.keys()
            or any(re.findall(r"\btype\s+(\w+)\s*;", body) != [physical[name]]
                   or not re.search(r"\bnFaces\s+[1-9]\d*\s*;", body) for name, body in patches)):
        raise DeterministicMeshError("Compact wake has an unresolved join or missing physical patch")


register_mesher(FastWakeCGrid())
register_mesher(FastRhoCompactCGrid())
