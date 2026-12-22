"""Read the native static airfoil wall, independent of the source contour and checkMesh."""
from __future__ import annotations

import gzip
import os
import re
import stat
import zlib
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from math import lcm
from pathlib import Path

from ..openfoam.runner import DeterministicMeshError, InfrastructureError


# A maximum structured grid has (2*600 + 2*400)*400 cells. Avoid building
# Python objects for the millions of interior faces/points of a large mesh.
_MAX_BYTES = 192 << 20
_MAX_ROWS = 5_000_000
_MAX_WALL = 4096
_NUMBER = re.compile(rb"[-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_HEADER = re.compile(rb"\s*(?:/\*.*?\*/\s*)?FoamFile\s*\{([^{}]*)\}\s*(?://[^\n]*\n\s*)?(\d{1,8})\s*\(\s*\n", re.S)
_END = re.compile(rb"\n\)\s*(?://[^\n]*)?\s*\Z")
_PATCH = re.compile(rb"\s*(\w+)\s*\{([^{}]*)\}")
_QUAD = re.compile(rb"4\s*\(\s*(\d{1,9})\s+(\d{1,9})\s+(\d{1,9})\s+(\d{1,9})\s*\)")


def _require(ok, reason: str) -> None:
    if not ok:
        raise DeterministicMeshError(f"Invalid airfoil wall: {reason}")


def _rows(poly: Path, name: str, kind: bytes, wanted=None):
    """Native ASCII lists only. Keep the requested rows, validate the full list length."""
    files = [p for p in (poly / name, poly / (name + ".gz")) if os.path.lexists(p)]
    if len(files) != 1:
        raise InfrastructureError(f"Missing or ambiguous polyMesh/{name} for airfoil wall verification")
    path = files[0]
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        info = os.fstat(f.fileno())
        limit = 64 << 10 if name == "boundary" else _MAX_BYTES
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise InfrastructureError(f"Unsupported polyMesh/{name} for airfoil wall verification")
        stream = gzip.GzipFile(fileobj=f) if path.suffix == ".gz" else f
        with stream:
            block = stream.read(256 << 10)
            header = _HEADER.match(block[:4096])
            if not header or any(re.findall(rb"\b" + key + rb"\s+(\w+)\s*;", header[1]) != [value]
                                 for key, value in ((b"format", b"ascii"), (b"class", kind), (b"object", name.encode()))):
                raise InfrastructureError(f"Unsupported polyMesh/{name} header for airfoil wall verification")
            count = int(header[2])
            _require(0 < count <= _MAX_ROWS, f"{name} list size")
            total, offset, selected = len(block), 0, {}
            block = block[header.end():]
            indices = iter(sorted(wanted)) if wanted is not None else iter(())
            target = next(indices, None)
            while True:
                more = stream.read(256 << 10)
                total += len(more)
                if total > limit:
                    raise InfrastructureError(f"Oversize polyMesh/{name} for airfoil wall verification")
                _require(block.isascii() and b"\0" not in block and b"#" not in block, f"{name} syntax")
                if not more:
                    end = _END.search(block, max(0, len(block) - 512))
                    _require(end, f"{name} terminator")
                    block = block[:end.start()]
                    if name == "boundary":
                        _require(b"/" not in block, "ambiguous patch declarations")
                        return count, block
                if more:
                    # Keep the complete terminator even when it straddles reads.
                    cut = block.rfind(b"\n", 0, len(block) - 512)
                    _require(cut >= 0 and len(block) - cut < 4096, f"{name} row length")
                    block, tail = block[:cut], block[cut + 1:]
                # Indices have meaning only with exactly one native record
                # per line. Comments or packed rows could shift the wall.
                length = block.count(b"\n") + 1
                _require(b"/" not in block and block.endswith(b")") and
                         block.count(b"(") == block.count(b")") == block.count(b")\n") + 1 == length,
                         f"{name} row layout")
                stop = offset + length
                if target is not None and target < stop:
                    rows = block.split(b"\n")
                    while target is not None and target < stop:
                        row = rows[target - offset]
                        _require(len(row) <= 512, f"{name} record size")
                        selected[target] = row.strip()
                        target = next(indices, None)
                offset = stop
                if not more:
                    _require(offset == count and target is None, f"{name} count or index")
                    return count, selected
                block = tail + more


def _patch(poly: Path) -> tuple[range, int]:
    count, patches = _rows(poly, "boundary", b"polyBoundaryMesh")
    start = end = 0
    names, wall = set(), None
    for _ in range(count):
        match = _PATCH.match(patches, start)
        _require(match and match[1] not in names, "ambiguous patch list")
        names.add(match[1])
        start = match.end()
        sizes = re.findall(rb"\bnFaces\s+(\d{1,8})\s*;", match[2])
        offsets = re.findall(rb"\bstartFace\s+(\d{1,8})\s*;", match[2])
        _require(len(sizes) == len(offsets) == 1, "invalid patch range")
        size, first = int(sizes[0]), int(offsets[0])
        _require(len(names) == 1 or first == end, "inconsistent patch ranges")
        end = first + size
        if match[1] == b"airfoil":
            _require(re.findall(rb"\btype\s+(\w+)\s*;", match[2]) == [b"wall"], "incorrect patch type")
            _require(3 <= size <= _MAX_WALL, "unexpected face count")
            wall = range(first, end)
    _require(wall and not patches[start:].strip(), "missing or ambiguous patch")
    return wall, end


def _coordinate(row: bytes):
    fields = row[1:-1].split()
    _require(row.startswith(b"(") and row.endswith(b")") and len(fields) == 3 and
             all(len(v) <= 64 and _NUMBER.fullmatch(v) for v in fields), "invalid vertex")
    try:
        xyz = tuple(Decimal(field.decode("ascii")) for field in fields)
    except InvalidOperation as error:
        raise DeterministicMeshError("Invalid airfoil wall: vertex exponent") from error
    _require(all(abs(v.as_tuple().exponent) <= 500 for v in xyz) and xyz[2] >= 0, "invalid extrusion")
    return xyz


def _orient(a, b, c):
    return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])


def _check_plane(plane, edges, points, first):
    # Consecutive faces in the file need not be adjacent on the airfoil.
    # Closure and legal touches are defined by point IDs, never a tolerance.
    graph = defaultdict(set)
    for a, b in edges:
        graph[a].add(b)
        graph[b].add(a)
    _require(len(graph) == len(edges) and all(len(v) == 2 for v in graph.values()),
             f"{plane} open, branched or repeated edge")

    # Scale the *written* decimals to one integer lattice, without rounding
    # either the tiny trailing edge or a large offset into binary floats.
    ratios = {i: [v.as_integer_ratio() for v in points[i][:2]] for i in graph}
    scale = lcm(*(den for xy in ratios.values() for _, den in xy))
    xy = {i: tuple(n * (scale // den) for n, den in pair) for i, pair in ratios.items()}
    _require(len(set(xy.values())) == len(xy), f"{plane} coincident vertices")

    seen, previous, current, area = set(), None, next(iter(graph)), 0
    while current not in seen:
        seen.add(current)
        nxt = next(i for i in graph[current] if i != previous)
        area += xy[current][0] * xy[nxt][1] - xy[current][1] * xy[nxt][0]
        previous, current = current, nxt
    _require(len(seen) == len(edges), f"{plane} disconnected loops")

    # Sweep closed x intervals. Keep ties so a vertical trailing edge and
    # collinear contacts receive the same exact test as the surface panels.
    spans = sorted((min(xy[a][0], xy[b][0]), max(xy[a][0], xy[b][0]),
                    min(xy[a][1], xy[b][1]), max(xy[a][1], xy[b][1]), i)
                   for i, (a, b) in enumerate(edges))
    for pos, (_, right, low, high, i) in enumerate(spans):
        a, b = (xy[k] for k in edges[i])
        for j in range(pos + 1, len(spans)):
            left, _, bottom, top, k = spans[j]
            if left > right:
                break
            if bottom > high or top < low:
                continue
            c, d = (xy[v] for v in edges[k])
            u, v = _orient(a, b, c), _orient(a, b, d)
            w, x = _orient(c, d, a), _orient(c, d, b)
            if u * v > 0 or w * x > 0:
                continue
            if u * v < 0 and w * x < 0:
                issue = "crossing"
            elif u == v == 0 and max(min(a, b), min(c, d)) < min(max(a, b), max(c, d)):
                issue = "overlap"
            elif set(edges[i]).intersection(edges[k]):
                continue
            else:
                issue = "nonadjacent contact"
            raise DeterministicMeshError(
                f"Invalid airfoil wall: {plane} {issue} at faces {first + min(i, k)} and {first + max(i, k)}"
            )
    _require(area != 0, f"{plane} zero area")


def verify_airfoil_wall(case_dir: Path) -> None:
    """Check both extruded wall loops, including the actual trailing-edge faces."""
    poly = case_dir / "constant/polyMesh"
    try:
        # OpenFOAM can resolve a later points/faces instance on a restart.
        # This engine generates static grids only. Never attest constant/
        # for a time-specific replacement.
        with os.scandir(case_dir) as entries:
            for entry in entries:
                if not _NUMBER.fullmatch(os.fsencode(entry.name)):
                    continue
                try:
                    with os.scandir(Path(entry.path) / "polyMesh") as instance:
                        if any(p.name.removesuffix(".gz") in ("points", "faces", "boundary", "owner", "neighbour")
                               for p in instance):
                            raise InfrastructureError("Cannot verify a time-specific airfoil mesh")
                except (FileNotFoundError, NotADirectoryError):
                    continue
        wall, end = _patch(poly)
        count, rows = _rows(poly, "faces", b"faceList", wall)
        _require(end == count, "patch partition does not cover the face list")
        quads = []
        for face in wall:
            match = _QUAD.fullmatch(rows[face])
            _require(match, f"invalid quad at face {face}")
            quad = tuple(map(int, match.groups()))
            _require(len(set(quad)) == 4, f"repeated vertex at face {face}")
            quads.append(quad)
        _, vertices = _rows(poly, "points", b"vectorField", {i for q in quads for i in q})
    except (OSError, EOFError, zlib.error) as error:
        raise InfrastructureError("Cannot read the solver airfoil wall") from error

    points = {i: _coordinate(row) for i, row in vertices.items()}
    layers, ties = ([], []), {}
    for face, quad in zip(wall, quads, strict=True):
        for a, b in zip(quad, quad[1:] + quad[:1], strict=True):
            high, other_high = points[a][2] > 0, points[b][2] > 0
            if high == other_high:
                layers[high].append((a, b))
            else:
                if high:
                    a, b = b, a
                _require(ties.setdefault(a, b) == b, "inconsistent extrusion")
        _require(all(len(layer) == face - wall.start + 1 for layer in layers), f"twisted face {face}")
    _require(len(ties) == len(set(ties.values())) == len(wall), "inconsistent wall planes")
    for plane, edges in zip(("bottom", "top"), layers, strict=True):
        _check_plane(plane, edges, points, wall.start)
