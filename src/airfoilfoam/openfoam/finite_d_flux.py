"""Native method D on the checked, serial extruded compact grid.

The eight-chord blend and field serialization are identical to the matched
first116 and confirm112 controls. phi is the integrated mass flux computed
from streamfunction differences, including the actual exterior face spans.
"""
from __future__ import annotations

import hashlib
import math
import os
from pathlib import Path
import re

from . import potential_initialization as native
from .fast_gas_selector import _projection_gate
from .runner import InfrastructureError

GRID = ("points", "faces", "owner", "neighbour", "boundary")
PATCHES = ("airfoil", "inlet", "outlet", "frontAndBack")
INNER, OUTER, SPAN = .55, 8, .1


def require(ok, message):
    if not ok:
        raise InfrastructureError("FAST finite D refused " + message)


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read(path: Path) -> bytes:
    require(path.resolve(strict=True) == path.absolute() and path.is_file()
            and path.stat().st_nlink == 1 and 0 < path.stat().st_size <= 16 * 1024**2, "input member")
    return path.read_bytes()


def _rows(raw):
    match = re.search(rb"\n(\d+)\n\(\n", raw)
    require(match and b"ascii;" in raw[:match.start()] and raw[match.end():].count(b"\n)\n") == 1, "mesh encoding")
    rows = raw[match.end():].split(b"\n)\n", 1)[0].splitlines()
    require(0 < len(rows) == int(match[1]) <= 200000, "mesh list")
    return rows


def _boundary(raw, internal, total):
    entries = re.findall(rb"(\w+)\s*\{([^{}]*)\}", raw)
    require([k.decode() for k, _ in entries] == ["FoamFile", *PATCHES], "patch names")
    ranges = {}
    start = internal
    for (name, body), kind in zip(entries[1:], (b"wall", b"patch", b"patch", b"empty"), strict=True):
        require(re.findall(rb"\btype\s+(\w+);", body) == [kind], "patch role")
        count, = map(int, re.findall(rb"\bnFaces\s+(\d+);", body))
        offset, = map(int, re.findall(rb"\bstartFace\s+(\d+);", body))
        require(start == offset and count > 0, "patch extent")
        ranges[name.decode()] = range(start, start+count)
        start += count
    require(start == total and len(ranges["frontAndBack"]) % 2 == 0, "extrusion")
    return ranges


def _centroid(nodes, edges):
    # Shift the origin to keep thin near-wall cells well conditioned.
    links = dict(edges)
    require(len(links) == len(edges) >= 3 and set(links) == set(links.values()), "cell incidence")
    first = i = edges[0][0]
    x0, y0 = nodes[first][:2]
    area = mx = my = 0.
    while i in links:
        j = links.pop(i)
        x, y = nodes[i][0] - x0, nodes[i][1] - y0
        u, v = nodes[j][0] - x0, nodes[j][1] - y0
        cross = x*v - y*u
        area += cross
        mx += (x+u)*cross
        my += (y+v)*cross
        i = j
    require(not links and i == first and area > 0, "open or inverted cell")
    return x0 + mx/(3*area), y0 + my/(3*area)


def _geometry(poly, chord):
    points = [tuple(float(n)/chord for n in s[1:-1].split()) for s in _rows(poly["points"])]
    require(all(len(p) == 3 and all(math.isfinite(x) for x in p) and
              (p[2] == 0 or abs(p[2] - SPAN) < 1e-12) for p in points), "planes")
    faces = _rows(poly["faces"])
    owners = list(map(int, _rows(poly["owner"])))
    neighbours = list(map(int, _rows(poly["neighbour"])))
    patches = _boundary(poly["boundary"], len(neighbours), len(faces))
    cells = len(patches["frontAndBack"]) // 2
    require(len(owners) == len(faces) and 0 < cells <= 40000 and all(0 <= i < cells for i in owners)
          and all(owners[f] < n < cells for f, n in enumerate(neighbours)), "owner or neighbour")
    links = [[] for _ in range(cells)]
    edges = []
    caps = [0]*cells
    for f, line in enumerate(faces):
        require(line.endswith(b")"), "face grammar")
        count, raw = line[:-1].split(b"(")
        ids = list(map(int, raw.split()))
        require(3 <= len(ids) == len(set(ids)) == int(count) and min(ids) >= 0 and max(ids) < len(points), "face")
        bottom = [i for i in ids if points[i][2] == 0]
        cell = owners[f]
        if f in patches["frontAndBack"]:
            require(not bottom or len(bottom) == len(ids), "end plane")
            caps[cell] |= 1 if bottom else 2
            continue
        require(len(bottom) == 2 and len(ids) == 4, "planar side")
        # Follow the z=0 edge in stored face order, even across the list seam.
        a, b = bottom
        k = ids.index(a)
        if ids[(k+1) % 4] != b:
            a, b = b, a
        k = ids.index(a)
        require(ids[(k+1) % 4] == b and all(
            math.dist(points[q][:2], points[ids[(k+j) % 4]][:2]) < 1e-10
            for q, j in ((a, 3), (b, 2))), "non-prismatic face")
        if f in patches["airfoil"]:
            require(all(math.hypot(points[i][0]-.5, points[i][1]) < INNER for i in bottom), "wall envelope")
        elif f >= len(neighbours):
            x, y = points[a][0]-.5, points[a][1]
            dx, dy = points[b][0]-points[a][0], points[b][1]-points[a][1]
            t = max(0., min(1., -(x*dx+y*dy)/(dx*dx+dy*dy)))
            require(math.hypot(x+t*dx, y+t*dy) > OUTER, "farfield envelope")
        links[cell].append((a, b))
        if f < len(neighbours):
            links[neighbours[f]].append((b, a))
        edges.append((a, b))
    require(all(c == 3 for c in caps), "missing cell plane")
    return points, edges, owners, neighbours, patches, [_centroid(points, seq) for seq in links]


def _imbalance(values, owners, neighbours, cells, scale):
    terms = [[] for _ in range(cells)]
    for f, value in enumerate(values):
        terms[owners[f]].append(value)
        if f < len(neighbours):
            terms[neighbours[f]].append(-value)
    residual = [abs(math.fsum(row)) for row in terms]
    relative = max(v / math.fsum(map(abs, row)) if any(row) else 0.
                   for row, v in zip(terms, residual))
    return dict(max_kg_s=max(residual), max_over_reference=max(residual)/scale,
                sum_abs_over_reference=math.fsum(residual)/scale, max_fraction_of_cell_throughput=relative,
                net_over_reference=abs(math.fsum(values[len(neighbours):]))/scale)


def _scalar_list(values):
    return f"nonuniform List<scalar>\n{len(values)}\n(\n" + "\n".join(map(repr, values)) + "\n);"


def _phi(values, patches):
    internal = _scalar_list(values[:patches["airfoil"].start])
    text = ('FoamFile\n{\n    version 2.0;\n    format ascii;\n    class surfaceScalarField;\n'
            '    location "0";\n    object phi;\n}\n'
            'dimensions [1 0 -1 0 0 0 0];\noriented oriented;\ninternalField ' + internal +
            '\nboundaryField\n{\n    airfoil { type calculated; value uniform 0; }\n')
    for name in ("inlet", "outlet"):
        segment = patches[name]
        text += "    " + name + " { type calculated; value " + _scalar_list(values[segment.start:segment.stop]) + " }\n"
    return (text + "    frontAndBack { type empty; }\n}\n").encode()


def _read_phi(raw, patches):
    parts = re.findall(rb"nonuniform List<scalar>\n(\d+)\n\(\n([^()]*)\n\);", raw)
    sizes = [patches["airfoil"].start, len(patches["inlet"]), len(patches["outlet"])]
    require([int(n) for n, _ in parts] == sizes, "serialized flux counts")
    rows = [list(map(float, s.split())) for _, s in parts]
    require(list(map(len, rows)) == sizes, "serialized flux length")
    values = rows[0] + [0.]*len(patches["airfoil"]) + rows[1] + rows[2]
    require(all(math.isfinite(x) for x in values) and _phi(values, patches) == raw, "flux format")
    return values


def _velocity(free_field, velocities):
    entries = list(re.finditer(rb"\binternalField\s+uniform\s+\([^)]+\);", free_field))
    require(len(entries) == 1, "original U")
    lines = "\n".join(f"({x!r} {y!r} 0)" for x, y in velocities)
    vectors = f"internalField nonuniform List<vector>\n{len(velocities)}\n(\n{lines}\n);".encode()
    return free_field[:entries[0].start()] + vectors + free_field[entries[0].end():]


def envelope(inlet, outer):
    """Velocity is curl(psi z). For s in [0,1] the largest angular factor is f + f'/L."""
    ux, uy, uz = inlet
    speed = math.hypot(*inlet)
    require(uz == 0 and math.isclose(speed, 166., rel_tol=1e-12) and outer == OUTER
            and INNER == .55 and SPAN == .1, "freestream or envelope")
    log_ratio = math.log(outer/INNER)

    def smooth(s):
        return s**3*(10+s*(6*s-15)), 30*s*s*(1-s)**2/log_ratio

    # Unique interior root of L*f' + f'' = 0. Check the uniform endpoint too.
    s = (log_ratio-4 + math.sqrt((log_ratio-4)**2 + 8*log_ratio))/(2*log_ratio)
    require(0 < s < 1, "analytic peak")
    bound = speed * max(1., sum(smooth(s)))

    def flow(pt):
        x, y = pt[0]-.5, pt[1]
        r = math.hypot(x, y)
        if r <= INNER:
            return 0., (0., 0.)
        linear = ux*y - uy*x
        if r >= outer:
            return linear, (ux, uy)
        f, grad = smooth(math.log(r/INNER)/log_ratio)
        slope = linear*grad/(r*r)
        return linear*f, (ux*f + y*slope, uy*f - x*slope)

    return flow, bound, INNER*math.exp(s*log_ratio)


def projection(mesh, inlet, values, velocities, scale, outer):
    """Check all face normals, FV reconstruction in the extruded plane and boundary owners."""
    owners, neighbours, pts = mesh.owners, mesh.neighbours, mesh.points
    n = len(mesh.centres)
    require(len(values) == len(mesh.edges) == mesh.patches["frontAndBack"].start
            and len(velocities) == n and len(neighbours) == mesh.patches["airfoil"].start,
            "grid coverage")
    balance = _imbalance(values, owners, neighbours, n, scale*166.)
    require(balance["max_over_reference"] < 1e-12 and balance["net_over_reference"] < 1e-12
            and balance["max_fraction_of_cell_throughput"] < 1e-10
            and balance["sum_abs_over_reference"] < 1e-10, "mass residual")
    matrices = [[0.]*5 for _ in range(n)]
    patch_sums = {}
    max_normal = 0.
    discrepancy = 0.
    far_dist = math.inf
    for i, (a, b) in enumerate(mesh.edges):
        x, y = pts[a][:2]
        dx, dy = pts[b][0]-x, pts[b][1]-y
        length = math.hypot(dx, dy)
        require(length > 0, "side length")
        nx, ny = dy/length, -dx/length
        q = values[i]/scale
        normal = q/length
        max_normal = max(max_normal, abs(normal))
        own = owners[i]
        both = i < len(neighbours)
        # Reversing S and phi for a neighbour leaves both tensor and source unchanged.
        for cell in ((own, neighbours[i]) if both else (own,)):
            row = matrices[cell]
            row[0] += length*nx*nx
            row[1] += length*nx*ny
            row[2] += length*ny*ny
            row[3] += q*nx
            row[4] += q*ny
        if both:
            other = neighbours[i]
            def offset(k):
                cx, cy = mesh.centres[k]
                return abs(nx*(cx-x) + ny*(cy-y))
            left, right = offset(own), offset(other)
            require(left+right > 0, "projected face distance")
            u, v = [(right*l+left*r)/(left+right) for l,r in zip(velocities[own],velocities[other])]
            discrepancy = max(discrepancy, abs(nx*u+ny*v-normal))
        elif i in mesh.patches["airfoil"]:
            require(values[i] == 0 and not any(velocities[own]), "wall flux or velocity")
        else:
            require(i in mesh.patches["inlet"] or i in mesh.patches["outlet"], "unknown side")
            t = max(0., min(1., -((x-.5)*dx+y*dy)/length**2))
            far_dist = min(far_dist, math.hypot(x-.5+t*dx, y+t*dy))
            require(abs(q-(inlet[0]*dy-inlet[1]*dx)) < 166e-12, "nonuniform external flux")
    require(far_dist > outer, "external patch crosses blend")
    reconstructed = []
    for a,b,c,x,y in matrices:
        det = a*c-b*b
        require(det > 0 and math.isfinite(det), "singular cell")
        reconstructed.append(math.hypot((c*x-b*y)/det, (a*y-b*x)/det))
    require(all(math.isfinite(v) for v in reconstructed)
            and all(reconstructed[owners[i]] == 0 for i in mesh.patches["airfoil"]), "wall reconstruction")
    for name in ("airfoil", "inlet", "outlet"):
        ids = mesh.patches[name]
        patch_sums[name] = dict(faces=len(ids), net_kg_s=math.fsum(values[i] for i in ids))
    patch_sums["frontAndBack"] = dict(faces=len(mesh.patches["frontAndBack"]), kind="empty")
    return dict(balance=balance, min_farfield_chords=far_dist, patches=patch_sums,
                reconstructed_peak=max(reconstructed), face_normal_peak=max_normal,
                interpolation_difference_m_s=discrepancy)


def generate(mesh, chord, context, free):
    """Use the new mesh and pinned inlet only. No potential solver or field seed."""
    require(0 < chord < math.inf and context.family == "rhoSimpleFoam"
            and context.state.temperature_k == 288.15 and context.state.pressure_pa == 101325., "gas scope")
    _, (inlet,) = native.velocity_internal_vectors(free, require_uniform=True)
    outer = OUTER
    flow, bound, radius = envelope(inlet, outer)
    speed2 = native.internal_velocity_squared(free, require_uniform=True)
    guard = _projection_gate(context, speed2, bound**2)
    require(guard["subsonic"], "continuous projection")
    psi = [flow(p)[0] for p in mesh.points]
    cells = [flow(p)[1] for p in mesh.centres]
    rho = context.gas.density(context.state)
    scale = rho * SPAN * chord**2
    require(0 < scale < math.inf, "mass scale")
    phi = _phi([scale*(psi[j]-psi[i]) for i,j in mesh.edges], mesh.patches)
    velocity = _velocity(free, cells)
    mode, vectors = native.velocity_internal_vectors(velocity)
    require(mode == "nonuniform" and vectors == [(x,y,0.) for x,y in cells], "velocity readback")
    values = _read_phi(phi, mesh.patches)
    result = projection(mesh, inlet, values, cells, scale, outer)
    maxima = {"cells":max(math.hypot(*v) for v in vectors), "face_normal":result["face_normal_peak"],
              "reconstructed":result["reconstructed_peak"]}
    require(all(0 < s <= bound*(1+1e-12) for s in maxima.values()), "discrete speed exceeds bound")
    screens = {k:_projection_gate(context,speed2,v*v) for k,v in maxima.items()}
    require(all(g["subsonic"] for g in screens.values()), "discrete sonic startup")
    result.update(version=1, method="D", outer_chords=outer, inner_chords=INNER,
                  cells=len(cells), stagnant=sum(not any(v) for v in cells), density_kg_m3=rho,
                  envelope_peak=bound, envelope_peak_radius=radius, envelope_screen=guard,
                  discrete_screens=screens, expanded_sha256={"U":sha(velocity),"phi":sha(phi)})
    return {"U":velocity, "phi":phi}, result


def files(fields):
    """Put the required boundary dictionary after each full list in a separate read witness.

    OpenFOAM can inspect the header without parsing the field. Only a body read
    expands this include. No optional directives, executable entries or macros.
    """
    parts = {}
    for name in ("U","phi"):
        body = fields[name]
        require(body.count(b"boundaryField") == 1 and b"#" not in body and b"$" not in body, "field grammar")
        head, boundary = body.split(b"boundaryField")
        require(b"internalField nonuniform" in head and head.rstrip().endswith(b";"), "field layout")
        key = "flux105/" + name + ".patches"
        parts[key] = b"boundaryField" + boundary
        parts[name] = head + ('#include "' + key + '"\n').encode()
    return parts


def readback(case, pins):
    zero = case/"0"
    require(set(pins) == {"U","phi","flux105/U.patches","flux105/phi.patches"}
            and all(not os.path.lexists(zero/(k+".gz")) for k in pins), "alternate field")
    data = {k:read(zero/k) for k in pins}
    require({k:sha(v) for k,v in data.items()} == pins, "startup file drift")
    result = {}
    for name in ("U","phi"):
        key = "flux105/"+name+".patches"
        suffix = ('#include "'+key+'"\n').encode()
        require(data[name].endswith(suffix), "required field tail")
        result[name] = data[name][:-len(suffix)] + data[key]
    require(files(result) == data, "expanded field identity")
    return result


def publish(case, free, fields):
    """One fresh, isolated, not-yet-started case. Never edit a live or retained case."""
    zero = case/"0"
    require(case.resolve(strict=True) == case.absolute() and zero.resolve(strict=True) == zero
            and read(zero/"U") == free and not any(os.path.lexists(zero/k) for k in
            ("phi","U.gz","phi.gz","flux105","U.next")), "non-cold initial state")
    parts = files(fields)
    (zero/"flux105").mkdir(mode=0o700)
    for k,data in parts.items():
        dest = zero/("U.next" if k == "U" else k)
        with dest.open("xb") as f:
            f.write(data)
        require(read(dest) == data, "serialized field")
    require(read(zero/"U") == free, "initial velocity changed")
    os.replace(zero/"U.next", zero/"U")
    pins = {k:sha(v) for k,v in parts.items()}
    require(readback(case,pins) == fields, "serialized startup")
    return pins
