"""Executable stand-ins for a tiny serial OpenFOAM case. No solver results are published."""
from __future__ import annotations

import hashlib
import math
from pathlib import Path
import shlex
import sys

import pytest

from airfoilfoam import jobs, pipeline
from airfoilfoam.openfoam.dialects import OPENCFD_2606
from airfoilfoam.openfoam.foam_dict import foam_file_header
from airfoilfoam.openfoam.rans_hold import root_entry
from airfoilfoam.openfoam.runner import LocalRunner, RunResult
from test_rans_hold_continuation import RhoTailRunner


def _mesh(directory, crossed=False):
    """A closed, two-plane annulus with true cell incidence and two external patches."""
    path = directory / "constant/polyMesh"
    path.mkdir(parents=True, exist_ok=True)
    n = 16
    radii = (.12, .3, .55, 1., 1.8, 3.2, 5., 8., 12.)
    points = []
    for z in (0., .1):
        for r in radii:
            for i in range(n):
                theta = 2*math.pi*i/n
                points.append(f"({.1*(.5+r*math.cos(theta))} {.1*r*math.sin(theta)} {.1*z})")
    if crossed:
        points[1], points[2] = points[2], points[1]
    plane = n * len(radii)
    sides, ends = {}, []
    for layer in range(len(radii)-1):
        for i in range(n):
            owner = layer*n+i
            after = layer*n+(i+1) % n
            loop = [owner, owner+n, after+n, after]
            for a, b in zip(loop, loop[1:] + loop[:1]):
                if (b, a) in sides:
                    sides[b, a].append(owner)
                else:
                    sides[a, b] = [owner]
            ends.extend([(owner, loop[::-1]), (owner, [i+plane for i in loop])])
    faces, owners, neighbours, patches = [], [], [], []
    for name in ("internal", "airfoil", "inlet", "outlet", "frontAndBack"):
        start = len(faces)
        if name == "frontAndBack":
            for owner, vertices in ends:
                faces.append(vertices)
                owners.append(owner)
        else:
            for (a, b), cells in sides.items():
                patch = ("internal" if len(cells) == 2 else "airfoil" if a < n
                         else "inlet" if a % n < n//2 else "outlet")
                if patch == name:
                    faces.append((a, b, b+plane, a+plane))
                    owners.append(cells[0])
                    neighbours.extend(cells[1:])
        if name != "internal":
            kind = {"airfoil": "wall", "frontAndBack": "empty"}.get(name, "patch")
            patches.append(f"{name} {{ type {kind}; nFaces {len(faces)-start}; startFace {start}; }}")
    quads = ["4(" + " ".join(map(str, f)) + ")" for f in faces]
    for name, kind, rows in (("points", "vectorField", points), ("faces", "faceList", quads),
                              ("owner", "labelList", owners), ("neighbour", "labelList", neighbours),
                              ("boundary", "polyBoundaryMesh", patches)):
        (path/name).write_text(
            f"FoamFile\n{{\n version 2.0; format ascii; class {kind}; object {name};\n}}\n"
            f"{len(rows)}\n(\n" + "\n".join(map(str, rows)) + "\n)\n"
        )
    return len(ends)//2


def _fields(directory, fault):
    for name, units, inlet, interior in (
        ("U", "0 1 -1 0 0 0 0", "(166 0 0)", "(150 0 0)"),
        ("T", "0 0 0 1 0 0 0", "288.15", "290"),
        ("p", "1 -1 -2 0 0 0 0", "101325", "101300"),
    ):
        kind = "volVectorField" if name == "U" else "volScalarField"
        wall = "noSlip" if name == "U" else "zeroGradient"
        if name == "U" and fault == "sonic":
            interior = "(0 0 350)"
        if name == "p" and fault == "pressure":
            interior = "10132.5"
        if name == "T" and fault == "material":
            interior = "99"
        if name == "T":
            upstream = "type fixedValue; value uniform 288.15;"
            downstream = "type inletOutlet; inletValue uniform 288.15; value uniform 290;"
        else:
            bc = "freestreamPressure" if name == "p" else "freestreamVelocity"
            upstream = downstream = f"type {bc}; freestreamValue uniform {inlet}; value uniform {inlet};"
            if fault == "patch_sonic" and name == "U":
                downstream = downstream.replace("value uniform (166", "value uniform (400")
        body = foam_file_header(kind, name, location=directory.name)
        (directory/name).write_text(
            body + f"dimensions [{units}];\ninternalField uniform {interior};\n"
            f"boundaryField {{ airfoil {{ type {wall}; }} inlet {{ {upstream} }} "
            f"outlet {{ {downstream} }} frontAndBack {{ type empty; }} }}\n"
        )


def _primary_log(text, end, fault):
    # Mirror the OpenCFD convergence criteria block from both real capped
    # primaries. Their force channels held even though SIMPLE never stopped.
    marker = f"SIMPLE solution converged in {end} iterations"
    setup = "SIMPLE: convergence criteria\n" + "".join(
        f"    field {field}\t tolerance 0.0001\n" for field in ("p", "U", "e", "k", "omega")
    )
    text = text.replace("Starting time loop", setup + "Starting time loop")
    if fault == "cap_converged":
        return text
    if fault == "cap_duplicate":
        return text.replace(marker, marker + "\n" + marker)
    if fault == "cap_wrong_stop":
        return text.replace(marker, "SIMPLE solution converged in 2299 iterations")
    text = text.replace(marker, "")
    if fault == "cap_truncated":
        return text.removesuffix("End\n\n")
    if fault == "cap_gap":
        return text.replace("Time = 113\n", "Time = 114\n")
    if fault == "cap_partial":
        return text.replace("Solving for e,", "Solving for h,", 1)
    if fault == "cap_criteria":
        return text.replace("tolerance 0.0001", "tolerance 0.01", 1)
    return text


def applications(monkeypatch, settings, root, fault):
    """Keep the real launch, metering, wall check, read observer and postprocessing evidence."""
    trace = root/"stdout"
    child = (
        "import pathlib,sys\n"
        "for name in sys.argv[2:]: pathlib.Path(name).read_bytes()\n"
        "sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())\n"
    )
    inputs = ["system/fvSolution", "0/U", "0/flux105/U.patches", "0/p", "0/T", "0/phi", "0/flux105/phi.patches"]
    if fault in ("header_only", "cap_unread"):
        inputs.pop()
    command = shlex.join([sys.executable, "-c", child, str(trace), *inputs])
    bashrc = root/"fixture-bashrc"
    bashrc.write_text(f"rhoSimpleFoam() {{ exec {command}; }}\n")
    settings.openfoam_bashrc = str(bashrc)
    continued = fault in ("continued", "unsafe_primary", "hold_drift", "hold_material", "budget")
    cap = (fault or "").startswith("cap_")
    initial = (2299 if fault == "cap_short" else 2300) if cap else (60 if continued else 260)
    history = RhoTailRunner(initial, {
        "pressure_log": {1: "pressureControl: p min -2431\n"},
        "turbulence": {239: "bounding omega, min: -1\n"},
        "cap_limited": {2299: "bounding k, min: -1\n"},
    }.get(fault, {}), "stable_primary" if cap else fault)

    if fault == "budget":
        from types import SimpleNamespace
        from airfoilfoam.openfoam import budget
        monkeypatch.setattr(budget, "time", SimpleNamespace(monotonic=lambda: 900. if history.invocations else 0.))

    class Applications(LocalRunner):
        def run(self, case_dir, command, timeout=7200, monitor=None):
            if command == "blockMesh":
                # Exact compact dictionary of the independently frozen first116 f000.
                data = (case_dir/"system/blockMeshDict").read_bytes()
                assert hashlib.sha256(data).hexdigest() == "07f1bf30e50fd6fa8c09f5f9d4b258faff54d7c9d5ce1ad09d8e92ac694422af"
                self.cells = _mesh(case_dir, fault == "crossing")
                return RunResult(command, 0, f"nCells: {self.cells}\n")
            if command == "checkMesh -time 0":
                original = (case_dir/"system/fvSolution").read_bytes()
                assert hashlib.sha256(original).hexdigest() == "9a22b46140355764271bcf514d0c2e93301220ef9eb6c4a1ce2b9d739fb5b16c"
                return RunResult(command, 0, f"cells: {self.cells}\nBoundary openness (0 0 0) OK.\n"
                                 "Max cell openness = 0 OK.\nCell volumes OK.\nFace pyramids OK.\n"
                                 "Mesh non-orthogonality Max: 36 average: 8\nMesh OK.\n")
            if command == "foamDictionary -entry purgeWrite -set 3 system/controlDict":
                path = case_dir/"system/controlDict"
                path.write_text(root_entry(path.read_text(), "purgeWrite", 3))
                if fault == "control":
                    path.write_text(root_entry(path.read_text(), "endTime", 2301))
                if fault == "relaxation":
                    path = case_dir/"system/fvSolution"
                    path.write_text(path.read_text().replace("0.45;", "0.3;"))
                if fault == "scheme":
                    path = case_dir/"system/fvSchemes"
                    path.write_text(path.read_text().replace("linearUpwind", "upwind"))
                return RunResult(command, 0, "")
            if command == "rhoSimpleFoam":
                if fault == "exit":
                    history.invocations.append((0, 0))
                    return RunResult(command, 1, "failed physical command\n")
                result = history.solver(case_dir, command, 1, timeout, restart=bool(history.invocations))
                end = history.invocations[-1][1]
                if cap:
                    result.stdout = _primary_log(result.stdout, end, fault)
                    if fault == "cap_missing_force":
                        path = case_dir/"postProcessing/forceCoeffs1/0/coefficient.dat"
                        path.write_text(path.read_text().replace("\n42 0.02", "\n43 0.02"))
                fields = "sonic" if fault == "unsafe_primary" and end == 60 else fault
                if fault == "hold_material" and end == 260:
                    fields = "material"
                _fields(case_dir/str(end), fields)
                trace.write_text(result.stdout)
                actual = super().run(case_dir, command, timeout=min(timeout, 8), monitor=monitor)
                assert actual == result
                if fault == "cap_timeout":
                    return RunResult(command, 124, actual.stdout, timed_out=True)
                return actual
            if "yPlus" in command:
                return history.run(case_dir, command)
            if command == OPENCFD_2606.vtk_latest_time_command:
                export = case_dir / "VTK" / f"{case_dir.name}_{history.invocations[-1][1]}"
                export.mkdir(parents=True)
                (export/"internal.vtu").write_bytes(b"fixture exported field")
                return RunResult(command, 0, "")
            pytest.fail(command)

    def render(_post, directory, _contour, _chord, fields, **_):
        directory.mkdir(parents=True, exist_ok=True)
        for field in fields:
            (directory/f"{field.value}.png").write_bytes(b"\x89PNG\r\n\x1a\nTEST")
        return {field: f"{field.value}.png" for field in fields}

    monkeypatch.setattr(pipeline, "render_contours", render)
    monkeypatch.setattr(jobs, "get_runner", Applications)
    return history
