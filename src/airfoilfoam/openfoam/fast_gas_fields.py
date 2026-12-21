"""Final cellwise proof for the explicitly subsonic FAST gas pilots only."""
from __future__ import annotations

import hashlib
import json
import math
import re

from ..meshing.base import get_mesher
from ..models import MeshParams
from ..thermodynamics import GasThermodynamics
from .fast_wake_hold import _require
from .foam_dict import _render_entries, foam_file_header
from .runner import MaterialDomainError


def _member(directory, outcome, source, archived, role):
    """Use the attempt's exact member even after verified remote-only cleanup."""
    from .fast_rho_tail_hold import _member as checked_member

    raw = checked_member(directory, outcome, source, archived, role)
    path = "a0/evidence/" + archived
    entry, = [a for a in outcome.evidence_artifacts if a.path == path]
    bundle, = [a for a in outcome.evidence_artifacts if a.kind == "engine_bundle"]
    _require(entry.kind == role and bundle.metadata.get("evidenceBase") == "a0/evidence", "final_archive")
    copy = directory / path
    if bundle.metadata.get("rawLocalEvidenceDisposition") != "removed" or copy.exists() or copy.is_symlink():
        _require(copy.resolve(strict=True) == copy.absolute() and copy.is_file()
                 and copy.read_bytes() == raw, "final_copy")
    return raw


def _mesh(directory, outcome, pin):
    from .. import pipeline

    raw = _member(directory, outcome, "mesh-evidence/manifest.json", "openfoam/mesh_evidence/manifest.json",
                  "mesh_evidence")
    _require(hashlib.sha256(raw).hexdigest() == pin and pipeline.shared_mesh_evidence_verified(directory),
             "final_mesh_manifest")
    manifest = json.loads(raw)
    actual = manifest["actualMesh"]
    params = MeshParams.model_validate(actual["params"])
    mesher = get_mesher(params.mesher)
    _require(outcome.engine is not None and manifest["engine"] == outcome.engine.model_dump(mode="json")
             and manifest["status"] == "verified" and manifest["attempts"][-1]["qaVerified"] is True
             and actual["mesher"] == {"name": mesher.name, "cacheVersion": mesher.cache_version}
             and actual["chordM"] == outcome.spec.chord and type(actual["nCells"]) is type(outcome.n_cells) is int
             and actual["nCells"] == outcome.n_cells > 0, "final_mesh_scope")
    # The whole polyMesh may be the standard link to the prepared shared mesh.
    # Recompute its logical identity and also bind the stored, possibly compressed bytes.
    identity = pipeline.resolved_mesh_identity(directory, params, mesher, outcome.spec.chord)
    _require(identity == manifest["resolvedMeshIdentity"], "final_mesh_identity")
    mesh = directory / "constant/polyMesh"
    prefix = "a0/evidence/openfoam/constant/polyMesh/"
    stored = [a for a in outcome.evidence_artifacts if a.path.startswith(prefix)]
    members = {a.path[len(prefix):]: a for a in stored}
    files = {f.relative_to(mesh).as_posix(): f for f in mesh.rglob("*") if f.is_file()}
    _require(len(members) == len(stored) == identity["fileCount"] and files.keys() == members.keys()
             and {"points", "faces", "owner", "neighbour", "boundary"} <= {n.removesuffix(".gz") for n in files}
             and all(a.kind == a.role == "mesh" and a.byte_size == files[name].stat().st_size
                     and a.sha256 == pipeline._sha256_file(files[name]) for name, a in members.items()),
             "final_mesh_members")


def _material(directory, outcome, gas):
    _require(isinstance(gas, GasThermodynamics) and gas.nasa7 is not None
             and math.isfinite(gas.gas_constant) and gas.gas_constant > 0, "final_gas")
    # Admission pins the reviewed NASA7 model. Match the complete generated
    # dictionary, including molecular weight, rather than a rounded ambient gamma.
    name = "thermophysicalProperties"
    raw = _member(directory, outcome, "constant/" + name, "openfoam/constant/" + name, "dictionary")
    body = "\n".join(_render_entries(gas.openfoam_dictionary(), 0))
    expected = foam_file_header("dictionary", name) + "\n" + body + "\n"
    _require(raw == expected.encode(), "final_thermophysics")


# Serial OpenCFD 2606 writes ASCII fields at the retained integer iteration.
# Parse the complete header and internal list, not numbers from patch values.
_FIELD = re.compile(
    r'\s*FoamFile\s*\{\s*version\s+2\.0\s*;\s*format\s+ascii\s*;\s*'
    r'(?:arch\s+"LSB;label=32;scalar=64"\s*;\s*)?class\s+(\w+)\s*;\s*'
    r'location\s+"(\d+)"\s*;\s*object\s+(\w+)\s*;\s*\}\s*'
    r'dimensions\s*\[([^\]]+)\]\s*;\s*internalField\s+(uniform|nonuniform)\s+([^;]+);'
    r'\s*boundaryField\s*\{(.*)\}\s*', re.S)
_NUMBER = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


def _values(directory, outcome, end, field, units):
    source = f"{end}/{field}"
    data = _member(directory, outcome, source, "time_directories/" + source, "time_directory")
    text = re.sub(r"/\*.*?\*/|//[^\n]*", " ", data.decode("ascii"), flags=re.S)
    match = _FIELD.fullmatch(text)
    vector = field == "U"
    _require(match and match[1] == ("volVectorField" if vector else "volScalarField")
             and match[2] == str(end) and match[3] == field and " ".join(match[4].split()) == units,
             "final_field_header")
    patches = match[7]
    _require(re.fullmatch(r"(?:\s*\w+\s*\{[^{}]*\})+\s*", patches)
             and not re.search(r"(?<!\$)\b(?:internalField|boundaryField|dimensions|FoamFile)\b", patches),
             "final_field_structure")
    uniform = match[5] == "uniform"
    body = match[6].strip()
    if not uniform:
        kind = "vector" if vector else "scalar"
        listing = re.fullmatch(rf"List<{kind}>\s+(\d+)\s*\((.*)\)", body, re.S)
        _require(listing and int(listing[1]) == outcome.n_cells, "final_field_count")
        body = listing[2]
    count = 1 if uniform else outcome.n_cells
    if vector:
        entries = re.findall(r"\(([^()]*)\)", body)
        _require(not re.sub(r"\([^()]*\)", "", body).strip() and len(entries) == count,
                 "final_vector_count")
        tokens = [s.split() for s in entries]
        _require(all(len(v) == 3 and all(_NUMBER.fullmatch(x) for x in v) for v in tokens), "final_vector")
        values = [math.hypot(*map(float, v)) for v in tokens]
    else:
        tokens = body.split()
        _require(len(tokens) == count and all(_NUMBER.fullmatch(x) for x in tokens), "final_scalar")
        values = list(map(float, tokens))
    _require(all(map(math.isfinite, values)), "nonfinite_final_field")
    return values * outcome.n_cells if uniform else values


def final_mach(directory, outcome, end, gas, mesh_manifest_sha256, *, compact=False):
    """Return max Mach and sonic cell count only after all cells are authenticated."""
    _require(type(end) is int and end == outcome.iterations > 0, "final_iteration")
    _mesh(directory, outcome, mesh_manifest_sha256)
    _material(directory, outcome, gas)
    pressure = _values(directory, outcome, end, "p", "1 -1 -2 0 0 0 0")
    temperature = _values(directory, outcome, end, "T", "0 0 0 1 0 0 0")
    speed = _values(directory, outcome, end, "U", "0 1 -1 0 0 0 0")
    _require(min(pressure) > 0, "nonphysical_p")
    if min(temperature) < gas.nasa7.minimum_temperature_k or max(temperature) > gas.nasa7.maximum_temperature_k:
        raise MaterialDomainError("Final FAST gas temperature outside the NASA7 domain")
    if compact:
        # Match the frozen compact comparison. Even a silent limit at the
        # last write or a temperature outside the studied branch is ineligible.
        _require(10132.5 < min(pressure) <= max(pressure) < 202650
                 and max(temperature) <= gas.nasa7.common_temperature_k, "compact_final_domain")
    peak, sonic = 0.0, 0
    for velocity, kelvin in zip(speed, temperature, strict=True):
        # gamma_at uses this cell's Cp(T)/(Cp(T) - R) and the correct NASA7 branch.
        sound = math.sqrt(gas.gamma_at(kelvin) * gas.gas_constant * kelvin)
        _require(0 < sound < math.inf, "final_sound_speed")
        mach = velocity / sound
        _require(math.isfinite(mach), "final_mach")
        peak = max(peak, mach)
        sonic += mach >= 1 or math.isclose(mach, 1, rel_tol=1e-12)
    return peak, sonic
