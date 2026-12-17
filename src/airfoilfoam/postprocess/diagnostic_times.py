"""Private, offline conversion of authenticated recorded fields, never a solve.

The caller authenticates and materializes the *full* archive first, supplies its
immutable archive/manifest digests, and owns the private operator directory.
This module has no API, storage, registration, classification, or render hook.
It rechecks the materialized bundle and copies only a validated static ASCII
mesh, explicitly requested saved volume fields, and pressure-reference data.
Archived system/physical-model dictionaries and function objects are never used.

Only a caller-pinned native OpenCFD 2606 ELF executable is invoked, without a
shell, inherited environment, solver, postProcess, or library-loading option.
Unsupported encodings, boundary types, moving meshes, and surface fields fail
closed. In particular, ``phi`` is not substituted with a volume field. Time zero
is rejected explicitly; no frame limit, sampling, averaging, or field synthesis
is performed. Failed outputs remain private and incomplete for the operator.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import subprocess
import tempfile
from typing import Mapping, Sequence
import xml.etree.ElementTree as ET

from ..models import EngineRuntimeIdentity
from ..openfoam.dialects import OPENCFD_2606
from ..openfoam.foam_dict import Raw, write_foam_dict
from .pressure_reference import AbsolutePressureReference, read_pressure_reference


class DiagnosticConversionError(ValueError):
    """The selected evidence cannot safely establish the requested frames."""


@dataclass(frozen=True)
class DiagnosticMember:
    path: str
    byte_size: int
    sha256: str


@dataclass(frozen=True)
class DiagnosticFrame:
    source_time: str
    actual_time: float
    vtu_path: Path
    byte_size: int
    sha256: str
    fields: tuple[str, ...]


@dataclass(frozen=True)
class DiagnosticConversion:
    case_dir: Path
    frames: tuple[DiagnosticFrame, ...]
    archive_sha256: str
    manifest_sha256: str
    foam_to_vtk_sha256: str
    source_members: tuple[DiagnosticMember, ...]
    pressure_reference: AbsolutePressureReference | None
    metadata_path: Path
    required_fields: tuple[str, ...]
    optional_fields: tuple[str, ...]


# Native field IDs, not image labels. Each request must name every dependency it
# wants. Required fields must exist at every requested time; explicitly optional
# fields are copied only at times with authenticated saved data.
_FIELD_SPECS = {
    "U": ("volVectorField", (0, 1, -1, 0, 0, 0, 0)),
    "p": ("volScalarField", None),  # absolute or kinematic, checked separately
    "T": ("volScalarField", (0, 0, 0, 1, 0, 0, 0)),
    "rho": ("volScalarField", (1, -3, 0, 0, 0, 0, 0)),
    "k": ("volScalarField", (0, 2, -2, 0, 0, 0, 0)),
    "omega": ("volScalarField", (0, 0, -1, 0, 0, 0, 0)),
    "epsilon": ("volScalarField", (0, 2, -3, 0, 0, 0, 0)),
    "nut": ("volScalarField", (0, 2, -1, 0, 0, 0, 0)),
    "nuTilda": ("volScalarField", (0, 2, -1, 0, 0, 0, 0)),
    "alphat": ("volScalarField", (1, -1, -1, 0, 0, 0, 0)),
    "yPlus": ("volScalarField", (0, 0, 0, 0, 0, 0, 0)),
    "vorticity": ("volVectorField", (0, 0, -1, 0, 0, 0, 0)),
}
DIAGNOSTIC_FIELD_IDS = frozenset(_FIELD_SPECS)
_ABSOLUTE_PRESSURE = (1, -1, -2, 0, 0, 0, 0)
_KINEMATIC_PRESSURE = (0, 2, -2, 0, 0, 0, 0)
_SHA256 = re.compile(r"[0-9a-f]{64}")
_TIME = re.compile(r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
_XML_PROLOG = re.compile(rb"\A(?:<\?xml version=(?:'1\.0'|\"1\.0\")\?>)?[ \t\r\n]*")
_XML_FRAME_HEADER = re.compile(
    rb"<!-- case='[A-Za-z0-9_.-]+' region='region0' time='([0-9.eE+-]+)' index='[0-9]+' -->"
)
_XML_COLLECTION_HEADER = re.compile(rb"<!-- time='([0-9.eE+-]+)' -->")
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_:-]*")
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_TOKEN = re.compile(
    r'\s+|//[^\n]*|/\*[\s\S]*?\*/|"[^"\\\r\n]*"|'
    r'[A-Za-z_][A-Za-z0-9_:<>.-]*|'
    r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|[{}\[\]();]'
)
_PATCH_TYPES = frozenset({"patch", "wall", "empty", "symmetry", "symmetryPlane", "wedge"})
_BC_TYPES = frozenset({
    "calculated", "fixedValue", "zeroGradient", "empty", "symmetry", "symmetryPlane", "wedge",
    "noSlip", "slip", "fixedGradient", "mixed", "inletOutlet", "outletInlet", "freestream",
    "freestreamVelocity", "freestreamPressure", "pressureInletOutletVelocity",
    "totalPressure", "totalTemperature", "inletOutletTotalTemperature",
    "kqRWallFunction", "omegaWallFunction", "epsilonWallFunction", "nutkWallFunction",
    "nutUSpaldingWallFunction", "nutkRoughWallFunction", "compressible::alphatWallFunction",
})
_BC_FIELDS = frozenset({
    "value", "inletValue", "outletValue", "freestreamValue", "refValue", "refGradient", "gradient",
})
_BC_SCALARS = frozenset({
    "valueFraction", "p0", "T0", "Prt", "Pr", "gamma", "kappa", "E", "Cmu", "beta1",
    "Ks", "Cs", "yPlusLam", "tolerance", "maxIter", "n",
})
_BC_REFERENCES = {
    "phi": {"phi"}, "rho": {"rho", "none"}, "psi": {"thermo:psi", "none"},
    "U": {"U"}, "p": {"p"}, "T": {"T"},
    "blending": {"stepwise", "max", "binomial", "exponential", "tanh"},
    "lowReCorrection": {"true", "false", "on", "off", "yes", "no"},
    "blended": {"true", "false", "on", "off", "yes", "no"},
}
_NATIVE_PATH_ENV = frozenset({"WM_PROJECT_DIR", "FOAM_ETC", "FOAM_LIBBIN", "FOAM_APPBIN"})
_NATIVE_WORD_ENV = frozenset({"WM_PROJECT", "WM_OPTIONS", "WM_PROJECT_VERSION"})


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise DiagnosticConversionError(message)


def _digest(value: str, label: str) -> str:
    _require(isinstance(value, str) and _SHA256.fullmatch(value) is not None, f"Invalid {label} SHA-256")
    return value


def _relative(value: str) -> str:
    _require(
        isinstance(value, str) and bool(value) and "\\" not in value
        and not any(ord(c) < 32 or ord(c) == 127 for c in value)
        and all(part not in {"", ".", ".."} for part in value.split("/")),
        "Unsafe evidence member path",
    )
    path = PurePosixPath(value)
    _require(not path.is_absolute(), "Absolute evidence member path")
    return path.as_posix()


def _absolute(path: Path) -> Path:
    raw = os.fspath(path)
    _require(
        isinstance(raw, str) and raw.startswith("/") and "\\" not in raw
        and not any(ord(c) < 32 or ord(c) == 127 for c in raw)
        and not any(part in {".", ".."} for part in raw.split("/")),
        "An absolute path without traversal is required",
    )
    return Path(raw)


def _plain_directory(path: Path) -> None:
    for ancestor in reversed((path, *path.parents)):
        _require(stat.S_ISDIR(ancestor.lstat().st_mode), "Directory contains a link or non-directory")


def _stat_key(value: os.stat_result) -> tuple[int, int, int, int]:
    return value.st_dev, value.st_ino, value.st_size, value.st_ctime_ns


def _read(path: Path) -> bytes:
    _plain_directory(path.parent)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        _require(stat.S_ISREG(before.st_mode), "Evidence member is not a regular file")
        data = stream.read()
        _require(
            len(data) == before.st_size
            and _stat_key(before) == _stat_key(os.fstat(stream.fileno())) == _stat_key(path.lstat()),
            "Evidence member changed during read",
        )
    return data


def _hash_file(path: Path) -> tuple[int, str, tuple[int, int, int, int]]:
    _plain_directory(path.parent)
    digest = hashlib.sha256()
    size = 0
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        _require(stat.S_ISREG(before.st_mode), "Evidence member is not a regular file")
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
        key = _stat_key(before)
        _require(
            size == before.st_size and key == _stat_key(os.fstat(stream.fileno())) == _stat_key(path.lstat()),
            "Evidence member changed during hashing",
        )
    return size, digest.hexdigest(), key


def _write(path: Path, data: bytes) -> None:
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "wb") as stream:
        stream.write(data)


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict:
    result: dict = {}
    for key, value in pairs:
        _require(key not in result, "Duplicate JSON key")
        result[key] = value
    return result


def _json(data: bytes) -> object:
    def reject_constant(value: str) -> None:
        raise DiagnosticConversionError(f"Non-finite JSON value: {value}")

    value = json.loads(data, object_pairs_hook=_unique_pairs, parse_constant=reject_constant)
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, float):
            _require(math.isfinite(item), "Non-finite JSON value")
        elif isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
    return value


def _files(root: Path) -> set[str]:
    def unreadable(error: OSError) -> None:
        raise error

    result = set()
    for directory, directories, files in os.walk(root, followlinks=False, onerror=unreadable):
        parent = Path(directory)
        for name in directories:
            _require(stat.S_ISDIR((parent / name).lstat().st_mode), "Linked evidence directory")
        for name in files:
            path = parent / name
            _require(stat.S_ISREG(path.lstat().st_mode), "Linked or special evidence member")
            result.add(_relative(path.relative_to(root).as_posix()))
    return result


def _manifest(root: Path, expected_sha: str) -> tuple[dict[str, DiagnosticMember], dict[str, tuple]]:
    manifest_snapshot = _stat_key((root / "evidence_manifest.json").lstat())
    raw = _read(root / "evidence_manifest.json")
    _require(hashlib.sha256(raw).hexdigest() == expected_sha, "Manifest checksum mismatch")
    _require(manifest_snapshot == _stat_key((root / "evidence_manifest.json").lstat()), "Manifest changed during authentication")
    document = _json(raw)
    _require(isinstance(document, dict) and document.get("schemaVersion") == 2, "Unsupported evidence manifest")
    engine = document.get("engine")
    _require(isinstance(engine, dict), "Missing archive engine identity")
    _require(type(engine.get("adapter_contract_version")) is int, "Invalid archive adapter contract version")
    if engine != OPENCFD_2606.identity.model_dump(mode="json"):
        # A producing worker records its immutable runtime provenance as well
        # as its logical identity. Validate the complete native contract, not
        # this converter's current build/binary, and never ignore extra keys.
        _require(set(engine) == set(EngineRuntimeIdentity.model_fields), "Unsupported archive runtime identity shape")
        runtime = EngineRuntimeIdentity.model_validate(engine, strict=True)
        _require(
            runtime.logical_identity() == OPENCFD_2606.identity
            and runtime.model_dump(mode="json") == engine,
            "Archive engine is not pinned OpenCFD 2606",
        )
    _require(
        "engineNamespace" not in document
        or document["engineNamespace"] == OPENCFD_2606.identity.compatibility_key,
        "Archive engine namespace contradicts its native identity",
    )
    exclusions = document.get("bundleExcludes", [])
    _require(isinstance(exclusions, list) and all(isinstance(item, str) for item in exclusions), "Invalid bundle exclusions")
    excluded = {_relative(item) for item in exclusions}
    _require(
        len(excluded) == len(exclusions) and all("/" not in item for item in excluded)
        and not excluded.intersection({"openfoam", "time_directories", "evidence_manifest.json"}),
        "Raw evidence cannot be excluded from this bundle",
    )
    rows = document.get("files")
    _require(isinstance(rows, list) and bool(rows), "Manifest has no evidence members")
    members: dict[str, DiagnosticMember] = {}
    seen = set()
    for row in rows:
        _require(isinstance(row, dict), "Invalid manifest file row")
        name = _relative(row.get("path"))
        size = row.get("byteSize")
        sha = _digest(row.get("sha256"), "member")
        _require(name not in seen and name != "evidence_manifest.json" and type(size) is int and size >= 0, "Invalid or repeated member identity")
        seen.add(name)
        if name.split("/", 1)[0] not in excluded:
            members[name] = DiagnosticMember(name, size, sha)
    _require(_files(root) == set(members) | {"evidence_manifest.json"}, "Materialization is not the full exact bundle")
    snapshots = {"evidence_manifest.json": manifest_snapshot}
    for name, member in members.items():
        size, sha, snapshot = _hash_file(root / name)
        _require((size, sha) == (member.byte_size, member.sha256), "Materialized member identity mismatch")
        snapshots[name] = snapshot
    return members, snapshots


class _Tokens:
    """A data-only ASCII grammar; there is no OpenFOAM dictionary evaluation."""

    def __init__(self, data: bytes):
        self.text = data.decode("ascii")
        self.offset = 0
        self.current: str | None = None
        self._advance()

    def _advance(self) -> None:
        while self.offset < len(self.text):
            match = _TOKEN.match(self.text, self.offset)
            _require(match is not None, "Unsupported token, directive, expansion, or binary data")
            self.offset = match.end()
            token = match.group()
            if token.isspace() or token.startswith(("//", "/*")):
                continue
            _require("#" not in token and "$" not in token, "Dictionary directive or expansion")
            self.current = token
            return
        self.current = None

    def take(self, expected: str | None = None) -> str:
        token = self.current
        _require(token is not None and (expected is None or token == expected), "Unexpected or missing OpenFOAM value")
        self._advance()
        return token

    def word(self) -> str:
        token = self.take().strip('"')
        _require(_WORD.fullmatch(token) is not None, "Unsafe OpenFOAM identifier")
        return token

    def number(self) -> float:
        token = self.take()
        _require(_NUMBER.fullmatch(token) is not None, "Missing numeric field value")
        value = float(token)
        _require(math.isfinite(value), "Non-finite mesh or field value")
        return value

    def label(self) -> int:
        token = self.take()
        _require(re.fullmatch(r"[0-9]+", token) is not None, "Invalid mesh/list label")
        return int(token)

    def end(self) -> None:
        if self.current == ";":
            self.take(";")
        _require(self.current is None, "Unexpected trailing OpenFOAM data")


def _header(tokens: _Tokens, class_name: str, object_name: str, location: str) -> None:
    tokens.take("FoamFile")
    tokens.take("{")
    values = {}
    while tokens.current != "}":
        key = tokens.word()
        _require(key in {"version", "format", "class", "location", "object", "note", "arch"} and key not in values, "Unsupported field/mesh header")
        values[key] = tokens.take()
        tokens.take(";")
    tokens.take("}")
    _require(
        values.get("version") == "2.0" and values.get("format") == "ascii"
        and values.get("class") == class_name and values.get("object") == object_name
        and ("location" not in values or values["location"].strip('"') == location),
        "Field/mesh encoding, class, location, or identity mismatch",
    )
    if "arch" in values:
        _require(
            re.fullmatch(r'"(?:LSB|MSB);label=(?:32|64);scalar=(?:32|64)"', values["arch"]) is not None,
            "Unsupported native ASCII architecture declaration",
        )


@dataclass(frozen=True)
class _Patch:
    name: str
    kind: str
    faces: int


def _numeric_list(data: bytes, name: str, class_name: str, width: int) -> list[int] | int:
    tokens = _Tokens(data)
    _header(tokens, class_name, name, "constant/polyMesh")
    count = tokens.label()
    tokens.take("(")
    labels = []
    for _ in range(count):
        if width == 3:
            tokens.take("(")
            for _ in range(3):
                tokens.number()
            tokens.take(")")
        else:
            labels.append(tokens.label())
    tokens.take(")")
    tokens.end()
    return count if width == 3 else labels


def _mesh(read_member) -> tuple[int, tuple[_Patch, ...]]:
    points = _numeric_list(read_member("openfoam/constant/polyMesh/points"), "points", "vectorField", 3)
    _require(points > 0, "Mesh has no points")
    tokens = _Tokens(read_member("openfoam/constant/polyMesh/faces"))
    _header(tokens, "faceList", "faces", "constant/polyMesh")
    faces = tokens.label()
    _require(faces > 0, "Mesh has no faces")
    tokens.take("(")
    for _ in range(faces):
        size = tokens.label()
        _require(size >= 3, "Incomplete mesh face")
        tokens.take("(")
        for _ in range(size):
            _require(tokens.label() < points, "Mesh face references a missing point")
        tokens.take(")")
    tokens.take(")")
    tokens.end()
    owner = _numeric_list(read_member("openfoam/constant/polyMesh/owner"), "owner", "labelList", 1)
    neighbour = _numeric_list(read_member("openfoam/constant/polyMesh/neighbour"), "neighbour", "labelList", 1)
    _require(len(owner) == faces and len(neighbour) <= faces, "Mesh ownership count mismatch")
    _require(all(owner[index] != cell for index, cell in enumerate(neighbour)), "Mesh face owns itself twice")
    cells = set(owner) | set(neighbour)
    count = max(cells) + 1
    _require(len(cells) == count, "Mesh has missing cell labels")
    tokens = _Tokens(read_member("openfoam/constant/polyMesh/boundary"))
    _header(tokens, "polyBoundaryMesh", "boundary", "constant/polyMesh")
    patch_count = tokens.label()
    tokens.take("(")
    patches = []
    next_face = len(neighbour)
    names = set()
    for _ in range(patch_count):
        name = tokens.word()
        _require(name not in names, "Repeated mesh patch")
        names.add(name)
        tokens.take("{")
        entries = {}
        while tokens.current != "}":
            key = tokens.word()
            _require(key not in entries, "Repeated mesh patch entry")
            if key in {"type", "physicalType"}:
                entries[key] = tokens.word()
            elif key in {"nFaces", "startFace"}:
                entries[key] = tokens.label()
            elif key == "inGroups":
                groups = tokens.label()
                tokens.take("(")
                for _ in range(groups):
                    tokens.word()
                tokens.take(")")
                entries[key] = groups
            else:
                raise DiagnosticConversionError("Unsupported mesh patch entry or plugin")
            tokens.take(";")
        tokens.take("}")
        _require(entries.get("type") in _PATCH_TYPES and entries.get("startFace") == next_face and "nFaces" in entries, "Unsupported or inconsistent mesh patch")
        next_face += entries["nFaces"]
        _require(next_face <= faces, "Mesh patch references missing faces")
        patches.append(_Patch(name, entries["type"], entries["nFaces"]))
    tokens.take(")")
    tokens.end()
    _require(next_face == faces and bool(patches), "Mesh boundary is incomplete")
    return count, tuple(patches)


def _field_value(tokens: _Tokens, width: int, count: int, *, bare: bool = False) -> None:
    def value() -> None:
        if width == 3:
            tokens.take("(")
        for _ in range(width):
            tokens.number()
        if width == 3:
            tokens.take(")")

    if tokens.current == "uniform":
        tokens.take("uniform")
        value()
    elif tokens.current == "nonuniform":
        tokens.take("nonuniform")
        tokens.take("List<vector>" if width == 3 else "List<scalar>")
        _require(tokens.label() == count, "Saved field value count differs from the mesh")
        tokens.take("(")
        for _ in range(count):
            value()
        tokens.take(")")
    else:
        _require(bare, "Missing uniform/nonuniform field declaration")
        value()
    tokens.take(";")


def _field(data: bytes, name: str, time_name: str, cells: int, patches: tuple[_Patch, ...]) -> tuple[int, ...]:
    class_name, expected_dimensions = _FIELD_SPECS[name]
    width = 3 if class_name == "volVectorField" else 1
    tokens = _Tokens(data)
    _header(tokens, class_name, name, time_name)
    tokens.take("dimensions")
    tokens.take("[")
    dimensions = tuple(tokens.number() for _ in range(7))
    tokens.take("]")
    tokens.take(";")
    _require(
        dimensions in {_ABSOLUTE_PRESSURE, _KINEMATIC_PRESSURE} if name == "p" else dimensions == expected_dimensions,
        "Stored field dimensions mismatch",
    )
    tokens.take("internalField")
    _field_value(tokens, width, cells)
    tokens.take("boundaryField")
    tokens.take("{")
    patch_map = {patch.name: patch for patch in patches}
    seen = set()
    while tokens.current != "}":
        patch_name = tokens.word()
        _require(patch_name in patch_map and patch_name not in seen, "Unknown, repeated, or wildcard field patch")
        seen.add(patch_name)
        patch = patch_map[patch_name]
        tokens.take("{")
        tokens.take("type")
        boundary_type = tokens.word()
        tokens.take(";")
        _require(boundary_type in _BC_TYPES, "Dynamic or unsupported field boundary type")
        _require(
            (patch.kind in {"empty", "symmetry", "symmetryPlane", "wedge"}) == (boundary_type in {"empty", "symmetry", "symmetryPlane", "wedge"})
            and (patch.kind not in {"empty", "symmetry", "symmetryPlane", "wedge"} or boundary_type == patch.kind),
            "Field and mesh boundary types disagree",
        )
        keys = {"type"}
        while tokens.current != "}":
            key = tokens.word()
            _require(key not in keys, "Repeated boundary field entry")
            keys.add(key)
            if key in _BC_FIELDS:
                _field_value(tokens, width, patch.faces)
            elif key in _BC_SCALARS:
                _field_value(tokens, 1, patch.faces, bare=True)
            elif key in _BC_REFERENCES:
                _require(tokens.word() in _BC_REFERENCES[key], "Unsupported boundary reference")
                tokens.take(";")
            else:
                raise DiagnosticConversionError("Unsupported boundary dictionary entry, code, or library")
        tokens.take("}")
    tokens.take("}")
    tokens.end()
    _require(seen == set(patch_map), "Missing saved boundary field")
    return tuple(int(value) for value in dimensions)


def _time(value: str) -> float:
    _require(isinstance(value, str) and _TIME.fullmatch(value) is not None, "Time must be an exact saved directory name")
    decimal = Decimal(value)
    native = float(decimal)
    _require(decimal.is_finite() and decimal > 0 and math.isfinite(native) and native > 0, "Only finite, strictly positive recorded times may be exported; time zero is excluded")
    return native


def _time_state(data: bytes, time_name: str, expected: float) -> None:
    tokens = _Tokens(data)
    _header(tokens, "dictionary", "time", f"{time_name}/uniform")
    values = {}
    while tokens.current is not None:
        key = tokens.word()
        _require(key in {"value", "name", "index", "deltaT", "deltaT0"} and key not in values, "Unsupported saved time state")
        if key == "name":
            values[key] = tokens.take().strip('"')
        elif key == "value":
            token = tokens.take()
            _require(_NUMBER.fullmatch(token) is not None, "Missing recorded time value")
            values[key] = Decimal(token)
            _require(
                values[key].is_finite() and values[key] > 0
                and math.isfinite(float(values[key])) and float(values[key]) > 0,
                "Invalid recorded time value",
            )
        elif key == "index":
            values[key] = tokens.label()
        else:
            values[key] = tokens.number()
        tokens.take(";")
    named = Decimal(time_name)
    recorded = values.get("value")
    # OpenFOAM writes the state value with more precision than timePrecision
    # permits in its directory name. Only admit that name's rounding interval;
    # the exact requested directory and the native exported time remain pinned.
    half_quantum = Decimal((0, (5,), named.as_tuple().exponent - 1))
    _require(
        recorded is not None and float(named) == expected
        and (recorded == named or (values.get("name") == time_name and abs(recorded - named) < half_quantum))
        and values.get("name", time_name) == time_name,
        "Recorded time state contradicts its directory",
    )
    _require(all(values[key] > 0 for key in ("deltaT", "deltaT0") if key in values), "Recorded time step is not positive")


def _utility_dictionaries(case: Path, times: tuple[str, ...]) -> None:
    # These are native *utility* dictionaries. They do not inherit simulation
    # modules, plugins, solvers, function objects, or any archived configuration.
    write_foam_dict(case / "system/controlDict", "dictionary", "controlDict", {
        "application": "foamToVTK", "startFrom": "startTime", "startTime": Raw(times[0]),
        "stopAt": "endTime", "endTime": Raw(times[-1]), "deltaT": 1,
        "writeControl": "timeStep", "writeInterval": 1, "writeFormat": "ascii",
        "writePrecision": 17, "timeFormat": "general", "timePrecision": 17,
        "runTimeModifiable": False, "libs": [], "functions": {},
    })
    write_foam_dict(case / "system/fvSchemes", "dictionary", "fvSchemes", {
        "ddtSchemes": {"default": "none"}, "gradSchemes": {"default": Raw("Gauss linear")},
        "divSchemes": {"default": "none"}, "laplacianSchemes": {"default": "none"},
        "interpolationSchemes": {"default": "linear"}, "snGradSchemes": {"default": "none"},
    })
    write_foam_dict(case / "system/fvSolution", "dictionary", "fvSolution", {"solvers": {}})


def _native(executable: Path, expected_sha: str, environment: Mapping[str, str], output: Path, source: Path) -> dict[str, str]:
    _plain_directory(executable.parent)
    size, sha, _ = _hash_file(executable)
    _require(size > 0 and sha == expected_sha and executable.lstat().st_mode & 0o111, "Native utility executable identity mismatch")
    with executable.open("rb") as stream:
        _require(stream.read(4) == b"\x7fELF", "A pinned native ELF foamToVTK is required, not a wrapper")
    _require(executable.name == "foamToVTK" and not executable.is_relative_to(source) and not executable.is_relative_to(output), "Utility cannot come from evidence or disposable output")
    result = {}
    for key, value in environment.items():
        _require(isinstance(value, str) and bool(value) and "\x00" not in value, "Invalid native environment value")
        if key in _NATIVE_PATH_ENV or key == "LD_LIBRARY_PATH":
            for item in value.split(":") if key == "LD_LIBRARY_PATH" else [value]:
                path = _absolute(Path(item))
                _plain_directory(path)
                _require(not path.is_relative_to(source) and not path.is_relative_to(output), "Native runtime path enters evidence/output")
        elif key in _NATIVE_WORD_ENV:
            _require(re.fullmatch(r"[A-Za-z0-9_.+-]+", value) is not None, "Invalid native runtime identity")
        else:
            raise DiagnosticConversionError("Only explicit native runtime environment keys are allowed")
        result[key] = value
    _require(result.get("WM_PROJECT_VERSION") in {"2606", "v2606"}, "Native runtime must explicitly identify OpenCFD 2606")
    for name in (".native-home", ".native-tmp"):
        (output / name).mkdir(mode=0o700)
    result.update({
        "HOME": str(output / ".native-home"), "TMPDIR": str(output / ".native-tmp"),
        "PATH": str(executable.parent) + os.pathsep + os.defpath, "LC_ALL": "C",
    })
    return result


def _invoke(command: Sequence[str], case: Path, environment: dict[str, str], timeout: float, log: Path) -> None:
    with log.open("xb") as stream:
        try:
            result = subprocess.run(
                list(command), cwd=case, env=environment, stdin=subprocess.DEVNULL,
                stdout=stream, stderr=subprocess.STDOUT, timeout=timeout, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise DiagnosticConversionError("Native utility launch failed or timed out; private log retained") from error
    _require(result.returncode == 0, "Native utility failed; private log retained")


@dataclass(frozen=True)
class _NativeTimes:
    raw: bytes
    root: ET.Element
    exact: tuple[float, ...]
    float32: tuple[float, ...]
    display: tuple[float, ...]


def _xml_times_bytes(raw: bytes, suffix: str) -> _NativeTimes:
    _require(raw.isascii() and b"\x00" not in raw, "Native XML must be plain ASCII")
    # Only the native, leading time comment is admitted. Remove that one exact
    # grammar before the declaration check; arbitrary comments, DTDs, entities
    # and processing instructions remain forbidden, including inside the body.
    body = raw[_XML_PROLOG.match(raw).end():]
    frame = suffix == ".vtu"
    _require(frame or suffix == ".vtm", "Unsupported native XML output")
    header = (_XML_FRAME_HEADER if frame else _XML_COLLECTION_HEADER).match(body)
    exact, float32, display = [], [], []
    if header is not None:
        value = _time(header.group(1).decode("ascii"))
        (exact if frame else display).append(value)
        body = body[header.end():]
    _require(b"<!" not in body and b"&" not in raw and b"<?" not in body,
             "Unexpected XML declaration/entity in native output")
    try:
        root = ET.fromstring(body)
    except ET.ParseError as error:
        raise DiagnosticConversionError("Malformed native XML output") from error
    _require(root.tag == "VTKFile" and root.get("type") == (
        "UnstructuredGrid" if frame else "vtkMultiBlockDataSet"
    ), "Unexpected native XML dataset type")
    arrays = [array for array in root.iter("DataArray") if array.get("Name") == "TimeValue"]
    allowed = root.findall("UnstructuredGrid/FieldData/DataArray" if frame else "FieldData/DataArray")
    _require(len(arrays) <= 1 and all(array in allowed for array in arrays),
             "Native output has ambiguous time metadata")
    for array in arrays:
        _require(array.get("format", "ascii") == "ascii" and not list(array),
                 "Native output has unreadable time metadata")
        _require(array.get("NumberOfTuples", "1") == array.get("NumberOfComponents", "1") == "1",
                 "Native output has ambiguous time metadata")
        text = (array.text or "").split()
        _require(len(text) == 1, "Native output has ambiguous time metadata")
        value = _time(text[0])
        kind = array.get("type")
        _require(kind in {"Float32", "Float64"}, "Unsupported native time precision")
        (float32 if kind == "Float32" else exact).append(value)
    return _NativeTimes(raw, root, tuple(exact), tuple(float32), tuple(display))


def _xml_times(path: Path) -> _NativeTimes:
    return _xml_times_bytes(_read(path), path.suffix)


def _read_vtu(raw: bytes):
    import meshio

    root = _xml_times_bytes(raw, ".vtu").root
    pieces = root.findall("UnstructuredGrid/Piece")
    _require(len(root.findall("UnstructuredGrid")) == 1 and len(pieces) == 1
             and pieces == list(root.iter("Piece")), "Native VTU has missing or spliced mesh pieces")
    for association in ("PointData", "CellData"):
        sections = pieces[0].findall(association)
        arrays = pieces[0].findall(f"{association}/DataArray")
        names = [array.get("Name") for array in arrays]
        # meshio stores arrays in a dict and would silently replace a duplicate.
        _require(len(sections) == 1 and len(arrays) == len(sections[0]) and bool(arrays)
                 and len(set(names)) == len(names) and all(name in DIAGNOSTIC_FIELD_IDS for name in names),
                 "Native VTU has missing, repeated, or unsupported field arrays")
        _require(all(not list(array) and array.get("format", "ascii") == "ascii"
                     and array.get("type") in {"Float32", "Float64"} for array in arrays),
                 "Native VTU has unsupported field encoding")
    # meshio 5.3's VtuReader calls ET.parse(str(filename)); even a file object
    # becomes a bogus filename. Keep one exclusive, anonymous 0600 file open
    # while its Linux fd path is read. Do not reopen the original output or
    # reserialize XML: time validation, parser input and SHA must use raw bytes.
    with tempfile.TemporaryFile(mode="w+b") as stream:
        _require(stream.write(raw) == len(raw), "Incomplete private VTU copy")
        stream.flush()
        stream.seek(0)
        try:
            return meshio.read(f"/proc/self/fd/{stream.fileno()}", file_format="vtu")
        except (meshio.ReadError, OSError, ValueError, TypeError, KeyError, IndexError,
                AttributeError, RuntimeError, OverflowError, AssertionError, SystemExit) as error:
            # meshio's path dispatcher exits after an exhausted ReadError.
            raise DiagnosticConversionError("Native VTU cannot be read as genuine mesh/field data") from error


def _exported_frame(path: Path, vtk: Path, series: list[dict]) -> tuple[float, bytes]:
    frame = _xml_times(path)
    metadata = [frame]
    relative = path.relative_to(vtk).as_posix()
    references = {relative}
    key = path.stem if path.parent == vtk else path.parent.name
    sibling = vtk / f"{key}.vtm"
    if os.path.lexists(sibling):
        collection = _xml_times(sibling)
        datasets = collection.root.findall("vtkMultiBlockDataSet/DataSet")
        _require(len(datasets) == 1 and datasets == list(collection.root.iter("DataSet"))
                 and datasets[0].get("name") == "internal"
                 and _relative(datasets[0].get("file")) == relative,
                 "Native multi-block map differs from its internal frame")
        metadata.append(collection)
        references.add(sibling.relative_to(vtk).as_posix())
    values = [value for document in metadata for value in document.exact]
    for document in series:
        for row in document["files"]:
            if row["name"] in references:
                value = row["time"]
                _require(type(value) in {int, float} and math.isfinite(value) and value > 0,
                         "Invalid native series time")
                values.append(value)
    _require(bool(values) and len(set(values)) == 1, "Native frame lacks consistent actual-time metadata")
    actual = values[0]
    for document in metadata:
        if document.float32:
            try:
                stored = struct.unpack("!f", struct.pack("!f", actual))[0]
            except (OverflowError, struct.error) as error:
                raise DiagnosticConversionError("Native time cannot be represented as Float32") from error
            _require(math.isfinite(stored) and stored > 0, "Invalid native Float32 time")
            # Native writers emit either the stored binary32 value or its
            # six-significant-digit ASCII form. These corroborate an independent
            # exact source above; they never select a requested or nearest time.
            representations = {stored, float(format(stored, ".6g"))}
            _require(all(value in representations for value in document.float32),
                     "Native Float32 time differs from the exact physical time")
        _require(all(value == float(format(actual, ".6g")) for value in document.display),
                 "Native display time differs from the exact physical time")
    return actual, frame.raw


def _export_time(path: Path, vtk: Path, series: list[dict]) -> float:
    return _exported_frame(path, vtk, series)[0]


def _frames(
    case: Path, requested: tuple[str, ...], fields_by_time: Mapping[str, tuple[str, ...]],
) -> tuple[DiagnosticFrame, ...]:
    # Do not use images._vtu_time: its legacy filename fallback can interpret a
    # timestep index as physical time. Every frame here needs native metadata.
    import numpy as np

    vtk = case / "VTK"
    _plain_directory(vtk)
    _files(vtk)
    expected = {_time(value): value for value in requested}
    series = []
    for path in sorted(vtk.glob("*.series")):
        document = _json(_read(path))
        _require(isinstance(document, dict) and isinstance(document.get("files"), list), "Invalid native series map")
        names = set()
        for row in document["files"]:
            _require(isinstance(row, dict), "Invalid native series entry")
            name = _relative(row.get("name"))
            value = row.get("time")
            _require(type(value) in {int, float} and math.isfinite(value) and value > 0, "Invalid native series time")
            _require(name not in names and value in expected, "Native series has a repeated file or unrequested time")
            _require((vtk / name).is_file(), "Native series references missing output")
            names.add(name)
        series.append(document)
    candidates = sorted(vtk.glob("*/internal.vtu")) + sorted(vtk.glob("*.vtu"))
    found = {}
    for path in candidates:
        actual, raw = _exported_frame(path, vtk, series)
        _require(actual in expected and actual not in found, "Native tool exported an extra, duplicate, or changed time")
        fields = fields_by_time[expected[actual]]
        mesh = _read_vtu(raw)
        points = np.asarray(mesh.points)
        _require(points.dtype.kind in "fiu" and points.ndim == 2 and points.shape[1] == 3
                 and len(points) > 0 and bool(mesh.cells) and np.isfinite(points).all(),
                 "Native output has missing/non-finite mesh data")
        for block in mesh.cells:
            cells = np.asarray(block.data)
            _require(cells.dtype.kind in "iu" and cells.ndim == 2 and cells.size > 0
                     and cells.min() >= 0 and cells.max() < len(points), "Invalid native cell connectivity")
        _require(set(mesh.point_data) == set(fields) and set(mesh.cell_data) == set(fields), "Native output field IDs differ from the explicit request")
        for name in fields:
            width = 3 if _FIELD_SPECS[name][0] == "volVectorField" else 1
            point_values = np.asarray(mesh.point_data[name])
            _require(
                point_values.shape in {(len(mesh.points),), (len(mesh.points), 1)} if width == 1
                else point_values.shape == (len(mesh.points), width),
                "Native output has a missing or malformed point field",
            )
            _require(np.isfinite(point_values).all(), "Native output contains non-finite point values")
            blocks = mesh.cell_data[name]
            _require(len(blocks) == len(mesh.cells), "Native output has missing cell field blocks")
            for block, values in zip(mesh.cells, blocks):
                values = np.asarray(values)
                _require(len(block.data) > 0 and len(values) == len(block.data) and np.isfinite(values).all(), "Native output contains missing/non-finite cell values")
                _require(
                    values.shape in {(len(block.data),), (len(block.data), 1)} if width == 1
                    else values.shape == (len(block.data), width),
                    "Native output cell field component mismatch",
                )
        size, sha, _ = _hash_file(path)
        _require(size == len(raw) and sha == hashlib.sha256(raw).hexdigest(),
                 "Native frame changed during validation")
        found[actual] = DiagnosticFrame(expected[actual], actual, path, size, sha, fields)
    _require(set(found) == set(expected), "Native tool did not export every requested recorded time")
    return tuple(found[_time(value)] for value in requested)


def convert_diagnostic_times(
    *,
    operator_root: Path,
    evidence_dir: Path,
    output_dir: Path,
    archive_sha256: str,
    manifest_sha256: str,
    times: Sequence[str],
    fields: Sequence[str],
    foam_to_vtk: Path,
    foam_to_vtk_sha256: str,
    native_environment: Mapping[str, str],
    timeout_seconds: float,
    optional_fields: Sequence[str] = (),
) -> DiagnosticConversion:
    """Export explicit saved positive times to private, renderer-ready VTUs.

    ``archive_sha256`` is the caller's authenticated full-archive identity, not
    a claim that this function downloaded or authenticated an archive. The exact
    manifest and *every bundled member* are rehashed here. The materialization
    must contain exactly those files plus evidence_manifest.json. Both source
    and the new, absent output must be strict descendants of the caller-owned
    mode-0700 operator root; neither can contain the other.

    ``times`` contains exact directory spellings, not ranges, floats, indices,
    zero, or aliases. ``fields`` contains explicit native volume-field IDs from
    DIAGNOSTIC_FIELD_IDS, required at every time. ``optional_fields`` explicitly
    permits absence only: each present member is authenticated and validated,
    and every frame records its actual field membership. Optional fields are
    never copied from another time, synthesized, or silently dropped on error.
    Native library paths are supplied by the operator's
    trusted installation, never an archive or inherited process environment.
    The positive utility timeout is caller-selected, not a solver/media cap.
    No successful manifest is written until all native frames pass validation.
    This function never assesses convergence or periodic/accepted URANS.
    """
    try:
        root, source, output, executable = map(_absolute, (operator_root, evidence_dir, output_dir, foam_to_vtk))
        _plain_directory(root)
        owner = root.lstat()
        _require(owner.st_uid == os.geteuid() and not owner.st_mode & 0o077, "Operator root must be private and owned by the caller")
        _require(source != root and output != root and source.is_relative_to(root) and output.is_relative_to(root), "Evidence/output must be under the private operator root")
        _require(not output.is_relative_to(source) and not source.is_relative_to(output), "Evidence and output paths overlap")
        _plain_directory(source)
        _plain_directory(output.parent)
        _require(not os.path.lexists(output), "Disposable output path must be new")
        _digest(archive_sha256, "archive")
        _digest(manifest_sha256, "manifest")
        _digest(foam_to_vtk_sha256, "native executable")
        _require(all(not isinstance(value, (str, bytes)) for value in (times, fields, optional_fields)), "Times/fields must be explicit sequences")
        requested = tuple(times)
        required_fields = tuple(fields)
        optional_fields = tuple(optional_fields)
        selected_fields = required_fields + optional_fields
        measured = tuple(_time(value) for value in requested)
        _require(bool(requested) and len(set(measured)) == len(measured), "Recorded times are empty, repeated, or indistinguishable as native scalars")
        _require(bool(required_fields) and all(isinstance(name, str) and name in DIAGNOSTIC_FIELD_IDS for name in selected_fields) and len(set(selected_fields)) == len(selected_fields), "Required/optional fields must be disjoint unique supported native volume-field IDs")
        _require(type(timeout_seconds) in {int, float} and math.isfinite(timeout_seconds) and timeout_seconds > 0, "A finite positive utility timeout is required")
        _require(isinstance(native_environment, Mapping), "An explicit native runtime environment mapping is required")
        members, snapshots = _manifest(source, manifest_sha256)
        used: dict[str, DiagnosticMember] = {}

        def read_member(name: str) -> bytes:
            _require(name in members, "Required mesh, time, or field is absent from the authenticated bundle")
            member = members[name]
            data = _read(source / name)
            _require(len(data) == member.byte_size and hashlib.sha256(data).hexdigest() == member.sha256, "Selected source member checksum mismatch")
            used[name] = member
            return data

        # Reserve only the new disposable tree. Nothing below writes to source.
        output.mkdir(mode=0o700)
        _write(output / ".diagnostic-incomplete", b"Unverified private conversion output\n")
        (output / "constant/polyMesh").mkdir(mode=0o700, parents=True)
        (output / "system").mkdir(mode=0o700)
        cells, patches = _mesh(read_member)
        for name in ("points", "faces", "owner", "neighbour", "boundary"):
            _write(output / "constant/polyMesh" / name, read_member(f"openfoam/constant/polyMesh/{name}"))
        pressure_dimensions = set()
        fields_by_time = {}
        for time_name, actual in zip(requested, measured):
            directory = source / "time_directories" / time_name
            _plain_directory(directory)
            _require(not os.path.lexists(directory / "polyMesh"), "Moving/time-specific meshes are unsupported; static mesh cannot be substituted")
            (output / time_name).mkdir(mode=0o700)
            state = f"time_directories/{time_name}/uniform/time"
            if state in members:
                _time_state(read_member(state), time_name, actual)
            fields_by_time[time_name] = required_fields + tuple(
                name for name in optional_fields if f"time_directories/{time_name}/{name}" in members
            )
            for name in fields_by_time[time_name]:
                data = read_member(f"time_directories/{time_name}/{name}")
                dimensions = _field(data, name, time_name, cells, patches)
                if name == "p":
                    pressure_dimensions.add(dimensions)
                _write(output / time_name / name, data)
        reference_path = "openfoam/constant/aerodynamicReference.json"
        reference = None
        if reference_path in members:
            reference_data = read_member(reference_path)
            _require(isinstance(_json(reference_data), dict), "Invalid pressure-reference data")
            _write(output / "constant/aerodynamicReference.json", reference_data)
            reference = read_pressure_reference(output)
            _require(not pressure_dimensions or pressure_dimensions == {_ABSOLUTE_PRESSURE}, "Pressure reference contradicts requested pressure fields")
        else:
            _require(_ABSOLUTE_PRESSURE not in pressure_dimensions, "Absolute pressure field has no stored reference state")
        _require(len(pressure_dimensions) <= 1, "Pressure units differ between recorded times")
        chronological = tuple(sorted(requested, key=_time))
        _utility_dictionaries(output, chronological)
        environment = _native(executable, foam_to_vtk_sha256, native_environment, output, source)
        help_log = output / "log.foamToVTK-help"
        _invoke([str(executable), "-help"], output, environment, timeout_seconds, help_log)
        help_text = _read(help_log).decode("utf-8", errors="strict")
        _require(
            "www.openfoam.com" in help_text
            and re.search(r"\b(?:OpenFOAM[- ]v?|Version:\s*v?)2606\b", help_text) is not None,
            "Native utility did not attest OpenCFD 2606",
        )
        _require(_hash_file(executable)[1] == foam_to_vtk_sha256, "Native executable changed")
        # Reuse the pinned native dialect's conversion flags, not Runner: Runner
        # sources a shell environment and is deliberately outside this boundary.
        flags = OPENCFD_2606.vtk_all_times_command.split()
        _require(flags == ["foamToVTK", "-poly-decomp"], "Unexpected native conversion dialect")
        _invoke([
            str(executable), *flags[1:], "-case", str(output), "-time", ",".join(chronological),
            "-fields", "(" + " ".join(selected_fields) + ")", "-noZero", "-noFunctionObjects",
            "-no-boundary", "-no-lagrangian", "-ascii", "-fileHandler", "uncollated",
            "-opt-switch", "allowSystemOperations=0",
        ], output, environment, timeout_seconds, output / "log.foamToVTK")
        frames = _frames(output, requested, fields_by_time)
        _require(_files(source) == set(snapshots), "Authenticated source inventory changed during conversion")
        for name, snapshot in snapshots.items():
            _require(_stat_key((source / name).lstat()) == snapshot, "Authenticated source changed during conversion")
        _require(_hash_file(executable)[1] == foam_to_vtk_sha256, "Native executable changed during conversion")
        metadata_path = output / "diagnostic_conversion.json"
        metadata = {
            "schemaVersion": 1, "kind": "recorded-time-diagnostic-conversion",
            "scientificAcceptance": "not_assessed", "archiveSha256": archive_sha256,
            "manifestSha256": manifest_sha256, "nativeExecutableSha256": foam_to_vtk_sha256,
            "engine": OPENCFD_2606.identity.model_dump(mode="json"), "fields": list(selected_fields),
            "requiredFields": list(required_fields), "optionalFields": list(optional_fields),
            "sourceMembers": [{"path": row.path, "byteSize": row.byte_size, "sha256": row.sha256} for row in sorted(used.values(), key=lambda row: row.path)],
            "frames": [{"sourceTime": row.source_time, "actualTime": row.actual_time,
                        "path": row.vtu_path.relative_to(output).as_posix(), "byteSize": row.byte_size,
                        "sha256": row.sha256, "fields": list(row.fields)} for row in frames],
            "pressureReference": None if reference is None else {
                "pressure_pa": reference.pressure_pa, "density": reference.density, "speed": reference.speed,
            },
        }
        _write(metadata_path, json.dumps(metadata, indent=2, sort_keys=True, allow_nan=False).encode() + b"\n")
        (output / ".diagnostic-incomplete").unlink()
        return DiagnosticConversion(output, frames, archive_sha256, manifest_sha256, foam_to_vtk_sha256,
                                    tuple(sorted(used.values(), key=lambda row: row.path)), reference, metadata_path,
                                    required_fields, optional_fields)
    except DiagnosticConversionError:
        raise
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, OverflowError, InvalidOperation, ET.ParseError) as error:
        raise DiagnosticConversionError("Evidence conversion refused: missing, unsafe, inconsistent, or unsupported input/output") from error
