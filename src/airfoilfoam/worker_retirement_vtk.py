"""Read-only proof for exact OpenCFD transient and marched steady foamToVTK exports.

Never run OpenFOAM, evaluate a dictionary, resolve an XML entity or guess a
field. The caller has independently restored the complete signed bundle.
Unsupported layouts, encodings or source inventories remain retirement holds.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import re
import stat
import struct
import xml.etree.ElementTree as ET
from decimal import Decimal
from pathlib import PurePosixPath

from .automatic_retention import _RANS_TIME_LIMIT, require
from .closed_progressive_retention import _case_path

_LIMIT = 128 * 1024**2
_COUNT = 4_000_000
_PATCHES = ("airfoil", "inlet", "outlet")
_ORDERS = (_PATCHES, ("inlet", "outlet", "airfoil"))
_WIDTHS = {"U": 3, "p": 1, "k": 1, "omega": 1, "nut": 1, "yPlus": 1, "phi": 1,
           "T": 1, "rho": 1, "epsilon": 1, "nuTilda": 1, "alphat": 1, "vorticity": 3}
_NUMBER = r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
_TOKEN = re.compile(r'\s+|//[^\n]*|/\*[\s\S]*?\*/|"[^"\\\r\n]*"|'
                    r'[A-Za-z_][A-Za-z0-9_:<>.-]*|' + _NUMBER + r'|[{}();]')
_TYPES = {"Float32": ("f", 4), "Float64": ("d", 8), "Int32": ("i", 4),
          "Int64": ("q", 8), "UInt8": ("B", 1), "UInt32": ("I", 4), "UInt64": ("Q", 8)}
_PROLOG = re.compile(rb"\A<\?xml version=(?:'1\.0'|\"1\.0\")\?>[ \t\r\n]*")
_HEADERS = {
    "vtu": rb"<!-- case='([A-Za-z0-9_.-]+)' region='region0' time='([0-9.eE+-]+)' index='([0-9]+)' -->",
    "vtp": rb"<!-- patch='([A-Za-z0-9_.-]+)' time='([0-9.eE+-]+)' index='([0-9]+)' -->",
    "vtm": rb"<!-- time='([0-9.eE+-]+)' -->",
}


def _read(path):
    require(path.resolve(strict=True) == path, "redirected VTK proof source")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and 0 < before.st_size <= _LIMIT,
                "unsupported VTK proof file")
        data = stream.read(before.st_size + 1)
        after = path.lstat()
        require(os.path.samestat(before, after) and len(data) == before.st_size == after.st_size and
                before.st_mtime_ns == after.st_mtime_ns and before.st_ctime_ns == after.st_ctime_ns,
                "VTK proof source changed")
    return data


class _Foam:
    """Finite data-only ASCII mesh grammar; no directives or expansions."""
    def __init__(self, data, name, kind, location="constant/polyMesh"):
        require(data.isascii() and b"\x00" not in data, "unsupported native mesh encoding")
        self.text, self.offset, self.current = data.decode("ascii"), 0, None
        self.advance()
        self.take("FoamFile")
        self.take("{")
        header = {}
        while self.current != "}":
            key = self.take()
            require(key in {"version", "format", "class", "location", "object", "arch", "note"} and key not in header,
                    "unsupported mesh header")
            header[key] = self.take().strip('"')
            self.take(";")
        self.take("}")
        require(header.get("version") == "2.0" and header.get("format") == "ascii" and header.get("class") == kind and
                header.get("object") == name and header.get("location", location) == location,
                "mesh header differs from its authenticated role")

    def advance(self):
        while self.offset < len(self.text):
            token = _TOKEN.match(self.text, self.offset)
            require(token is not None, "unsafe mesh token or binary data")
            self.offset = token.end()
            word = token.group()
            if word.isspace() or word.startswith(("//", "/*")):
                continue
            require("#" not in word and "$" not in word, "mesh directive or expansion")
            self.current = word
            return
        self.current = None

    def take(self, expected=None):
        result = self.current
        require(result is not None and (expected is None or result == expected), "incomplete native mesh")
        self.advance()
        return result

    def count(self):
        value = self.take()
        require(re.fullmatch(r"[0-9]+", value) and len(value) <= 10, "invalid mesh index")
        result = int(value)
        require(result <= _COUNT, "mesh exceeds bounded proof")
        return result

    def number(self):
        value = self.take()
        require(len(value) <= 64 and re.fullmatch(_NUMBER, value), "invalid mesh coordinate")
        result = float(value)
        require(math.isfinite(result), "nonfinite mesh coordinate")
        return result

    def end(self):
        if self.current == ";":
            self.take(";")
        require(self.current is None, "unbacked trailing mesh data")


def _mesh(data):
    points = _Foam(data["points"], "points", "vectorField")
    count = points.count()
    require(count > 0, "empty mesh")
    points.take("(")
    coordinates = []
    for _ in range(count):
        points.take("(")
        coordinates.append(tuple(points.number() for _ in range(3)))
        points.take(")")
    points.take(")")
    points.end()
    reader = _Foam(data["faces"], "faces", "faceList")
    total = reader.count()
    require(total > 0, "empty mesh faces")
    reader.take("(")
    faces = []
    for _ in range(total):
        width = reader.count()
        require(3 <= width <= 256, "unsupported mesh polygon")
        reader.take("(")
        face = tuple(reader.count() for _ in range(width))
        require(len(set(face)) == width and all(index < count for index in face), "invalid mesh face")
        faces.append(face)
        reader.take(")")
    reader.take(")")
    reader.end()
    labels = {}
    for name in ("owner", "neighbour"):
        reader = _Foam(data[name], name, "labelList")
        length = reader.count()
        reader.take("(")
        values = []
        for _ in range(length):
            if name == "neighbour" and reader.current == "-1":
                reader.take("-1")
                values.append(-1)
            else:
                values.append(reader.count())
        labels[name] = tuple(values)
        reader.take(")")
        reader.end()
    neighbour = labels["neighbour"]
    require(len(labels["owner"]) == total and len(neighbour) <= total, "mesh face-label counts differ")
    if -1 in neighbour:
        boundary_start = neighbour.index(-1)
        require(len(neighbour) == total and all(value == -1 for value in neighbour[boundary_start:]),
                "mesh neighbour boundary sentinel is not an exact full-length suffix")
        neighbour = neighbour[:boundary_start]
    require(all(owner != other for owner, other in zip(labels["owner"], neighbour)),
            "mesh cell/face identity differs")
    cells = set(labels["owner"]) | set(neighbour)
    require(cells and len(cells) == max(cells) + 1, "mesh has missing cell indices")
    reader = _Foam(data["boundary"], "boundary", "polyBoundaryMesh")
    count = reader.count()
    require(0 < count <= 64, "unsupported boundary patch count")
    reader.take("(")
    patches, next_face = {}, len(neighbour)
    for _ in range(count):
        name = reader.take()
        require(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) and name not in patches, "ambiguous mesh patch")
        reader.take("{")
        entry = {}
        while reader.current != "}":
            key = reader.take()
            require(key not in entry, "repeated mesh patch entry")
            if key in {"type", "physicalType"}:
                entry[key] = reader.take()
            elif key in {"nFaces", "startFace"}:
                entry[key] = reader.count()
            elif key == "inGroups":
                groups = reader.count()
                require(groups <= 64, "unsupported patch groups")
                reader.take("(")
                for _ in range(groups):
                    require(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", reader.take()), "invalid patch group")
                reader.take(")")
                entry[key] = groups
            else:
                require(False, "unsupported mesh patch property")
            reader.take(";")
        reader.take("}")
        require(entry.get("type") in {"wall", "patch", "empty"} and entry.get("startFace") == next_face and
                type(entry.get("nFaces")) is int and next_face + entry["nFaces"] <= total,
                "mesh patch range is not exact")
        patches[name] = (entry["type"], tuple(faces[next_face:next_face + entry["nFaces"]]))
        next_face += entry["nFaces"]
    reader.take(")")
    reader.end()
    require(next_face == total and {name for name, (kind, _) in patches.items() if kind != "empty"} == set(_PATCHES) and
            all(patches[name][1] for name in _PATCHES), "unsupported exported mesh patch set")
    return coordinates, patches


def _xml(raw, kind):
    require(raw.isascii() and b"\x00" not in raw, "unsupported native XML encoding")
    prolog = _PROLOG.match(raw)
    require(prolog is not None, "missing native XML prolog")
    body = raw[prolog.end():]
    header = re.match(_HEADERS[kind], body)
    require(header is not None, "missing exact native XML identity")
    body = body[header.end():]
    # Reject declarations, entities, CDATA and extra comments BEFORE any parser.
    require(b"<!" not in body and b"<?" not in body and b"&" not in raw, "unsafe XML declaration or entity")
    class BoundedTree(ET.TreeBuilder):
        def __init__(self):
            super().__init__()
            self.depth = self.nodes = 0

        def start(self, tag, attributes):
            self.depth += 1
            self.nodes += 1
            require(self.depth <= 8 and self.nodes <= 1024, "native XML exceeds bounded structure")
            return super().start(tag, attributes)

        def end(self, tag):
            result = super().end(tag)
            self.depth -= 1
            return result
    try:
        root = ET.fromstring(body, parser=ET.XMLParser(target=BoundedTree()))
    except ET.ParseError:
        require(False, "malformed native VTK XML")
    expected = {"type": {"vtu": "UnstructuredGrid", "vtp": "PolyData", "vtm": "vtkMultiBlockDataSet"}[kind],
                "version": "1.0" if kind == "vtm" else "0.1", "byte_order": "LittleEndian", "header_type": "UInt64"}
    require(root.tag == "VTKFile" and root.attrib == expected, "unsupported native VTK root")
    for element in root.iter():
        require((element.tag == "DataArray" or not (element.text or "").strip()) and
                not (element.tail or "").strip(), "unbacked text in native VTK XML")
    return root, tuple(value.decode("ascii") for value in header.groups())


def _array(element, count, widths=1, integers=False):
    require(element.tag == "DataArray" and not list(element) and
            set(element.attrib) <= {"type", "Name", "format", "NumberOfComponents", "NumberOfTuples"} and
            element.get("NumberOfComponents", "1") == str(widths) and
            element.get("NumberOfTuples", str(count)) == str(count) and count * widths <= _COUNT,
            "unsupported VTK array shape")
    kind, encoding = element.get("type"), element.get("format")
    require(kind in _TYPES and (kind.startswith(("Int", "UInt")) if integers else kind.startswith("Float")),
            "unsupported VTK numeric type")
    text = "".join((element.text or "").split())
    code, size = _TYPES[kind]
    if encoding == "ascii":
        tokens = (element.text or "").split()
        require(len(tokens) == count * widths and all(len(v) <= 64 and
                re.fullmatch(r"[+-]?[0-9]+" if integers else _NUMBER, v) for v in tokens),
                "VTK numeric array length differs")
        values = [int(value) if integers else float(value) for value in tokens]
    else:
        require(encoding == "binary" and re.fullmatch(r"[A-Za-z0-9+/=]*", text) is not None,
                "unsupported VTK array encoding")
        try:
            # VTK writers use either one base64 stream or independently padded
            # UInt64 header and data blocks. No compressed or appended payload.
            if "=" in text[:-2]:
                header, payload = base64.b64decode(text[:12], validate=True), base64.b64decode(text[12:], validate=True)
            else:
                decoded = base64.b64decode(text, validate=True)
                header, payload = decoded[:8], decoded[8:]
            require(len(header) == 8 and struct.unpack("<Q", header)[0] == len(payload) == count * widths * size,
                    "VTK binary payload length differs")
            values = list(struct.unpack("<" + str(count * widths) + code, payload))
        except (ValueError, struct.error):
            require(False, "malformed VTK binary array")
    require(all(math.isfinite(value) for value in values), "nonfinite VTK array")
    try:
        for value in values:
            require(math.isfinite(struct.unpack("<" + code, struct.pack("<" + code, value))[0]),
                    "VTK value exceeds its declared type")
    except (OverflowError, struct.error):
        require(False, "VTK value exceeds its declared type")
    return values


def _pack(code, values):
    try:
        return struct.pack("<" + code * len(values), *values)
    except (OverflowError, struct.error):
        require(False, "VTK identity exceeds its declared numeric type")


def _time(root, section, saved):
    fields = root.findall(section)
    require(len(fields) == 1 and not fields[0].attrib and len(fields[0]) == 1, "ambiguous VTK time metadata")
    array = fields[0][0]
    require(array.get("Name") == "TimeValue" and
            [a for a in root.iter("DataArray") if a.get("Name") == "TimeValue"] == [array],
            "missing or repeated VTK TimeValue")
    value, = _array(array, 1)
    code = "f" if array.get("type") == "Float32" else "d"
    require(_pack(code, [value]) == _pack(code, [saved]), "VTK saved time differs at its declared precision")


def _datasets(block, prefix, internal=None):
    wanted = {"airfoil": prefix + "boundary/airfoil.vtp", "inlet": prefix + "boundary/inlet.vtp",
              "outlet": prefix + "boundary/outlet.vtp"}
    if internal is not None:
        wanted["internal"] = internal
    boundaries = block.findall("Block")
    direct = block.findall("DataSet")
    require(not block.attrib and len(boundaries) == 1 and
            boundaries[0].attrib == {"name": "boundary"} and
            len(direct) == (1 if internal else 0) and len(block) == len(direct) + 1 and
            (not direct or direct[0].attrib == {"name": "internal", "file": internal}),
            "unexpected VTK index hierarchy")
    order = tuple(element.get("name") for element in boundaries[0])
    require(list(block) == [*direct, boundaries[0]] and order in _ORDERS, "VTK patch index order differs")
    observed = {}
    for element in [*direct, *boundaries[0]]:
        require(element.tag == "DataSet" and set(element.attrib) == {"name", "file"} and not list(element) and
                element.get("name") not in observed, "ambiguous VTK dataset index")
        observed[element.get("name")] = element.get("file")
    require(observed == wanted, "VTK index relationships differ")
    return order


def _polydata(raw, patch, time_name, saved, index, coordinates, faces):
    root, header = _xml(raw, "vtp")
    require(header[0] == patch and re.fullmatch(_NUMBER, header[1]) and
            header[1] == time_name and header[2] == index, "VTK boundary patch/time/index differs")
    require(len(root) == 1 and root[0].tag == "PolyData" and not root[0].attrib, "spliced VTK boundary")
    poly = root[0]
    _time(root, "PolyData/FieldData", saved)
    pieces = poly.findall("Piece")
    require(len(poly) == 2 and len(pieces) == 1, "ambiguous boundary piece")
    piece = pieces[0]
    counts = piece.attrib
    require(set(counts) <= {"NumberOfPoints", "NumberOfVerts", "NumberOfLines", "NumberOfStrips", "NumberOfPolys"} and
            all(re.fullmatch(r"[0-9]+", value) and len(value) <= 10 for value in counts.values()),
            "invalid boundary topology counts")
    points = int(counts.get("NumberOfPoints", "0"))
    require(0 < points <= _COUNT and counts.get("NumberOfPolys") == str(len(faces)) and
            all(counts.get(name, "0") == "0" for name in ("NumberOfVerts", "NumberOfLines", "NumberOfStrips")),
            "boundary topology differs from authenticated patch")
    sections = {child.tag: child for child in piece}
    require(len(sections) == len(piece) and set(sections) <= {"Points", "Polys", "PointData", "CellData", "Verts", "Lines", "Strips"} and
            {"Points", "Polys"} <= set(sections), "unsupported boundary XML sections")
    geometry = sections["Points"]
    require(not geometry.attrib and len(geometry) == 1 and geometry[0].get("Name") in {None, "Points"},
            "ambiguous boundary points")
    xyz = _array(geometry[0], points, 3)
    code = "f" if geometry[0].get("type") == "Float32" else "d"
    expected_ids = set(value for face in faces for value in face)
    by_coordinate = {}
    for label in expected_ids:
        key = _pack(code, coordinates[label])
        require(key not in by_coordinate, "ambiguous rounded boundary geometry")
        by_coordinate[key] = label
    point_ids = [by_coordinate.get(_pack(code, xyz[pos:pos + 3])) for pos in range(0, len(xyz), 3)]
    require(None not in point_ids and len(set(point_ids)) == len(point_ids) and set(point_ids) == expected_ids,
            "boundary points differ from authenticated mesh")
    polygons = sections["Polys"]
    require(not polygons.attrib and len(polygons) == 2 and {a.get("Name") for a in polygons} == {"connectivity", "offsets"},
            "ambiguous boundary polygons")
    arrays = {a.get("Name"): a for a in polygons}
    offsets = _array(arrays["offsets"], len(faces), integers=True)
    require(offsets and all(previous < value for previous, value in zip([0, *offsets], offsets)) and offsets[-1] <= _COUNT,
            "invalid boundary polygon offsets")
    connectivity = _array(arrays["connectivity"], offsets[-1], integers=True)
    start = 0
    for end, face in zip(offsets, faces):
        require(all(0 <= label < points for label in connectivity[start:end]), "boundary point index out of range")
        actual = tuple(point_ids[label] for label in connectivity[start:end])
        require(len(actual) == len(face) and any(actual == face[pos:] + face[:pos] for pos in range(len(face))),
                "boundary polygon differs from authenticated mesh face")
        start = end
    for name in ("Verts", "Lines", "Strips"):
        if name in sections:
            section = sections[name]
            require(not section.attrib and len(section) == 2 and {a.get("Name") for a in section} == {"connectivity", "offsets"},
                    "unbacked boundary topology")
            for array in section:
                _array(array, 0, integers=True)
    required = set()
    associations = []
    for name, count in (("PointData", points), ("CellData", len(faces))):
        if name not in sections:
            continue
        section = sections[name]
        fields = {}
        require(set(section.attrib) <= {"Scalars", "Vectors"}, "unsupported boundary field metadata")
        for array in section:
            field = array.get("Name")
            require(field in _WIDTHS and field not in fields, "unknown or repeated boundary source field")
            _array(array, count, _WIDTHS[field])
            fields[field] = array
        require(all(value in fields for value in section.attrib.values()), "unbacked boundary field selection")
        associations.append(set(fields))
        required.update(fields)
    require(required and all(fields == required for fields in associations), "incomplete boundary source field set")
    return required


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate VTK series key")
        result[key] = value
    return result


def _time_index(raw, time_name, index):
    reader = _Foam(raw, "time", "dictionary", time_name + "/uniform")
    entries = {}
    while reader.current is not None:
        key = reader.take()
        require(key in {"value", "name", "index", "deltaT", "deltaT0"} and key not in entries,
                "unsupported saved time-index dictionary")
        value = reader.take().strip('"')
        require(len(value) <= 64 and re.fullmatch(r"[0-9]+" if key == "index" else _NUMBER, value),
                "invalid saved time-index value")
        entries[key] = value
        reader.take(";")
    require({"value", "name", "index"} <= set(entries) and entries["name"] == time_name and entries["index"] == index and
            all(Decimal(value).is_finite() and Decimal(value) >= 0 for value in entries.values()),
            "VTK index differs from authenticated saved time")
    saved = float(entries["value"])
    require(math.isfinite(saved) and format(saved, ".18g") == entries["value"] and
            time_name in {format(saved, precision) for precision in (".12g", ".15g", ".16g", ".17g")},
            "VTK directory is not an exact supported formatting of its saved double")
    return saved


def _series_files(raw):
    require(len(raw) <= 64 * 1024, "oversized VTK series")
    try:
        series = json.loads(raw, object_pairs_hook=_unique_pairs, parse_float=Decimal, parse_int=Decimal,
                            parse_constant=lambda value: require(False, "nonfinite VTK series"))
    except (ValueError, UnicodeError):
        require(False, "invalid VTK series")
    require(isinstance(series, dict) and set(series) == {"file-series-version", "files"} and
            series["file-series-version"] == "1.0" and isinstance(series["files"], list), "invalid VTK series")
    return series["files"]


def _series_entry(entry, frame, saved):
    require(isinstance(entry, dict) and set(entry) == {"name", "time"} and entry["name"] == frame + ".vtm" and
            type(entry["time"]) is Decimal and
            entry["time"] in {Decimal(format(saved, precision)) for precision in (".8g", ".12g")},
            "VTK series time/index mapping differs")


def _indexes(actual, frame, saved):
    orders = []
    for name, prefix, internal_name in ((frame + ".vtm", frame + "/", frame + "/internal.vtu"),
                                        (frame + "/boundary.vtm", "", None)):
        collection, display = _xml(actual[name], "vtm")
        require(re.fullmatch(_NUMBER, display[0]) and
                Decimal(display[0]) == Decimal(format(saved, ".6g")) and
                len(collection) == 2 and len(collection.findall("vtkMultiBlockDataSet")) == 1,
                "VTK collection time differs")
        _time(collection, "FieldData", saved)
        orders.append(_datasets(collection.find("vtkMultiBlockDataSet"), prefix, internal_name))
    require(orders[0] == orders[1], "VTK indexes disagree on their exact patch order")


def _boundary(actual, frame, time_name, saved, index, coordinates, patches, members):
    field_sets = []
    for patch in _PATCHES:
        field_sets.append(_polydata(actual[frame + "/boundary/" + patch + ".vtp"], patch, time_name, saved, index,
                                    coordinates, patches[patch][1]))
    fields = field_sets[0]
    require(all(names == fields for names in field_sets), "boundary patch source field sets differ")
    for field in fields:
        source = members.get("time_directories/" + time_name + "/" + field)
        require(source and source.get("role") == "time_directory" and type(source.get("byteSize")) is int and
                source["byteSize"] > 0 and re.fullmatch(r"[a-f0-9]{64}", source.get("sha256", "")),
                "VTK boundary field lacks same-time authenticated source")


def _identity(raw):
    return len(raw), hashlib.sha256(raw).hexdigest()


def _member(members, name, role):
    row = members.get(name)
    require(row and row.get("role") == role and type(row["byteSize"]) is int and row["byteSize"] > 0 and
            re.fullmatch(r"[a-f0-9]{64}", row["sha256"]), "missing authenticated steady VTK source")
    return row["byteSize"], row["sha256"]


def _steady_snapshot(case, members, encoded):
    """One exact field time per manifest. Frames, unlike saved fields, accumulate."""
    series = "VTK/" + case.name + ".vtm.series"
    frames = {}
    for path, row in members.items():
        if path != series and (path.startswith("VTK/") or row.get("role") == "vtk_window"):
            match = re.fullmatch(r"VTK/(" + re.escape(case.name) + r"_[0-9]+)/internal\.vtu", path)
            require(match, "unexpected steady VTK archive member")
            frames[match[1]] = _member(members, path, "vtk_window")
    require(frames and len(frames) <= 256, "missing or excessive steady VTK frames")
    time_dirs = {path.split("/")[1] for path in members if path.startswith("time_directories/")}
    require(len(time_dirs) == 1 and not any("polyMesh" in path.split("/") for path in members
                                           if path.startswith("time_directories/")),
            "steady VTK requires one exact static field time")
    time_name, = time_dirs
    require(re.fullmatch(r"[1-9][0-9]{0,15}", time_name) and isinstance(encoded, str) and
            0 < len(encoded) <= 4 * ((_RANS_TIME_LIMIT + 2) // 3), "missing restored steady time")
    raw = base64.b64decode(encoded, validate=True)
    require(len(raw) <= _RANS_TIME_LIMIT and base64.b64encode(raw).decode() == encoded and
            _identity(raw) == _member(members, "time_directories/" + time_name + "/uniform/time", "time_directory"),
            "steady time differs from the restored archive")
    return frames, _member(members, series, "vtk_window"), time_name, raw, members


def _exact_directory(path, names, device):
    st = path.lstat()
    require(stat.S_ISDIR(st.st_mode) and st.st_dev == device and path.resolve(strict=True) == path,
            "linked or foreign steady VTK directory")
    remaining = set(names)
    with os.scandir(path) as items:
        for item in items:
            require(item.name in remaining, "unbacked steady VTK output")
            remaining.remove(item.name)
    require(not remaining, "incomplete steady VTK output")


def verified_marched_vtk(root, case, mesh, snapshots):
    """A complete set of cumulative, independently restored RANS exports.

    The angle order in the result need not be the frame order. Each archive
    must add exactly one new internal frame to the unchanged preceding set.
    Never extend this proof to unrelated files sharing a frame basename.
    """
    vtk = root / case / "VTK"
    if not any(encoded is not None or any(key.startswith("VTK/") for key in members)
               for members, encoded in snapshots):
        require(not os.path.lexists(vtk) or
                (vtk.resolve(strict=True) == vtk and vtk.is_dir() and not any(vtk.iterdir())),
                "steady VTK export has no restored source")
        return {}
    ordered = sorted((_steady_snapshot(case, members, encoded) for members, encoded in snapshots),
                     key=lambda source: len(source[0]))
    frames, series_id = ordered[-1][:2]
    require(len(frames) == len(ordered), "unowned steady VTK frame count")
    device = root.lstat().st_dev
    series_name = case.name + ".vtm.series"
    _exact_directory(vtk, {series_name, *frames, *(frame + ".vtm" for frame in frames)}, device)
    series_raw = _read(vtk / series_name)
    require(_identity(series_raw) == series_id, "steady VTK final series differs from its restored archive")
    series = _series_files(series_raw)
    require(len(series) == len(ordered), "steady VTK series does not cover every angle")
    identities = {(case / "VTK" / series_name).as_posix(): series_id}
    if os.path.lexists(root / case / "log.simpleFoam"):
        identities[(case / "log.simpleFoam").as_posix()] = _member(
            ordered[-1][-1], f"openfoam/logs/{case.name}/log.simpleFoam", "log")
    # Parse one verified static mesh for the entire sweep. Its five exact
    # byte identities must occur in every participating angle's own bundle.
    data = {}
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        data[name] = _read(mesh / name)
        identity = _identity(data[name])
        require(all(_member(source[-1], "openfoam/constant/polyMesh/" + name, "mesh") == identity
                    for source in ordered), "steady mesh differs from an archived angle")
        identities[(mesh.relative_to(root) / name).as_posix()] = identity
    coordinates, patches = _mesh(data)
    del data
    previous, last_saved = {}, 0
    for position, (current, _, time_name, time_raw, members) in enumerate(ordered):
        extra = current.keys() - previous.keys()
        require(len(extra) == 1 and previous.items() <= current.items(), "steady VTK snapshots are not cumulative")
        frame, = extra
        index = frame[len(case.name) + 1:]
        saved = _time_index(time_raw, time_name, index)
        require(saved > last_saved and Decimal.from_float(saved) == Decimal(time_name),
                "steady VTK time does not advance exactly")
        _series_entry(series[position], frame, saved)
        live_time = root / case / time_name / "uniform/time"
        if os.path.lexists(live_time) or position == len(ordered) - 1:
            require(_read(live_time) == time_raw, "live steady time differs from restored bytes")
            identities[live_time.relative_to(root).as_posix()] = _identity(time_raw)
        # The ordinary reclaim may already have removed any older duplicate.
        # Every surviving source field must still match its own saved angle.
        for field in _WIDTHS:
            path = case / time_name / field
            if os.path.lexists(root / path):
                identities[path.as_posix()] = _member(members, f"time_directories/{time_name}/{field}", "time_directory")
        _exact_directory(vtk / frame, {"internal.vtu", "boundary.vtm", "boundary"}, device)
        _exact_directory(vtk / frame / "boundary", {patch + ".vtp" for patch in _PATCHES}, device)
        # Bound peak allocations to one frame. Only the canonical internal
        # volume and the final series have byte-identical archive counterparts.
        internal_name = frame + "/internal.vtu"
        volume = _read(vtk / internal_name)
        require(_identity(volume) == current[frame], "steady VTK internal differs from its restored archive")
        internal, header = _xml(volume, "vtu")
        require(header == (case.name, time_name, index) and len(internal) == 1 and
                internal[0].tag == "UnstructuredGrid", "steady VTK case/time-index differs")
        _time(internal, "UnstructuredGrid/FieldData", saved)
        del volume, internal
        identities[(case / "VTK" / internal_name).as_posix()] = current[frame]
        actual = {name: _read(vtk / name) for name in (
            frame + ".vtm", frame + "/boundary.vtm", *(frame + "/boundary/" + p + ".vtp" for p in _PATCHES))}
        _indexes(actual, frame, saved)
        _boundary(actual, frame, time_name, saved, index, coordinates, patches, members)
        for name, raw in actual.items():
            identities[(case / "VTK" / name).as_posix()] = _identity(raw)
        del actual
        previous, last_saved = current, saved
    return identities


def verified_transient_vtk(root, directory, manifest):
    """Return exact content identities, only after the caller's independent
    bundle restore and successful ordinary scientific/source checks.
    """
    place = PurePosixPath(directory)
    require(re.fullmatch(r"cases/[^/]+/a[0-9]+/evidence", directory), "unowned VTK evidence directory")
    case = place.parents[1]
    transient = case / ("transient_" + place.parent.name)
    vtk = root / transient / "VTK"
    if not os.path.lexists(vtk):
        return {}
    require(vtk.resolve(strict=True) == vtk and vtk.is_dir(), "redirected VTK directory")
    if not any(vtk.iterdir()):
        return {}
    # There is deliberately no RANS, partial, historical or arbitrary-export fallback.
    require(manifest.get("methodKey") == "openfoam.urans" and type(manifest.get("unsteady")) is bool,
            "VTK scratch has no exact ordinary URANS owner")
    require(_case_path(root.name, manifest["casePath"], case) == case and
            _case_path(root.name, manifest["postPath"], case) == transient, "VTK transient owner differs")
    exclusions = [PurePosixPath(name) for name in (*manifest.get("bundleExcludes", []), "frames")]
    members = {}
    for entry in manifest["files"]:
        name = PurePosixPath(entry["path"])
        require(name.as_posix() == entry["path"] and not name.is_absolute() and
                all(part not in {"", ".", ".."} for part in name.parts) and entry["path"] not in members,
                "ambiguous VTK source manifest")
        if not any(name.is_relative_to(excluded) for excluded in exclusions):
            members[entry["path"]] = entry
    canonical = {name: entry for name, entry in members.items() if entry.get("role") == "vtk_window"}
    series_name = transient.name + ".vtm.series"
    frames = [name for name in canonical if re.fullmatch(
        "VTK/" + re.escape(transient.name) + r"_[0-9]+/internal\.vtu", name)]
    require(len(frames) == 1 and set(canonical) == {frames[0], "VTK/" + series_name},
            "VTK canonical window is not the exact single-frame export")
    frame = PurePosixPath(frames[0]).parent.name
    index = frame[len(transient.name) + 1:]
    expected = {series_name, frame + ".vtm", frame + "/internal.vtu", frame + "/boundary.vtm",
                *(frame + "/boundary/" + name + ".vtp" for name in _PATCHES)}
    actual, dirs = {}, set()
    stack = [(vtk, "")]
    while stack:
        folder, prefix = stack.pop()
        for child in folder.iterdir():
            relative = prefix + child.name
            st = child.lstat()
            require(st.st_dev == vtk.stat().st_dev and not child.is_symlink(), "linked or foreign VTK output")
            if stat.S_ISDIR(st.st_mode):
                require(relative in {frame, frame + "/boundary"}, "unexpected VTK export directory")
                dirs.add(relative)
                stack.append((child, relative + "/"))
            else:
                require(relative in expected and relative not in actual, "unbacked VTK output")
                actual[relative] = _read(child)
    require(set(actual) == expected and dirs == {frame, frame + "/boundary"}, "VTK export is incomplete")
    for name in (frame + "/internal.vtu", series_name):
        entry = canonical["VTK/" + name]
        require(type(entry.get("byteSize")) is int and entry["byteSize"] == len(actual[name]) and
                entry.get("sha256") == hashlib.sha256(actual[name]).hexdigest(),
                "VTK canonical copy differs from independently restored bundle")
    internal, header = _xml(actual[frame + "/internal.vtu"], "vtu")
    require(header[0] == transient.name and header[2] == index and re.fullmatch(_NUMBER, header[1]) and
            len(internal) == 1 and internal[0].tag == "UnstructuredGrid", "VTK case/time-index differs")
    time_name = header[1]
    exact = Decimal(time_name)
    require(exact.is_finite() and exact >= 0, "invalid exact VTK time")
    time_member = members.get("time_directories/" + time_name + "/uniform/time")
    require(time_member and time_member.get("role") == "time_directory", "missing authenticated saved time-index")
    time_raw = _read(root / transient / time_name / "uniform/time")
    require(len(time_raw) == time_member["byteSize"] and hashlib.sha256(time_raw).hexdigest() == time_member["sha256"],
            "saved time-index differs from restored manifest")
    saved = _time_index(time_raw, time_name, index)
    start, end = manifest.get("windowStart"), manifest.get("windowEnd")
    require(type(start) in (float, int) and type(end) in (float, int) and
            math.isfinite(start) and math.isfinite(end) and
            start <= saved <= end, "VTK time is outside its exact retained window")
    _time(internal, "UnstructuredGrid/FieldData", saved)
    series = _series_files(actual[series_name])
    require(len(series) == 1, "VTK series time/index mapping differs")
    _series_entry(series[0], frame, saved)
    _indexes(actual, frame, saved)
    # Authenticate all five raw mesh inputs, including boundary patch ranges.
    # Resolve only the mesh alias already authenticated by the ordinary replay.
    mesh_path = root / transient / "constant/polyMesh"
    resolved = mesh_path.resolve(strict=True)
    require(resolved == mesh_path or (mesh_path.is_symlink() and resolved.is_relative_to(root / "meshes")),
            "VTK mesh is outside the authenticated transient")
    mesh = {}
    choices = ("openfoam/transient/constant/polyMesh/", "openfoam/constant/polyMesh/")
    candidates = []
    for prefix in choices:
        entries = [members.get(prefix + name) for name in ("points", "faces", "owner", "neighbour", "boundary")]
        if all(entry and entry.get("role") == "mesh" for entry in entries):
            candidates.append(entries)
    require(candidates, "VTK export has no complete authenticated mesh")
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        mesh[name] = _read(resolved / name)
    require(any(all(entry["byteSize"] == len(mesh[PurePosixPath(entry["path"]).name]) and
                    entry["sha256"] == hashlib.sha256(mesh[PurePosixPath(entry["path"]).name]).hexdigest()
                    for entry in entries) for entries in candidates), "VTK mesh differs from restored manifest")
    require(not any(PurePosixPath(name).parts[:1] == ("time_directories",) and "polyMesh" in PurePosixPath(name).parts
                    for name in members), "moving-mesh VTK needs separate custody")
    coordinates, patches = _mesh(mesh)
    _boundary(actual, frame, time_name, saved, index, coordinates, patches, members)
    return {(transient / "VTK" / name).as_posix(): {(len(raw), hashlib.sha256(raw).hexdigest())}
            for name, raw in actual.items()}
