"""Private AG09 recorded-field QA, admitted only through test.diagnostic-times.

Authenticate the complete original archive and original-attempt reference before
using their data. Convert and render only the two recorded diagnostic states in
one private run. Nothing here solves, publishes, or assigns scientific eligibility.
The parent owns execution of the integrated candidate through Coordinator.
"""
from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import traceback
from uuid import UUID
import xml.etree.ElementTree as ET


# Import only the committed, side-effect-free control-plane and provenance helpers.
HELPER = Path(__file__).with_name("verify-goe324-precalc.py")
_spec = importlib.util.spec_from_file_location("diagnostic_times_control", HELPER)
_helpers = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_helpers)
record, read, write = _helpers.record, _helpers.read, _helpers.write
sources, coordinator, host_owner = _helpers.sources, _helpers.coordinator, _helpers.host_owner

CHECKOUT = Path("/mnt/build-storage/projects/xfoilfoam/repos/xfoilfoam/worktrees/20261216-raw-fields-NXv5Wb6J/xfoilfoam")
NAME = "diagnostic-times-private"
ROOT = Path(".codex-artifacts") / NAME
DRIVER = Path("scripts/dev/verify-diagnostic-times.py")
FIXTURE = Path(".codex-artifacts/ag09-private-VWHcecIc/evidence.tar.zst")
REFERENCE = FIXTURE.with_name("reference.json")
PRIVATE_FILES = (
    DRIVER, Path("scripts/dev/verify-goe324-precalc.py"),
    Path("compose.diagnostic-times-private.yml"), Path(".devcoordinator.toml"),
    Path("docker/Dockerfile.worker"), Path("docker/build-requirements.lock"),
    Path("docker/requirements.lock"), Path("docker/ubuntu-apt-https.sh"),
    Path(".dockerignore"), Path("README.md"),
)
TIMES = ("0.0160643059331", "0.0240962958187")
REQUIRED_FIELDS = ("U", "p", "k", "nut")  # All eight required diagnostic contours at both exact times.
PINS = {
    "archive": {"bytes": 66639933, "sha256": "93802f27b46930c0d72adfd120679a6c6479d30922502a6d1ff7f7dd5787ac1e"},
    "tar": {"bytes": 518727680, "sha256": "40d3b55055cbeb624eefe2114f448338e54e03eef69d6e75c25e288ceadc9c8c"},
    "manifest": {"bytes": 18762, "sha256": "7cc381d3b754421207270781789b442b083d14a82a90456ba3d4f40ac528ca9b"},
    "reference": {"bytes": 4130, "sha256": "fd7246e5e6b937a49b13912c0f4c8ff2aa1b669a1781de426303078bc5fa79ac"},
    "archive_file_count": 80,  # 79 manifested files plus evidence_manifest.json.
    "source": {"attempt_id": "203d06b5-d385-430b-9695-c62c79cab2b2",
               "result_id": "8af7ea75-610f-4aff-8ae5-9b4f31fdbfd4",
               "execution_id": "2a53da63-272d-4602-9295-d49d0c309532",
               "condition": "c2_u166", "angle": "-4", "generation": "1796139940676350"},
}
EXPECTED_ENGINE = {"family": "openfoam", "distribution": "opencfd", "version": "2606",
                   "numerics_revision": "2", "adapter_contract_version": 1}
EXPECTED_ARCHIVE_ENGINE = {
    **EXPECTED_ENGINE,
    "application_source_sha256": "a4daec8cef8624e02de349b1c9948ce7d65a49b1348f1a95d11d38e08b62d895",
    "architecture": "x86_64",
    "binary_sha256": "36b5e8b213ab5b968cd94bbbf464ea9681619192fe71550cfbd4bdb678108f6e",
    "build_id": "hz-march-checkpoint-05399527-20261112T214508Z", "image_digest": None,
    "package_sha256": "aa20712a33e41ad7cbe5ee895355aedd7fcbdaf456ae1d4f33db3135827bc07d",
    "source_revision": "0539952782d6f631a5e19961ae31bac03ca5d017",
}
EXPECTED_STARTUP = {"uid": 1000, "gid": 1003, "python": "/opt/airfoilfoam-venv/bin/python",
                    "python_prefix": "/opt/airfoilfoam-venv", "umask": "0002"}
PACKAGE_HASHES = {
    "amd64": "aa20712a33e41ad7cbe5ee895355aedd7fcbdaf456ae1d4f33db3135827bc07d",
    "arm64": "8d395ac52c284bc74c0aed774f692004d47ad7088596fabde5efc1f71991548a",
}
NATIVE_UTILITY_PROOF = Path("/etc/airfoilfoam-engine-foam-to-vtk-sha256")
MEDIA_FIELDS = {
    "velocity_magnitude": (("U",), "magnitude_of_recorded_velocity"),
    "velocity_x": (("U",), "recorded_velocity_x"),
    "velocity_y": (("U",), "recorded_velocity_y"),
    "pressure": (("p",), "recorded_scalar"),
    "pressure_coefficient": (("p",), "original_reference_pressure_coefficient"),
    "vorticity": (("U",), "curl_of_recorded_velocity"),
    "turbulent_kinetic_energy": (("k",), "recorded_scalar"),
    "turbulent_viscosity": (("nut",), "recorded_scalar"),
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def relative(name):
    require(isinstance(name, str) and name and "\\" not in name and "\0" not in name,
            "Unsafe archive/artifact path")
    path = PurePosixPath(name)
    require(bool(path.parts) and not path.is_absolute() and path.as_posix() == name
            and all(part not in ("", ".", "..") for part in path.parts), "Noncanonical relative path")
    return name


def plain(path):
    path = Path(path)
    require(path.is_absolute(), "An absolute private path is required")
    for parent in (*reversed(path.parents), path):
        require(not parent.is_symlink(), "Symlink in private input/output path")
    return path


def strict_json(data, *, parse_float=float):
    def pairs(rows):
        result = {}
        for key, value in rows:
            require(key not in result, "Repeated JSON member")
            result[key] = value
        return result

    def constant(value):
        raise ValueError(f"Non-finite JSON constant: {value}")

    return json.loads(data, object_pairs_hook=pairs, parse_constant=constant, parse_float=parse_float)


def serialized(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def reference_input(path):
    def identity(value):
        # A normal read may update atime, including the first read of our new copy.
        return (value.st_dev, value.st_ino, value.st_mode, value.st_nlink, value.st_uid, value.st_gid,
                value.st_size, value.st_mtime_ns, value.st_ctime_ns)

    path = plain(path)
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode), "Original reference is not a regular file")
    with path.open("rb") as stream:
        require(identity(os.fstat(stream.fileno())) == identity(before), "Reference identity changed before reading")
        raw = stream.read(PINS["reference"]["bytes"] + 1)
        require(identity(os.fstat(stream.fileno())) == identity(before), "Reference identity changed while reading")
    require(identity(path.lstat()) == identity(before) and {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
            == PINS["reference"], "Original reference bytes/ownership differ")
    require(raw.endswith(b"\n") and len(raw.splitlines()) == 1, "Reference must be line-terminated UTF-8 JSON")
    document = strict_json(raw.decode("utf-8"))
    require(isinstance(document, dict) and set(document) == {
        "attempt_id", "result_id", "execution_id", "setup_sha256", "provenance_signature",
        "airfoil_contour_unit", "chord", "freestream_speed", "coefficients",
    }, "Original reference schema differs")
    for key in ("attempt_id", "result_id", "execution_id"):
        require(document[key] == PINS["source"][key] and str(UUID(document[key])) == document[key],
                "Reference does not belong to the exact original attempt/result/execution")
    for key in ("setup_sha256", "provenance_signature"):
        require(isinstance(document[key], str) and re.fullmatch(r"[0-9a-f]{64}", document[key]),
                "Reference setup/provenance signature is invalid")

    def finite(value):
        return type(value) in (int, float) and math.isfinite(value)

    require(finite(document["chord"]) and document["chord"] == 2
            and finite(document["freestream_speed"]) and document["freestream_speed"] == 166,
            "Reference chord/speed differ from the original physical condition")
    contour = document["airfoil_contour_unit"]
    require(isinstance(contour, list) and len(contour) == 180
            and all(isinstance(point, list) and len(point) == 2 and all(map(finite, point)) for point in contour),
            "Reference does not contain the 180 original finite coordinate pairs")
    coefficients = document["coefficients"]
    require(isinstance(coefficients, dict) and set(coefficients) == {"cl", "cd", "cm", "aoa_deg"}
            and all(map(finite, coefficients.values())) and coefficients["aoa_deg"] == -4,
            "Reference coefficients/AoA differ from the original minus-four-degree attempt")
    return document, {**PINS["reference"], "uid": before.st_uid, "gid": before.st_gid,
                      "mode": stat.S_IMODE(before.st_mode)}


def physical_reference(document):
    # AoA is validated above; the renderer accepts only reported cl/cd/cm.
    return {"schemaVersion": 1, "setupSha256": document["setup_sha256"],
            "airfoilContourUnit": [[float(value) for value in point] for point in document["airfoil_contour_unit"]],
            "chord": float(document["chord"]), "freestreamSpeed": float(document["freestream_speed"]),
            "reportedCoefficients": {key: float(document["coefficients"][key]) for key in ("cl", "cd", "cm")}}


def application_proof(root, source, owner):
    require(sources(root / "app") == source and source["sha256"] == owner["application_source_sha256"]
            and {name: record(root / "private" / name) for name in owner["private_files"]}
            == owner["private_files"], "Mounted application/private sources changed")
    require(Path(__file__).resolve(strict=True) == root / "private" / DRIVER,
            "Native driver was not imported from the captured private source")
    from airfoilfoam.provenance import application_source_sha256

    imported = {}
    for name, module in tuple(sys.modules.items()):
        if name == "airfoilfoam" or name.startswith("airfoilfoam."):
            path = Path(module.__file__).resolve(strict=True)
            require(path.is_relative_to(root / "app/src"), "Imported application escaped the captured source")
            relative_name = path.relative_to(root / "app").as_posix()
            require(record(path) == source["files"].get(relative_name), "Imported application source differs")
            imported[name] = relative_name
    require({"airfoilfoam.postprocess.diagnostic_times", "airfoilfoam.postprocess.diagnostic_media",
             "airfoilfoam.postprocess.images", "airfoilfoam.provenance"}.issubset(imported),
            "Required diagnostic application modules were not imported")
    require(application_source_sha256(root / "app") == source["sha256"], "Application provenance algorithm differs")
    return imported


def file_tree(root):
    root = plain(root)
    result = {}
    for path in sorted(root.rglob("*")):
        require(not path.is_symlink(), "Symlink in captured evidence")
        if path.is_dir():
            continue
        require(stat.S_ISREG(path.lstat().st_mode), "Special file in captured evidence")
        result[relative(path.relative_to(root).as_posix())] = record(path)
    return result


def manifest_members(raw):
    require({"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()} == PINS["manifest"],
            "Original manifest byte identity differs")
    document = strict_json(raw)
    require(document["schemaVersion"] == 2 and document["engine"] == EXPECTED_ARCHIVE_ENGINE,
            "Manifest is not the pinned OpenCFD 2606 evidence contract")
    excludes = document.get("bundleExcludes", [])
    require(isinstance(excludes, list) and all(isinstance(item, str) for item in excludes)
            and len(excludes) == len(set(excludes)), "Invalid bundle exclusions")
    require(excludes == ["frames"], "Original bundle exclusions differ")
    require(all("/" not in relative(item) for item in excludes)
            and not set(excludes).intersection({"openfoam", "time_directories", "evidence_manifest.json"}),
            "Raw evidence was excluded")
    require(isinstance(document["files"], list) and document["files"], "Manifest has no files")
    declared, bundled = {}, {}
    for row in document["files"]:
        name, size, sha = relative(row["path"]), row["byteSize"], row["sha256"]
        require(name != "evidence_manifest.json" and name not in declared
                and type(size) is int and size >= 0 and isinstance(sha, str)
                and re.fullmatch(r"[0-9a-f]{64}", sha), "Invalid/repeated manifest file")
        declared[name] = {"bytes": size, "sha256": sha}
        if name.split("/", 1)[0] not in excludes:
            bundled[name] = declared[name]
    require(len(bundled) + 1 == PINS["archive_file_count"], "Original bundled file inventory differs")
    return bundled


def time_fields(members, supported):
    names = {PurePosixPath(name).parts[1] for name in members
             if name.startswith("time_directories/") and len(PurePosixPath(name).parts) >= 3}
    require(all(re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", name) for name in names),
            "Invalid saved time identity")
    require({name for name in names if Decimal(name) > 0} == set(TIMES),
            "Archive does not contain exactly the two original positive times")
    by_time = {}
    for time_name in TIMES:
        prefix = f"time_directories/{time_name}/"
        by_time[time_name] = {name[len(prefix):] for name in members
                              if name.startswith(prefix) and "/" not in name[len(prefix):]}
    require(all(set(REQUIRED_FIELDS) <= fields and fields <= set(supported) | {"phi"}
                for fields in by_time.values()),
            "Missing required contour data or unsupported saved volume fields; no subset fallback is allowed")
    require("yPlus" not in by_time[TIMES[0]] and "yPlus" in by_time[TIMES[1]],
            "Pinned archive no longer exercises the real later-only optional yPlus field")
    fields = REQUIRED_FIELDS + tuple(sorted(set.union(*by_time.values()) - set(REQUIRED_FIELDS) - {"phi"}))
    # phi is a stored surface field. Keep/authenticate it, never substitute a volume field.
    return fields, {
        time_name: {name: members[f"time_directories/{time_name}/{name}"] for name in sorted(by_time[time_name])}
        for time_name in TIMES
    }


def materialize(archive, operator):
    import zstandard

    require(record(plain(archive)) == PINS["archive"], "Original compressed zstd identity differs")
    original = operator / "evidence.tar.zst"
    with archive.open("rb") as source, original.open("xb") as target:
        shutil.copyfileobj(source, target, 1024 * 1024)
    require(record(original) == PINS["archive"], "Verbatim compressed archive copy differs")
    raw_tar = operator / "evidence.tar"
    count, digest = 0, hashlib.sha256()
    with original.open("rb") as source, raw_tar.open("xb") as target:
        with zstandard.ZstdDecompressor().stream_reader(source, read_across_frames=True) as decoded:
            while block := decoded.read(1024 * 1024):
                count += len(block)
                require(count <= PINS["tar"]["bytes"], "Decoded tar exceeds its exact original length")
                digest.update(block)
                target.write(block)
    require({"bytes": count, "sha256": digest.hexdigest()} == PINS["tar"],
            "Full decoded raw tar identity differs")
    evidence = operator / "evidence"
    evidence.mkdir(mode=0o700)
    with tarfile.open(raw_tar, mode="r:") as bundle:
        files, directories, seen = {}, set(), set()
        for member in bundle.getmembers():
            name = relative(member.name.removesuffix("/") if member.isdir() else member.name)
            require(name not in seen and not member.issym() and not member.islnk()
                    and not member.sparse and not any("sparse" in key.lower() for key in member.pax_headers),
                    "Duplicate, linked, or sparse tar member")
            seen.add(name)
            if member.isdir():
                directories.add(name)
            else:
                require(member.isfile() and member.size >= 0, "Special tar member refused")
                files[name] = member
        require(len(files) == PINS["archive_file_count"] and "evidence_manifest.json" in files,
                "Exact archive file count/manifest differs")
        require(files["evidence_manifest.json"].size == PINS["manifest"]["bytes"], "Manifest tar size differs")
        with bundle.extractfile(files["evidence_manifest.json"]) as stream:
            raw_manifest = stream.read()
        members = manifest_members(raw_manifest)
        expected = {**members, "evidence_manifest.json": PINS["manifest"]}
        require(set(files) == set(expected), "Tar members do not equal the complete bundled manifest")
        parents = {parent.as_posix() for name in files for parent in PurePosixPath(name).parents
                   if parent.as_posix() != "."}
        require(directories.issubset(parents), "Unmanifested archive directory")
        # Never use extract/extractall or copy permissions/ownership/executability from tar metadata.
        for name, member in files.items():
            require(member.size == expected[name]["bytes"], "Manifest/tar member size differs")
            destination = evidence / name
            destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with bundle.extractfile(member) as source, destination.open("xb") as target:
                shutil.copyfileobj(source, target, 1024 * 1024)
            require(record(destination) == expected[name], "Bundled member checksum/size differs")
    require(file_tree(evidence) == expected and record(raw_tar) == PINS["tar"]
            and record(archive) == PINS["archive"], "Full archive/materialization changed")
    return evidence, members


def native_utility(output):
    installation = Path("/usr/lib/openfoam/openfoam2606").resolve(strict=True)
    executable = Path(shutil.which("foamToVTK") or "/missing-foamToVTK").resolve(strict=True)
    with executable.open("rb") as stream:
        magic = stream.read(4)
    require(executable.is_relative_to(installation) and executable.name == "foamToVTK"
            and magic == b"\x7fELF", "Installed native foamToVTK ELF is unavailable")
    package_version = subprocess.check_output(
        ["/usr/bin/dpkg-query", "-W", "-f=${Version}", "openfoam2606"], text=True,
        env={"PATH": os.defpath, "LC_ALL": "C"}, timeout=15,
    ).strip()
    architecture = subprocess.check_output(
        ["/usr/bin/dpkg", "--print-architecture"], text=True,
        env={"PATH": os.defpath, "LC_ALL": "C"}, timeout=15,
    ).strip()
    package_sha = Path("/etc/airfoilfoam-engine-package-sha256").read_text().strip()
    require(package_version == "2606.0~rc2-1" and package_sha == PACKAGE_HASHES.get(architecture),
            "Installed OpenCFD package pin differs from the worker recipe")
    # The worker compares this installed ELF against the member extracted from
    # its digest-verified .deb before retaining this path-bound SHA-256 proof.
    # Debian's optional md5sums metadata is not present in the stock base image.
    binary = record(executable)
    proof = plain(NATIVE_UTILITY_PROOF).read_bytes()
    retained_proof = output / "native-utility.sha256"
    with retained_proof.open("xb") as stream:
        stream.write(proof)
    require(proof == f"{binary['sha256']}  {executable.as_posix()}\n".encode("utf-8"),
            "foamToVTK differs from its SHA-256-pinned package member or path")
    environment = {"WM_PROJECT": "OpenFOAM", "WM_PROJECT_VERSION": "v2606",
                   "WM_OPTIONS": executable.parent.parent.name, "WM_PROJECT_DIR": str(installation),
                   "FOAM_ETC": str(installation / "etc"), "FOAM_APPBIN": str(executable.parent),
                   "FOAM_LIBBIN": str(executable.parent.parent / "lib")}
    libraries = []
    for name in os.environ.get("LD_LIBRARY_PATH", "").split(":"):
        if not name or not Path(name).is_absolute() or not Path(name).is_dir():
            continue
        path = Path(name).resolve(strict=True)
        if path.is_relative_to(installation) and str(path) not in libraries:
            libraries.append(str(path))
    require(libraries, "No installed native OpenCFD library paths")
    environment["LD_LIBRARY_PATH"] = ":".join(libraries)
    return executable, environment, {"path": str(executable), **binary,
                                     "package_version": package_version, "architecture": architecture,
                                     "package_sha256": package_sha, "installed_member_sha256": binary["sha256"],
                                     "installed_member_proof": record(retained_proof)}


def native_time(text):
    require(isinstance(text, str) and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", text),
            "Invalid native physical-time spelling")
    value = float(text)
    require(math.isfinite(value) and value > 0, "Invalid, zero, or non-finite native physical time")
    return value


def native_input(path):
    """Bind independent XML parsing and its digest to one stable regular-file read."""
    path = plain(path)

    def identity(value):
        return (value.st_dev, value.st_ino, value.st_mode, value.st_uid, value.st_gid,
                value.st_size, value.st_mtime_ns, value.st_ctime_ns)

    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode), "Native XML input is not a regular file")
        raw = stream.read()
        require(len(raw) == before.st_size
                and identity(before) == identity(os.fstat(stream.fileno())) == identity(path.lstat()),
                "Native XML bytes changed during independent read")
    return raw, {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def native_xml(raw, suffix):
    # Independent acceptance parsing: never use the application's time reader,
    # a filename index, or the requested times to reconstruct native metadata.
    require(raw.isascii() and b"\x00" not in raw and suffix in {".vtu", ".vtm"},
            "Native XML is not a supported plain ASCII document")
    prolog = re.match(rb"\A(?:<\?xml version=(['\"])1\.0\1\?>)?[ \t\r\n]*", raw)
    body = raw[prolog.end():]
    evidence = {"header": None, "array": None}
    if body.startswith(b"<!--"):
        end = body.find(b"-->")
        comment = body[:end + 3] if end >= 0 else b""
        if suffix == ".vtu":
            header = re.fullmatch(
                rb"<!-- case='([A-Za-z0-9_.-]+)' region='region0' time='([0-9.eE+-]+)' index='([0-9]+)' -->",
                comment,
            )
            require(header is not None, "Unrecognized native frame header")
            evidence["header"] = {"kind": "exact", "time": header[2].decode("ascii"),
                                  "case": header[1].decode("ascii"), "region": "region0",
                                  "index": header[3].decode("ascii")}
        else:
            header = re.fullmatch(rb"<!-- time='([0-9.eE+-]+)' -->", comment)
            require(header is not None, "Unrecognized native collection header")
            evidence["header"] = {"kind": "display", "time": header[1].decode("ascii")}
        native_time(evidence["header"]["time"])
        body = body[end + 3:]
    require(b"<!" not in body and b"<?" not in body and b"&" not in raw,
            "Native XML contains an unexpected declaration/entity/comment")
    try:
        root = ET.fromstring(body)
    except ET.ParseError as error:
        raise RuntimeError("Malformed native XML") from error
    require(root.tag == "VTKFile" and root.get("type") == (
        "UnstructuredGrid" if suffix == ".vtu" else "vtkMultiBlockDataSet"
    ), "Unexpected native XML dataset type")
    arrays = [array for array in root.iter("DataArray") if array.get("Name") == "TimeValue"]
    allowed = root.findall("UnstructuredGrid/FieldData/DataArray" if suffix == ".vtu" else "FieldData/DataArray")
    require(len(arrays) <= 1 and all(array in allowed for array in arrays),
            "Native XML contains repeated or misplaced physical-time metadata")
    for array in arrays:
        tokens = (array.text or "").split()
        require(not list(array) and array.get("format", "ascii") == "ascii" and len(tokens) == 1
                and array.get("NumberOfComponents", "1") == array.get("NumberOfTuples", "1") == "1"
                and array.get("type") in {"Float32", "Float64"},
                "Unreadable, ambiguous, or unsupported XML physical time")
        native_time(tokens[0])
        evidence["array"] = {"type": array.get("type"), "time": tokens[0]}
    return root, evidence


def xml_proof(case, frames, fields_by_time, *, times=TIMES):
    vtk = plain(case / "VTK")
    expected = {value: native_time(value) for value in times}
    require(expected and len(expected) == len(times) == len(set(expected.values()))
            and isinstance(frames, list) and len(frames) == len(times)
            and [frame["sourceTime"] for frame in frames] == list(times),
            "Missing, repeated, or indistinguishable exact frame identities")
    inventory, roots, native_times, series = {}, {}, {}, []
    for path in sorted(vtk.rglob("*")):
        require(not path.is_symlink(), "Linked native XML output")
        if path.is_dir():
            continue
        require(stat.S_ISREG(path.lstat().st_mode) and path.suffix in {".vtu", ".vtm", ".series"},
                "Unexpected native output artifact")
        name = relative(path.relative_to(case).as_posix())
        raw, inventory[name] = native_input(path)
        # The digest, time metadata, and field checks all describe this read.
        if path.suffix == ".series":
            document = strict_json(raw, parse_float=Decimal)
            require(isinstance(document, dict) and isinstance(document.get("files"), list),
                    "Invalid native series map")
            seen, seen_times = set(), set()
            for row in document["files"]:
                require(isinstance(row, dict) and set(row) == {"name", "time"}
                        and type(row["time"]) in {int, Decimal}, "Invalid native series entry")
                reference = relative(row["name"])
                text = str(row["time"])
                value = native_time(text)
                require(reference not in seen and value not in seen_times and value in expected.values()
                        and (vtk / reference).is_file(), "Invalid, duplicate, or zero/unrequested native series frame")
                seen.add(reference)
                seen_times.add(value)
                series.append({"path": name, "reference": reference, "time": text})
        else:
            roots[name], native_times[name] = native_xml(raw, path.suffix)
    require({name for name in roots if name.endswith(".vtu")} == {frame["path"] for frame in frames},
            "Native XML has omitted or extra VTU frames")
    proof, used_collections, used_series, frame_paths = [], set(), set(), set()
    for frame in frames:
        require(isinstance(frame, dict)
                and set(frame) == {"path", "sourceTime", "actualTime", "byteSize", "sha256", "fields"}
                and type(frame["actualTime"]) in {int, float} and math.isfinite(frame["actualTime"])
                and type(frame["byteSize"]) is int and frame["byteSize"] > 0
                and isinstance(frame["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", frame["sha256"]),
                "Forged or malformed native frame metadata")
        fields = fields_by_time[frame["sourceTime"]]
        require(frame["fields"] == list(fields), "Frame fields differ from that exact saved time")
        name = relative(frame["path"])
        require(name not in frame_paths, "Repeated native frame path")
        frame_paths.add(name)
        path, root = case / name, roots[name]
        require(inventory[name] == {"bytes": frame["byteSize"], "sha256": frame["sha256"]},
                "Frame bytes differ from successful conversion metadata")
        pieces = root.findall("UnstructuredGrid/Piece")
        require(len(root.findall("UnstructuredGrid")) == 1 and len(pieces) == 1
                and pieces == list(root.iter("Piece")), "Native XML has missing or spliced mesh pieces")
        piece = pieces[0]
        points, cells = int(piece.get("NumberOfPoints", "0")), int(piece.get("NumberOfCells", "0"))
        require(points > 0 and cells > 0, "Native XML has no real mesh")
        coordinates = piece.findall("Points/DataArray")
        require(len(piece.findall("Points")) == 1 and len(coordinates) == 1
                and len(piece.find("Points")) == 1, "Native XML has missing or repeated coordinates")
        array = coordinates[0]
        require(not list(array) and array.get("format", "ascii") == "ascii"
                and array.get("type") in {"Float32", "Float64"}
                and int(array.get("NumberOfComponents", "1")) == 3
                and int(array.get("NumberOfTuples", str(points))) == points,
                "Native XML coordinate encoding/component count differs")
        values = (array.text or "").split()
        require(len(values) == points * 3 and all(math.isfinite(float(value)) for value in values),
                "Native XML has missing or non-finite coordinates")
        topology = piece.findall("Cells/DataArray")
        require(len(piece.findall("Cells")) == 1 and len(piece.find("Cells")) == len(topology) == 3
                and {array.get("Name") for array in topology} == {"connectivity", "offsets", "types"},
                "Native XML has missing, repeated, or unsupported cell arrays")
        topology_values = {}
        for array in topology:
            tokens = (array.text or "").split()
            require(not list(array) and array.get("format", "ascii") == "ascii"
                    and array.get("type") in {"Int32", "Int64", "UInt8", "UInt32", "UInt64"}
                    and int(array.get("NumberOfComponents", "1")) == 1 and bool(tokens)
                    and all(re.fullmatch(r"[+-]?[0-9]+", value) for value in tokens),
                    "Native XML cell array encoding differs")
            topology_values[array.get("Name")] = list(map(int, tokens))
        connectivity, offsets, types = (topology_values[name] for name in ("connectivity", "offsets", "types"))
        require(len(offsets) == len(types) == cells and offsets[-1] == len(connectivity)
                and all(left < right for left, right in zip([0, *offsets[:-1]], offsets))
                and all(0 <= value < points for value in connectivity), "Native XML cell connectivity differs")
        for association, count in (("PointData", points), ("CellData", cells)):
            arrays = piece.findall(f"{association}/DataArray")
            require(len(piece.findall(association)) == 1 and len(arrays) == len(fields)
                    and {array.get("Name") for array in arrays} == set(fields),
                    "Native XML field IDs differ from the complete saved volume-field request")
            for array in arrays:
                width = 3 if array.get("Name") in {"U", "vorticity"} else 1
                require(not list(array) and array.get("format", "ascii") == "ascii"
                        and array.get("type") in {"Float32", "Float64"}
                        and int(array.get("NumberOfComponents", "1")) == width
                        and int(array.get("NumberOfTuples", str(count))) == count,
                        "Native XML field encoding/component count differs")
                values = (array.text or "").split()
                require(len(values) == count * width and all(math.isfinite(float(value)) for value in values),
                        "Native XML has missing, spliced, or non-finite field values")
        key = path.stem if path.parent == vtk else path.parent.name
        reference = path.relative_to(vtk).as_posix()
        names, documents = {reference}, [name]
        collection = f"VTK/{key}.vtm"
        if collection in roots:
            datasets = roots[collection].findall("vtkMultiBlockDataSet/DataSet")
            require(len(roots[collection].findall("vtkMultiBlockDataSet")) == 1
                    and len(datasets) == 1 and datasets == list(roots[collection].iter("DataSet"))
                    and datasets[0].get("name") == "internal"
                    and relative(datasets[0].get("file")) == reference
                    and collection not in used_collections, "VTM references a different, repeated, or spliced frame")
            used_collections.add(collection)
            documents.append(collection)
            names.add(f"{key}.vtm")
        exact, rounded, display = [], [], []
        for candidate in documents:
            header, array = native_times[candidate]["header"], native_times[candidate]["array"]
            if header is not None:
                require(header["kind"] != "exact" or header["case"] == case.name,
                        "Native frame header names a different conversion case")
                (exact if header["kind"] == "exact" else display).append(
                    {"path": candidate, "source": "header", "time": header["time"]})
            if array is not None:
                (exact if array["type"] == "Float64" else rounded).append(
                    {"path": candidate, "source": array["type"], "time": array["time"]})
        for index, row in enumerate(series):
            if row["reference"] in names:
                require(index not in used_series, "Native series row identifies more than one frame")
                used_series.add(index)
                exact.append({**row, "source": "series"})
        source_time = frame["sourceTime"]
        actual = expected[source_time]
        # Float64/series writers may spell the same binary64 time differently;
        # the case header retains the full original directory-time spelling.
        require(exact and all(native_time(row["time"]) == actual for row in exact)
                and all(row["source"] != "header" or Decimal(row["time"]) == Decimal(source_time) for row in exact)
                and frame["actualTime"] == actual, "XML time does not equal the exact saved time")
        # Rounded arrays are corroboration only. Even colliding Float32 values
        # cannot establish identity or select a nearby requested timestamp.
        if rounded:
            try:
                stored = struct.unpack("!f", struct.pack("!f", actual))[0]
            except (OverflowError, struct.error) as error:
                raise RuntimeError("Exact native time cannot be represented as Float32") from error
            require(math.isfinite(stored) and stored > 0, "Invalid native Float32 time")
            representations = {stored, float(format(stored, ".6g"))}
            require(all(native_time(row["time"]) in representations for row in rounded),
                    "Native Float32 time contradicts the exact saved time")
        require(all(native_time(row["time"]) == float(format(actual, ".6g")) for row in display),
                "Native collection display time contradicts the exact saved time")
        proof.append({"path": name, "source_time": source_time, "xml_times": [native_time(row["time"]) for row in exact],
                      "exact_time_evidence": exact, "float32_time_evidence": rounded, "display_time_evidence": display,
                      "native_headers": {candidate: native_times[candidate]["header"] for candidate in documents},
                      "fields": list(fields), "points": points, "cells": cells, **inventory[name]})
    require(used_collections == {name for name in roots if name.endswith(".vtm")}
            and used_series == set(range(len(series))), "Native output contains unbound VTM/series metadata")
    require([row["source_time"] for row in proof] == list(times), "Exact attempt-time coverage differs")
    require({f"VTK/{name}": pin for name, pin in file_tree(vtk).items()} == inventory,
            "Native XML bytes or inventory changed during independent validation")
    return {"files": inventory, "frames": proof}


def decoded_media(path, kind):
    if kind == "still":
        from PIL import Image

        with Image.open(path) as image:
            require(image.format == "PNG" and image.n_frames == 1, "Still is not a single PNG frame")
            image.verify()
        with Image.open(path) as image:
            image.load()
            return {"format": image.format, "width": image.width, "height": image.height, "frameCount": image.n_frames}
    ffprobe = shutil.which("ffprobe")
    require(ffprobe is not None, "Native MP4 decoder is unavailable")
    result = subprocess.run(
        [ffprobe, "-v", "error", "-protocol_whitelist", "file", "-count_frames", "-show_entries",
         "stream=codec_type,codec_name,width,height,nb_read_frames,avg_frame_rate:format=format_name,duration",
         "-of", "json", str(path)], capture_output=True, text=True, timeout=120, check=False,
    )
    require(result.returncode == 0 and not result.stderr.strip(),
            f"Diagnostic MP4 decoder failed: {result.stderr[:2000]}")
    return strict_json(result.stdout)


def conversion_proof(case, metadata_pin, members, utility, fields, raw_fields, *, times=TIMES):
    metadata = strict_json((case / "diagnostic_conversion.json").read_bytes())
    optional_fields = tuple(name for name in fields if name not in REQUIRED_FIELDS)
    fields_by_time = {time: tuple(name for name in fields if name in raw_fields[time]) for time in times}
    require(not (case / ".diagnostic-incomplete").exists()
            and record(case / "diagnostic_conversion.json") == metadata_pin
            and metadata["schemaVersion"] == 1 and metadata["kind"] == "recorded-time-diagnostic-conversion"
            and metadata["scientificAcceptance"] == "not_assessed" and metadata["engine"] == EXPECTED_ENGINE
            and metadata["archiveSha256"] == PINS["archive"]["sha256"]
            and metadata["manifestSha256"] == PINS["manifest"]["sha256"]
            and metadata["nativeExecutableSha256"] == utility["sha256"]
            and metadata["fields"] == list(fields) and metadata["requiredFields"] == list(REQUIRED_FIELDS)
            and metadata["optionalFields"] == list(optional_fields),
            "Conversion metadata lacks its exact source/native identity or required/optional selection")
    copied = {}
    for row in metadata["sourceMembers"]:
        name = relative(row["path"])
        require(name not in copied and name in members, "Unexpected/repeated conversion source member")
        copied[name] = {"bytes": row["byteSize"], "sha256": row["sha256"]}
        require(copied[name] == members[name], "Conversion source member hash/size differs")
    required = {f"openfoam/constant/polyMesh/{name}" for name in ("points", "faces", "owner", "neighbour", "boundary")}
    required |= {f"time_directories/{time}/{field}" for time in times for field in fields_by_time[time]}
    expected_used = required | {name for name in members if name == "openfoam/constant/aerodynamicReference.json"
                               or name in {f"time_directories/{value}/uniform/time" for value in times}}
    require(set(copied) == expected_used, "Selected raw time/field/mesh provenance differs")
    preserved = {}
    for name in sorted(expected_used):
        if name.endswith("/uniform/time"):
            continue  # Validated source metadata; never transplant archived runtime configuration.
        destination = name.removeprefix("openfoam/").removeprefix("time_directories/")
        require(record(plain(case / destination)) == members[name],
                "Converted case changed an original mesh/reference/time/field byte")
        preserved[destination] = members[name]
    xml = xml_proof(case, metadata["frames"], fields_by_time, times=times)
    return metadata, {"unchanged_converted_inputs": preserved, "xml": xml}


def media_proof(directory, manifest_pin, reference, metadata, metadata_pin, utility, *, decoded=None, times=TIMES):
    directory = plain(directory)
    require(not (directory / ".diagnostic-media-incomplete").exists(), "Diagnostic media is incomplete")
    manifest_path = directory / "diagnostic_media.json"
    require(record(manifest_path) == manifest_pin, "Diagnostic media manifest bytes changed")
    manifest = strict_json(manifest_path.read_bytes())
    physical = physical_reference(reference)
    semantic_sha = hashlib.sha256(serialized(physical)).hexdigest()
    require(manifest["schemaVersion"] == 1 and manifest["kind"] == "recorded-time-diagnostic-media"
            and manifest["scientificAcceptance"] == "not_assessed" and manifest["temporalStatistic"] == "none"
            and manifest["attemptId"] == PINS["source"]["attempt_id"]
            and manifest["provenanceSignature"] == reference["provenance_signature"]
            and manifest["conversionMetadataSha256"] == metadata_pin["sha256"]
            and manifest["archiveSha256"] == PINS["archive"]["sha256"]
            and manifest["sourceManifestSha256"] == PINS["manifest"]["sha256"]
            and manifest["nativeExecutableSha256"] == utility["sha256"]
            and manifest["reference"] == {key: value for key, value in physical.items() if key != "airfoilContourUnit"}
            and manifest["referenceSha256"] == semantic_sha
            and manifest["geometrySha256"] == hashlib.sha256(serialized(physical["airfoilContourUnit"])).hexdigest()
            and manifest["initialOwner"] == {key: EXPECTED_STARTUP[key] for key in ("uid", "gid")},
            "Media lost its exact original-attempt, geometry, conversion, or diagnostic provenance")
    require(type(manifest["frameCount"]) is int and manifest["frameCount"] == len(times)
            and manifest["frames"] == metadata["frames"]
            and [frame["sourceTime"] for frame in manifest["frames"]] == list(times)
            and manifest["playback"] == {
                "fps": 0.5, "secondsPerFrame": 2.0, "timing": "uniform_hold_with_exact_source_time_captions",
                "repeatedFrames": False, "interpolatedFrames": False,
            }, "Diagnostic media omitted, invented, averaged, or resampled recorded times")
    native_fields = {name for frame in metadata["frames"] for name in frame["fields"]}
    available, missing = {}, {}
    for field, pair in MEDIA_FIELDS.items():
        available[field], missing[field] = [], []
        for frame in metadata["frames"]:
            source_fields, operation = pair
            if field == "vorticity" and "vorticity" in frame["fields"]:
                source_fields, operation = ("vorticity",), "recorded_vector_z"
            absent = sorted(set(source_fields) - set(frame["fields"]))
            time = {"sourceTime": frame["sourceTime"], "actualTime": frame["actualTime"]}
            if absent:
                missing[field].append({**time, "missingSourceFields": absent})
            else:
                available[field].append({**time, "sourceFields": list(source_fields), "valueOperation": operation})
    require(all(len(frames) == len(times) for frames in available.values()),
            "Every required diagnostic contour needs every selected original exact snapshot")
    unavailable = {field: {"missingSourceFields": sorted({name for row in missing[field]
                                                        for name in row["missingSourceFields"]}),
                           "frames": missing[field]}
                   for field, frames in available.items() if not frames}
    available = {field: frames for field, frames in available.items() if frames}
    used_fields = {name for frames in available.values() for frame in frames for name in frame["sourceFields"]}
    require(set(manifest["fields"]) == set(available) and manifest["unavailableFields"] == unavailable
            and manifest["nativeFieldsWithoutImageStyle"]
            == sorted(native_fields - used_fields),
            "Media does not conserve real field availability/dependencies")
    expected, decoder_proof = {"diagnostic_media.json": manifest_pin}, {}
    for field, frames in available.items():
        row = manifest["fields"][field]
        operations = {frame["valueOperation"] for frame in frames}
        keys = {"sourceFields", "still", "video", "valueOperation", "frames", "unavailableFrames"}
        if len(frames) == 1:
            keys.add("videoUnavailableReason")
            require(row["video"] is None and row["videoUnavailableReason"] == "fewer_than_two_distinct_recorded_times",
                    "One genuine saved state must remain a still, never a repeated-frame video")
        require(set(row) == keys
                and row["sourceFields"] == sorted({name for frame in frames for name in frame["sourceFields"]})
                and row["valueOperation"] == (next(iter(operations)) if len(operations) == 1 else "per_recorded_frame")
                and row["frames"] == frames and row["unavailableFrames"] == missing[field],
                "Rendered field operation differs from its stored native dependencies")
        artifacts = [("still", "png", "image/png", 1)]
        if len(frames) >= 2:
            artifacts.append(("video", "mp4", "video/mp4", len(frames)))
        for kind, suffix, mime, count in artifacts:
            artifact = row[kind]
            keys = {"path", "mimeType", "byteSize", "sha256", "frameCount"}
            require(isinstance(artifact, dict) and set(artifact) == keys | ({"sourceTime", "actualTime"} if kind == "still" else set())
                    and artifact["path"] == f"{field}.{suffix}" and artifact["mimeType"] == mime
                    and type(artifact["frameCount"]) is int and artifact["frameCount"] == count
                    and type(artifact["byteSize"]) is int and artifact["byteSize"] > 0
                    and isinstance(artifact["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", artifact["sha256"]),
                    "Invalid/repeated/unavailable diagnostic media artifact")
            if kind == "still":
                require(artifact["sourceTime"] == frames[-1]["sourceTime"] and artifact["actualTime"] == frames[-1]["actualTime"],
                        "PNG is not the latest original recorded state")
            path = plain(directory / relative(artifact["path"]))
            pin = {"bytes": artifact["byteSize"], "sha256": artifact["sha256"]}
            identity = path.lstat()
            require(record(path) == pin and path.name not in expected
                    and identity.st_uid == EXPECTED_STARTUP["uid"] and identity.st_gid == EXPECTED_STARTUP["gid"]
                    and stat.S_IMODE(identity.st_mode) == 0o600, "Media artifact bytes or exact ownership changed")
            expected[path.name] = pin
            proof = decoded_media(path, kind) if decoded is None else decoded[path.name]
            if kind == "still":
                require(set(proof) == {"format", "width", "height", "frameCount"} and proof["format"] == "PNG"
                        and proof["frameCount"] == 1 and type(proof["width"]) is int and proof["width"] > 0
                        and type(proof["height"]) is int and proof["height"] > 0, "PNG cannot be fully decoded")
            else:
                require(isinstance(proof["streams"], list) and len(proof["streams"]) == 1,
                        "MP4 does not contain exactly one stream")
                stream, container = proof["streams"][0], proof["format"]
                require(stream["codec_type"] == "video" and stream["codec_name"] == "h264"
                        and int(stream["nb_read_frames"]) == len(frames)
                        and int(stream["width"]) > 0 and int(stream["height"]) > 0
                        and "mp4" in container["format_name"].split(","), "MP4 does not contain every genuine decoded H.264 frame")
                numerator, denominator = map(int, stream["avg_frame_rate"].split("/"))
                duration = float(container["duration"])
                require(math.isclose(numerator / denominator, 0.5, rel_tol=1e-6)
                        and math.isfinite(duration) and math.isclose(duration, 2.0 * len(frames), rel_tol=1e-6, abs_tol=0.001),
                        "MP4 playback does not hold each exact saved state for two seconds")
            decoder_proof[path.name] = proof
    require(file_tree(directory) == expected and (decoded is None or set(decoded) == set(decoder_proof)),
            "Diagnostic media contains omitted/extra/changed artifacts or decoder proofs")
    return {"files": expected, "decoded": decoder_proof, "reference_sha256": semantic_sha}


def pinned_input_rejections(converted, metadata_sha256):
    from dataclasses import replace
    from airfoilfoam.postprocess.diagnostic_media import DiagnosticMediaError, _conversion_inputs
    from airfoilfoam.postprocess.diagnostic_times import DiagnosticConversionError, _field, _mesh, _read

    rejected = []

    def refuse(label, candidate):
        try:
            _conversion_inputs(candidate, metadata_sha256)
        except DiagnosticMediaError:
            rejected.append(label)
            return
        raise RuntimeError(f"Changed diagnostic input was accepted: {label}")

    for index, frame in enumerate(converted.frames):
        for field in REQUIRED_FIELDS:
            frames = list(converted.frames)
            frames[index] = replace(frame, fields=tuple(name for name in frame.fields if name != field))
            refuse(f"missing_required_{index}_{field}", replace(converted, frames=tuple(frames)))
    frames = list(converted.frames)
    frames[-1] = replace(frames[-1], fields=tuple(name for name in frames[-1].fields if name != "yPlus"))
    refuse("omitted_present_optional", replace(converted, frames=tuple(frames)))
    refuse("optional_does_not_make_missing_required_valid", replace(
        converted, required_fields=converted.required_fields + ("yPlus",),
        optional_fields=tuple(name for name in converted.optional_fields if name != "yPlus"),
    ))
    member_name = f"time_directories/{TIMES[-1]}/yPlus"
    require(any(member.path == member_name for member in converted.source_members), "Missing real optional source pin")
    refuse("changed_optional_source_pin", replace(
        converted, source_members=tuple(replace(member, sha256="0" * 64) if member.path == member_name else member
                                        for member in converted.source_members),
    ))
    # Poison only an in-memory copy; never change the pinned evidence or converted files.
    cells, patches = _mesh(lambda name: _read(converted.case_dir / name.removeprefix("openfoam/")))
    raw = _read(converted.case_dir / TIMES[-1] / "yPlus")
    member = next(member for member in converted.source_members if member.path == member_name)
    require(len(raw) == member.byte_size and hashlib.sha256(raw).hexdigest() == member.sha256,
            "Optional field changed before its corruption refusal check")
    _field(raw, "yPlus", TIMES[-1], cells, patches)
    corrupt = re.sub(rb"\binternalField\b", b"internalField uniform nan; //", raw, count=1)
    require(corrupt != raw, "Optional corruption check did not change its in-memory input")
    try:
        _field(corrupt, "yPlus", TIMES[-1], cells, patches)
    except DiagnosticConversionError:
        rejected.append("corrupt_present_optional_field")
    else:
        raise RuntimeError("Corrupt present optional data was accepted")
    return rejected


def single_still_contract(operator, evidence, fields, raw_fields, members, executable, environment,
                          utility, reference, render_reference, reference_sha):
    from unittest.mock import patch
    from airfoilfoam.postprocess.diagnostic_times import convert_diagnostic_times
    from airfoilfoam.postprocess.diagnostic_media import render_diagnostic_media

    times = (TIMES[0],)
    converted = convert_diagnostic_times(
        operator_root=operator, evidence_dir=evidence, output_dir=operator / "single-converted",
        archive_sha256=PINS["archive"]["sha256"], manifest_sha256=PINS["manifest"]["sha256"],
        times=times, fields=REQUIRED_FIELDS, optional_fields=tuple(name for name in fields if name not in REQUIRED_FIELDS),
        foam_to_vtk=executable, foam_to_vtk_sha256=utility["sha256"],
        native_environment=environment, timeout_seconds=900,
    )
    pin = record(converted.metadata_path)
    metadata, proof = conversion_proof(converted.case_dir, pin, members, utility, fields, raw_fields, times=times)
    require("yPlus" in metadata["optionalFields"] and "yPlus" not in metadata["frames"][0]["fields"],
            "Single-state regression must exercise genuinely absent optional data")
    # Real saved data and real PNGs, with no encoder available and no video substitutes.
    with patch("airfoilfoam.postprocess.diagnostic_media.FFMpegWriter.isAvailable", return_value=False), \
         patch("airfoilfoam.postprocess.diagnostic_media.shutil.which", return_value=None):
        rendered = render_diagnostic_media(
            conversion=converted, conversion_metadata_sha256=pin["sha256"], reference=render_reference,
            reference_sha256=reference_sha, operator_root=operator, output_dir=operator / "single-media",
            provenance_signature=reference["provenance_signature"], attempt_id=reference["attempt_id"], playback_fps=0.5,
        )
    manifest_pin = record(rendered.manifest_path)
    require(manifest_pin["sha256"] == rendered.manifest_sha256
            and strict_json(rendered.manifest_path.read_bytes()) == rendered.manifest, "Single-state manifest differs")
    return {"conversion_metadata": pin, "conversion_proof": proof, "media_manifest": manifest_pin,
            "media_proof": media_proof(operator / "single-media", manifest_pin, reference, metadata, pin, utility, times=times),
            "encoder_unavailable_single_still": True}


def owned(current, *, live=True):
    require(current["path"] == str(CHECKOUT), "Wrong project-registered diagnostic checkout")
    root = plain(CHECKOUT / ROOT)
    owner = read(root / "input/owner.json")
    require(owner["check_owner"] == current and owner["pins"] == PINS, "Private diagnostic belongs to another run")
    source = read(root / "input/source.json")
    require(sources(root / "input/app") == source and source["sha256"] == owner["application_source_sha256"],
            "Captured integrated candidate changed")
    require({name: record(root / "input/private" / name) for name in owner["private_files"]}
            == owner["private_files"], "Captured driver/build/registration changed")
    _, captured = reference_input(root / "input/reference.json")
    require(captured == owner["captured_reference"]
            and reference_input(root / "receipt/reference.json") == reference_input(root / "input/reference.json"),
            "Captured/retained reference bytes/ownership changed")
    if live:
        require(sources(CHECKOUT) == source and {str(path): record(CHECKOUT / path) for path in PRIVATE_FILES}
                == owner["private_files"], "Live candidate differs from the captured integrated source")
        _, original = reference_input(CHECKOUT / REFERENCE)
        require(original == owner["fixture_reference"], "Original reference bytes/ownership changed")
    return root, owner


def prepare(current):
    require(current["path"] == str(CHECKOUT), "Wrong registered checkout")
    require(record(plain(CHECKOUT / FIXTURE)) == PINS["archive"], "Original private fixture identity differs")
    _, fixture_reference = reference_input(CHECKOUT / REFERENCE)
    root = plain(CHECKOUT / ROOT)
    require(not root.exists(), "Preserve existing private diagnostic artifacts; root already exists")
    require(coordinator("deployment.status", {"path": current["path"], "name": NAME}, absent=True) is None,
            "Existing deployment cannot be adopted")
    source = sources(CHECKOUT)
    require({"src/airfoilfoam/postprocess/diagnostic_times.py", "src/airfoilfoam/postprocess/diagnostic_media.py",
             "src/airfoilfoam/provenance.py"}.issubset(source["files"]), "Candidate converter/renderer/provenance is unavailable")
    owner = {"check_owner": current, "task": "p8ff8d81d39b43498", "pins": PINS,
             "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=CHECKOUT, text=True).strip(),
             "application_source_sha256": source["sha256"],
             "private_files": {str(path): record(CHECKOUT / path) for path in PRIVATE_FILES}}
    root.mkdir(mode=0o700, parents=True)
    for name in ("input/app", "input/private", "output", "receipt"):
        (root / name).mkdir(mode=0o700, parents=True)
    # This original-attempt file is deliberately captured separately from application sources.
    captured_reference = root / "input/reference.json"
    with (CHECKOUT / REFERENCE).open("rb") as original, captured_reference.open("xb") as captured:
        shutil.copyfileobj(original, captured)
    captured_reference.chmod(0o600)
    _, captured = reference_input(captured_reference)
    owner.update({"fixture_reference": fixture_reference, "captured_reference": captured})
    retained_reference = root / "receipt/reference.json"
    with captured_reference.open("rb") as original, retained_reference.open("xb") as retained:
        shutil.copyfileobj(original, retained)
    retained_reference.chmod(0o600)
    require(reference_input(retained_reference) == reference_input(captured_reference),
            "Retained reference bytes/ownership differ from the captured input")
    write(root / "input/owner.json", owner)
    write(root / "input/source.json", source)
    write(root / "receipt/owner.json", owner)
    write(root / "receipt/source.json", source)
    for base, manifest in (("app", source["files"]), ("private", owner["private_files"])):
        for name in manifest:
            destination = root / "input" / base / name
            destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            shutil.copyfile(CHECKOUT / name, destination)
    owned(current)


def native():
    root, output = Path("/input"), plain(Path("/output"))
    mask = os.umask(0o002)
    os.umask(mask)
    startup = {"uid": os.getuid(), "gid": os.getgid(), "python": sys.executable,
               "python_prefix": sys.prefix, "umask": f"{mask:04o}"}
    report = {"owner": None, "stage": "recorded-field-conversion-and-media", "phase": "startup", "pins": PINS,
              "native_startup": startup, "runtime": {key: os.environ.get(key) for key in
                  ("DC2_DEPLOYMENT", "DC2_COMPONENT", "DC2_GENERATION")},
              "conversion_verified": False, "media_verified": False, "scientific_acceptance": "not_assessed",
              "source_verified_after_execution": False,
              "solver_launched": False, "rendered": False, "application_writes": False, "errors": []}
    write(output / "report.json", report)
    try:
        owner = strict_json((root / "owner.json").read_bytes())
        source = strict_json((root / "source.json").read_bytes())
        report["owner"] = owner
        require(owner["pins"] == PINS and owner["check_owner"]["path"] == str(CHECKOUT)
                and startup == EXPECTED_STARTUP, "Native identity/startup differs")
        require(report["runtime"]["DC2_DEPLOYMENT"] and report["runtime"]["DC2_COMPONENT"] == "native"
                and report["runtime"]["DC2_GENERATION"] == "1", "Missing signed finite runtime identity")
        require(sources(root / "app") == source and source["sha256"] == owner["application_source_sha256"]
                and {name: record(root / "private" / name) for name in owner["private_files"]}
                == owner["private_files"], "Mounted candidate is not the captured integrated source")
        from airfoilfoam.models import ImageField
        from airfoilfoam.postprocess.diagnostic_times import DIAGNOSTIC_FIELD_IDS, convert_diagnostic_times
        from airfoilfoam.postprocess.diagnostic_media import (
            DiagnosticMediaReference, diagnostic_reference_sha256, render_diagnostic_media,
        )
        report["imported_application"] = application_proof(root, source, owner)
        require({field.value for field in ImageField} == set(MEDIA_FIELDS), "Diagnostic image-field coverage is incomplete")
        require(os.environ.get("WM_PROJECT_VERSION") == "v2606", "Wrong sourced native OpenCFD runtime version")
        report["phase"] = "reference"
        write(output / "report.json", report)
        reference, captured = reference_input(root / "reference.json")
        original_reference, original = reference_input(Path("/fixture/reference.json"))
        require(captured == owner["captured_reference"] and original == owner["fixture_reference"]
                and original_reference == reference, "Mounted original/captured reference identity or ownership differs")
        physical = physical_reference(reference)
        render_reference = DiagnosticMediaReference(
            airfoil_contour_unit=reference["airfoil_contour_unit"], chord=reference["chord"],
            freestream_speed=reference["freestream_speed"], setup_sha256=reference["setup_sha256"],
            coefficients=physical["reportedCoefficients"],
        )
        reference_sha = hashlib.sha256(serialized(physical)).hexdigest()
        require(diagnostic_reference_sha256(render_reference) == reference_sha, "Renderer reference differs from pinned input")
        report["reference"] = {"fixture": original, "captured": captured, "semantic_sha256": reference_sha,
                               "source": PINS["source"], "setup_sha256": reference["setup_sha256"],
                               "provenance_signature": reference["provenance_signature"], "aoa_deg": -4}
        operator = output / "operator"
        operator.mkdir(mode=0o700)
        report["phase"] = "archive-authentication"
        write(output / "report.json", report)
        evidence, members = materialize(Path("/fixture/evidence.tar.zst"), operator)
        archived = strict_json((evidence / "evidence_manifest.json").read_bytes())
        require(archived["chordM"] == reference["chord"] and archived["speedMps"] == reference["freestream_speed"]
                and archived["aoaDeg"] == reference["coefficients"]["aoa_deg"],
                "Pinned reference does not match the original archived physical condition")
        fields, raw_fields = time_fields(members, DIAGNOSTIC_FIELD_IDS)
        optional_fields = tuple(name for name in fields if name not in REQUIRED_FIELDS)
        fields_by_time = {time: tuple(name for name in fields if name in raw_fields[time]) for time in TIMES}
        report.update({"members": members, "fields": list(fields), "raw_time_fields": raw_fields,
                       "unconverted_fields": {"phi": "Stored surface field; no volume-field substitution"}
                           if "phi" in raw_fields[TIMES[0]] else {}})
        report["phase"] = "native-identity"
        write(output / "report.json", report)
        executable, environment, utility = native_utility(output)
        report.update({"native_utility": utility, "native_environment": environment})
        report["phase"] = "conversion"
        write(output / "report.json", report)
        converted = convert_diagnostic_times(
            operator_root=operator, evidence_dir=evidence, output_dir=operator / "converted",
            archive_sha256=PINS["archive"]["sha256"], manifest_sha256=PINS["manifest"]["sha256"],
            times=TIMES, fields=REQUIRED_FIELDS, optional_fields=optional_fields,
            foam_to_vtk=executable, foam_to_vtk_sha256=utility["sha256"],
            native_environment=environment, timeout_seconds=900,
        )
        metadata = strict_json(converted.metadata_path.read_bytes())
        report["xml"] = xml_proof(converted.case_dir, metadata["frames"], fields_by_time)
        report["conversion_metadata"] = record(converted.metadata_path)
        report["conversion_verified"] = True
        report["phase"] = "rendering"
        write(output / "report.json", report)
        rendered = render_diagnostic_media(
            conversion=converted, conversion_metadata_sha256=report["conversion_metadata"]["sha256"],
            reference=render_reference, reference_sha256=reference_sha, operator_root=operator,
            output_dir=operator / "media", provenance_signature=reference["provenance_signature"],
            attempt_id=reference["attempt_id"], playback_fps=0.5,
        )
        report["rendered"] = True
        report["phase"] = "verification"
        write(output / "report.json", report)
        require(rendered.manifest_path == operator / "media/diagnostic_media.json"
                and record(rendered.manifest_path)["sha256"] == rendered.manifest_sha256
                and strict_json(rendered.manifest_path.read_bytes()) == rendered.manifest,
                "Renderer returned a different or unauthenticated media manifest")
        report["media_manifest"] = record(rendered.manifest_path)
        report["media_proof"] = media_proof(operator / "media", report["media_manifest"], reference,
                                            metadata, report["conversion_metadata"], utility)
        report["phase"] = "optional-field-contracts"
        write(output / "report.json", report)
        report["rejected_changed_inputs"] = pinned_input_rejections(converted, report["conversion_metadata"]["sha256"])
        report["single_still"] = single_still_contract(
            operator, evidence, fields, raw_fields, members, executable, environment,
            utility, reference, render_reference, reference_sha,
        )
        require(file_tree(evidence) == {**members, "evidence_manifest.json": PINS["manifest"]}
                and record(operator / "evidence.tar") == PINS["tar"]
                and record(operator / "evidence.tar.zst") == PINS["archive"]
                and record(Path("/fixture/evidence.tar.zst")) == PINS["archive"]
                and record(executable) == {key: utility[key] for key in ("bytes", "sha256")}
                and record(NATIVE_UTILITY_PROOF) == utility["installed_member_proof"]
                and record(output / "native-utility.sha256") == utility["installed_member_proof"]
                and record(converted.metadata_path) == report["conversion_metadata"]
                and xml_proof(converted.case_dir, metadata["frames"], fields_by_time) == report["xml"],
                "Original archive/conversion/native utility changed during rendering")
        require(reference_input(root / "reference.json") == (reference, captured)
                and reference_input(Path("/fixture/reference.json")) == (reference, original),
                "Original/captured reference changed during conversion/rendering")
        imported_after = application_proof(root, source, owner)
        require(all(imported_after.get(name) == path for name, path in report["imported_application"].items()),
                "Imported application changed during conversion/rendering")
        report["imported_application_after_execution"] = imported_after
        report["source_verified_after_execution"] = True
        report["media_verified"] = True
        report["phase"] = "complete"
    except Exception as error:
        report["errors"].append(f"{type(error).__name__}: {error}")
        report["traceback"] = traceback.format_exc()
        raise
    finally:
        write(output / "report.json", report)
        print(json.dumps({"conversion_verified": report["conversion_verified"],
                          "media_verified": report["media_verified"],
                          "scientific_acceptance": "not_assessed", "errors": report["errors"]}), flush=True)


def verify(current):
    supported_fields = {"U", "p", "T", "rho", "k", "omega", "epsilon", "nut", "nuTilda", "alphat", "yPlus", "vorticity"}
    root, owner = owned(current)
    report = strict_json((root / "output/report.json").read_bytes())
    require(report["owner"] == owner and report["pins"] == PINS and report["conversion_verified"]
            and report["media_verified"] and report["rendered"] and report["source_verified_after_execution"]
            and not report["errors"] and report["stage"] == "recorded-field-conversion-and-media"
            and report["phase"] == "complete"
            and report["native_startup"] == EXPECTED_STARTUP and report["scientific_acceptance"] == "not_assessed"
            and not report["solver_launched"] and not report["application_writes"],
            "Native proof failed/incomplete or changed its private diagnostic scope")
    reference, captured_reference = reference_input(root / "input/reference.json")
    original_reference, fixture_reference = reference_input(CHECKOUT / REFERENCE)
    physical = physical_reference(reference)
    require(original_reference == reference and report["reference"] == {
        "fixture": fixture_reference, "captured": captured_reference,
        "semantic_sha256": hashlib.sha256(serialized(physical)).hexdigest(),
        "source": PINS["source"], "setup_sha256": reference["setup_sha256"],
        "provenance_signature": reference["provenance_signature"], "aoa_deg": -4,
    }, "Retained original-attempt reference proof changed")
    source = read(root / "input/source.json")
    imports = report["imported_application_after_execution"]
    require({"airfoilfoam.postprocess.diagnostic_times": "src/airfoilfoam/postprocess/diagnostic_times.py",
             "airfoilfoam.postprocess.diagnostic_media": "src/airfoilfoam/postprocess/diagnostic_media.py",
             "airfoilfoam.postprocess.images": "src/airfoilfoam/postprocess/images.py",
             "airfoilfoam.provenance": "src/airfoilfoam/provenance.py"}.items() <= imports.items()
            and all(name == "airfoilfoam" or name.startswith("airfoilfoam.") for name in imports)
            and all(path in source["files"] for path in imports.values())
            and report["imported_application"].items() <= imports.items(), "Native imported-source proof differs")
    operator = root / "output/operator"
    require(record(plain(CHECKOUT / FIXTURE)) == PINS["archive"]
            and record(operator / "evidence.tar.zst") == PINS["archive"]
            and record(operator / "evidence.tar") == PINS["tar"], "Retained original compressed/raw bytes differ")
    members = manifest_members((operator / "evidence/evidence_manifest.json").read_bytes())
    require(file_tree(operator / "evidence") == {**members, "evidence_manifest.json": PINS["manifest"]}
            and members == report["members"] and len(members) + 1 == PINS["archive_file_count"],
            "Every exact bundled member was not conserved")
    fields, raw_fields = time_fields(members, supported_fields)
    require(report["fields"] == list(fields) and report["raw_time_fields"] == raw_fields,
            "Time/field provenance differs from the complete authenticated manifest")
    case = operator / "converted"
    utility = report["native_utility"]
    require(utility["package_version"] == "2606.0~rc2-1"
            and utility["package_sha256"] == PACKAGE_HASHES.get(utility["architecture"])
            and re.fullmatch(r"[0-9a-f]{64}", utility["sha256"])
            and utility["installed_member_sha256"] == utility["sha256"]
            and type(utility["bytes"]) is int and utility["bytes"] > 0
            and PurePosixPath(utility["path"]).is_relative_to("/usr/lib/openfoam/openfoam2606")
            and relative(utility["path"].removeprefix("/")) == utility["path"].removeprefix("/")
            and PurePosixPath(utility["path"]).name == "foamToVTK", "Pinned native utility provenance differs")
    proof = plain(root / "output/native-utility.sha256")
    require(record(proof) == utility["installed_member_proof"]
            and proof.read_bytes() == f"{utility['sha256']}  {utility['path']}\n".encode("utf-8"),
            "Retained package-member SHA-256 proof differs from the native utility")
    metadata, converted_proof = conversion_proof(case, report["conversion_metadata"], members, utility, fields, raw_fields)
    require(converted_proof["xml"] == report["xml"], "Retained XML frame proof changed")
    require(media_proof(operator / "media", report["media_manifest"], reference, metadata,
                        report["conversion_metadata"], utility, decoded=report["media_proof"]["decoded"])
            == report["media_proof"], "Retained media manifest/artifact/decoder proof changed")
    require(report["rejected_changed_inputs"] == [
        *(f"missing_required_{index}_{field}" for index in range(len(TIMES)) for field in REQUIRED_FIELDS),
        "omitted_present_optional", "optional_does_not_make_missing_required_valid", "changed_optional_source_pin",
        "corrupt_present_optional_field",
    ], "Changed required/optional provenance rejection coverage is incomplete")
    single = report["single_still"]
    single_metadata, single_conversion_proof = conversion_proof(
        operator / "single-converted", single["conversion_metadata"], members, utility, fields, raw_fields, times=(TIMES[0],),
    )
    require(single["encoder_unavailable_single_still"] is True
            and single_conversion_proof == single["conversion_proof"]
            and media_proof(operator / "single-media", single["media_manifest"], reference, single_metadata,
                            single["conversion_metadata"], utility, decoded=single["media_proof"]["decoded"], times=(TIMES[0],))
            == single["media_proof"], "Single real still/absent optional/native source proof changed")
    state = coordinator("deployment.status", {"path": current["path"], "name": NAME})
    require(state["state"] == "completed" and report["runtime"] == {
        "DC2_DEPLOYMENT": state["deployment_id"], "DC2_COMPONENT": "native", "DC2_GENERATION": "1"},
        "Conversion/rendering did not finish in the exact signed private generation")
    write(root / "receipt/verification.json", {"owner": owner, "report": record(root / "output/report.json"),
          "output": file_tree(root / "output"),
          "two_recorded_times_verified": list(TIMES), "fields": list(fields),
          "unchanged_converted_inputs": converted_proof["unchanged_converted_inputs"],
          "reference": report["reference"], "media_manifest": report["media_manifest"],
          "native_utility": utility,
          "single_still": single, "rejected_changed_inputs": report["rejected_changed_inputs"],
          "media_artifacts": report["media_proof"]["files"], "latest_png_time": TIMES[-1],
          "video_frame_count": len(TIMES), "temporal_statistic": "none",
          "scientific_acceptance": "not_assessed", "no_application_publication": True})


def run(current):
    prepare(current)
    root, owner = owned(current)
    ref = {"path": current["path"], "name": NAME}
    phase = "preflight"
    try:
        preflight = coordinator("deployment.preflight", ref)
        write(root / "receipt/preflight.json", preflight)
        require(preflight["ready"] and not preflight["blockers"], "Private finite deployment preflight is blocked")
        write(root / "apply-intent.json", {"owner": owner, "expected_generation": 1})
        phase = "apply"
        state = coordinator("deployment.apply", ref, timeout=6600)
        write(root / "receipt/deployment.json", state)
        require(state["state"] == "completed", "Native recorded-field proof failed; preserve every output")
        phase = "verification"
        verify(current)
    except Exception as error:
        write(root / "receipt/host-error.json", {"owner": owner, "phase": phase,
              "error": f"{type(error).__name__}: {error}", "traceback": traceback.format_exc()})
        raise
    print('{"two_original_recorded_times_verified":true,"diagnostic_media_verified":true,"scientific_acceptance":"not_assessed"}', flush=True)


def collect(current, *, receipt_name="evidence"):
    root = plain(CHECKOUT / ROOT)
    if not (root / "input/owner.json").exists():
        print('{"diagnostic_evidence":"unavailable_before_capture"}', flush=True)
        return
    root, owner = owned(current, live=False)
    observation_errors = []
    native_report, native_pin, retained_report = None, None, None
    report_path = plain(root / "output/report.json")
    if report_path.exists():
        require(stat.S_ISREG(report_path.lstat().st_mode), "Native report is not a regular file")
        raw_report = report_path.read_bytes()
        native_pin = {"bytes": len(raw_report), "sha256": hashlib.sha256(raw_report).hexdigest()}
        destination = plain(root / "receipt" / f"{receipt_name}-native-report.json")
        if not destination.exists():
            with destination.open("xb") as target:
                target.write(raw_report)
        require(record(destination) == native_pin, "Previously retained native report differs; preserve that snapshot")
        retained_report = {"path": destination.name, **native_pin}
        try:
            native_report = strict_json(destination.read_bytes())
            require(isinstance(native_report, dict), "Native report is not an object")
        except Exception as error:
            native_report = None
            observation_errors.append(f"Native report: {type(error).__name__}: {error}")
    else:
        observation_errors.append("Native report unavailable; no native success is proven")
    try:
        state = coordinator("deployment.status", {"path": current["path"], "name": NAME}, absent=True)
    except Exception as error:
        state = None
        observation_errors.append(f"Runtime state: {type(error).__name__}: {error}")
    native_errors = native_report.get("errors") if native_report is not None else None
    # The artifact exporter needs its declared directory even when no media was
    # produced. Create only an empty directory after failure/termination, never
    # while the renderer may still be about to reserve its new output tree.
    media = plain(root / "output/operator/media")
    if not media.exists() and (
        not (root / "apply-intent.json").exists() or native_errors
        or (state is not None and state["state"] in {"completed", "failed", "stopped"})
    ):
        media.mkdir(mode=0o700, parents=True)
    verified = False
    verification_pin = None
    verified_output = None
    verification = root / "receipt/verification.json"
    if verification.exists():
        try:
            verification_pin = record(verification)
            proof = strict_json(verification.read_bytes())
            verified_output = proof["output"]
            verified = (proof["owner"] == owner and proof["report"] == native_pin
                        and native_report is not None and native_report.get("owner") == owner
                        and native_report.get("phase") == "complete" and native_errors == [])
        except Exception as error:
            observation_errors.append(f"Host verification: {type(error).__name__}: {error}")
        if not verified:
            observation_errors.append("Retained verification does not match the current native report")
    retained_utility = None
    utility_proof = plain(root / "output/native-utility.sha256")
    if utility_proof.exists():
        utility_pin = record(utility_proof)
        destination = plain(root / "receipt" / f"{receipt_name}-native-utility.sha256")
        if not destination.exists():
            with utility_proof.open("rb") as source, destination.open("xb") as target:
                shutil.copyfileobj(source, target)
        require(record(destination) == utility_pin and record(utility_proof) == utility_pin,
                "Native package-member proof changed during retention")
        retained_utility = {"path": destination.name, **utility_pin}
    try:
        output = file_tree(root / "output")
    except Exception as error:
        output = None
        observation_errors.append(f"Output inventory: {type(error).__name__}: {error}")
    if output is None or output.get("report.json") != native_pin:
        verified = False
        observation_errors.append("Output changed or could not be inventoried; retain final bytes after stopping")
    elif verified and output != verified_output:
        verified = False
        observation_errors.append("Output differs from the exact successfully verified inventory")
    evidence = {"owner": owner, "output": output, "native_report": retained_report,
                "native_utility_proof": retained_utility, "host_verification": verification_pin,
                "native_phase": native_report.get("phase") if native_report is not None else None,
                "native_errors": native_errors, "runtime_state": state, "observation_errors": observation_errors,
                "conversion_verified": verified, "media_verified": verified}
    write(root / "receipt" / f"{receipt_name}.json", evidence)
    print('{"available_private_diagnostic_bytes_captured":true}', flush=True)
    return evidence


def cleanup(current):
    root = plain(CHECKOUT / ROOT)
    if not (root / "apply-intent.json").exists():
        print('{"cleanup":"no_runtime_requested"}', flush=True)
        return
    root, owner = owned(current, live=False)
    require(read(root / "apply-intent.json") == {"owner": owner, "expected_generation": 1}, "Apply intent differs")
    retention = root / "receipt/evidence.json"
    retained = read(retention) if retention.exists() else None
    require(retained is None or retained["owner"] == owner, "Private output evidence belongs to another run")
    ref = {"path": current["path"], "name": NAME}
    state = coordinator("deployment.status", ref, absent=True)
    if state is None:
        final = collect(current, receipt_name="cleanup-evidence")
        require(final["output"] is not None, "Final diagnostic evidence could not be inventoried")
        write(root / "receipt/cleanup.json", {"verified_absent": True, "evidence_retained": True,
              "final_evidence": "cleanup-evidence.json"})
        return
    components = state["components"]
    require(state["name"] == NAME and not state["public"] and not state.get("route_port")
            and state["source"] == "worktree" and not state["observed_only"]
            and state.get("previous_generation") is None and len(components) == 1
            and components[0]["name"] == "native" and components[0]["type"] == "compose" and components[0]["owned"]
            and (state.get("current_generation") or components[0].get("generation")) == 1,
            "Refuse cleanup of an unexpected or unsigned runtime")
    applied = root / "receipt/deployment.json"
    require(not applied.exists() or read(applied)["deployment_id"] == state["deployment_id"], "Deployment identity changed")
    report = root / "output/report.json"
    require(not report.exists() or read(report)["runtime"] == {
        "DC2_DEPLOYMENT": state["deployment_id"], "DC2_COMPONENT": "native", "DC2_GENERATION": "1"},
        "Native and signed Coordinator identities differ")
    write(root / "receipt/runtime-status.json", state)
    exact = {"deployment_id": state["deployment_id"]}
    for component in ("build", "native"):
        try:
            write(root / f"receipt/{component}-logs.json", coordinator(
                "deployment.logs", {**exact, "component": component, "tail_lines": 100}, timeout=15))
        except Exception as error:
            write(root / f"receipt/{component}-log-error.json", {"error": str(error)})
    try:
        coordinator("deployment.stop", exact)
        # A timeout/interruption can leave a writer active after the first
        # retention pass. Keep that receipt and its exact report, then capture
        # the final stopped output before removing only the owned runtime.
        final = collect(current, receipt_name="cleanup-evidence")
        require(final["output"] is not None, "Final diagnostic evidence could not be inventoried")
        removed = coordinator("deployment.remove", {**exact, "delete_data": True})
        require(removed["removed"] and coordinator("deployment.status", exact, absent=True) is None,
                "Owned finite deployment removal was not verified")
        require(final["output"] == file_tree(root / "output"), "Final diagnostic evidence changed during runtime removal")
    except Exception as error:
        write(root / "receipt/cleanup-error.json", {"owner": owner, **exact,
              "error": f"{type(error).__name__}: {error}", "traceback": traceback.format_exc()})
        raise
    write(root / "receipt/cleanup.json", {"verified_absent": True, "removed": removed, "evidence_retained": True,
          "final_evidence": "cleanup-evidence.json",
          "output_changed_since_retain": None if retained is None else retained["output"] != final["output"]})
    print(json.dumps({"cleanup": "verified_absent", **exact}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "verify", "collect", "cleanup", "native"))
    action = parser.parse_args().action
    if action == "native":
        return native()
    current = host_owner()
    require(Path.cwd().resolve() == CHECKOUT, "Wrong workdir")
    {"run": run, "verify": verify, "collect": collect, "cleanup": cleanup}[action](current)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(json.dumps({"unavailable_or_failed": f"{type(error).__name__}: {error}"}), flush=True)
        raise SystemExit(2)
