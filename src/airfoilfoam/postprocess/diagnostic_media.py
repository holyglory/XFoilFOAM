"""Offline media for one pinned recorded-time conversion, never accepted CFD.

The operator supplies geometry, physical references and optional reported force
coefficients from the original setup/attempt. They must be validated upstream;
this module binds those inputs to explicit hashes, not to a database lookup.
Only the exact positive saved instants in ``DiagnosticConversion.frames`` are
used. There is no discovery, temporal sampling, interpolation, averaging, solver
invocation, registration, or browse hook. Ordinary accepted-result window and
media selection remain owned by the existing pipeline.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import shutil
import stat
import subprocess
from typing import Mapping, Sequence

import meshio
import numpy as np
from matplotlib.animation import FFMpegWriter
from matplotlib.colors import Normalize
from PIL import Image

from ..models import ImageField
from ..openfoam.dialects import OPENCFD_2606
from . import images
from .diagnostic_times import (
    DIAGNOSTIC_FIELD_IDS,
    DiagnosticConversion,
    DiagnosticConversionError,
    DiagnosticFrame,
    DiagnosticMember,
    _absolute,
    _digest,
    _exported_frame,
    _hash_file,
    _json,
    _plain_directory,
    _read,
    _read_vtu,
    _relative,
    _time,
    _write,
)
from .pressure_reference import read_pressure_reference


class DiagnosticMediaError(ValueError):
    """The requested media could not be proved to match its pinned inputs."""


@dataclass(frozen=True)
class DiagnosticMediaReference:
    """Caller-validated original setup, never inferred from diagnostic frames.

    ``coefficients`` is optional original-attempt cl/cd/cm metadata. It is not a
    certified temporal mean and is never used to generate or label field data.
    ``setup_sha256`` identifies the caller's immutable original setup payload.
    """

    airfoil_contour_unit: Sequence[Sequence[float]] | np.ndarray
    chord: float
    freestream_speed: float
    setup_sha256: str
    coefficients: Mapping[str, float] | None = None


@dataclass(frozen=True)
class DiagnosticMediaResult:
    manifest_path: Path
    manifest_sha256: str
    manifest: dict


_DEPENDENCIES = {
    ImageField.velocity_magnitude: ("U",),
    ImageField.velocity_x: ("U",),
    ImageField.velocity_y: ("U",),
    ImageField.pressure: ("p",),
    ImageField.pressure_coefficient: ("p",),
    ImageField.vorticity: ("U",),
    ImageField.turbulent_kinetic_energy: ("k",),
    ImageField.turbulent_viscosity: ("nut",),
}


def _field_source(field: ImageField, native_fields: tuple[str, ...]) -> tuple[tuple[str, ...], str]:
    if field == ImageField.vorticity and "vorticity" in native_fields:
        return ("vorticity",), "recorded_vector_z"
    operation = {
        ImageField.vorticity: "curl_of_recorded_velocity",
        ImageField.pressure_coefficient: "original_reference_pressure_coefficient",
        ImageField.velocity_magnitude: "magnitude_of_recorded_velocity",
        ImageField.velocity_x: "recorded_velocity_x",
        ImageField.velocity_y: "recorded_velocity_y",
    }.get(field, "recorded_scalar")
    return _DEPENDENCIES[field], operation


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise DiagnosticMediaError(message)


def _positive(value: float, label: str) -> float:
    _require(
        not isinstance(value, (bool, np.bool_)) and isinstance(value, (int, float, np.integer, np.floating))
        and math.isfinite(value) and value > 0,
        f"{label} must be finite and positive",
    )
    return float(value)


def _serialized(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _reference(reference: DiagnosticMediaReference) -> tuple[np.ndarray, dict]:
    _require(type(reference) is DiagnosticMediaReference, "An explicit original-setup reference is required")
    chord = _positive(reference.chord, "Chord")
    speed = _positive(reference.freestream_speed, "Freestream speed")
    _digest(reference.setup_sha256, "original setup")
    contour = np.asarray(reference.airfoil_contour_unit)
    _require(contour.dtype.kind in "fiu" and contour.ndim == 2 and contour.shape[1] == 2 and len(contour) >= 3,
             "Geometry must contain at least three real coordinate pairs")
    contour = np.array(contour, dtype=float, copy=True)
    _require(np.isfinite(contour).all() and len(np.unique(contour, axis=0)) >= 3,
             "Geometry contains non-finite or insufficient distinct points")
    with np.errstate(over="raise", invalid="raise"):
        area = np.sum(contour[:, 0] * np.roll(contour[:, 1], -1)
                      - contour[:, 1] * np.roll(contour[:, 0], -1))
        airfoil_xy = contour * chord
    _require(math.isfinite(float(area)) and area != 0 and np.isfinite(airfoil_xy).all(),
             "Geometry is degenerate or cannot be scaled by the original chord")
    coefficients = None
    if reference.coefficients is not None:
        _require(isinstance(reference.coefficients, Mapping)
                 and bool(reference.coefficients) and set(reference.coefficients) <= {"cl", "cd", "cm"},
                 "Reported coefficients must be original-attempt cl/cd/cm values")
        coefficients = {}
        for key, value in reference.coefficients.items():
            _require(not isinstance(value, (bool, np.bool_))
                     and isinstance(value, (int, float, np.integer, np.floating)) and math.isfinite(value),
                     "Reported coefficients must be real and finite")
            coefficients[key] = float(value)
    return airfoil_xy, {
        "schemaVersion": 1, "setupSha256": reference.setup_sha256,
        "airfoilContourUnit": contour.tolist(), "chord": chord, "freestreamSpeed": speed,
        "reportedCoefficients": coefficients,
    }


def diagnostic_reference_sha256(reference: DiagnosticMediaReference) -> str:
    """Pin the caller-validated geometry/reference before handing it to a renderer."""
    return hashlib.sha256(_serialized(_reference(reference)[1])).hexdigest()


def _owner(path: Path) -> tuple[int, int, int, int, int]:
    value = path.lstat()
    _require(value.st_uid == os.geteuid() and stat.S_ISDIR(value.st_mode) and not value.st_mode & 0o077,
             "Operator, conversion and output directories must be private and owned by the caller")
    return value.st_dev, value.st_ino, value.st_uid, value.st_gid, value.st_mode


def _pinned_file(path: Path, size: int, sha256: str) -> tuple[int, str, tuple[int, int, int, int]]:
    _require(type(size) is int and size > 0, "Pinned file has an invalid byte size")
    _digest(sha256, "file")
    actual_size, actual_sha, snapshot = _hash_file(path)
    _require(path.lstat().st_uid == os.geteuid(), "Pinned file owner differs from the initial caller")
    _require(actual_size == size and actual_sha == sha256, "Pinned file size/checksum mismatch")
    return actual_size, actual_sha, snapshot


def _conversion_inputs(conversion: DiagnosticConversion, metadata_sha256: str) -> tuple[dict, dict[Path, tuple]]:
    _require(type(conversion) is DiagnosticConversion, "One exact DiagnosticConversion is required")
    case = conversion.case_dir
    _require(conversion.metadata_path == case / "diagnostic_conversion.json", "Conversion metadata is outside its case")
    _require(not os.path.lexists(case / ".diagnostic-incomplete"), "Conversion is incomplete")
    _digest(metadata_sha256, "conversion metadata")
    raw = _read(conversion.metadata_path)
    _require(hashlib.sha256(raw).hexdigest() == metadata_sha256, "Conversion metadata checksum mismatch")
    metadata = _json(raw)
    _require(isinstance(metadata, dict), "Conversion metadata is not an object")
    _require(isinstance(conversion.frames, tuple) and bool(conversion.frames), "Conversion contains no exact frames")
    _require(all(type(frame) is DiagnosticFrame for frame in conversion.frames), "Invalid converted frame")
    required_fields, optional_fields = conversion.required_fields, conversion.optional_fields
    _require(isinstance(required_fields, tuple) and isinstance(optional_fields, tuple) and bool(required_fields),
             "Conversion must declare its required and optional native fields")
    fields = required_fields + optional_fields
    _require(all(name in DIAGNOSTIC_FIELD_IDS for name in fields) and len(set(fields)) == len(fields),
             "Conversion has unsupported, repeated or overlapping required/optional native fields")
    expected_frames = []
    previous = 0.0
    paths = set()
    snapshots = {conversion.metadata_path: _pinned_file(conversion.metadata_path, len(raw), metadata_sha256)}
    for frame in conversion.frames:
        value = _time(frame.source_time)
        _require(type(frame.actual_time) in {int, float} and frame.actual_time == value and value > previous,
                 "Frames must be distinct positive saved times in their original chronological order")
        previous = value
        path = _absolute(frame.vtu_path)
        _require(path.is_relative_to(case / "VTK") and path.suffix == ".vtu" and path not in paths,
                 "Frame path is repeated or outside the exact conversion VTK tree")
        _require(isinstance(frame.fields, tuple) and set(required_fields) <= set(frame.fields)
                 and frame.fields == required_fields + tuple(name for name in optional_fields if name in frame.fields),
                 "Frame omits a required field or changes its explicit optional-field selection")
        paths.add(path)
        snapshots[path] = _pinned_file(path, frame.byte_size, frame.sha256)
        expected_frames.append({
            "sourceTime": frame.source_time, "actualTime": frame.actual_time,
            "path": path.relative_to(case).as_posix(), "byteSize": frame.byte_size,
            "sha256": frame.sha256, "fields": list(frame.fields),
        })
    _require(isinstance(conversion.source_members, tuple)
             and all(type(member) is DiagnosticMember for member in conversion.source_members), "Invalid source member pins")
    members = {}
    for member in conversion.source_members:
        name = _relative(member.path)
        _require(name not in members and type(member.byte_size) is int and member.byte_size > 0,
                 "Repeated or empty source member pin")
        _digest(member.sha256, "source member")
        members[name] = member
    for frame in conversion.frames:
        prefix = f"time_directories/{frame.source_time}/"
        saved = {name[len(prefix):] for name in members
                 if name.startswith(prefix) and "/" not in name[len(prefix):]}
        _require(saved == set(frame.fields), "Pinned saved fields differ from the actual frame membership")
    reference = conversion.pressure_reference
    pressure = None if reference is None else {
        "pressure_pa": reference.pressure_pa, "density": reference.density, "speed": reference.speed,
    }
    if pressure is not None:
        for key, value in pressure.items():
            _positive(value, key)
    for digest, label in ((conversion.archive_sha256, "archive"), (conversion.manifest_sha256, "source manifest"),
                          (conversion.foam_to_vtk_sha256, "native executable")):
        _digest(digest, label)
    expected = {
        "schemaVersion": 1, "kind": "recorded-time-diagnostic-conversion", "scientificAcceptance": "not_assessed",
        "archiveSha256": conversion.archive_sha256, "manifestSha256": conversion.manifest_sha256,
        "nativeExecutableSha256": conversion.foam_to_vtk_sha256,
        "engine": OPENCFD_2606.identity.model_dump(mode="json"), "fields": list(fields),
        "requiredFields": list(required_fields), "optionalFields": list(optional_fields),
        "sourceMembers": [{"path": row.path, "byteSize": row.byte_size, "sha256": row.sha256}
                          for row in sorted(members.values(), key=lambda row: row.path)],
        "frames": expected_frames, "pressureReference": pressure,
    }
    _require(_serialized(metadata) == _serialized(expected), "Conversion object differs from the pinned metadata")
    copies = {f"openfoam/constant/polyMesh/{name}": case / "constant/polyMesh" / name
              for name in ("points", "faces", "owner", "neighbour", "boundary")}
    for frame in conversion.frames:
        copies.update({f"time_directories/{frame.source_time}/{name}": case / frame.source_time / name for name in frame.fields})
    reference_name = "openfoam/constant/aerodynamicReference.json"
    if reference_name in members:
        copies[reference_name] = case / "constant/aerodynamicReference.json"
    for name, path in copies.items():
        _require(name in members, "Frame/mesh dependency is absent from the source pins")
        member = members[name]
        snapshots[path] = _pinned_file(path, member.byte_size, member.sha256)
    _require(read_pressure_reference(case) == reference, "Stored pressure reference differs from its conversion pin")
    series = []
    selected_times = {frame.actual_time for frame in conversion.frames}
    for path in sorted((case / "VTK").glob("*.series")):
        data = _read(path)
        document = _json(data)
        _require(isinstance(document, dict) and isinstance(document.get("files"), list), "Invalid native time map")
        names = set()
        for row in document["files"]:
            _require(isinstance(row, dict) and type(row.get("time")) in {int, float}
                     and row["time"] in selected_times, "Unselected time in native time map")
            name = _relative(row.get("name"))
            _require(name not in names and (case / "VTK" / name).is_file(), "Native time map repeats a file or references missing data")
            names.add(name)
        snapshots[path] = _pinned_file(path, len(data), hashlib.sha256(data).hexdigest())
        series.append(document)
    for frame in conversion.frames:
        vtk = case / "VTK"
        key = frame.vtu_path.stem if frame.vtu_path.parent == vtk else frame.vtu_path.parent.name
        sibling = vtk / f"{key}.vtm"
        if os.path.lexists(sibling):
            data = _read(sibling)
            snapshots[sibling] = _pinned_file(sibling, len(data), hashlib.sha256(data).hexdigest())
        actual, raw = _exported_frame(frame.vtu_path, vtk, series)
        _require(actual == frame.actual_time,
                 "Native physical time differs from the selected source instant")
        _require(len(raw) == frame.byte_size and hashlib.sha256(raw).hexdigest() == frame.sha256,
                 "Native time metadata differs from the pinned frame bytes")
    return expected, snapshots


def _mesh(frame: DiagnosticFrame):
    raw = _read(frame.vtu_path)
    _require(len(raw) == frame.byte_size and hashlib.sha256(raw).hexdigest() == frame.sha256,
             "Frame changed before rendering")
    mesh = _read_vtu(raw)
    points = np.asarray(mesh.points)
    _require(points.dtype.kind in "fiu" and points.ndim == 2 and points.shape[1] == 3
             and len(points) >= 3 and np.isfinite(points).all() and bool(mesh.cells), "Corrupt/non-finite mesh geometry")
    _require(set(mesh.point_data) == set(frame.fields) == set(mesh.cell_data), "VTU field membership differs from its pin")
    for block in mesh.cells:
        cells = np.asarray(block.data)
        _require(cells.dtype.kind in "iu" and cells.ndim == 2 and cells.size > 0
                 and cells.min() >= 0 and cells.max() < len(points), "Invalid native cell connectivity")
    for name in frame.fields:
        width = 3 if name in {"U", "vorticity"} else 1
        blocks = mesh.cell_data[name]
        _require(len(blocks) == len(mesh.cells), "Missing cell field block")
        for values, count in [(mesh.point_data[name], len(points)),
                              *((values, len(block.data)) for block, values in zip(mesh.cells, blocks))]:
            values = np.asarray(values)
            valid_shape = values.shape in {(count,), (count, 1)} if width == 1 else values.shape == (count, width)
            _require(values.dtype.kind in "fiu" and valid_shape and np.isfinite(values).all(),
                     f"Corrupt/non-finite native field {name}")
        if width == 1:
            mesh.point_data[name] = np.asarray(mesh.point_data[name]).reshape(-1)
    return mesh


def _artifact(path: Path, frame_count: int) -> dict:
    size, digest, _ = _hash_file(path)
    _require(size > 0 and path.lstat().st_uid == os.geteuid(), "Empty media or changed artifact owner")
    path.chmod(0o600)
    return {"path": path.name, "mimeType": "image/png" if path.suffix == ".png" else "video/mp4",
            "byteSize": size, "sha256": digest, "frameCount": frame_count}


def _verify_video(path: Path, frame_count: int, fps: float, ffprobe: str, timeout: float) -> None:
    completed = subprocess.run(
        [ffprobe, "-v", "error", "-protocol_whitelist", "file", "-count_frames", "-show_entries",
         "stream=codec_type,codec_name,width,height,nb_read_frames,avg_frame_rate:format=format_name,duration",
         "-of", "json", str(path)],
        capture_output=True, text=True, timeout=timeout, check=False,
    )
    _require(completed.returncode == 0 and not completed.stderr.strip(), "MP4 decoder reported corrupt/incomplete media")
    info = _json(completed.stdout.encode())
    _require(isinstance(info, dict) and isinstance(info.get("streams"), list) and len(info["streams"]) == 1,
             "Diagnostic MP4 must contain exactly one video stream")
    stream = info["streams"][0]
    _require(stream["codec_type"] == "video" and stream["codec_name"] == "h264"
             and int(stream["nb_read_frames"]) == frame_count and int(stream["width"]) > 0 and int(stream["height"]) > 0,
             "Decoded video frame count/type differs from the exact recorded sequence")
    numerator, denominator = map(int, stream["avg_frame_rate"].split("/"))
    rate = numerator / denominator
    duration = float(info["format"]["duration"])
    _require("mp4" in info["format"]["format_name"].split(",") and math.isfinite(duration) and duration > 0
             and math.isclose(rate, fps, rel_tol=1e-6)
             and math.isclose(duration, frame_count / fps, rel_tol=1e-6, abs_tol=0.001),
             "Encoded playback timing differs from its declared saved-frame hold time")


def render_diagnostic_media(
    *,
    conversion: DiagnosticConversion,
    conversion_metadata_sha256: str,
    reference: DiagnosticMediaReference,
    reference_sha256: str,
    operator_root: Path,
    output_dir: Path,
    provenance_signature: str,
    attempt_id: str,
    playback_fps: float = 0.5,
    zoom_chords: float = 2.0,
    probe_timeout_seconds: float = 120.0,
) -> DiagnosticMediaResult:
    """Write real last-available PNGs and exact diagnostic sequences to a NEW directory.

    Both input hashes must be pinned by the caller before invocation. Output is
    a strict sibling/descendant under the same caller-owned private operator
    root, disjoint from the conversion. ``playback_fps=0.5`` holds each sampled
    instant for two seconds without duplicating encoded frames. Captions show
    the exact source-time spelling; playback is not a physical-time resampling.

    The manifest covers every ImageField, its per-time real dependencies, exact
    frame times, bytes and SHA-256. Missing dependencies are explicitly
    unavailable at that time. A field with only one supported saved time has a
    still, never a repeated-frame video. No missing field is synthesized.
    Any corrupt input, failed encode or decoded-count mismatch raises and leaves
    private output marked incomplete; no successful manifest is published.
    """
    try:
        _require(type(conversion) is DiagnosticConversion, "One exact DiagnosticConversion is required")
        root, case, output = map(_absolute, (operator_root, conversion.case_dir, output_dir))
        for path in (root, case, output.parent):
            _plain_directory(path)
        owners = {root: _owner(root), case: _owner(case)}
        _require(case != root and output != root and case.is_relative_to(root) and output.is_relative_to(root)
                 and not output.is_relative_to(case) and not case.is_relative_to(output), "Conversion/output paths overlap or escape the operator root")
        _require(not os.path.lexists(output), "Diagnostic output path must be new")
        _digest(provenance_signature, "provenance signature")
        _digest(reference_sha256, "geometry/reference")
        _require(isinstance(attempt_id, str) and bool(attempt_id.strip()) and attempt_id == attempt_id.strip()
                 and not any(ord(character) < 32 or ord(character) == 127 for character in attempt_id), "A stable original attempt ID is required")
        fps = _positive(playback_fps, "Playback FPS")
        seconds_per_frame = _positive(1.0 / fps, "Saved-frame playback hold time")
        zoom = _positive(zoom_chords, "Zoom")
        timeout = _positive(probe_timeout_seconds, "Decoder verification timeout")
        airfoil_xy, physical = _reference(reference)
        _require(hashlib.sha256(_serialized(physical)).hexdigest() == reference_sha256, "Original geometry/reference checksum mismatch")
        metadata, snapshots = _conversion_inputs(conversion, conversion_metadata_sha256)
        if conversion.pressure_reference is not None:
            _require(physical["freestreamSpeed"] == conversion.pressure_reference.speed,
                     "Freestream speed differs from the original stored pressure reference")
        ffprobe = shutil.which("ffprobe")
        available, unavailable = {}, {}
        native_fields = {name for frame in conversion.frames for name in frame.fields}
        for field in _DEPENDENCIES:
            available[field], unavailable[field] = [], []
            for frame in conversion.frames:
                names, operation = _field_source(field, frame.fields)
                missing = sorted(set(names) - set(frame.fields))
                if missing:
                    unavailable[field].append({"sourceTime": frame.source_time, "actualTime": frame.actual_time,
                                               "missingSourceFields": missing})
                else:
                    available[field].append((frame, names, operation))
        supported = [field for field in _DEPENDENCIES if available[field]]
        if any(len(available[field]) >= 2 for field in supported):
            _require(FFMpegWriter.isAvailable() and ffprobe is not None, "Exact video encoding/verification requires ffmpeg and ffprobe")
        _require(bool(supported), "Conversion has no fields supported by images.py")
        per_field = {field: [] for field in supported}
        first_mesh = None
        for frame in conversion.frames:
            mesh = _mesh(frame)
            if first_mesh is None:
                first_mesh = mesh
                mask, f2d = images._build_triangulation(mesh, airfoil_xy)
                _require(len(f2d.triang.get_masked_triangles()) > 0, "Geometry leaves no genuine contour triangles")
            else:
                _require(np.array_equal(mesh.points, first_mesh.points) and len(mesh.cells) == len(first_mesh.cells)
                         and all(left.type == right.type and np.array_equal(left.data, right.data)
                                 for left, right in zip(mesh.cells, first_mesh.cells)), "Native mesh changes between recorded frames")
            for field in supported:
                names, operation = _field_source(field, frame.fields)
                if not set(names) <= set(frame.fields):
                    continue
                with np.errstate(over="raise", invalid="raise", divide="raise"):
                    if field == ImageField.vorticity and operation == "recorded_vector_z":
                        values = np.asarray(mesh.point_data["vorticity"])[mask, 2]
                    elif field in {ImageField.pressure, ImageField.turbulent_kinetic_energy, ImageField.turbulent_viscosity}:
                        values = np.asarray(mesh.point_data[names[0]])[mask]
                    else:
                        values = images._checked_contour_values(mesh, mask, f2d, field, physical["freestreamSpeed"], case)
                _require(np.asarray(values).shape == f2d.x.shape and np.isfinite(values).all(),
                         f"Invalid/non-finite rendered field {field.value}")
                images._require_finite_contour_values(f2d, values, field)
                per_field[field].append(np.array(values, copy=True))
        chord = physical["chord"]
        xlim, ylim = (-zoom * chord, (1.0 + zoom) * chord), (-zoom * chord, zoom * chord)
        _require(all(math.isfinite(value) for value in (*xlim, *ylim)), "Non-finite physical viewport")
        output.mkdir(mode=0o700)
        owners[output] = _owner(output)
        incomplete = output / ".diagnostic-media-incomplete"
        _write(incomplete, b"Unverified private diagnostic media; not accepted CFD\n")
        manifest_fields = {}
        for field in supported:
            values = per_field[field]
            low, high = min(float(np.min(value)) for value in values), max(float(np.max(value)) for value in values)
            if low == high:
                margin = max(abs(low) * 1e-6, 1e-9)
                low, high = low - margin, high + margin
            with np.errstate(over="raise", invalid="raise"):
                levels = np.linspace(low, high, images.FRAME_TRACK_RENDER_LEVELS)
                _require(np.isfinite(levels).all() and np.all(np.diff(levels) > 0), "Field scale is not finite and distinct")
            label, cmap = images._field_style(field, case)

            def draw(ax, index):
                frame = available[field][index][0]
                images._draw_field(
                    ax, f2d, values[index], airfoil_xy, label, cmap, xlim, ylim,
                    f"{label}\nDiagnostic saved state | t = {frame.source_time} s | {index + 1}/{len(values)}",
                    vmin=low, vmax=high, levels=levels,
                )
                ax.set_xlabel("x [m]")
                ax.set_ylabel("y [m]")

            still = output / f"{field.value}.png"
            fig, ax = images.plt.subplots(figsize=(9, 6))
            try:
                draw(ax, len(values) - 1)
                fig.colorbar(images.plt.cm.ScalarMappable(norm=Normalize(low, high), cmap=cmap),
                             ax=ax, fraction=0.035, pad=0.02).set_label(label)
                fig.tight_layout()
                with still.open("xb") as stream:
                    fig.savefig(stream, format="png", dpi=110)
            finally:
                images.plt.close(fig)
            png = _read(still)
            with Image.open(BytesIO(png)) as image:
                _require(image.format == "PNG" and image.n_frames == 1 and image.width > 0 and image.height > 0,
                         "Invalid still PNG")
                image.verify()
            with Image.open(BytesIO(png)) as image:
                image.load()
            operations = {operation for _, _, operation in available[field]}
            row = {
                "sourceFields": sorted({name for _, names, _ in available[field] for name in names}),
                "valueOperation": next(iter(operations)) if len(operations) == 1 else "per_recorded_frame",
                "frames": [{"sourceTime": frame.source_time, "actualTime": frame.actual_time,
                            "sourceFields": list(names), "valueOperation": operation}
                           for frame, names, operation in available[field]],
                "unavailableFrames": unavailable[field], "still": _artifact(still, 1), "video": None,
            }
            last_frame = available[field][-1][0]
            row["still"]["sourceTime"] = last_frame.source_time
            row["still"]["actualTime"] = last_frame.actual_time
            if len(values) >= 2:
                video = output / f"{field.value}.mp4"
                _write(video, b"")  # Reserve a private, caller-owned file before invoking the encoder.
                initial = video.lstat()
                rendered_indices = []

                def draw_video(ax, index):
                    _require(index == len(rendered_indices), "Encoder repeated, skipped or reordered a recorded frame")
                    draw(ax, index)
                    rendered_indices.append(index)

                written = images.write_animation_mp4(video, draw_video, len(values), fps=fps)
                _require(written == video and video.lstat().st_ino == initial.st_ino
                         and video.lstat().st_dev == initial.st_dev, "Encoder did not preserve the reserved output owner/file")
                _require(rendered_indices == list(range(len(values))), "Encoder did not draw every exact recorded frame")
                _verify_video(video, len(values), fps, ffprobe, timeout)
                row["video"] = _artifact(video, len(values))
            else:
                row["videoUnavailableReason"] = "fewer_than_two_distinct_recorded_times"
            manifest_fields[field.value] = row
        for path, snapshot in snapshots.items():
            _require(_hash_file(path) == snapshot and path.lstat().st_uid == os.geteuid(), "Pinned input changed during rendering")
        for path, owner in owners.items():
            _require(_owner(path) == owner, "Initial directory ownership/identity changed during rendering")
        for row in manifest_fields.values():
            for artifact in (row["still"], row["video"]):
                if artifact is not None:
                    _pinned_file(output / artifact["path"], artifact["byteSize"], artifact["sha256"])
        manifest = {
            "schemaVersion": 1, "kind": "recorded-time-diagnostic-media", "scientificAcceptance": "not_assessed",
            "temporalStatistic": "none", "attemptId": attempt_id, "provenanceSignature": provenance_signature,
            "conversionMetadataSha256": conversion_metadata_sha256, "archiveSha256": conversion.archive_sha256,
            "sourceManifestSha256": conversion.manifest_sha256, "nativeExecutableSha256": conversion.foam_to_vtk_sha256,
            "reference": {key: value for key, value in physical.items() if key != "airfoilContourUnit"},
            "referenceSha256": reference_sha256,
            "geometrySha256": hashlib.sha256(_serialized(physical["airfoilContourUnit"])).hexdigest(),
            "initialOwner": {"uid": owners[root][2], "gid": owners[root][3]},
            "frameCount": len(conversion.frames), "frames": metadata["frames"],
            "playback": {"fps": fps, "secondsPerFrame": seconds_per_frame, "timing": "uniform_hold_with_exact_source_time_captions",
                         "repeatedFrames": False, "interpolatedFrames": False},
            "fields": manifest_fields,
            "unavailableFields": {
                field.value: {"missingSourceFields": sorted({name for row in unavailable[field]
                                                            for name in row["missingSourceFields"]}),
                              "frames": unavailable[field]}
                for field in _DEPENDENCIES if field not in supported
            },
            "nativeFieldsWithoutImageStyle": sorted(native_fields - {
                name for field in supported for _, names, _ in available[field] for name in names
            }),
        }
        manifest_path = output / "diagnostic_media.json"
        data = _serialized(manifest) + b"\n"
        _write(manifest_path, data)
        digest = hashlib.sha256(data).hexdigest()
        _pinned_file(manifest_path, len(data), digest)
        incomplete.unlink()
        return DiagnosticMediaResult(manifest_path, digest, manifest)
    except DiagnosticMediaError:
        raise
    except (DiagnosticConversionError, OSError, UnicodeError, ValueError, TypeError, KeyError, AttributeError,
            IndexError, RuntimeError, meshio.ReadError, OverflowError, FloatingPointError, ZeroDivisionError,
            subprocess.SubprocessError) as error:
        raise DiagnosticMediaError("Diagnostic media refused: unsafe, changed, corrupt, or unverifiable inputs/output") from error
