"""Remove only byte-identical live-case copies of authenticated cloud archive members."""
from __future__ import annotations

import hashlib
import fcntl
import json
import math
import os
import re
import stat
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from .evidence_runtime import EvidenceCleanupError, _atomic_create_json
from .evidence_store import MAX_EVIDENCE_MANIFEST_BYTES, _size_and_sha256
from .force_coefficient_files import force_coefficient_file_generation
from .retention import JobRetentionRefused, _job_retention_guard


def _require(condition, detail):
    if not condition:
        raise JobRetentionRefused(detail)


def _json(path, limit):
    st = path.lstat()
    _require(stat.S_ISREG(st.st_mode) and st.st_size <= limit, f"unsafe or oversized {path.name}")
    return json.loads(path.read_bytes())


def _relative(path):
    _require(isinstance(path, str) and not any(ord(c) < 32 for c in path) and "\\" not in path and all(p not in {"", ".", ".."} for p in path.split("/")),
             "invalid relative path")
    return PurePosixPath(path)


def _case_path(job_id, value, case):
    parts = PurePosixPath(value).parts
    offsets = [i for i in range(len(parts) - 1) if parts[i:i + 2] == ("jobs", job_id)]
    _require(len(offsets) == 1, "manifest identifies another job")
    path = _relative("/".join(parts[offsets[0] + 2:]))
    _require(path.is_relative_to(case), "manifest identifies another case")
    return path


def _media_name(field, kind, role):
    _require(isinstance(field, str) and re.fullmatch(r"[a-z][a-z0-9_]*", field), "invalid retained media field")
    return field + (".mp4" if kind == "video" else "_mean.png" if role == "mean" else ".png")


def _kept_media_identity(row):
    # Missing all three keys is the original instantaneous-PNG contract. Do not
    # insert defaults into proofs: their exact spelling is part of old receipts.
    keys = ("kind", "role", "mimeType")
    kind, role, mime = ("image", "instantaneous", "image/png") if not any(k in row for k in keys) else tuple(row.get(k) for k in keys)
    _require((kind, role, mime) in (("image", "instantaneous", "image/png"),
                                  ("image", "mean", "image/png"),
                                  ("video", "instantaneous", "video/mp4")),
             "unknown or incomplete retained media kind, role or MIME type")
    _media_name(row["field"], kind, role)
    return row["field"], kind, role


def _images(job, directory, images, allow_empty=False, *, kind="image", role="instantaneous"):
    """Normalize the two actual spellings used by engine results and manifests."""
    _require(isinstance(images, dict) and (images or allow_empty), "point has no instantaneous image inventory")
    case = PurePosixPath(*directory.parts[:2])
    prefix = f"/jobs/{job}/files/"
    paths = {}
    for field, name in images.items():
        _require(isinstance(field, str) and isinstance(name, str), "invalid image declaration")
        path = _relative(name[len(prefix):]) if name.startswith(prefix) else case / _relative(name)
        _require(path.parent == directory.parent / "images" and path.name == _media_name(field, kind, role),
                 "image declaration escapes its exact point")
        paths[field] = path.as_posix()
    _require(len(set(paths.values())) == len(paths), "ambiguous image declaration")
    return paths


def _point_media(job, directory, instantaneous, mean, video, allow_empty=False):
    declared = {}
    for fields, kind, role in ((instantaneous, "image", "instantaneous"),
                               ({} if mean is None else mean, "image", "mean"),
                               ({} if video is None else video, "video", "instantaneous")):
        paths = _images(job, directory, fields, allow_empty if role == "instantaneous" and kind == "image" else True,
                        kind=kind, role=role)
        declared.update({(field, kind, role): path for field, path in paths.items()})
    _require(len(set(declared.values())) == len(declared), "ambiguous point media paths")
    return declared


def _kept_images(root, proofs, declared):
    expected = {}
    registered_count = 0
    for proof in proofs:
        directory = _relative(proof["directory"])
        images = declared[directory.as_posix()]
        rows = proof["keepMedia"]
        _require(isinstance(rows, list) and all(isinstance(row, dict) for row in rows) and len(rows) == len(images),
                 "registered image fields differ from engine result")
        registered_count += len(rows)
        _require(registered_count <= 256, "registered media inventory exceeds the bounded job proof")
        identities = [_kept_media_identity(row) for row in rows]
        _require(len(set(identities)) == len(identities) and set(identities) == set(images),
                 "registered media roles differ from engine result or have a duplicate owner")
        if any(any(key in row for key in ("kind", "role", "mimeType")) for row in rows):
            _require(not any(row.get("currentImage") is not None for row in rows),
                     "playback media is not the exact current attempt")
        for name in images.values():
            _require(name not in expected, "image overlaps another owner")
            expected[name] = None
        for row, identity in zip(rows, identities):
            path = _relative(row["path"])
            native = path.as_posix() == images[identity]
            _require(native or (path.is_relative_to(directory / "scaled_media") and path.name == PurePosixPath(images[identity]).name and
                                path.as_posix() not in expected), "scaled image has a different or duplicate owner")
            _require(type(row["byteSize"]) is int and row["byteSize"] > 0 and isinstance(row["sha256"], str) and
                     re.fullmatch(r"[0-9a-f]{64}", row["sha256"]), "invalid retained media content identity")
            expected[path.as_posix()] = (row["byteSize"], row["sha256"])
        # Prior scale versions can remain visible by their original path. Every
        # retained name must belong to a declared field and media role of this
        # signed point, including original RANS contours and URANS mean/movies.
        cache = root / directory / "scaled_media" / "default_v1_zoom2"
        if cache.exists() or cache.is_symlink():
            _require(cache.resolve(strict=True) == cache and cache.is_dir(), "unsafe scaled-media root")
            media_names = {PurePosixPath(name).name for name in images.values()}
            for version in cache.iterdir():
                _require(re.fullmatch(r"v[0-9]+", version.name) and not version.is_symlink() and version.is_dir(),
                         "unknown scaled-media version")
                for image in version.iterdir():
                    _require(image.name in media_names, "unknown scaled-media field or role")
                    expected.setdefault(image.relative_to(root).as_posix(), None)
                    _require(len(expected) <= 512, "media inventory exceeds the bounded job proof")
    _require(len(expected) <= 512 and (expected or all(p.get("regime") == "urans" for p in proofs)),
             "invalid bounded job image inventory")
    kept = {}
    total_bytes = 0
    for name, identity in sorted(expected.items()):
        path = root / name
        _require(path.resolve() == path, "symlink in retained media path")
        st = path.lstat()
        _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "retained image is not a distinct regular file")
        total_bytes += st.st_size
        _require(total_bytes <= 128 * 1024**2, "retained-image inventory exceeds the bounded byte budget")
        size, digest = _size_and_sha256(path)
        _require((identity is None or identity == (size, digest)) and size > 0 and _same_file(path, st),
                 "retained media bytes or inode differ")
        kept[name] = ({"path": name, "sha256": digest, "byteSize": size}, st)
    return kept


def _result_manifests(root, declared=None, urans_directories=()):
    result = _json(root / "result.json", 128 * 1024**2)
    for record in (result, _json(root / "status.json", 1024**2)):
        _require(record.get("job_id") == root.name and record.get("state") in {"completed", "failed", "cancelled"},
                 "engine job is not exactly terminal")
    inventory = {}
    for polar in result["polars"]:
        for point in (polar.get("points") or []) + (polar.get("attempts") or []):
            _require(declared is not None or not any(point.get(k) for k in ("images", "mean_images", "video")),
                     "result declares separate local media")
            artifacts = point.get("evidence_artifacts") or []
            items = [a for a in artifacts if a.get("kind") == "manifest"]
            _require(len(items) == 1 and sum(a.get("kind") == "engine_bundle" for a in artifacts) == 1,
                     "point has no unique manifest and bundle")
            path = _relative(f"cases/{point['case_slug']}/{items[0]['path']}")
            _require(path.name == "evidence_manifest.json", "invalid result manifest path")
            directory = path.parent
            if declared is not None:
                images = _point_media(root.name, directory, point.get("images"), point.get("mean_images"), point.get("video"),
                                      directory.as_posix() in urans_directories)
                _require(declared.setdefault(directory.as_posix(), images) == images, "point image declarations differ")
            members = set()
            for item in artifacts:
                item_path = _relative(f"cases/{point['case_slug']}/{item['path']}")
                _require(item_path.is_relative_to(directory) and re.fullmatch(r"[a-z][a-z0-9_]*", item["kind"]) and
                         re.fullmatch(r"[0-9a-f]{64}", item["sha256"]) and type(item["byte_size"]) is int and
                         item["byte_size"] >= 0, "artifact is outside the proven point")
                members.add((item["kind"], str(item_path.relative_to(directory)), item["byte_size"], item["sha256"]))
            key = directory.as_posix()
            _require(inventory.setdefault(key, members) == members, "two reported points disagree on artifacts")
    return inventory


def _time(name):
    try:
        number = float(name)
        return number if math.isfinite(number) and number >= 0 else -1
    except ValueError:
        return -1


def _force_coefficient_output_key(path):
    segment_parent = path.parent
    try:
        segment_start = float(segment_parent.name)
    except (TypeError, ValueError, OverflowError):
        return ("literal", segment_parent)
    if not math.isfinite(segment_start):
        return ("literal", segment_parent)
    return ("numeric", segment_parent.parent, segment_start)


def _current_force_coefficient_paths(paths, *, reject_unrecognized=False):
    """Select one numeric generation for each exact output directory/dialect."""
    generations = {}
    for path in paths:
        parsed = force_coefficient_file_generation(path.name)
        if parsed is None:
            if reject_unrecognized:
                _require(False, "force coefficient artifact has an unsupported filename generation")
            continue
        filename, generation = parsed
        group = generations.setdefault(
            _force_coefficient_output_key(path),
            {"parents": set(), "families": set(), "by_generation": {}},
        )
        parents = group["parents"]
        parents.add(path.parent)
        if len(parents) != 1:
            _require(False, "ambiguous force coefficient segments")
        families = group["families"]
        families.add(filename)
        if len(families) != 1:
            _require(False, "ambiguous force coefficient dialects")
        by_generation = group["by_generation"]
        if generation in by_generation:
            _require(False, "ambiguous force coefficient generations")
        by_generation[generation] = path
    return sorted(
        (
            max(group["by_generation"].items(), key=lambda item: item[0])[1]
            for group in generations.values()
        ),
        key=lambda path: path.as_posix(),
    )


def _live_member(member, latest, urans_solver=None):
    """Continuation uses the mesh, dictionaries and the latest saved U/p fields."""
    path = _relative(member["path"])
    parts = path.parts
    if any(re.fullmatch(r"core\.[0-9]+", part) for part in parts):
        return None
    if urans_solver:
        if parts == ("openfoam", "logs", urans_solver, "log.pimpleFoam"):
            return PurePosixPath("log.pimpleFoam")
        # Processor time directories can link back to reconstructed uniform state.
        if len(parts) >= 3 and parts[0] == "time_directories" and parts[2] == "uniform":
            return None
    if len(parts) >= 3 and parts[0] == "time_directories" and 0 < _time(parts[1]) < latest:
        return PurePosixPath(*parts[1:])
    if len(parts) >= 3 and parts[:2] == ("openfoam", "postProcessing"):
        return PurePosixPath(*parts[1:])
    return None


def _local_manifest(root, folder, proof, reported, readbacks, declared=None):
    mf = folder / "evidence_manifest.json"
    _require(mf.resolve(strict=True) == mf and stat.S_ISREG(mf.lstat().st_mode), "unsafe evidence manifest path")
    _require(mf.stat().st_size == proof["manifestByteSize"] <= MAX_EVIDENCE_MANIFEST_BYTES, "manifest size differs")
    data = mf.read_bytes()
    _require(hashlib.sha256(data).hexdigest() == proof["manifestSha256"], "local manifest differs")
    ack = _json(folder / "brokered_hub_binding.database.json", 65536)
    intent = _json(folder / "brokered_local_reclaim.intent.json", 65536)
    done = _json(folder / "brokered_local_reclaim.json", 65536)
    paths = intent["paths"]
    names = [p["name"] for p in paths]
    permitted = {"openfoam": "directory", "time_directories": "directory", "VTK": "directory",
                 "engine_evidence.tar.zst": "file", "engine_evidence.tar.gz": "file", "openfoam_evidence.tar.gz": "file"}
    _require(ack["schemaVersion"] == intent["schemaVersion"] == done["schemaVersion"] == 1 and
             ack["state"] == "hub_progressive_custody" and intent["kind"] == "brokered-local-evidence-reclaim-intent" and
             len(set(names)) == len(names) == intent["plannedPathCount"] and
             all(permitted.get(p["name"]) == p["kind"] and p["byteSize"] >= 0 for p in paths) and
             sum(p["byteSize"] for p in paths) == intent["plannedBytes"] == done["bytesDeleted"] and
             sorted(names) == done["deletedPaths"], "incomplete local brokered reclaim ledger")
    auth = ack["authorization"]
    receipt = auth["receipt"]
    rel = folder.relative_to(root)
    case = PurePosixPath(*rel.parts[:2])
    _require(auth["jobId"] == root.name and auth["caseSlug"] == case.name and
             auth["evidenceBase"] == PurePosixPath(*rel.parts[2:]).as_posix() and
             receipt["brokeredUploadId"] == proof["brokeredUploadId"] and receipt["remote"]["generation"] == proof["generation"] and
             receipt["remote"]["manifestSha256"] == proof["manifestSha256"] and auth["receiptHmac"] == proof["receiptHmac"] and
             intent["authorization"] == auth == done["authorization"] and done["state"] == "complete" and
             done["intentSha256"] == hashlib.sha256(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
             "prior local reclaim differs from signed custody")
    if readbacks is not None:
        readback = readbacks[proof["brokeredUploadId"]]
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(readback["verifiedAt"].replace("Z", "+00:00"))).total_seconds()
        _require(-5 <= age <= 1200 and readback["generation"] == proof["generation"] and
                 readback["storedSha256"] == receipt["remote"]["storedSha256"] and
                 readback["storedByteSize"] == receipt["remote"]["storedByteSize"], "fresh complete object readback differs")
    return _checked_point_manifest(root, rel, proof, reported, declared, data,
                                   receipt["remote"]["storedByteSize"], receipt["remote"]["storedSha256"])


def _checked_point_manifest(root, rel, proof, reported, declared, data, stored_size, stored_sha):
    case = PurePosixPath(*rel.parts[:2])
    manifest = json.loads(data)
    media = manifest.get("media") or {}
    _require(isinstance(media, dict), "invalid manifest media inventory")
    if declared is None:
        _require(not any(media.get(k) for k in ("instantaneous", "mean", "video")), "manifest declares separate media")
    else:
        _require(_point_media(root.name, rel, media.get("instantaneous"), media.get("mean"), media.get("video"),
                              proof.get("regime") == "urans") == declared,
                 "manifest and result image paths differ")
    # Sweeper ingestion registers mesh_evidence as mesh and retains its original engine kind in metadata.
    catalog = sorted(f"{'mesh' if kind == 'mesh_evidence' else kind}\tjobs/{root.name}/{rel.as_posix()}/{name}\t{size}\t{sha}"
                     for kind, name, size, sha in reported)
    _require(hashlib.sha256("\n".join(catalog).encode()).hexdigest() == proof["catalogSha256"],
             "reported and registered artifact inventories differ")
    members = {(item["path"], item["byteSize"], item["sha256"]) for item in manifest["files"]}
    member_paths = {path for path, _, _ in members}
    excluded = {_relative(part) for part in manifest.get("bundleExcludes", [])} | {PurePosixPath("frames")}
    frame_entries = {}
    for entry in proof.get("frameImages", []):
        _require(isinstance(entry, dict), "invalid separate frame custody entry")
        path = _relative(entry.get("path"))
        _require(path.is_relative_to(rel / "frames") and path not in frame_entries and
                 entry.get("manifestSha256") == proof["manifestSha256"] and
                 re.fullmatch(r"[a-f0-9]{64}", entry.get("sha256", "")) and
                 type(entry.get("byteSize")) is int and entry["byteSize"] > 0 and
                 entry.get("sha256") == next((sha for kind, name, size, sha in reported
                                               if kind == "frame_image" and rel / name == path and size == entry["byteSize"]), None),
                 "separate frame custody does not match the registered frame artifact")
        obj = entry.get("object")
        _require(isinstance(obj, dict) and obj.get("backend") == "gcs" and
                 re.fullmatch(r"[1-9][0-9]{0,19}", obj.get("generation", "")) and
                 obj.get("objectKey") == "worker-frame-images/v1/sha256/" + entry["sha256"][:2] + "/" + entry["sha256"] and
                 obj.get("mimeType") == "image/png" and obj.get("sha256") == entry["sha256"] and
                 obj.get("byteSize") == entry["byteSize"] and re.fullmatch(r"[A-Za-z0-9+/]{6}==", obj.get("crc32c", "")),
                 "separate frame custody object is not an immutable PNG generation")
        frame_entries[path] = entry
    gaps = []
    for kind, name, size, sha in sorted(reported):
        if kind == "manifest":
            _require((name, size, sha) == ("evidence_manifest.json", len(data), proof["manifestSha256"]), "manifest identity changed")
        elif kind == "engine_bundle":
            _require((name, size, sha) == ("engine_evidence.tar.zst", stored_size,
                     stored_sha), "bundle identity changed")
        else:
            if (name, size, sha) not in members:
                reason = "identity-mismatch" if name in member_paths else "missing-from-manifest"
                gaps.append((kind, size, reason))
            elif any(_relative(name).is_relative_to(d) for d in excluded):
                # A manifest hash authenticates the declared identity, not
                # readability of bytes deliberately absent from its bundle.
                # Neither local frame copies nor a same-looking rendered image
                # grant independent immutable custody for a registered frame.
                full = rel / _relative(name)
                if kind == "frame_image" and full in frame_entries:
                    continue
                explicit = any(_relative(name).is_relative_to(_relative(d)) for d in manifest.get("bundleExcludes", []))
                gaps.append((kind, size, "excluded-from-bundle" if explicit else "unsupported-frame-custody"))
    if gaps:
        kinds, reasons = {}, {}
        for kind, _, reason in gaps:
            kinds[kind] = kinds.get(kind, 0) + 1
            reasons[reason] = reasons.get(reason, 0) + 1
        detail = {"version": 1, "artifacts": len(gaps), "byteSize": sum(size for _, size, _ in gaps),
                  "kinds": kinds, "reasons": reasons}
        code = "registered-frame-protection-gap" if set(kinds) == {"frame_image"} else "registered-artifact-protection-gap"
        raise JobRetentionRefused(code + ": registered artifact is outside authenticated bundle members; " +
                                  json.dumps(detail, sort_keys=True, separators=(",", ":")))
    _require(set(frame_entries) == {rel / name for kind, name, _, _ in reported if kind == "frame_image"},
             "separate frame custody does not cover the exact registered frame set")
    _require(_case_path(root.name, manifest["casePath"], case) == case, "unowned manifest case")
    post = _case_path(root.name, manifest["postPath"], case)
    if proof.get("regime") == "urans":
        # The engine records the observed flow in "unsteady". A URANS run
        # can settle to a steady solution. Its signed method and point path
        # identify the solver that wrote these files.
        point = rel.parent.name
        _require(manifest.get("methodKey") == "openfoam.urans" and isinstance(manifest.get("unsteady"), bool) and
                 post.parent == case and re.fullmatch(r"a[0-9]+", point) and post.name == "transient_" + point,
                 "URANS manifest does not own this transient solver")
    return case, post, [m for m in manifest["files"] if not any(_relative(m["path"]).is_relative_to(d) for d in excluded)]


_RAW_DIRS = {"openfoam", "time_directories", "VTK"}


def _checked_job_tree(root, protected, authenticated, urans_solvers, historical_dirs=(), preserve_solver=None,
                      startup_case=None, authorized_frames=None):
    """Apply the same source, media, continuation and case-ownership checks to both stock operations."""
    check_media = protected is not None
    protected = protected or {}
    authorized_frames = authorized_frames or {}
    frame_dirs = set()
    for name in authorized_frames:
        parent = PurePosixPath(name).parent
        while "frames" in parent.parts:
            frame_dirs.add(parent.as_posix())
            parent = parent.parent
    owned_cases = {case for case, _, _ in authenticated.values()}
    owned_solvers = {solver for _, solver, _ in authenticated.values()}
    walked_solvers = urans_solvers | ({preserve_solver} if preserve_solver is not None else set())
    # The original (steady) case can retain its own decomposed state after
    # per-angle URANS runs. Its time directories are outside every removal plan
    # when no manifest selects that case itself as a postprocessing root.
    uniform_roots = walked_solvers | {solver.parent for solver in urans_solvers
                                     if solver.parent in owned_cases and solver.parent not in owned_solvers}
    historical_roots = {directory / name for directory in historical_dirs for name in _RAW_DIRS}
    protected_dirs = {p.as_posix() for name in protected for p in PurePosixPath(name).parents}
    seen = 0

    def walk_error(exc):
        raise exc

    for parent, dirs, names in os.walk(root, followlinks=False, onerror=walk_error):
        folder = Path(parent)
        relative = folder.relative_to(root)
        solver = PurePosixPath(*relative.parts[:3])
        if solver in walked_solvers:
            # os.walk consumes one directory at a time, with bounded per-point
            # manifest candidates. Keep the original bound on unrelated trees.
            _require(len(names) + len(dirs) <= 100_000, "solver directory exceeds bounded filesystem inventory")
        else:
            seen += len(names) + len(dirs)
        _require(seen <= 100_000, "job exceeds bounded filesystem inventory")
        if startup_case is not None and relative.is_relative_to(startup_case):
            # Keep the ordinary whole-job bound. This exact unreported point
            # is authenticated as a retained tree, never as removal evidence.
            continue
        if len(relative.parts) == 2 and relative.parts[0] == "cases":
            _require(relative in owned_cases, "unarchived case state")
        if folder.name == "transient" or folder.name.startswith("transient_a"):
            # foamToVTK names time exports after the solver and time index.
            # Only this exact layout below the authenticated solver is an export.
            vtk_time = (solver in walked_solvers and relative.parent == solver / "VTK" and
                        re.fullmatch(re.escape(solver.name) + r"_[0-9]+", folder.name))
            packaged = any(parent in historical_roots for parent in (relative, *relative.parents))
            _require(vtk_time or packaged or relative in owned_solvers or relative == preserve_solver, "unarchived case state")
        for name in dirs:
            path = folder / name
            if path.is_symlink():
                actual = path.resolve(strict=True) if check_media else path.resolve()
                processor_root = relative.parent.parent
                if (name == "uniform" and processor_root in uniform_roots and
                        re.fullmatch(r"processor[0-9]+", relative.parent.name) and _time(relative.name) >= 0 and
                        os.readlink(path) == f"../../{relative.name}/uniform" and
                        actual == root / processor_root / relative.name / "uniform" and actual.is_dir()):
                    continue
                _require(name == "polyMesh" and actual.is_relative_to(root / "meshes"), "unaccounted directory symlink")
                if check_media:
                    lexical = Path(os.path.abspath(path.parent / os.readlink(path)))
                    _require(relative.parts[:1] == ("cases",) and relative.name == "constant" and
                             actual.parts[-2:] == ("constant", "polyMesh") and lexical == actual and actual.is_dir(),
                             "unverified shared-mesh link")
        if any(part in {"images", "frames", "scaled_media", "custom_renders"} for part in relative.parts):
            if "frames" in relative.parts:
                _require(all((relative / name).as_posix() in authorized_frames for name in names) and
                         relative.as_posix() in frame_dirs and
                         all((relative / name).as_posix() in frame_dirs for name in dirs),
                         "unaccounted local frame remains")
            else:
                _require(all((relative / name).as_posix() in protected for name in names), "unaccounted local media remains")
                if protected:
                    _require(relative.as_posix() in protected_dirs and
                             all((relative / name).as_posix() in protected_dirs for name in dirs), "unknown media directory")
        for name in names:
            _require(not (folder / name).is_symlink(), "unaccounted file symlink")
            if check_media or historical_dirs:
                _require(stat.S_ISREG((folder / name).lstat().st_mode), "unaccounted special file")
        for name in (*dirs, *names):
            _require("quarantine" not in name and name not in {"engine_evidence.tar.gz", "openfoam_evidence.tar.gz"}
                     and (name != "engine_evidence.tar.zst" or relative in historical_dirs and name in names),
                     "local package or forensic evidence remains")
            _require(not name.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp", ".svg", ".mp4",
                     ".webm", ".mov", ".avi", ".tiff", ".tif")) or
                     (relative / name).as_posix() in protected or (relative / name).as_posix() in authorized_frames,
                     "local media remains")
        yield folder, relative, dirs, names


@contextmanager
def _locked_continuation(root, selection):
    """A separate continuation may own other links to the preserved originals."""
    if selection is None:
        yield None
        return
    owner = _relative(selection)
    _require(len(owner.parts) == 2 and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", owner.parts[0])
             and owner.parts[0] != root.name and re.fullmatch(r"[A-Za-z0-9_.-]+", owner.name), "invalid linked continuation")
    child = root.parent / owner.parts[0]
    case = child / "cases" / owner.name
    _require(case.is_dir() and case.resolve(strict=True) == case, "linked continuation case is missing or redirected")
    path = child / ".execute.lock"
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and os.path.samestat(st, path.lstat()) and
                 not os.path.samestat(st, (root / ".execute.lock").lstat()), "unsafe linked continuation lock")
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise JobRetentionRefused("the linked continuation still has an active writer") from exc
        for name, limit in (("status.json", 1024**2), ("result.json", 128 * 1024**2)):
            state = _json(child / name, limit)
            _require(state.get("job_id") == child.name and state.get("state") in {"failed","cancelled","completed"},
                     "linked continuation has no exact terminal engine state")
        yield case
        _require(os.path.samestat(st, path.lstat()), "linked continuation lock changed")
    finally:
        os.close(fd)


class _ContinuationLinks:
    def __init__(self, case):
        self.case = case
        self.job = case.parent.parent
        self.digest = hashlib.sha256()
        self.files = self.aliases = 0
        self.mesh_dirs = [case / "constant/polyMesh"]
        for path in sorted(case.iterdir()):
            if re.fullmatch(r"transient(?:_a[0-9]+)?", path.name) and path.is_dir() and not path.is_symlink():
                self.mesh_dirs.append(path / "constant/polyMesh")
        _require(len(self.mesh_dirs) <= 257, "ambiguous continuation mesh inventory")

    def verify(self, source, st, relative, *, mesh=False):
        if st.st_nlink == 1:
            return
        if mesh:
            candidates = [folder / relative for folder in self.mesh_dirs]
        else:
            _require(len(relative.parts) >= 3 and _time(relative.parts[1]) >= 0 and st.st_nlink == 2,
                     "shared file is outside a retained reconstructed time")
            candidates = [self.case / relative]
        names = []
        for candidate in candidates:
            if candidate.is_file() and candidate.resolve(strict=True) == candidate and os.path.samestat(st, candidate.lstat()):
                names.append(candidate.relative_to(self.job).as_posix())
        _require(len(names) == st.st_nlink - 1 and len(set(names)) == len(names),
                 "the named continuation does not account for every other hardlink")
        self.digest.update(json.dumps([source.as_posix(), st.st_dev, st.st_ino, st.st_nlink, sorted(names)],
                                      separators=(",", ":")).encode() + b"\n")
        self.files += 1
        self.aliases += len(names)

    def receipt(self):
        _require(self.files > 0, "named continuation has no proven shared files")
        return {"jobId": self.job.name, "caseSlug": self.case.name, "sharedFiles": self.files,
                "otherLinks": self.aliases, "pathSetSha256": self.digest.hexdigest()}


def _ordinary_working_copy(name):
    parts = _relative(name).parts
    if len(parts) < 4 or parts[0] != "cases":
        return False
    for part in parts[2:]:
        lower = part.lower()
        if (lower in {"evidence", "frames", "images", "scaled_media", "custom_renders", "meshes", "polymesh"} or
                any(word in lower for word in ("quarantine", "forensic", "cache")) or
                re.fullmatch(r"core(?:\\.[0-9]+)?", lower) or
                lower.endswith((".gz", ".zst", ".zip", ".tar", ".png", ".jpg", ".mp4"))):
            return False
    relative = parts[2:]
    if re.fullmatch(r"transient(?:_a[0-9]+)?", relative[0]):
        relative = relative[1:]
        if relative == ("log.pimpleFoam",):
            return True
    return len(relative) >= 2 and (relative[0] == "postProcessing" or _time(relative[0]) > 0)


def _preserved_mesh_inventory(root, mesh, links=None):
    digest = hashlib.sha256()
    size = count = 0
    for path in sorted(mesh.rglob("*"), key=lambda p: p.as_posix()):
        relative = path.relative_to(mesh)
        if any(re.fullmatch(r"core\.[0-9]+", part) for part in relative.parts):
            continue
        count += 1
        _require(count <= 100_000 and not path.is_symlink(), "unbounded or linked retained mesh")
        name = relative.as_posix()
        st = path.lstat()
        if stat.S_ISDIR(st.st_mode):
            digest.update(f"dir\0{name}\n".encode())
        else:
            _require(stat.S_ISREG(st.st_mode), "special file in retained mesh")
            if links:
                links.verify(path.relative_to(root), st, relative, mesh=True)
            length, sha = _size_and_sha256(path)
            _require(length == st.st_size and _same_file(path, st, st.st_nlink if links else 1), "retained mesh changed during inventory")
            size += length
            digest.update(f"file\0{name}\0{length}\0{sha}\n".encode())
    return {"name": mesh.relative_to(root).as_posix(), "kind": "directory", "byteSize": size,
            "entryCount": count, "treeSha256": digest.hexdigest()}


def _preserved_startup_case_tree(root, directory):
    """Keep an adjacent unreported point, including its original package and raw bytes."""
    tree = root / directory
    _require(tree.is_dir() and tree.resolve(strict=True) == tree, "startup case is absent or linked")
    digest = hashlib.sha256()
    root_stat = tree.lstat()
    digest.update(json.dumps([".", root_stat.st_mode, root_stat.st_dev, root_stat.st_ino]).encode() + b"\n")
    entries = files = logical = allocated = 0

    def walk_error(exc):
        raise exc

    for parent, dirs, names in os.walk(tree, followlinks=False, onerror=walk_error):
        dirs.sort()
        for name in sorted([*dirs, *names]):
            path = Path(parent) / name
            st = path.lstat()
            entries += 1
            _require(entries <= 100_000, "startup case exceeds the named inventory")
            identity = [path.relative_to(tree).as_posix(), st.st_mode, st.st_dev, st.st_ino]
            if stat.S_ISREG(st.st_mode):
                _require(st.st_nlink == 1 and path.resolve() == path, "shared or redirected startup case source")
                size, sha = _size_and_sha256(path)
                _require(size == st.st_size and _same_file(path, st), "startup case changed during inventory")
                files += 1
                logical += size
                allocated += st.st_blocks * 512
                identity.extend([size, sha, st.st_mtime_ns, st.st_ctime_ns])
            else:
                _require(stat.S_ISDIR(st.st_mode), "linked or special file in startup case")
            digest.update(json.dumps(identity, separators=(",", ":")).encode() + b"\n")
    return {"directory": directory.as_posix(), "treeSha256": digest.hexdigest(), "entries": entries,
            "files": files, "byteSize": logical, "allocatedBytes": allocated}


def _preserved_solver_tree(root, directory, linked_case=None, *, startup_only=False):
    """Pin every original entry in one unreported solver; it has no cloud disposition."""
    tree = root / directory
    _require(tree.is_dir() and tree.resolve(strict=True) == tree, "preserved solver is absent or linked")
    digest = hashlib.sha256()
    root_stat = tree.lstat()
    digest.update(json.dumps([".", root_stat.st_mode, root_stat.st_dev, root_stat.st_ino]).encode() + b"\n")
    samples = []
    startup_witness = None
    meshes = {}
    links = _ContinuationLinks(linked_case) if linked_case is not None else None
    entries = files = logical = allocated = 0
    def walk_error(exc):
        raise exc
    coefficient_paths = []
    coefficient_files = {}
    for parent, dirs, names in os.walk(tree, followlinks=False, onerror=walk_error):
        folder = Path(parent)
        dirs.sort()
        for name in sorted([*dirs, *names]):
            path = folder / name
            rel = path.relative_to(tree)
            st = path.lstat()
            if not startup_only and re.fullmatch(r"core\.[0-9]+", name):
                _require(stat.S_ISREG(st.st_mode), "unexpected forensic path type")
                continue
            entries += 1
            _require(entries <= 100_000, "preserved solver exceeds the named inventory")
            identity = [rel.as_posix(), st.st_mode, st.st_dev, st.st_ino]
            if "postProcessing" in rel.parts and force_coefficient_file_generation(name) is not None:
                coefficient_paths.append(rel)
            if stat.S_ISREG(st.st_mode):
                _require((st.st_nlink == 1 or links is not None) and path.resolve() == path, "shared or redirected preserved source")
                if links:
                    links.verify(path.relative_to(root), st, PurePosixPath(directory.name) / rel)
                size, sha = _size_and_sha256(path)
                _require(size == st.st_size and _same_file(path, st, st.st_nlink if links else 1), "preserved source changed during inventory")
                files += 1
                logical += size
                allocated += st.st_blocks * 512
                identity.extend([size, sha, st.st_mtime_ns, st.st_ctime_ns])
                if rel in coefficient_paths:
                    coefficient_files[rel] = (st, size, sha)
                if startup_only and rel.as_posix() == "pressure-initialization.json":
                    _require(0 < size <= 65536, "startup witness is empty or oversized")
                    startup_witness = {"path": path.relative_to(root).as_posix(), "sha256": sha, "byteSize": size}
            elif stat.S_ISLNK(st.st_mode):
                target = path.resolve(strict=True)
                if not target.is_relative_to(tree):
                    _require(name == "polyMesh" and path.parent.name == "constant" and
                             target.is_relative_to(root / "meshes") and target.parts[-2:] == ("constant", "polyMesh"),
                             "preserved solver links into another working source")
                    mesh = target.relative_to(root).as_posix()
                    if mesh not in meshes:
                        meshes[mesh] = _preserved_mesh_inventory(root, target, links)
                identity.extend([os.readlink(path), target.relative_to(root).as_posix()])
            else:
                _require(stat.S_ISDIR(st.st_mode), "special file in preserved solver")
            digest.update(json.dumps(identity, separators=(",", ":")).encode() + b"\n")
    for relative in _current_force_coefficient_paths(coefficient_paths):
        observation = coefficient_files.get(relative)
        _require(observation is not None, "current force coefficient generation is unusable")
        _st, size, sha = observation
        _require(size > 0, "current force coefficient generation is empty")
        samples.append({"path": (tree / relative).relative_to(root).as_posix(), "sha256": sha, "byteSize": size})
    if startup_only:
        _require(linked_case is None and not samples, "startup-only solver has a continuation or coefficient history")
        _require(startup_witness is not None, "startup-only solver has no regular pressure-initialization.json witness")
        witness = {"startupWitness": startup_witness}
        adjacent = directory.with_name(directory.name.removeprefix("transient_"))
        if (root / adjacent).exists() or (root / adjacent).is_symlink():
            witness["startupCase"] = _preserved_startup_case_tree(root, adjacent)
    else:
        _require(samples, "unreported solver has no readable original coefficient history")
        witness = {"sample": min(samples, key=lambda f: ("/steady_initialization/" in f["path"], f["byteSize"], f["path"]))}
    digest.update(json.dumps(meshes, sort_keys=True, separators=(",", ":")).encode())
    return {"directory": directory.as_posix(), "treeSha256": digest.hexdigest(), "entries": entries,
            "files": files, "byteSize": logical, "allocatedBytes": allocated,
            "sharedMeshInventories": list(meshes.values()), **({"linkedContinuation": links.receipt()} if links else {}),
            **witness}


def _inventory(root, proofs, readbacks, kept=None, preserved=None, linked_case=None, *, startup_only=False,
               frames_may_be_absent=False):
    expected = {str(_relative(p["directory"])): p for p in proofs}
    _require(expected and len(expected) == len(proofs), "empty or duplicate evidence identity")
    declared = {} if kept is not None else None
    urans = {key for key, proof in expected.items() if kept is not None and proof.get("regime") == "urans"}
    reported = _result_manifests(root, declared, urans)
    _require(set(reported) == set(expected),
             "engine result and proven point inventory differ")
    found = set()
    if kept is not None:
        kept.update(_kept_images(root, proofs, declared))
    frame_files = {}
    for proof in proofs:
        for entry in proof.get("frameImages", []):
            path = _relative(entry["path"])
            _require(path not in frame_files and path.is_relative_to(_relative(proof["directory"]) / "frames"),
                     "ambiguous separate frame path")
            frame_files[path.as_posix()] = (entry["byteSize"], entry["sha256"])
    frame_dirs = set()
    for name in frame_files:
        parent = PurePosixPath(name).parent
        while "frames" in parent.parts:
            frame_dirs.add(parent.as_posix())
            parent = parent.parent
    # Authenticate the point/solver mapping before admitting its dense
    # processor and time directories. All filesystem entries are still checked.
    authenticated = {key: _local_manifest(root, root / key, expected[key], reported[key], readbacks,
                                          declared[key] if declared is not None else None) for key in expected}
    urans_solvers = {authenticated[key][1] for key in urans}
    keep_root = None
    startup_case = None
    if preserved is not None:
        keep_root = _relative(preserved["directory"])
        case = keep_root.parent
        n = len(expected)
        _require(kept is not None and len(urans) == n and
                 keep_root.name == f"transient_a{n}" and len(case.parts) == 2 and case.parts[0] == "cases" and
                 urans_solvers == {case / f"transient_a{i}" for i in range(n)},
                 "preserved solver is not the next sibling of the fully owned URANS points")
        if startup_only:
            startup_case = case / f"a{n}"
    protected = kept or {}
    protected_dirs = {p.as_posix() for name in protected for p in PurePosixPath(name).parents}
    protected_identities = {(entry["byteSize"], entry["sha256"]) for entry, _ in protected.values()}
    candidates = {}
    for folder, relative, dirs, names in _checked_job_tree(root, kept, authenticated, urans_solvers,
                                                         preserve_solver=keep_root, startup_case=startup_case,
                                                         authorized_frames=frame_files):
        if folder.name != "evidence" and "evidence_manifest.json" not in names:
            continue
        key = relative.as_posix()
        _require(key in expected and "evidence_manifest.json" in names, "unowned evidence directory")
        _require(all((d == "scaled_media" and (relative / d).as_posix() in protected_dirs) or
                     (d == "frames" and (relative / d).as_posix() in frame_dirs) for d in dirs)
                 and set(names) == {"evidence_manifest.json", "brokered_hub_binding.database.json",
                 "brokered_local_reclaim.intent.json", "brokered_local_reclaim.json"}, "extra local evidence remains")
        found.add(key)
        case, post, members = authenticated[key]
        post_dir = root / post
        latest = max((_time(t.name) for t in post_dir.iterdir() if t.is_dir() and not t.is_symlink()
                      and (t / "U").is_file() and (t / "p").is_file()), default=-1) if post_dir.is_dir() else -1
        for member in members:
            live = _live_member(member, latest, post.name if key in urans else None)
            if live is None:
                continue
            path = root / post / live
            if ((kept is not None and (member["byteSize"], member["sha256"]) in protected_identities) or
                    path.relative_to(root).as_posix() in protected or path in candidates or
                    not path.is_file() or path.resolve() != path):
                continue
            info = path.stat()
            if info.st_nlink != 1 or not stat.S_ISREG(info.st_mode) or info.st_size != member["byteSize"]:
                continue
            if _size_and_sha256(path) == (info.st_size, member["sha256"]):
                candidates[path] = (member["sha256"], info)
    for name, (size, checksum) in frame_files.items():
        path = root / name
        if not path.exists() or path.is_symlink():
            _require(frames_may_be_absent, "registered frame image disappeared before reclaim")
            continue
        st = path.lstat()
        _require(st.st_nlink == 1 and stat.S_ISREG(st.st_mode) and st.st_size == size and
                 _size_and_sha256(path) == (size, checksum) and _same_file(path, st),
                 "separate frame image bytes differ from registered custody")
        candidates[path] = (checksum, st)
    _require(found == set(expected), "expected evidence directory missing")
    if keep_root is not None:
        _require(all(path.relative_to(root).parts[:3] not in (keep_root.parts, startup_case.parts if startup_case else ())
                     for path in candidates),
                 "candidate overlaps the preserved solver")
        preserved.update(_preserved_solver_tree(root, keep_root, linked_case, startup_only=startup_only))
    return candidates


def _historical_inventory(root, proofs, readbacks, kept, resuming, samples):
    """Retire only the bundle and its authenticated raw members inside the original evidence directory."""
    from .evidence_store import verify_local_archive_manifest_members

    expected = {_relative(p["directory"]): p for p in proofs}
    _require(expected and len(proofs) == len(expected), "empty or duplicate historical source")
    urans = {path.as_posix() for path, p in expected.items() if p.get("regime") == "urans"}
    declared = {} if kept is not None else None
    reported = _result_manifests(root, declared, urans)
    _require(set(reported) == {path.as_posix() for path in expected}, "uncovered or competing terminal point")
    if kept is not None:
        kept.update(_kept_images(root, proofs, declared))
    files = {}
    raw_members = {}
    archives = {}
    authenticated = {}
    marker_name = "historical_raw_custody.database.json"
    for directory, proof in expected.items():
        key = directory.as_posix()
        folder = root / directory
        _require(folder.resolve(strict=True) == folder, "unsafe evidence directory")
        images = declared[key] if declared is not None else None
        custody = proof.get("historicalRaw")
        if custody is None:
            authenticated[key] = _local_manifest(root, folder, proof, reported[key], readbacks, images)
            continue

        mf = folder / "evidence_manifest.json"
        st = mf.lstat()
        _require(stat.S_ISREG(st.st_mode) and st.st_size == proof["manifestByteSize"] == custody["manifest_bytes"]
                 and st.st_size <= MAX_EVIDENCE_MANIFEST_BYTES, "original manifest size changed")
        data = mf.read_bytes()
        _require(hashlib.sha256(data).hexdigest() == proof["manifestSha256"] == custody["manifest_sha256"]
                 and custody["sim_job_id"] == root.name and proof["generation"] == custody["generation"],
                 "historical manifest or generation changed")
        checked = _checked_point_manifest(root, directory, proof, reported[key], images, data,
                                          custody["stored_bytes"], custody["stored_sha256"])
        authenticated[key] = checked
        _require(not _RAW_DIRS.intersection(json.loads(data).get("bundleExcludes", [])),
                 "candidate raw subtree is excluded from archive")
        members = {_relative(m["path"]): (m["byteSize"], m["sha256"]) for m in checked[2]}
        _require(len(members) == len(checked[2]), "ambiguous historical manifest members")
        raw_members[directory] = members
        forces = {name for kind, name, _, _ in reported[key] if kind == "force_coefficients"}
        force_paths = [
            name for name in members
            if name.parts[0] in _RAW_DIRS and name.as_posix() in forces
        ]
        current_force_paths = _current_force_coefficient_paths(
            force_paths, reject_unrecognized=True,
        )
        current_force_names = {path.as_posix() for path in current_force_paths}
        for path in current_force_paths:
            _require(members[path][0] > 0, "current force coefficient member is empty")
        # Prefer the current coefficient generation. Break ties among distinct
        # output directories deterministically by size and path.
        candidate_paths = current_force_paths or [
            name for name in members if name.parts[0] in _RAW_DIRS
        ]
        candidates = [
            (name.as_posix() not in current_force_names, size, name.as_posix(), sha)
            for name in candidate_paths
            for size, sha in [members[name]]
        ]
        sample = None
        if candidates:
            _, size, name, checksum = min(candidates)
            sample = {"path": name, "byteSize": size, "sha256": checksum}
        signature = custody["point_content_signature"]
        samples[signature] = sample
        marker = folder / marker_name
        if marker.exists():
            _require(_json(marker, 8192) == {"version": 1, "directory": key, "receipt": custody},
                     "historical marker names a different source")
        archive = folder / "engine_evidence.tar.zst"
        if archive.exists():
            st = archive.lstat()
            _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size == custody["stored_bytes"],
                     "historical archive is shared or changed")
            archives[archive] = (st, mf, custody)
        else:
            _require(resuming and marker.exists(), "original archive disappeared before a verified intent")
        if readbacks is not None:
            rb = readbacks["historical:" + signature]
            _require((rb["generation"], rb["storedSha256"], rb["storedByteSize"]) ==
                     (custody["generation"], custody["stored_sha256"], custody["stored_bytes"]),
                     "historical readback differs")
            _require("verifiedMember" in rb and rb["verifiedMember"] == sample, "registered member readback differs from original manifest")

    found = set()
    protected = kept or {}
    urans_solvers = {authenticated[key][1] for key in urans}
    for folder, relative, dirs, names in _checked_job_tree(root, kept, authenticated, urans_solvers, raw_members):
        if folder.name == "evidence" or "evidence_manifest.json" in names:
            _require(relative in expected and "evidence_manifest.json" in names, "unowned or incomplete evidence directory")
            found.add(relative)
            if relative in raw_members:
                _require(set(names) <= {"evidence_manifest.json", "engine_evidence.tar.zst", marker_name}
                         and set(dirs) <= _RAW_DIRS | {"scaled_media", "frames"}, "unaccounted historical evidence")
            else:
                _require(set(names) == {"brokered_hub_binding.database.json", "brokered_local_reclaim.intent.json",
                                       "brokered_local_reclaim.json", "evidence_manifest.json"}
                         and set(dirs) <= {"scaled_media"}, "ordinary sibling still has unaccounted source")
            continue
        directory = next((parent for parent in relative.parents if parent in raw_members), None)
        if directory is None or relative.relative_to(directory).parts[0] not in _RAW_DIRS:
            continue
        for name in names:
            path = folder / name
            _require(name != "core" and not re.fullmatch(r"core\.[0-9]+", name), "forensic file under raw path")
            st = path.lstat()
            entry = raw_members[directory].get(path.relative_to(root / directory))
            _require(entry and st.st_nlink == 1 and entry[0] == st.st_size and _size_and_sha256(path) == entry,
                     "unlisted, shared or different original raw file")
            files[path] = (entry[1], st)
    _require(found == set(expected), "expected evidence directory is missing")
    # Refuse uncovered jobs before the expensive full archive pass. All bytes still
    # have to verify under the same lock before any restore marker or unlink.
    for archive, (st, manifest_path, custody) in archives.items():
        manifest = manifest_path.read_bytes()
        _require(hashlib.sha256(manifest).hexdigest() == custody["manifest_sha256"] and _same_file(archive, st),
                 "historical source changed during preflight")
        rec, count = verify_local_archive_manifest_members(archive, expected_manifest=manifest, level=custody["zstd_level"])
        _require((rec.stored_sha256, rec.tar_sha256, rec.tar_size, count) ==
                 (custody["stored_sha256"], custody["tar_sha256"], custody["tar_bytes"], custody["bundled_file_count"]),
                 "local full archive differs from immutable custody")
        files[archive] = (rec.stored_sha256, st)
    return files


def _same_file(path, original, expected_links=1):
    current = path.lstat()
    return (path.resolve() == path and os.path.samestat(current, original) and original.st_nlink == current.st_nlink == expected_links and
            current.st_size == original.st_size and current.st_mtime_ns == original.st_mtime_ns and
            current.st_ctime_ns == original.st_ctime_ns)


def _allocation(root, rows, files, stored, receipt_files=None):
    parents = {root, *((root / _relative(name)).parent for name, _, _ in rows)}
    directory_bytes = sum(p.stat().st_blocks * 512 for p in parents)
    volume = os.statvfs(root)
    free = volume.f_frsize * volume.f_bfree
    receipts = receipt_files or [root / f"closed_progressive_duplicate_files.{kind}.json" for kind in ("intent", "complete")]
    receipt_bytes = sum(p.lstat().st_blocks * 512 for p in receipts if p.exists())
    if stored is None:
        return {**({"originalReceiptAllocatedBytes":receipt_bytes} if receipt_bytes else {}), "fileAllocatedBytes": sum(st.st_blocks * 512 for _, st in files.values()),
                "directoryBytesBefore": directory_bytes, "filesystemFreeBefore": free}
    baseline = stored.get("allocationBaseline")
    if not baseline:
        return None
    receipt_bytes -= baseline.get("originalReceiptAllocatedBytes", 0)
    directory_delta = directory_bytes - baseline["directoryBytesBefore"]
    return {**baseline, "receiptAllocatedBytes": receipt_bytes, "directoryAllocatedDelta": directory_delta,
            "netAttributedAllocatedBytes": baseline["fileAllocatedBytes"] - receipt_bytes - directory_delta,
            "filesystemFreeObserved": free, "filesystemFreeDelta": free - baseline["filesystemFreeBefore"]}


def reclaim_closed_progressive_files(job_root: Path, proofs: list[dict], expected_plan: str | None = None,
                                     readbacks: list[dict] | None = None, *, lock_identity: list[int] | None = None,
                                     preserve_solver: str | None = None, linked_continuation: str | None = None,
                                     include_working_paths: bool = False, startup_only: bool = False):
    """Preview without writes; apply rechecks under the solver lock.

    Explicit startup-only preservation pins initialization bytes instead of a
    coefficient sample. It does not give the unreported point evidence custody.
    """
    _require(type(startup_only) is bool and (not startup_only or
             isinstance(preserve_solver, str) and linked_continuation is None and not include_working_paths),
             "startup-only preservation requires an explicit ordinary sibling scope")
    if not job_root.exists() and not job_root.is_symlink():
        _require(not startup_only, "startup-only preserved job is absent")
        return {"job_id": job_root.name, "state": "absent", "bytes": 0, "files": 0, "plan": None}
    _require(job_root.is_dir() and not job_root.is_symlink(), "unsafe job directory")
    try:
        _require(linked_continuation is None or preserve_solver is not None, "continuation links require a preserved solver")
        with (_job_retention_guard(job_root) if expected_plan is not None else nullcontext()), \
                _locked_continuation(job_root, linked_continuation) as linked_case:
            if lock_identity is not None:
                held = (job_root / ".execute.lock").lstat()
                _require(stat.S_ISREG(held.st_mode) and [held.st_dev, held.st_ino] == lock_identity,
                         "execution lock differs from the worker namespace")

            historic = [p for p in proofs if p.get("historicalRaw")]
            prefix = "closed_progressive_historical_raw_files" if historic else "closed_progressive_duplicate_files"
            if preserve_solver is not None:
                _require(not historic and all(p.get("regime") == "urans" and "keepMedia" in p for p in proofs),
                         "preserving a solver requires all ordinary named URANS source proofs")
                prefix = "closed_progressive_sibling_files"
            intent_file = job_root / (prefix+".intent.json")
            done_file = job_root / (prefix+".complete.json")
            stored = _json(intent_file, 32 * 1024**2) if intent_file.exists() else None
            markers = {job_root/_relative(p["directory"])/"historical_raw_custody.database.json":
                       {"version":1,"directory":p["directory"],"receipt":p["historicalRaw"]} for p in historic}
            receipt_files=[intent_file,done_file,*markers]
            authenticated = None
            if expected_plan is not None:
                authenticated = {(r["brokeredUploadId"] if "brokeredUploadId" in r else "historical:"+r["historicalPointSignature"]):r for r in readbacks or []}
                expected_keys={p["brokeredUploadId"] if "brokeredUploadId" in p else "historical:"+p["historicalRaw"]["point_content_signature"] for p in proofs}
                _require(len(authenticated)==len(proofs)==len(readbacks or []) and set(authenticated)==expected_keys, "missing exhaustive fresh readback")
            keep_requested = any("keepMedia" in p for p in proofs)
            _require(not keep_requested or all("keepMedia" in p for p in proofs), "incomplete media keep-set")
            kept = {} if keep_requested else None
            samples={}
            preserved = {"directory": preserve_solver} if preserve_solver is not None else None
            def inventory(keep, original=None, frames_may_be_absent=False):
                return (_historical_inventory(job_root, proofs, authenticated, keep, intent_file.exists(), samples)
                        if historic else _inventory(job_root, proofs, authenticated, keep, original, linked_case,
                                                    startup_only=startup_only, frames_may_be_absent=frames_may_be_absent))
            files = inventory(kept, preserved)
            kept_rows = [entry for entry, _ in (kept or {}).values()]
            current = {path.relative_to(job_root).as_posix(): [sha, st.st_size] for path, (sha, st) in files.items()}
            rows = stored["files"] if stored is not None else [[name, *current[name]] for name in sorted(current)]
            if not historic:
                frame_paths = {path.relative_to(job_root).as_posix()
                               for path in files if "frames" in path.relative_to(job_root).parts}
                _require(all(_ordinary_working_copy(row[0]) or row[0] in frame_paths for row in rows),
                         "ordinary plan contains cache, raw, forensic or unsupported working paths")
            fingerprint = [proofs, rows, kept_rows] if keep_requested else [proofs, rows]
            if preserved is not None:
                fingerprint.append({"preservedSolver": preserved})
            if startup_only:
                fingerprint.append({"startupOnly": True})
            digest = hashlib.sha256(json.dumps(fingerprint, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            total = sum(row[2] for row in rows)
            receipt = {"job_id": job_root.name, "plan": digest, "bytes": total, "files": len(rows)}
            if preserved is not None:
                receipt["preservedSolver"] = preserved
            if startup_only:
                receipt["startupOnly"] = True
            extra = {"mediaFiles": kept_rows, "workingPaths": [name for name, _, _ in rows],
                     "plannedAllocatedBytes": sum(info.st_blocks * 512 for _, info in files.values())
                     if stored is None else stored["allocationBaseline"]["fileAllocatedBytes"]} if keep_requested else {}
            if include_working_paths and not keep_requested:
                extra = {"workingPaths": [name for name, _, _ in rows],
                         "plannedAllocatedBytes": sum(st.st_blocks * 512 for _, st in files.values()) if stored is None else
                                                  stored["allocationBaseline"]["fileAllocatedBytes"]}
            if include_working_paths and stored is not None and done_file.is_file() and not historic and preserve_solver is None:
                # This exact list is part of the plan fingerprint checked below on replay.
                extra["workingFilesSha256"] = hashlib.sha256(
                    json.dumps(rows, separators=(",", ":")).encode()
                ).hexdigest()
            if historic:
                extra.pop("workingPaths",None)
                extra["historicalSamples"]=samples.copy()
                extra["historicalPathsSha256"]=hashlib.sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest()
                extra["plannedAllocatedBytes"]=(sum(st.st_blocks*512 for _,st in files.values()) if stored is None else
                                                stored["allocationBaseline"]["fileAllocatedBytes"])
            if stored is not None:
                _require(stored.get("job_id") == job_root.name and stored.get("plan") == digest and
                         stored.get("preservedSolver") == preserved and
                         (stored.get("startupOnly") is True if startup_only else "startupOnly" not in stored),
                         "reclaim intent changed")
                intended = {name: [sha, size] for name, sha, size in rows}
                _require(all(intended.get(name) == identity for name, identity in current.items()), "reclaim plan grew or changed")
                for name in intended.keys() - current.keys():
                    missing = job_root / _relative(name)
                    _require(not missing.exists() and not missing.is_symlink(), "previously inventoried file changed")
            if done_file.exists():
                _require(stored is not None and _json(done_file, 65536) == receipt, "completed receipt changed")
                _require(expected_plan is None or expected_plan == digest, "completed plan mismatch")
                restored_bytes = 0
                restore_ledger = job_root / "closed_progressive_working_file_restores"
                if not historic and preserve_solver is None and (restore_ledger.exists() or restore_ledger.is_symlink()):
                    from .working_file_recovery import restored_working_files
                    records, restored_bytes = restored_working_files(job_root, digest, rows, proofs, files)
                    receipt_files.extend(records)
                else:
                    _require(not files, "completed receipt or files changed")
                allocation = _allocation(job_root, rows, files, stored, receipt_files)
                if allocation is not None and restored_bytes:
                    allocation["restoredWorkingFileAllocatedBytes"] = restored_bytes
                    allocation["netAttributedAllocatedBytes"] -= restored_bytes
                return {**receipt, **extra, "state": "planned" if expected_plan is None else "reclaimed", "replayed": True,
                        "allocation": allocation}
            if expected_plan is None:
                return {**receipt, **extra, "state": "planned", "replayed": False}
            _require(digest == expected_plan, "job changed after preflight")
            for path, (_, info) in files.items():
                _require(_same_file(path, info), "source changed before unlink")
            for name, (_, st) in (kept or {}).items():
                _require(_same_file(job_root / name, st), "retained image changed before reclaim")
            if historic or preserved is not None:
                now = datetime.now(timezone.utc)
                for readback in authenticated.values():
                    verified_at = datetime.fromisoformat(readback["verifiedAt"].replace("Z", "+00:00"))
                    _require(-5 <= (now - verified_at).total_seconds() <= 1200,
                             "registered restore proof expired during filesystem preflight")
            if preserved is not None:
                _require(_preserved_solver_tree(job_root, _relative(preserve_solver), linked_case,
                                               startup_only=startup_only) == preserved,
                         "unreported solver changed before signed sibling removal")
            if stored is None:
                stored = {"job_id": job_root.name, "plan": digest, "files": rows,
                          "allocationBaseline": _allocation(job_root, rows, files, None, receipt_files)}
                if preserved is not None:
                    stored["preservedSolver"] = preserved
                if startup_only:
                    stored["startupOnly"] = True
            _atomic_create_json(intent_file, stored)
            # All folders, files and remote readbacks have passed under this job lock.
            for marker,payload in markers.items():
                _atomic_create_json(marker,payload)
            _require(all(_json(m,8192)==v for m,v in markers.items()),"historical restore markers are not durable")
            for path, (_, info) in files.items():
                _require(_same_file(path, info), "source changed while reclaiming")
                path.unlink()
            # A completed receipt can outlive a power loss only after its directory removals can.
            for parent in { (job_root / name).parent for name, _, _ in rows }:
                fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            if kept is not None:
                after = {}
                retained_after = {"directory": preserve_solver} if preserved is not None else None
                _require(not inventory(after, retained_after, frames_may_be_absent=True) and retained_after == preserved and
                         [entry for entry, _ in after.values()] == kept_rows and
                         all(_same_file(job_root / name, st) for name, (_, st) in kept.items()),
                         "retained media or working-file set changed during reclaim")
            if historic and kept is None:
                _require(not inventory(None), "historical raw files remain after reclaim")
            _atomic_create_json(done_file, receipt)
            return {**receipt, **extra, "state": "reclaimed", "replayed": False,
                    "allocation": _allocation(job_root, rows, files, stored, receipt_files)}
    except (OSError, KeyError, ValueError, TypeError, EvidenceCleanupError) as exc:
        raise JobRetentionRefused(f"closed progressive inventory could not be proven: {exc}") from exc
