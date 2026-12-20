"""Read-only adoption of actual survivors of a legacy full case strip.

This never writes a strip marker or an ordinary reclamation receipt. A basename
is not custody: every remaining solver file must match its own bundled member.
Only exact current registered v8 renditions may use separate cloud custody
instead of absent archive membership. Unknown files still hold the execution.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
from decimal import Decimal
from pathlib import PurePosixPath

from .automatic_retention import inode, manifest_identity, regular_json, require
from .closed_progressive_retention import _kept_images, _local_manifest, _relative, _result_manifests
from .evidence_store import manifest_bundle_member_set_sha256


KIND = "legacy-closed-rans-inventory"
_FIELDS = frozenset(("vorticity", "turbulent_viscosity", "turbulent_kinetic_energy", "velocity_x",
                     "velocity_y", "pressure", "pressure_coefficient", "velocity_magnitude"))
_CONTROL = frozenset(("request.json", "result.json", "runtime.json", "status.json", ".execute.lock",
                      ".publication.lock", ".execution-owner.json", ".stripped.json"))
_LEDGERS = frozenset(("evidence_manifest.json", "brokered_hub_binding.database.json",
                      "brokered_local_reclaim.json", "brokered_local_reclaim.intent.json"))


def _wire(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()


def _strict_value(value):
    """Return a type-preserving key for JSON values used in polar records."""
    kind = type(value)
    if kind is dict:
        require(all(type(key) is str for key in value), "legacy polar has a non-string record key")
        return ("object", tuple((key, _strict_value(item)) for key, item in sorted(value.items())))
    if kind is list:
        return ("array", tuple(_strict_value(item) for item in value))
    if kind is str:
        return ("string", value)
    if kind is bool:
        return ("boolean", value)
    if kind is int:
        return ("integer", value)
    if kind is float:
        require(math.isfinite(value), "legacy polar contains a non-finite number")
        return ("number", value.hex())
    require(value is None, "legacy polar contains an unsupported value type")
    return ("null",)


def _polar_attempts(polar):
    """Authenticate one polar's records while ignoring only list order."""
    require(type(polar) is dict and type(polar.get("points")) is list and
            type(polar.get("attempts")) is list, "legacy polar has invalid point lists")
    points, attempts = polar["points"], polar["attempts"]
    require(len(points) == len(attempts), "legacy polar point counts differ")

    def indexed(records):
        result = {}
        for record in records:
            require(type(record) is dict, "legacy polar record has an invalid type")
            aoa = record.get("aoa_deg")
            require(type(aoa) in (int, float) and (type(aoa) is int or math.isfinite(aoa)),
                    "legacy polar record has a non-finite or invalid AoA")
            try:
                aoa_key = Decimal(str(aoa))
            except (ArithmeticError, ValueError):
                require(False, "legacy polar record has an invalid AoA")
            require(aoa_key not in result, "legacy polar contains a duplicate AoA")
            result[aoa_key] = _strict_value(record)
        return result

    point_records, attempt_records = indexed(points), indexed(attempts)
    require(point_records.keys() == attempt_records.keys(), "legacy polar point/attempt AoAs differ")
    require(all(point_records[aoa] == attempt_records[aoa] for aoa in point_records),
            "legacy polar point/attempt records differ")
    return attempts


def _member_path(case, path, point):
    """Map only versioned archive members to their exact live owner."""
    name = _relative(path)
    if (re.fullmatch(r"scaled_media/default_v1_zoom2/v8/[^/]+", name.as_posix()) and
            re.fullmatch(r"a[0-9]+", point)):
        return (case / point / "evidence" / name).as_posix()
    for archived, live in (("openfoam/system", case / "system"),
                           ("openfoam/constant", case / "constant"),
                           (f"openfoam/logs/{case.name}", case),
                           (f"openfoam/pressure_initialization/{case.name}", case / "pressure_initialization"),
                           ("time_directories", case)):
        prefix = PurePosixPath(archived)
        if name.is_relative_to(prefix) and name != prefix:
            return (live / name.relative_to(prefix)).as_posix()
    return None


def _selected_v8(root, proofs, declared, media_files, sources):
    """Independent field/id/point binding from the trusted DB keep-set.

    This only permits read-only inventory. Removal additionally requires every
    selected receipt and its fresh cloud challenge in verify().
    """
    selected = {}
    ids = [row.get("id") for proof in proofs for row in proof["keepMedia"] if "id" in row]
    for proof in proofs:
        place = proof["directory"]
        for row in proof["keepMedia"]:
            identity = (row["field"], row.get("kind", "image"), row.get("role", "instantaneous"))
            original = declared[place][identity]
            path = row["path"]
            if path == original:
                continue
            native = PurePosixPath(original)
            source = sources[place]
            require(row["field"] in _FIELDS and identity[1:] == ("image", "instantaneous") and
                    path == place + "/scaled_media/default_v1_zoom2/v8/" + native.name and
                    native.parent.name == "images" and re.fullmatch(r"a[0-9]+", native.parent.parent.name) and
                    place == (native.parent.parent / "evidence").as_posix(),
                    "legacy selected media has no exact v8 field owner")
            media_id = row.get("id")
            require(isinstance(media_id, str) and re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", media_id) and
                    ids.count(media_id) == 1 and path not in selected and
                    row.get("resultId") == source["remoteResultId"] and
                    row.get("attemptId") == source["remoteResultAttemptId"],
                    "legacy selected media differs from its registered id or original owner")
            require(path in media_files and (row["sha256"], row["byteSize"]) ==
                    (media_files[path]["sha256"], media_files[path]["byteSize"]),
                    "legacy selected bytes differ from their registered field")
            selected[path] = {"mediaId": media_id, "path": f"jobs/{root.name}/{path}",
                "sha256": row["sha256"], "byteSize": row["byteSize"], "mimeType": "image/png",
                "remoteResultId": row["resultId"], "remoteAttemptId": row["attemptId"]}
    return selected


def inventory(root, proofs, *, readbacks=None, scientific_points=None):
    """Authenticate manifests/ledgers and enumerate current regular-file bytes.

    Callers hold the native execution and publication locks. The inventory is
    distinct from both the old strip report and an ordinary duplicate-file plan.
    """
    require(isinstance(proofs, list) and 1 <= len(proofs) <= 32 and
            all(not p.get("historicalRaw") and "regime" not in p and "keepMedia" in p for p in proofs),
            "legacy adoption requires complete steady RANS original-media proofs")
    expected = {p["directory"]: p for p in proofs}
    require(len(expected) == len(proofs) and all(re.fullmatch(
        r"cases/[^/]+/(?:a[0-9]+|attempt-[a-f0-9]{32})/evidence", path) for path in expected),
        "legacy attempt inventory is ambiguous")
    declared = {}
    reported = _result_manifests(root, declared)
    require(set(reported) == set(expected), "legacy engine and archive attempt inventories differ")
    reads = None
    if readbacks is not None:
        reads = {r["brokeredUploadId"]: r for r in readbacks}
        require(len(reads) == len(readbacks) == len(proofs) and
                set(reads) == {p["brokeredUploadId"] for p in proofs}, "incomplete legacy archive readback")
    copies, sources, manifests = {}, {}, {}
    for place, proof in expected.items():
        raw, manifest = manifest_identity(root, proof)
        require(manifest.get("methodKey") == "openfoam.rans" and manifest.get("unsteady") is False,
                "legacy manifest is not steady RANS")
        case, post, members = _local_manifest(root, root / place, proof, reported[place], reads, declared[place])
        require(post == case, "legacy RANS solver path differs")
        if reads is not None:
            count, digest = manifest_bundle_member_set_sha256(raw)
            restore = reads[proof["brokeredUploadId"]]["restored"]
            require((restore["manifestSha256"], restore["memberCount"], restore["memberSetSha256"]) ==
                    (proof["manifestSha256"], count, digest), "legacy all-member restore differs")
        for member in members:
            live = _member_path(case, member["path"], PurePosixPath(place).parent.name)
            if live is not None:
                copies.setdefault(live, set()).add((member["byteSize"], member["sha256"]))
        _, ack = regular_json(root / place / "brokered_hub_binding.database.json", 65536)
        sources[place] = ack["authorization"]["receipt"]["source"]
        manifests[place] = manifest
    kept = _kept_images(root, proofs, declared)
    _, request = regular_json(root / "request.json", 2 * 1024**2)
    _, result = regular_json(root / "result.json", 128 * 1024**2)
    _, status = regular_json(root / "status.json", 1024**2)
    require(request.get("execution_id") == result["job_id"] == status["job_id"] == root.name and
            result["state"] == status["state"] == status["phase"] == "completed" and
            status["completed_cases"] == status["total_cases"] == len(proofs) and
            status["active_pids"] == [] and status["active_solver"] is None and status["active_case_slug"] is None and
            status["cpu_tokens_held"] == status["cpu_tokens_waiting"] == 0,
            "legacy execution is not completely idle")
    science = None if scientific_points is None else {p["attemptId"]: p for p in scientific_points}
    if science is not None:
        require(len(science) == len(scientific_points) == len(proofs), "incomplete legacy scientific inventory")
    remaining = set(expected)
    original_paths = set()
    require(type(result.get("polars")) is list, "legacy result has invalid polars")
    for polar in result["polars"]:
        for point in _polar_attempts(polar):
            # accepted/needs_urans is an ingestion-owned classification, bound
            # by the controller. Never rewrite the signed producer record or
            # relax these physical checks to accommodate that classification.
            require(point.get("method_key") == "openfoam.rans" and point.get("unsteady") is False and
                    point.get("converged") is True and point.get("error") is None and
                    point.get("stalled", False) is False and not point.get("mean_images") and not point.get("video"),
                    "legacy job contains an unconverged, stalled or non-steady-RANS attempt")
            records = [a for a in point["evidence_artifacts"] if a["kind"] == "manifest"]
            require(len(records) == 1, "legacy attempt has no unique manifest")
            place = str(PurePosixPath("cases") / point["case_slug"] / PurePosixPath(records[0]["path"]).parent)
            require(place in remaining, "legacy attempt is duplicate or unowned")
            remaining.remove(place)
            source, manifest = sources[place], manifests[place]
            require(source["engineJobId"] == root.name and source["engineCaseSlug"] == point["case_slug"] and
                    source["aoaDeg"] == manifest["aoaDeg"] == point["aoa_deg"], "legacy signed angle differs")
            media = declared[place]
            require(len(media) == 8 and {field for field, kind, role in media} == _FIELDS and
                    all((kind, role) == ("image", "instantaneous") for field, kind, role in media),
                    "legacy attempt does not have eight original PNGs")
            original_paths.update(media.values())
            if science is not None:
                saved = science.pop(source["remoteResultAttemptId"], None)
                require(saved is not None and saved["resultId"] == source["remoteResultId"] and
                        saved["pointSignature"] == source["progressiveEvidence"]["pointContentSignature"] and
                        saved["regime"] == "rans" and saved["status"] == "done" and
                        all(Decimal(str(point[key])) == Decimal(saved[column]) for key, column in
                            (("aoa_deg", "aoa"), ("cl", "cl"), ("cd", "cd"), ("cm", "cm"))),
                        "legacy scientific values differ from their exact attempt")
    require(not remaining and (science is None or not science), "legacy attempt coverage is incomplete")
    selected = _selected_v8(root, proofs, declared, {path: record for path, (record, _) in kept.items()}, sources)
    # Missing membership alone may use current selected custody. A conflicting
    # archived member may never be replaced by a separately uploaded rendition.
    for path, (record, _) in kept.items():
        if path not in original_paths:
            archived = copies.get(path, set())
            identity = (record["byteSize"], record["sha256"])
            require((not archived and path in selected) or
                    (identity in archived and (path not in selected or archived == {identity})),
                    "scaled legacy media has no exact archived byte proof")
    for path in (root / "continuation-metadata").glob("*"):
        require(re.fullmatch(r"[a-f0-9]{64}\.json", path.name), "unknown legacy continuation metadata")
        _, value = regular_json(path, 128 * 1024**2)
        require(value.get("job_id") == root.name and value.get("schema_version") == 1 and value.get("polars") and
                all(any(saved["attempts"] == p["attempts"] and saved["points"] == p["points"] for p in result["polars"])
                    for saved in value["polars"]), "unreported legacy continuation evidence")
    files, allocated, total = [], root.lstat().st_blocks * 512, 0
    device = root.lstat().st_dev
    stack = [root]
    directories = 0
    while stack:
        folder = stack.pop()
        directories += 1
        require(directories + len(files) <= 16384, "legacy inventory exceeds its bound")
        with os.scandir(folder) as entries:
            for entry in entries:
                path = folder / entry.name
                relative = path.relative_to(root).as_posix()
                st = entry.stat(follow_symlinks=False)
                require(st.st_dev == device, "foreign mount in legacy inventory")
                allocated += st.st_blocks * 512
                if stat.S_ISDIR(st.st_mode):
                    require(path.resolve(strict=True) == path, "redirected legacy directory")
                    stack.append(path)
                    continue
                require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "linked or special legacy evidence")
                allowed_control = relative in _CONTROL or relative.startswith("continuation-metadata/")
                allowed_ledger = any(relative == place + "/" + name for place in expected for name in _LEDGERS)
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
                    held = os.fstat(stream.fileno())
                    require(os.path.samestat(held, st), "legacy source changed during open")
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    after = path.lstat()
                    require(os.path.samestat(st, after) and st.st_size == after.st_size and
                            st.st_mtime_ns == after.st_mtime_ns and st.st_ctime_ns == after.st_ctime_ns,
                            "legacy source changed during read")
                rendition = selected.get(relative)
                exact_selected = rendition is not None and (st.st_size, digest) == (rendition["byteSize"], rendition["sha256"])
                require(allowed_control or allowed_ledger or relative in original_paths or exact_selected or
                        (st.st_size, digest) in copies.get(relative, set()),
                        "legacy original has no exact archived byte proof")
                files.append({"path": relative, "byteSize": st.st_size, "sha256": digest})
                total += st.st_size
    files.sort(key=lambda f: f["path"])
    return {"version": 1, "kind": KIND, "job": root.name, "files": files,
            "inventorySha256": hashlib.sha256(_wire(files)).hexdigest(), "bytes": total,
            "allocatedBytes": allocated, "mediaFiles": [row for row, _ in kept.values()], "scientificResult": result}


def verify(root, packet):
    """Fresh all-member scientific and independent original-media verification."""
    from .worker_retirement import _media_authority
    require(hashlib.sha256(_wire(packet["scientificPoints"])).hexdigest() == packet["adoption"]["scientificSha256"],
            "legacy scientific inventory digest changed")
    current = inventory(root, packet["manifests"], readbacks=packet["readbacks"],
                        scientific_points=packet["scientificPoints"])
    require(current["inventorySha256"] == packet["adoption"]["inventorySha256"], "legacy inventory changed")
    declared, sources = {}, {}
    for proof in packet["manifests"]:
        _, ack = regular_json(root / proof["directory"] / "brokered_hub_binding.database.json", 65536)
        sources[proof["directory"]] = ack["authorization"]["receipt"]["source"]
    _result_manifests(root, declared)
    originals = {}
    for place, media in declared.items():
        for path in media.values():
            require(path not in originals, "overlapping legacy originals")
            originals[path] = (sources[place], "image/png")
    media_files = {f["path"]: f for f in current["mediaFiles"]}
    selected = packet.get("selectedMedia", [])
    selected_inventory = packet.get("selectedMediaInventory", ())
    required = _selected_v8(root, packet["manifests"], declared, media_files, sources)
    require(isinstance(selected, list) and len(selected) == len(required) and
            isinstance(selected_inventory, (list, tuple)) and len(selected_inventory) == len(required) and
            all(isinstance(row, dict) for row in selected_inventory) and
            sorted(selected_inventory, key=lambda row: row.get("mediaId", "")) ==
            sorted(required.values(), key=lambda row: row["mediaId"]),
            "legacy selected custody does not cover the exact current registered fields")
    if selected:
        require(isinstance(selected_inventory, list), "missing selected legacy media inventory")
        for row in selected:
            source = row.get("receipt", {}).get("source", {}) if isinstance(row, dict) else {}
            path = source.get("path") if isinstance(source, dict) else None
            require(isinstance(path, str) and re.fullmatch(
                rf"jobs/{re.escape(root.name)}/cases/[^/]+/a[0-9]+/evidence/"
                r"scaled_media/default_v1_zoom2/v8/[^/]+", path),
                "legacy selected media is not an exact v8 rendition")
    authority = _media_authority(root, packet["originalMedia"], selected, originals, media_files,
                                 selected_inventory)
    return {"legacyFiles": {f["path"]: {(f["byteSize"], f["sha256"])} for f in current["files"]},
            "mediaAuthority": authority}
