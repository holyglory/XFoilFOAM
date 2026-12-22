"""Remove released remote working trees after authenticated off-host custody.

Only the sweeper supplies authority. This process has no credentials, no network
client and no API taking an arbitrary path. Keep the engine's *external*
submission fence. A late submission must still get execution_retired.
"""
from __future__ import annotations

import base64
import ctypes
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import stat
import sys
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path, PurePosixPath

import google_crc32c

from .automatic_retention import (
    _FINITE_D_START, _FINITE_D_START_LIMIT, inode, manifest_identity, named_owner, regular_json, require,
)
from .closed_progressive_retention import _case_path, _point_media, reclaim_closed_progressive_files
from .evidence_store import manifest_bundle_member_set_sha256
from .retention import JobRetentionRefused
from .worker_retirement_vtk import verified_marched_vtk, verified_transient_vtk
from .cancelled_zero_output import metadata as zero_output_metadata, workspace as zero_output_workspace


_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_SHA = re.compile(r"[0-9a-f]{64}")
_MAX_ENTRIES = 1_000_000
_FENCE = {".submission.lock", ".submission-accepted.json", ".submission-dispatching.json"}
_ROOT = {"request.json", "status.json", "result.json", "runtime.json", ".execute.lock",
         ".publication.lock", ".execution-owner.json", "cases", "meshes", "continuation-metadata",
         "closed_progressive_duplicate_files.intent.json", "closed_progressive_duplicate_files.complete.json"}
# Closed OpenFOAM scratch has a finite vocabulary. A new exporter, a core
# dump, or a separately retained record must get an ownership rule first.
_SCRATCH = frozenset("""
T U U.applied U.auxiliary U.freestream U.potential aerodynamicReference.json airfoil-external.fms
alphat blockMeshDict boundary boundaryProcAddressing cellProcAddressing coefficient.dat controlDict
cumulativeContErr decomposeParDict faceProcAddressing faces functionObjectProperties fvSchemes
fvSolution highAspectRatioCells k log.blockMesh log.cartesian2DMesh log.checkMesh log.potentialFoam
log.reconstructPar log.simpleFoam.init manifest.json manifest.sha256 march_budget.json march_stopped.json
mesh-qa-verified.json meshDict meshMetaDict neighbour numericalExecution.json nut omega owner p
pXfoilfoamInitial phi pointProcAddressing points pressure-initialization.json rho thermophysicalProperties
time transient_start.json transportProperties turbulenceProperties yPlus
""".split())


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sync(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _lock(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "invalid engine lock")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(os.path.samestat(st, path.lstat()), "engine lock changed")
        yield
    finally:
        os.close(fd)


def _fence(directory, job, allowed):
    require(set(os.listdir(directory)) - allowed == _FENCE, "unsettled submission")
    digests = []
    for state in ("accepted", "dispatching"):
        path = directory / f".submission-{state}.json"
        raw, value = regular_json(path, 65536)
        require(path.lstat().st_nlink == 1 and value.get("job_id") == job and
                value.get("state") == state and value.get("version") == 1 and value.get("recorded_at"),
                "submission fence differs")
        if state == "dispatching":
            require(_SHA.fullmatch(value.get("request_sha256", "")), "missing dispatch identity")
        digests.append(hashlib.sha256(raw).hexdigest())
    return [inode(directory), inode(directory / ".submission.lock"), *digests]


def _fresh_read(value):
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(value.replace("Z", "+00:00"))).total_seconds()
    except (AttributeError, TypeError, ValueError):
        raise JobRetentionRefused("invalid readback timestamp") from None
    require(-5 <= age <= 1200, "stale original or archive readback")


def _original_source(source):
    keys = {"version", "solverId", "sourceInstanceId", "promiseId", "executionId", "assignmentSignature",
            "sequence", "reportSignature", "pointSignature", "remoteResultId", "remoteAttemptId", "mediaId",
            "caseSlug", "aoaDeg", "path", "mimeType", "sha256", "byteSize"}
    require(isinstance(source, dict) and set(source) == keys and type(source["version"]) is int and
            source["version"] == 1, "invalid original media source")
    require(all(isinstance(source[k], str) and _UUID.fullmatch(source[k]) for k in
                ("solverId", "promiseId", "executionId", "remoteResultId", "remoteAttemptId", "mediaId")) and
            all(isinstance(source[k], str) and _SHA.fullmatch(source[k]) for k in
                ("assignmentSignature", "reportSignature", "pointSignature", "sha256")) and
            isinstance(source["sourceInstanceId"], str) and
            re.fullmatch(r"[A-Za-z0-9._:-]{1,200}", source["sourceInstanceId"]) and
            isinstance(source["caseSlug"], str) and
            re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,199}", source["caseSlug"]) and
            type(source["sequence"]) is int and 0 < source["sequence"] <= 2**53 - 1 and
            type(source["byteSize"]) is int and 0 < source["byteSize"] <= 1024**3 and
            type(source["aoaDeg"]) in (int, float) and abs(source["aoaDeg"]) <= 180 and
            math.isfinite(source["aoaDeg"]) and source["mimeType"] in ("image/png", "video/mp4") and
            isinstance(source["path"], str) and len(source["path"]) <= 2048 and
            re.fullmatch(r"[A-Za-z0-9_./-]+", source["path"]) and
            all(p not in ("", ".", "..") for p in source["path"].split("/")) and
            source["path"].startswith(f"jobs/{source['executionId']}/cases/{source['caseSlug']}/"),
            "invalid exact original media identity")
    # Match the caller's canonicalAnalysisJson for this fixed ASCII schema.
    # AoA is the only non-integer field: JS writes 2.0 as 2, and uses decimal
    # notation down to 1e-6. Never round a physical identity to display precision.
    angle = source["aoaDeg"]
    if angle == int(angle):
        number = str(int(angle))
    elif abs(angle) >= 1e-6:
        number = format(Decimal(repr(angle)), "f")
    else:
        number = repr(angle).replace("e-0", "e-")
    canonical = "{" + ",".join(json.dumps(k) + ":" +
                (number if k == "aoaDeg" else json.dumps(source[k])) for k in sorted(source)) + "}"
    return hashlib.sha256(canonical.encode()).hexdigest()


def _originals(root, rows, declared, media_files):
    """The trusted stdin caller supplies immutable receipts and new cloud challenges.

    Its broker checks sourceInstanceId/assignmentSignature against the registered
    worker. Here those origin pins must remain exact, and each original must also
    belong to the locally signed case/attempt, never its scaled playback selection.
    """
    require(isinstance(rows, list) and 0 < len(rows) == len(declared) <= 256,
            "incomplete original media custody")
    remaining = dict(declared)
    seen_ids, challenges, origin = set(), set(), None
    for row in rows:
        require(isinstance(row, dict) and set(row) == {"receipt", "challengeId", "readback"},
                "invalid original media proof")
        prior, fresh, challenge = row["receipt"], row["readback"], row["challengeId"]
        require(isinstance(prior, dict) and set(prior) == {"version", "sourceSha256", "source", "object"} and
                isinstance(fresh, dict) and set(fresh) == set(prior) | {"challengeId"} and
                type(prior["version"]) is type(fresh["version"]) is int and prior["version"] == fresh["version"] == 1 and
                isinstance(challenge, str) and _UUID.fullmatch(challenge) and challenge not in challenges and
                fresh["challengeId"] == challenge, "original media challenge differs")
        challenges.add(challenge)
        source = prior["source"]
        require(_original_source(source) == prior["sourceSha256"] == fresh["sourceSha256"] ==
                _original_source(fresh["source"]) and source == fresh["source"], "original media source changed")
        current_origin = tuple(source[k] for k in ("solverId", "promiseId", "sourceInstanceId", "assignmentSignature"))
        require(origin is None or current_origin == origin, "original media origin differs")
        origin = current_origin
        prefix = f"jobs/{root.name}/"
        require(source["executionId"] == root.name and source["path"].startswith(prefix) and
                source["mediaId"] not in seen_ids, "duplicate or foreign original media")
        seen_ids.add(source["mediaId"])
        path = source["path"][len(prefix):]
        require(path in remaining, "original media is not a signed original")
        signed, mime = remaining.pop(path)
        reference = signed["progressiveEvidence"]
        expected = {"executionId": signed["engineJobId"], "solverId": signed["solverId"],
                    "promiseId": signed["promiseId"], "caseSlug": signed["engineCaseSlug"],
                    "aoaDeg": signed["aoaDeg"], "remoteResultId": signed["remoteResultId"],
                    "remoteAttemptId": signed["remoteResultAttemptId"], "sequence": reference["sequence"],
                    "reportSignature": reference["reportContentSignature"],
                    "pointSignature": reference["pointContentSignature"], "mimeType": mime}
        require(all(source[k] == value for k, value in expected.items()), "original differs from signed attempt")
        objects = []
        for value in (prior["object"], fresh["object"]):
            require(isinstance(value, dict) and set(value) == {"backend", "bucket", "objectKey", "generation",
                    "mimeType", "sha256", "byteSize", "crc32c", "verifiedAt"} and value["backend"] == "gcs" and
                    isinstance(value["bucket"], str) and bool(value["bucket"]) and
                    value["objectKey"] == f"worker-original-media/v1/sha256/{source['sha256'][:2]}/{source['sha256']}" and
                    isinstance(value["generation"], str) and re.fullmatch(r"[1-9][0-9]{0,19}", value["generation"]) and
                    int(value["generation"]) <= 2**64 - 1 and type(value["byteSize"]) is int and
                    all(value[k] == source[k] for k in ("sha256", "byteSize", "mimeType")) and
                    isinstance(value["crc32c"], str) and re.fullmatch(r"[A-Za-z0-9+/]{6}==", value["crc32c"]),
                    "invalid pinned original media object")
            objects.append({k: v for k, v in value.items() if k != "verifiedAt"})
        require(objects[0] == objects[1], "original media generation changed")
        _fresh_read(fresh["object"]["verifiedAt"])
        require(path in media_files and (media_files[path]["sha256"], media_files[path]["byteSize"]) ==
                (source["sha256"], source["byteSize"]), "original media bytes differ from local inventory")
        original = root / path
        require(original.resolve(strict=True) == original, "redirected original media")
        with os.fdopen(os.open(original, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            before = os.fstat(stream.fileno())
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_size == source["byteSize"],
                    "original media file changed")
            digest, checksum, size = hashlib.sha256(), google_crc32c.Checksum(), 0
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                size += len(block)
                require(size <= source["byteSize"], "original media grew")
                digest.update(block)
                checksum.update(block)
            after = original.lstat()
            require(os.path.samestat(before, after) and before.st_size == after.st_size == size and
                    before.st_mtime_ns == after.st_mtime_ns and before.st_ctime_ns == after.st_ctime_ns and
                    digest.hexdigest() == source["sha256"] and
                    base64.b64encode(checksum.digest()).decode() == fresh["object"]["crc32c"],
                    "original media bytes changed")
    require(not remaining, "missing original media custody")
    # Pin immutable custody into the physical plan without pinning fresh nonce
    # or observation times. This opaque record also survives the existing
    # detach journal; recovery still cannot initiate a new retirement.
    authority = sorted((row["receipt"]["sourceSha256"],
                        {k: v for k, v in row["receipt"]["object"].items() if k != "verifiedAt"}) for row in rows)
    return hashlib.sha256(b"XFoilFOAM original media custody v1\n" + _encode(authority)).digest()


def _media_authority(root, originals, selected, declared, media_files, selected_inventory=()):
    """Keep the signed native inventory exhaustive. Registered renditions have
    separate identities and byte proofs; they can never discharge a native row.
    """
    native = _originals(root, originals, declared, media_files)
    require(len(selected_inventory) == len(selected) and len(selected_inventory) <= 256,
            "incomplete registered selected media custody")
    if not selected:
        return native  # Preserve existing raw-only plans and recovery journals.
    require(isinstance(selected, list) and 0 < len(selected) <= 256, "invalid selected media custody")
    rows = originals + selected
    require(len({row["challengeId"] for row in rows}) == len(rows) and
            len({row["receipt"]["source"]["mediaId"] for row in rows}) == len(rows) and
            len({tuple(row["receipt"]["source"][key] for key in
                       ("solverId", "promiseId", "sourceInstanceId", "assignmentSignature")) for row in rows}) == 1,
            "independent media identities or challenges overlap")
    selected_declared = {}
    inventory = {entry["mediaId"]: entry for entry in selected_inventory}
    require(len(inventory) == len(selected_inventory) and
            len({entry["path"] for entry in selected_inventory}) == len(inventory),
            "overlapping registered selected inventory")
    for row in selected:
        source = row["receipt"]["source"]
        expected = inventory.pop(source["mediaId"], None)
        require(expected is not None and set(expected) == {"mediaId", "path", "sha256", "byteSize", "mimeType",
                "remoteResultId", "remoteAttemptId"} and
                all(source[key] == value for key, value in expected.items()), "selected media differs from registered inventory")
        prefix = f"jobs/{root.name}/"
        require(source["path"].startswith(prefix), "foreign selected media")
        path = source["path"][len(prefix):]
        match = re.fullmatch(r"(cases/[^/]+/a[0-9]+)/evidence/scaled_media/default_v1_zoom2/v[0-9]+/([^/]+)", path)
        require(match is not None, "selected rendition is not an exact scaled image")
        original_path = match[1] + "/images/" + match[2]
        require(original_path in declared and path in media_files and path not in selected_declared,
                "selected rendition has no signed native image")
        selected_declared[path] = declared[original_path]
    presentation = _originals(root, selected, selected_declared, media_files)
    return hashlib.sha256(b"XFoilFOAM independent native and selected media v1\n" + native + presentation).digest()


def _merge_archived_working_copies(copies, additions):
    require(isinstance(additions, dict), "invalid archived working-log authority")
    for path, identities in additions.items():
        if path == "requiredFiles":
            require(isinstance(identities, dict), "ambiguous required archived diagnostics")
            required = copies.setdefault(path, {})
            require(isinstance(required, dict), "ambiguous required archived diagnostics")
            for required_path, required_identities in identities.items():
                require(isinstance(required_path, str) and isinstance(required_identities, set) and
                        len(required_identities) == 1, "invalid required archived diagnostic identity")
                existing = required.setdefault(required_path, set())
                require(isinstance(existing, set), "ambiguous required archived diagnostics")
                merged = existing | required_identities
                require(len(merged) == 1, "ambiguous overlapping archived diagnostics")
                required[required_path] = merged
            continue
        require(isinstance(identities, set), "invalid archived working-log identity")
        existing = copies.setdefault(path, set())
        require(isinstance(existing, set), "ambiguous archived working-log authority")
        # Flat aliases may legitimately collect identities from multiple
        # manifests for a shared legacy path. The exact per-path ambiguity guard
        # applies to requiredFiles, whose entries are independent live outputs.
        copies[path] = existing | identities


def _scientific(root, packet):
    """The ordinary replay authenticates manifests, solver paths and all signed point receipts."""
    if packet.get("kind") == "legacy-closed-rans-retirement":
        from .legacy_closed_rans import verify
        return verify(root, packet)
    partial_cancelled = packet.get("kind") == "cancelled-partial-retirement"
    adoption = packet.get("adoption") if partial_cancelled else None
    if partial_cancelled:
        require(isinstance(adoption, dict) and set(adoption) == {
            "version", "assignment", "terminalSha256", "scientificSha256", "mediaSha256",
            "planSha256", "mediaAuthoritySha256", "totalCases", "completedCases", "attempts"
        } and adoption["version"] == 1 and
                all(isinstance(adoption[k], str) and _SHA.fullmatch(adoption[k]) for k in
                    ("assignment", "terminalSha256", "scientificSha256", "mediaSha256", "planSha256",
                     "mediaAuthoritySha256")) and
                all(type(adoption[k]) is int and adoption[k] > 0 for k in ("totalCases", "completedCases", "attempts")) and
                adoption["totalCases"] > adoption["completedCases"] == adoption["attempts"],
                "invalid cancelled partial adoption authority")
    proofs = packet["manifests"]
    reads = packet["readbacks"]
    require(isinstance(proofs, list) and 1 <= len(proofs) == len(reads) <= 256, "incomplete source list")
    by_upload = {r["brokeredUploadId"]: r for r in reads}
    require(len(by_upload) == len(reads), "duplicate archive readback")
    plan = adoption["planSha256"] if partial_cancelled else packet["ordinaryPlan"]
    require(_SHA.fullmatch(plan), "missing completed file plan")
    replay = reclaim_closed_progressive_files(root, proofs, include_working_paths=True)
    require((replay.get("replayed") is True or partial_cancelled) and replay["plan"] == plan and replay["job_id"] == root.name,
            "completed working-file plan changed")
    if partial_cancelled:
        points = packet.get("scientificPoints")
        require(isinstance(points, list) and len(points) == len(proofs) and
                hashlib.sha256(_encode(points)).hexdigest() == adoption["scientificSha256"],
                "cancelled partial scientific authority changed")
        require(all(isinstance(point, dict) and isinstance(point.get("attemptId"), str) and
                    _UUID.fullmatch(point["attemptId"]) and isinstance(point.get("resultId"), str) and
                    _UUID.fullmatch(point["resultId"]) and isinstance(point.get("pointSignature"), str) and
                    _SHA.fullmatch(point["pointSignature"]) and
                    point.get("regime") == "urans" and point.get("status") in ("done", "failed")
                    for point in points) and
                len({point["attemptId"] for point in points}) == len(points),
                "cancelled partial scientific point inventory is invalid")
        points_by_attempt = {point["attemptId"]: point for point in points}
    media_rows = packet.get("originalMedia", [])
    selected_rows = packet.get("selectedMedia", [])
    require(isinstance(media_rows, list) and isinstance(selected_rows, list) and
            (not selected_rows or media_rows), "invalid independent media inventories")
    with_media = bool(media_rows)
    media_files = {row["path"]: row for row in replay.get("mediaFiles", [])}
    by_path, declared = {}, {}
    copies = {path: {(row["byteSize"], row["sha256"])} for path, row in media_files.items()} if with_media else {}
    for proof in proofs:
        read = by_upload.pop(proof["brokeredUploadId"])
        require(not proof.get("historicalRaw") and (with_media or not proof.get("keepMedia")) and
                proof["generation"] == read["generation"] and _SHA.fullmatch(read["storedSha256"]) and
                read["storedByteSize"] > 0, "archive identity changed")
        raw, manifest = manifest_identity(root, proof)
        count, sha = manifest_bundle_member_set_sha256(raw)
        restored = read["restored"]
        require((restored["manifestSha256"], restored["memberCount"], restored["memberSetSha256"]) ==
                (proof["manifestSha256"], count, sha), "archive member proof changed")
        place = proof["directory"]
        require(re.fullmatch(r"cases/[^/]+/a[0-9]+/evidence", place) and place not in by_path,
                "unexpected point directory")
        by_path[place] = (proof, manifest)
        folder = root / place
        # A retry diagnostic is evidence. Recognize it only at its original
        # angle, and only if a byte-identical copy was restored from the bundle.
        transient = str(Path(place).parents[1] / ("transient_" + folder.parent.name))
        # A marched case can partition both its initial mesh and the per-angle
        # transient mesh. Restrict both to a case named by an authenticated point.
        copies.setdefault("partitions", set()).update((Path(place).parents[1].as_posix(), transient))
        _merge_archived_working_copies(copies, _archived_working_logs(root.name, place, manifest))
        exclusions = [*manifest.get("bundleExcludes", []), "frames"]
        for item in manifest["files"]:
            name = Path(item["path"])
            if any(name.is_relative_to(Path(ex)) for ex in exclusions):
                continue
            if name.is_relative_to("openfoam/transient"):
                key = name.relative_to("openfoam/transient").as_posix()
                if key.startswith("numerical_recovery/") or key in {
                    "urans_impulse_recovery.json", "urans_early_stop.json", "transient_start.json"
                }:
                    copies.setdefault(transient + "/" + key, set()).add((item["byteSize"], item["sha256"]))
                if key.startswith("constant/polyMesh/") and name.name in _ZONES:
                    copies.setdefault(key, set()).add((item["byteSize"], item["sha256"]))
        require(set(os.listdir(folder)) <= {"evidence_manifest.json", "brokered_local_reclaim.json",
                "brokered_local_reclaim.intent.json", "brokered_hub_binding.database.json"} |
                ({"scaled_media"} if with_media else set()) and
                all(p.is_file() or (with_media and p.name == "scaled_media" and p.is_dir() and not p.is_symlink())
                    for p in folder.iterdir()) and
                set(os.listdir(folder.parent)) <= ({"evidence", "images"} if with_media else {"evidence"}),
                "unaccounted evidence remains")
    _, request = regular_json(root / "request.json", 2 * 1024**2)
    _, status = regular_json(root / "status.json", 1024**2)
    result_raw, result = regular_json(root / "result.json", 128 * 1024**2)
    finite = packet.get("finiteD")
    if finite is not None or (isinstance(request.get("solver"), dict) and "fast_finite_d_version" in request["solver"]):
        require(isinstance(finite, dict) and not partial_cancelled and with_media and len(proofs) == 1
                and len(result["polars"]) == 1 and len(result["polars"][0]["attempts"]) == 1
                and hashlib.sha256(result_raw).hexdigest() == finite["resultSha256"],
                "missing or changed finite D retirement owner")
    del result_raw
    if partial_cancelled:
        require(request.get("execution_id") == status["job_id"] == result["job_id"] == root.name and
                status["state"] == status["phase"] == result["state"] == "cancelled" and
                status["total_cases"] == adoption["totalCases"] and
                status["completed_cases"] == adoption["completedCases"] == len(proofs) and
                status["total_cases"] > status["completed_cases"] and
                status["active_pids"] == [] and status["cpu_tokens_held"] == status["cpu_tokens_waiting"] == 0 and
                status["active_solver"] is None and status["active_case_slug"] is None,
                "cancelled partial execution is not terminal")
    else:
        require(request.get("execution_id") == status["job_id"] == result["job_id"] == root.name and
                status["state"] == status["phase"] == result["state"] == ("completed" if with_media else "failed") and
                status["completed_cases"] == status["total_cases"] == len(proofs) and
                status["active_pids"] == [] and status["cpu_tokens_held"] == status["cpu_tokens_waiting"] == 0 and
                status["active_solver"] is None and status["active_case_slug"] is None, "execution is not terminal")
    successful = 0
    steady_cases = {}
    restored_times = packet.get("ransTimes", {})
    require(isinstance(restored_times, dict) and len(restored_times) <= len(proofs), "invalid steady time inventory")
    restored_times = restored_times.copy()
    archive_attempts, archive_origins = set(), set()
    for polar in result["polars"]:
        require(polar["points"] == polar["attempts"], "unmatched recorded solver point")
        for attempt in polar["attempts"]:
            success = with_media and attempt["converged"] is True and not attempt.get("error")
            rans = attempt.get("method_key") == "openfoam.rans"
            successful += bool(success)
            # PolarPoint emits convergence/unsteady; stall classification is
            # owned by ingestion and fenced in PostgreSQL. If a legacy engine
            # does supply that flag, it must be an exact false boolean.
            require(((rans and success and attempt["unsteady"] is False and
                      ("stalled" not in attempt or attempt["stalled"] is False)
                      and attempt.get("error") is None) or
                     (attempt["method_key"] == "openfoam.urans" and
                      (success and type(attempt["unsteady"]) is bool or
                       attempt["unsteady"] is True and not attempt["converged"] and attempt.get("error")))) and
                    (with_media or not any(attempt.get(k) for k in ("images", "mean_images", "video"))),
                    "unaccounted solver output")
            if partial_cancelled:
                require(attempt["method_key"] == "openfoam.urans" and
                        ((success and type(attempt["unsteady"]) is bool) or
                         (attempt["unsteady"] is True and not attempt["converged"] and attempt.get("error"))),
                        "cancelled partial contains non-URANS or unclassified output")
            records = [a for a in attempt["evidence_artifacts"] if a["kind"] == "manifest"]
            require(len(records) == 1, "missing or ambiguous engine manifest")
            record = records[0]
            key = "cases/" + attempt["case_slug"] + "/" + record["path"].removesuffix("/evidence_manifest.json")
            item, manifest = by_path.pop(key)
            require(record["path"].endswith("/evidence_manifest.json") and record["sha256"] == item["manifestSha256"]
                    and record["byte_size"] == item["manifestByteSize"] and manifest["aoaDeg"] == attempt["aoa_deg"],
                    "attempt does not own the restored manifest")
            if with_media:
                # Ordinary RANS proofs deliberately omit the URANS-only regime
                # tag. Keep the completed plan byte-identical; authenticate its
                # steady method and solver path from the restored manifest.
                require("keepMedia" in item and
                        ((rans and "regime" not in item and item["keepMedia"] and
                          manifest.get("unsteady") is False and
                          _case_path(root.name, manifest["postPath"], Path(key).parents[1]) == Path(key).parents[1]) or
                         (not rans and item.get("regime") == "urans")), "incomplete solver media scope")
                _, ack = regular_json(root / key / "brokered_hub_binding.database.json", 65536)
                receipt = ack["authorization"]["receipt"]
                source = receipt["source"]
                archive_origins.add((source["solverId"], source["promiseId"]))
                read = next(r for r in reads if r["brokeredUploadId"] == item["brokeredUploadId"])
                _fresh_read(read["verifiedAt"])
                require(source["engineJobId"] == root.name and source["engineCaseSlug"] == attempt["case_slug"] and
                        source["aoaDeg"] == attempt["aoa_deg"] and source["remoteResultAttemptId"] not in archive_attempts and
                        manifest["methodKey"] == attempt["method_key"] and manifest["unsteady"] == attempt["unsteady"] and
                        (read["storedSha256"], read["storedByteSize"]) ==
                        (receipt["remote"]["storedSha256"], receipt["remote"]["storedByteSize"]),
                        "signed archive attempt or readback differs")
                if partial_cancelled:
                    point = points_by_attempt.pop(source["remoteResultAttemptId"], None)
                    require(point is not None and point["resultId"] == source["remoteResultId"] and
                            point["pointSignature"] == source["progressiveEvidence"]["pointContentSignature"] and
                            point["status"] == ("done" if success else "failed"),
                            "cancelled partial archive is not bound to its scientific point")
                archive_attempts.add(source["remoteResultAttemptId"])
                if finite is not None:
                    require(rans and success and key == f"cases/{attempt['case_slug']}/a0/evidence"
                            and finite["upload"] == item["brokeredUploadId"]
                            and _SHA.fullmatch(finite["pointSignature"])
                            and finite["pointSignature"] == source["progressiveEvidence"]["pointContentSignature"],
                            "finite D point differs from signed archive owner")
                if rans:
                    case = PurePosixPath(key).parents[1]
                    steady_cases.setdefault(case, []).append(
                        (manifest, restored_times.pop(item["brokeredUploadId"], None), attempt))
                if success and not rans:
                    exports = verified_transient_vtk(root, key, manifest)
                    for name, identities in exports.items():
                        require(name not in copies, "overlapping VTK scratch authority")
                        copies[name] = identities
                    if exports:
                        copies["vtkContentSealed"] = True
                media = _point_media(root.name, Path(key), attempt.get("images"), attempt.get("mean_images"),
                                     attempt.get("video"), True)
                for (_, kind, _), path in media.items():
                    require(path not in declared, "overlapping original media")
                    declared[path] = (source, "video/mp4" if kind == "video" else "image/png")
    require(not by_path, "unmatched archive")
    require(not restored_times, "unmatched restored steady time")
    for case, sources in steady_cases.items():
        archived = _marched_working_files(root, case, sources, request, finite)
        if archived:
            copies["vtkContentSealed"] = True
            copies.setdefault("marchedCases", set()).add(case.as_posix())
            sealed = copies.setdefault("marchedFiles", {})
            for name, identity in archived.items():
                require(sealed.setdefault(name, identity) == identity, "conflicting shared RANS source")
    if with_media:
        require(successful > 0 and len(archive_origins) == 1, "completed job has no single successful solver scope")
        copies["mediaAuthority"] = _media_authority(root, media_rows, selected_rows, declared, media_files,
                                                   packet.get("selectedMediaInventory", ()))
        if partial_cancelled:
            require(not selected_rows and not packet.get("selectedMediaInventory"),
                    "cancelled partial recovery requires original media only")
            require(copies["mediaAuthority"].hex() == adoption["mediaAuthoritySha256"],
                    "cancelled partial original media authority changed")
    if partial_cancelled:
        require(not points_by_attempt and successful > 0 and len(archive_attempts) == len(proofs) and
                status["completed_cases"] == len(proofs), "cancelled partial evidence is incomplete")
    for path in (root / "continuation-metadata").glob("*"):
        require(_SHA.fullmatch(path.stem) and path.suffix == ".json", "unidentified continuation metadata")
        _, data = regular_json(path, 128 * 1024**2)
        require(data.get("job_id") == root.name and data.get("schema_version") == 1 and
                data["polars"] and all(any(saved["attempts"] == original["attempts"] and
                saved["points"] == original["points"] for original in result["polars"]) for saved in data["polars"]),
                "unreported continuation results")
    return copies


_ZONES = {"cellZones", "faceZones", "pointZones", "nonOrthoFaces"}
_ZONE_PATH = r"constant/polyMesh/(?:(?:cell|face|point)Zones|sets/nonOrthoFaces)"
_MATERIAL_DOMAIN_DIAGNOSTIC = "material-domain-diagnostic.json"


def _finite_d_startup(root, case, point, members, own, request, finite):
    """Only the registered cold D point owns these two mandatory OpenFOAM includes.

    The producer certifies the physics. Bind its signed hold, exact restored
    startup inventory and original dispatch here, even after local reclaim.
    """
    from pydantic_core import to_json

    solver = request["solver"]
    guard = point.get("fast_finite_d_hold_guard")
    require(finite and guard and type(solver["fast_finite_d_version"]) is int and solver["fast_finite_d_version"] == 1
            and not {"fast_gas_selector_version", "fast_rho_tail_version"} & solver.keys()
            and all(point.get(key) is None for key in
                    ("fast_wake_hold_guard", "fast_gas_selector_hold_guard", "fast_rho_tail_hold_guard"))
            and solver["flow_solver_family"] == "rhoSimpleFoam" and solver["compressible_startup"] == "uniform_freestream"
            and solver["n_iterations"] == 2300 and request["resources"]["case_solver_budget_seconds"] == 900
            and request["speeds"] == [166] and request["aoa"]["angles"] == [0] and point["aoa_deg"] == 0
            and point["first_order_fallback"] is False
            and not any(name.startswith(("openfoam/pressure_initialization/", "openfoam/fast_gas_selector/"))
                        or name.endswith(("/pressure-initialization.json", "/log.potentialFoam")) for name in members)
            and not any(os.path.lexists(root / case / name) for name in
                        ("pressure_initialization", "pressure-initialization.json", "log.potentialFoam")),
            "ambiguous finite D startup")
    cert = point["rans_hold_certificate"]
    end = point["iterations"]
    window = {"version": 1, "start_iteration": end - 199, "end_iteration": end, "sample_count": 200,
              "k_bound_iterations": 0, "omega_bound_iterations": 0, "pressure_limited_iterations": 0, "sonic_cells": 0}
    hashes = {"startup", "log", "coefficient", "mesh_manifest", "final_u", "final_t", "final_p"}
    require(type(end) is int and 200 <= end <= 2300 and cert["certified"] is True
            and cert["required_sample_count"] == 200 and type(point["solver_active_seconds"]) in (int, float)
            and 0 < point["solver_active_seconds"] < 900
            and set(guard) == set(window) | {"max_local_mach"} | {key + "_sha256" for key in hashes}
            and all(type(guard[key]) is int and guard[key] == value for key, value in window.items())
            and all(cert[key] == guard[key] for key in ("start_iteration", "end_iteration", "sample_count"))
            and 0 < guard["max_local_mach"] < 1, "invalid finite D hold")

    prefix = "openfoam/fast_finite_d/"
    split = ("U", "phi", "flux105/U.patches", "flux105/phi.patches")
    initial = (*split, "T", "p", "k", "omega", "nut", "alphat")
    expected = {_FINITE_D_START, prefix + "U.freestream"} | {prefix + "0/" + name for name in initial}
    artifacts = {}
    for record in point["evidence_artifacts"]:
        name = record["path"].removeprefix("a0/evidence/")
        require(record["path"] == "a0/evidence/" + name and name not in artifacts,
                "ambiguous finite D artifact")
        artifacts[name] = record
    require(all({name for name in index if name.startswith(prefix)} == expected for index in (members, artifacts)),
            "incomplete or unknown finite D startup inventory")

    def verified(name, role, digest):
        entry, item = members[name], artifacts[name]
        require(entry["role"] == role and type(entry["byteSize"]) is int and entry["byteSize"] > 0
                and _SHA.fullmatch(digest) and entry["sha256"] == digest
                and type(item["byte_size"]) is int and item["kind"] == ("field_data" if role == "quality_evidence" else role)
                and (item["role"], item["byte_size"], item["sha256"]) == (role, entry["byteSize"], digest),
                "finite D artifact differs from restored member")
        return entry

    start = verified(_FINITE_D_START, "quality_evidence", guard["startup_sha256"])
    raw = base64.b64decode(finite["startup"], validate=True)
    require(len(raw) == start["byteSize"] <= _FINITE_D_START_LIMIT and hashlib.sha256(raw).hexdigest() == start["sha256"],
            "finite D receipt differs from restored startup")
    data = json.loads(raw)
    _, dispatch = regular_json(root.parent.parent / "submissions" / root.name / ".submission-dispatching.json", 65536)
    # JobStore writes the indented model. Recover the producer's compact
    # Pydantic serialization without normalizing numbers through JavaScript.
    require(data["execution_id"] == root.name and data["request_sha256"] == dispatch["request_sha256"]
            == hashlib.sha256(to_json(request)).hexdigest() and data["mesh_manifest_sha256"] == guard["mesh_manifest_sha256"]
            and isinstance(data["calls"], list) and 1 <= len(data["calls"]) <= 12
            and data["calls"][-1]["after"] == point["solver_active_seconds"]
            and set(data["startup_files"]) == set(split) and data["startup"]["method"] == "D",
            "finite D startup owner changed")
    stamp = "constant/numericalExecution.json"
    stamp_raw, numerical = regular_json(root / case / stamp, 65536)
    require(hashlib.sha256(stamp_raw).hexdigest() == data["numerical_sha256"]
            and numerical["fast_finite_d"] == data["recipe"] and data["recipe"]["version"] == 1
            and data["recipe"]["recipe_id"] == "openfoam-fast-finite-d-v1"
            and not {"fast_rho_tail", "fast_gas_selector"} & numerical.keys(), "finite D numerical identity changed")
    own(case / stamp, verified("openfoam/" + stamp, "dictionary", data["numerical_sha256"]), "dictionary")
    verified("openfoam/mesh_evidence/manifest.json", "mesh_evidence", guard["mesh_manifest_sha256"])
    verified(f"openfoam/logs/{case.name}/log.a0", "log", guard["log_sha256"])
    for field in ("U", "T", "p"):
        verified(f"time_directories/{end}/{field}", "time_directory", guard[f"final_{field.lower()}_sha256"])
    force = sorted(int(name.split("/")[-2]) for name in members
                   if re.fullmatch(r"openfoam/postProcessing/forceCoeffs1/(0|[1-9][0-9]{0,3})/coefficient\.dat", name))
    require(len(force) == len(data["calls"]) and force[0] == 0 and force[-1] < guard["start_iteration"],
            "ambiguous finite D force history")
    verified(f"openfoam/postProcessing/forceCoeffs1/{force[-1]}/coefficient.dat",
             "force_coefficients", guard["coefficient_sha256"])
    verified(prefix + "U.freestream", "dictionary", data["inputs"]["freestream_U"])
    for name in initial:
        digest = data["startup_files"][name] if name in split else data["inputs"]["0/" + name]
        own(case / "0" / name, verified(prefix + "0/" + name, "dictionary", digest), "dictionary")


def _pressure_startup(root, case, point, members, own, single):
    """Bind the one selected cold startup to its own restored a0 evidence.

    Both tail recipes write the V1 decision. A V1 segmented start has no
    separate gate file. Refused stock starts live under a different mesh and
    archive prefix and cannot confer ownership of a selected case (or vice versa).
    """
    tail = point.get("fast_rho_tail_hold_guard")
    selector = point.get("fast_gas_selector_hold_guard")
    receipt = "pressure-initialization.json"
    if tail is None and (selector is None or
                         selector.get("selected") == "segmented" and selector.get("version") == 1):
        # A missing guard and missing local decision must not turn a gated
        # attempt into ordinary scratch. Ignore only the normal initializer.
        require(not any(name.startswith("openfoam/pressure_initialization/") and name.count("/") == 4 and
                        name.endswith(".json") and not name.endswith("/" + receipt) for name in members),
                "archived pressure decision lacks its selected owner")
        return
    require(single and point.get("fast_wake_hold_guard") is None and (tail is None) != (selector is None),
            "ambiguous pressure startup owner")
    guard = tail if tail is not None else selector
    version = guard["version"]
    require(type(version) is int and version in (1, 2), "unsupported pressure startup version")
    if tail is not None:
        decision = "rho-tail-subsonic-v1.json"
    else:
        selected = guard["selected"]
        require(selected in ("stock", "segmented"), "unknown selected pressure startup")
        decision = f"{selected}-subsonic-v{version}.json"

    prefix = f"openfoam/pressure_initialization/{case.name}/"
    starts = [name for name in members if name.startswith("openfoam/pressure_initialization/")]
    gates = [name for name in starts if name.endswith("/" + decision)]
    require(len(gates) == 1 and gates[0].startswith(prefix), "missing or ambiguous pressure decision")
    scope = PurePosixPath(gates[0]).parent.name
    require(re.fullmatch(r"attempt-[0-9a-f]{32}", scope), "invalid pressure attempt")
    folder = case / "pressure_initialization" / scope
    archived = prefix + scope + "/"
    witness = f"openfoam/logs/{case.name}/{receipt}"
    expected = {name: "dictionary" for name in (
        "pXfoilfoamInitial", "U.freestream", "U.auxiliary", "U.potential", "U.applied",
        "original/0/p", "original/0/T", "original/constant/thermophysicalProperties",
        "system/controlDict", "system/fvSchemes", "system/fvSolution")}
    for optional in ("system/blockMeshDict", "system/decomposeParDict"):
        if archived + optional in members:
            expected[optional] = "dictionary"
    expected.update({receipt: "quality_evidence", decision: "quality_evidence", "log.potentialFoam": "log"})
    require(set(starts) == {archived + name for name in expected}, "incomplete or unknown pressure startup")
    selection = "openfoam/fast_gas_selector/selection.json"
    stock = "openfoam/fast_gas_selector/stock/pressure_initialization/"
    artifacts = {}
    for record in point["evidence_artifacts"]:
        name = record["path"].removeprefix("a0/evidence/")
        if name in (witness, selection) or name.startswith(("openfoam/pressure_initialization/", stock)):
            require(record["path"] == "a0/evidence/" + name and name not in artifacts,
                    "ambiguous pressure artifact")
            artifacts[name] = record

    def verified(name, role):
        entry, record = members.get(name), artifacts.get(name)
        require(entry and record and entry.get("role") == role and
                type(entry["byteSize"]) is int and entry["byteSize"] > 0 and
                record["kind"] == ("field_data" if role == "quality_evidence" else role) and
                (record["role"], record["byte_size"], record["sha256"]) ==
                (role, entry["byteSize"], entry["sha256"]), "pressure artifact differs from restored member")
        return entry

    if selector is not None:
        require(verified(selection, "quality_evidence")["sha256"] == selector["selection_sha256"],
                "pressure selection differs from archived source")
        if selector["selected"] == "segmented":
            # Only validate the predecessor. Its copy under selector-startup is
            # not a file in this case and gets no deletion authority here.
            refusal = {"stock_sonic": "stock-sonic-refusal-v2.json",
                       "enthalpy": "stock-enthalpy-refusal-v2.json"}[selector["trigger"]]
            prior = [name for name in members if name.startswith(stock) and name.endswith(".json")
                     and not name.endswith("/" + receipt)]
            require(len(prior) == 1 and selector["stock_decision_sha256"] != selector["selected_gate_sha256"] and
                    re.fullmatch(r"attempt-[0-9a-f]{32}/" + re.escape(refusal), prior[0][len(stock):]) and
                    PurePosixPath(prior[0]).parent.name != scope and
                    verified(prior[0], "quality_evidence")["sha256"] == selector["stock_decision_sha256"],
                    "unbound replaced pressure startup")
        else:
            require(not any(name.startswith(stock) for name in members) and
                    (version == 1 or selector["trigger"] == "none" and
                     selector["stock_decision_sha256"] == selector["selected_gate_sha256"]),
                    "unexpected stock pressure predecessor")
    else:
        require(not any(name.startswith("openfoam/fast_gas_selector/") for name in members),
                "unexpected selector in pressure tail")

    own(case / receipt, verified(witness, "quality_evidence"), "quality_evidence")
    for name, role in expected.items():
        own(folder / name, verified(archived + name, role), role)
    _pressure_documents(root / folder, members, archived, witness, decision, selector)


def _pressure_documents(directory, members, archived, witness, decision, selector):
    """The selected decision, initializer and original inputs must describe the same projection."""
    receipt = "pressure-initialization.json"
    version = selector["version"] if selector is not None else 1

    def document(name):
        path = directory / name
        require(stat.S_ISREG(path.lstat().st_mode), "invalid pressure receipt file")
        raw, value = regular_json(path, 64 * 1024)
        require(hashlib.sha256(raw).hexdigest() == members[archived + name]["sha256"],
                "pressure receipt changed")
        return raw, value

    _, init = document(receipt)
    require(init["version"] == 3 and init["kind"] == "velocity-only-potential-initialization" and
            init["attempt_directory"] == directory.name and init["startup_mode"] == "potential" and
            init["applied"] is True and init["error"] is None and init["fallback_reason"] is None and
            init["protected_sha256"] == {p: members[archived + "original/" + p]["sha256"]
                                         for p in ("0/p", "0/T", "constant/thermophysicalProperties")},
            "pressure initializer differs from archived inputs")
    raw, data = document(decision)
    projection = data["projection"]
    require(raw == _encode(data) + b"\n" and
            type(data["version"]) is int and data["version"] == version and
            data["guard"] == "conserved_total_enthalpy_subsonic_v1" and data["gate"]["subsonic"] is True and
            projection["attempt_directory"] == directory.name and projection["applied"] is True and
            projection["fallback_reason"] is None and
            all(projection[key] == init[key] for key in ("velocity_sha256", "proposed_velocity_sha256")) and
            projection["receipt_sha256"] == members[archived + receipt]["sha256"] == members[witness]["sha256"] and
            all(projection[key] == members[archived + name]["sha256"] for key, name in (
                ("freestream_sha256", "U.freestream"), ("velocity_sha256", "U.applied"),
                ("proposed_velocity_sha256", "U.potential"), ("potential_log_sha256", "log.potentialFoam"))) and
            (version == 1 or data["decision"] == "none" and
             selector["selected_gate_sha256"] == members[archived + decision]["sha256"]),
            "pressure decision differs from selected startup")


def _marched_working_files(root, case, sources, request, finite):
    """Only accepted, independently restored angles of this exact base case.

    The producer appends hold UUIDs and VTK frames while marching. Repeated
    members must agree, even when the ordinary log and series have advanced.
    """
    identities, snapshots = {}, []
    mesh_link = root / case / "constant/polyMesh"
    mesh = mesh_link.resolve(strict=True) if mesh_link.is_symlink() else mesh_link
    if mesh != mesh_link:
        require(mesh.is_relative_to(root) and
                re.fullmatch(r"meshes/[^/]+/recipe-[a-f0-9]+/constant/polyMesh", mesh.relative_to(root).as_posix()) and
                Path(os.path.abspath(mesh_link.parent / os.readlink(mesh_link))) == mesh,
                "steady mesh link differs from its owned recipe")

    def own(path, entry, role):
        identity = (entry["byteSize"], entry["sha256"])
        require(entry.get("role") == role and identities.setdefault(path.as_posix(), identity) == identity,
                "ambiguous archived RANS member")

    for manifest, saved, point in sources:
        require(_case_path(root.name, manifest["casePath"], case) == case ==
                _case_path(root.name, manifest["postPath"], case), "unowned steady solver")
        excluded = tuple(PurePosixPath(ex) for ex in (*manifest.get("bundleExcludes", []), "frames"))
        members, logs, requests, dictionaries = {}, set(), set(), set()
        for entry in manifest["files"]:
            name = PurePosixPath(entry["path"])
            require(name.as_posix() == entry["path"] and not name.is_absolute() and ".." not in name.parts and
                    entry["path"] not in members, "ambiguous archived RANS path")
            if any(name.is_relative_to(ex) for ex in excluded):
                continue
            members[entry["path"]] = entry
            if name.parts[:2] == ("openfoam", "constant") and re.fullmatch(
                    _ZONE_PATH, name.relative_to("openfoam").as_posix()):
                own(mesh.relative_to(root) / name.relative_to("openfoam/constant/polyMesh"), entry, "mesh")
            elif name.parent == PurePosixPath("openfoam/logs") / case.name and name.name.startswith("log.ransHold."):
                token = name.name.removeprefix("log.ransHold.")
                require(_UUID.fullmatch(token), "unowned RANS hold log")
                logs.add(token)
                own(case / name.name, entry, "log")
            elif name.parts[:3] == ("openfoam", "system", "ransHold"):
                require(len(name.parts) == 5 and _UUID.fullmatch(name.parts[3]) and
                        name.name in ("request.json", "controlDict", "fvSolution"), "unowned RANS hold member")
                if name.name == "request.json":
                    requests.add(name.parts[3])
                else:
                    dictionaries.add(name.parts[3])
                own(case / name.relative_to("openfoam"), entry, "dictionary")
        require(logs == requests and dictionaries <= requests, "unpaired RANS hold log and request")
        if (finite is not None or point.get("fast_finite_d_hold_guard") is not None
                or any(name.startswith("openfoam/fast_finite_d/") for name in members)):
            _finite_d_startup(root, case, point, members, own, request, finite)
        _pressure_startup(root, case, point, members, own, len(sources) == 1)
        if saved is not None:
            require(manifest.get("windowStart") is None and manifest.get("windowEnd") is None,
                    "steady VTK has a transient field window")
        snapshots.append((members, saved))
    identities.update(verified_marched_vtk(root, case, mesh, snapshots))
    return identities


def _archived_working_logs(job, place, manifest):
    """Only generator-defined aliases of members in this restored angle.

    URANS writes log.pimpleFoam even when the actual solver application differs.
    material_domain_failure names its retained UTF-8 stdout by the bytes' SHA;
    the first material-domain recovery pass archives those same stdout bytes.
    Neither a scratch basename nor a matching log from another angle is custody.
    """
    case = PurePosixPath(place).parents[1]
    transient = case / ("transient_" + PurePosixPath(place).parent.name)
    if manifest.get("methodKey") == "openfoam.rans":
        if (manifest.get("unsteady") is not False or
                _case_path(job, manifest["casePath"], case) != case or
                _case_path(job, manifest["postPath"], case) != case):
            return {}
        # RANS marches in the base case. Only the exact generator path and
        # restored bytes own its live solver log; the basename grants nothing.
        member_path = f"openfoam/logs/{case.name}/log.simpleFoam"
        exclusions = [PurePosixPath(value) for value in (*manifest.get("bundleExcludes", []), "frames")]
        return {(case / "log.simpleFoam").as_posix(): {
            (member["byteSize"], member["sha256"]) for member in manifest["files"]
            if member["path"] == member_path and not any(PurePosixPath(member_path).is_relative_to(ex) for ex in exclusions)
        }}
    if (manifest.get("methodKey") != "openfoam.urans" or not isinstance(manifest.get("unsteady"), bool)
            or _case_path(job, manifest["casePath"], case) != case
            or _case_path(job, manifest["postPath"], case) != transient):
        return {}
    exclusions = [PurePosixPath(value) for value in (*manifest.get("bundleExcludes", []), "frames")]
    copies = {}
    required = {}
    for member in manifest["files"]:
        path = PurePosixPath(member["path"])
        if path.as_posix() != member["path"] or any(path.is_relative_to(excluded) for excluded in exclusions):
            continue
        name = None
        if path.parts == ("openfoam", "logs", transient.name, "log.pimpleFoam"):
            name = "log.pimpleFoam"
        elif path.parts == ("openfoam", "logs", transient.name, _MATERIAL_DOMAIN_DIAGNOSTIC):
            name = _MATERIAL_DOMAIN_DIAGNOSTIC
            required[(transient / name).as_posix()] = {(member["byteSize"], member["sha256"])}
        elif path.parts[:3] == ("openfoam", "logs", transient.name) and len(path.parts) == 4:
            match = re.fullmatch(r"log\.material-domain-([a-f0-9]{64})", path.name)
            if match and match[1] == member["sha256"]:
                name = path.name
        elif re.fullmatch(r"openfoam/transient/numerical_recovery/v[1-9][0-9]*/"
                          r"event_(?:00[1-9]|0[1-9][0-9]|[1-9][0-9]{2,})/"
                          r"pass_1_material_domain/log\.pimpleFoam", path.as_posix()):
            name = "log.material-domain-" + member["sha256"]
        if name is not None:
            copies.setdefault((transient / name).as_posix(), set()).add((member["byteSize"], member["sha256"]))
    if required:
        copies["requiredFiles"] = required
    return copies


def _matches_archived_bytes(path, st, identities):
    if not any(size == st.st_size for size, _ in identities):
        return False
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        held = os.fstat(stream.fileno())
        require(os.path.samestat(held, st) and held.st_size == st.st_size, "diagnostic owner changed")
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
        require(os.fstat(stream.fileno()).st_ctime_ns == st.st_ctime_ns, "diagnostic changed")
        return (st.st_size, digest.hexdigest()) in identities


def _restored_extra(entry, path, st, copies):
    # Subdomain zone files are derived when decomposePar splits the
    # authenticated source mesh. They are never independent solution fields.
    rank = re.fullmatch(r"(cases/[^/]+(?:/transient_a[0-9]+)?)/processor[0-9]+/" + _ZONE_PATH, path)
    if rank:
        return rank[1] in (copies or {}).get("partitions", ())
    mesh = re.fullmatch(r"meshes/[^/]+/recipe-[a-f0-9]+/(" + _ZONE_PATH + ")", path)
    identities = (copies or {}).get(mesh[1] if mesh else path, ())
    return _matches_archived_bytes(entry.path, st, identities)


def _file_identity(device, st, link):
    return device, st.st_ino, st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns, link


def _entries(root, *, detached=False, copies=None, content=False, snapshot=None):
    """Pin each inode. Directory times change during the removal of its children."""
    marched = (copies or {}).get("marchedFiles", {})
    exact_trees = tuple(f"{case}/{folder}/" for case in (copies or {}).get("marchedCases", ())
                        for folder in ("VTK", "system/ransHold"))
    exact_trees += tuple(f"{case}/pressure_initialization/" for case in (copies or {}).get("marchedCases", ())
                         if f"{case}/pressure-initialization.json" in marched)
    exact_trees += tuple(f"{case}/0/flux105/" for case in (copies or {}).get("marchedCases", ())
                         if f"{case}/0/flux105/U.patches" in marched)
    exact_dirs = {parent.as_posix() for path in marched if path.startswith(exact_trees)
                  for parent in PurePosixPath(path).parents}
    outstanding = set(marched)
    require(not outstanding or (content and not detached), "unsealed marched RANS inventory")
    required_files = (copies or {}).get("requiredFiles", {})
    require(isinstance(required_files, dict), "ambiguous required archived diagnostics")
    for path, identities in required_files.items():
        require(isinstance(path, str) and isinstance(identities, set) and len(identities) == 1,
                "ambiguous required archived diagnostic")
        candidate = root / path
        try:
            st = candidate.lstat()
        except FileNotFoundError:
            raise JobRetentionRefused("required archived diagnostic is absent") from None
        require(stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode) and
                _matches_archived_bytes(candidate, st, identities),
                "required archived diagnostic changed")
    device = root.lstat().st_dev
    stack = [(root, "", snapshot)]
    fingerprints = set()
    files = 0
    allocated = 0
    while stack:
        directory, prefix, members = stack.pop()
        exact_tree = bool(exact_trees) and prefix.startswith(exact_trees)
        with os.scandir(directory) as children:
            for child in children:
                path = prefix + child.name
                st = child.stat(follow_symlinks=False)
                require(st.st_dev == device, "foreign mount in working tree")
                key = [path, st.st_dev, st.st_ino, st.st_mode]
                if members is not None:
                    require(child.name not in members, "duplicate retirement entry")
                if stat.S_ISDIR(st.st_mode):
                    require(not exact_tree or path in exact_dirs, "unowned marched RANS directory")
                    nested = {} if members is not None else None
                    if members is not None:
                        members[child.name] = (device, st.st_ino, st.st_mode, nested)
                    stack.append((Path(child.path), path + "/", nested))
                else:
                    link = None
                    require(st.st_nlink == 1, "another execution shares a file")
                    require(not exact_tree or path in marched, "unowned marched RANS output")
                    if stat.S_ISLNK(st.st_mode):
                        # The ordinary replay has already authenticated both kinds of link.
                        # They may dangle after the atomic detach. Never follow one there.
                        require(child.name in {"uniform", "polyMesh"}, "unknown solver link")
                        if not detached:
                            target = Path(child.path).resolve(strict=True)
                            require(target.is_relative_to(root) and target.is_dir(), "external solver link")
                        link = os.readlink(child.path)
                        key.append(link)
                    else:
                        require(stat.S_ISREG(st.st_mode), "unexpected special file")
                        if not detached and copies is not None and "legacyFiles" in copies:
                            require(_restored_extra(child, path, st, copies["legacyFiles"]),
                                    "unverified legacy file before detach")
                        elif prefix and not prefix.startswith("continuation-metadata/"):
                            # After detach every surviving entry must still be a
                            # member of the exact digest set sealed before rename.
                            require(detached or path in marched or child.name in _SCRATCH or re.fullmatch(r"log\.a[0-9]+", child.name) or
                                    re.fullmatch(r"cases/[^/]+/a[0-9]+/evidence/", prefix) or
                                    _restored_extra(child, path, st, copies),
                                    "unidentified job output")
                    key.extend([st.st_size, st.st_mtime_ns, st.st_ctime_ns])
                    if members is not None:
                        members[child.name] = _file_identity(device, st, link)
                    if content and stat.S_ISREG(st.st_mode):
                        with os.fdopen(os.open(child.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
                            held = os.fstat(stream.fileno())
                            require(os.path.samestat(held, st) and held.st_size == st.st_size, "sealed file changed")
                            digest = hashlib.file_digest(stream, "sha256").hexdigest()
                            after = child.stat(follow_symlinks=False)
                            require(os.path.samestat(st, after) and st.st_size == after.st_size and
                                    st.st_mtime_ns == after.st_mtime_ns and st.st_ctime_ns == after.st_ctime_ns,
                                    "sealed file content changed")
                        key.append(digest)
                        if path in marched:
                            require(marched[path] == (st.st_size, digest), "marched RANS file content changed")
                            outstanding.remove(path)
                    files += 1
                require(len(fingerprints) < _MAX_ENTRIES, "working tree exceeds retirement limit")
                fingerprint = hashlib.sha256(_encode(key)).digest()
                fingerprints.add(fingerprint)
                allocated += st.st_blocks * 512
    require(not outstanding, "missing or redirected marched RANS file")
    return fingerprints, files, allocated + root.lstat().st_blocks * 512


def _verify_inventory(root, owner, snapshot, files, allocated):
    """Consume the exact preflight stat keys once, inside the SQL fence.

    The directory maps retain one basename per entry (bounded by _MAX_ENTRIES)
    and encode the full path by ancestry. No second inventory, JSON, content
    reads or journal hashes here. _finish still verifies the sealed records.
    """
    changed = "working files changed while waiting for retirement"
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

    def visit(parent, name, members, expected):
        nonlocal files, allocated
        fd = os.open(name, flags, dir_fd=parent)
        try:
            held = os.fstat(fd)
            if expected is None:
                require([str(held.st_dev), str(held.st_ino)] == owner["job"], changed)
            else:
                require((held.st_dev, held.st_ino, held.st_mode) == expected[:3], changed)
            allocated -= held.st_blocks * 512
            with os.scandir(fd) as children:
                for child in children:
                    pin = members.pop(child.name, None)
                    require(pin is not None, changed)
                    if stat.S_ISDIR(pin[2]):
                        visit(fd, child.name, pin[3], pin)
                        continue
                    st = child.stat(follow_symlinks=False)
                    require(st.st_nlink == 1, "another execution shares a file")
                    link = os.readlink(child.name, dir_fd=fd) if stat.S_ISLNK(st.st_mode) else None
                    require(_file_identity(st.st_dev, st, link) == pin, changed)
                    allocated -= st.st_blocks * 512
                    files -= 1
            current = os.stat(name, dir_fd=parent, follow_symlinks=False)
            require(not members and os.path.samestat(held, current) and
                    held.st_ctime_ns == current.st_ctime_ns, changed)
        finally:
            os.close(fd)

    try:
        visit(None, root, snapshot, None)
    except RecursionError:
        raise JobRetentionRefused("retirement directory nesting exceeds native traversal limit") from None
    require(files == 0 and allocated == 0, changed)


def _seal(job, owner, ordinary, fence, files, allocated, records, *, content=False):
    # No force history, solver payload or names are copied to the journal. Only
    # fixed-size file identities and optional immutable media authority are
    # retained to resume a partial unlink.
    body = _encode([2 if content else 1, job, owner, ordinary, fence, files, allocated]) + b"\n" + b"".join(sorted(records))
    return {"version": 1, "job": job, "plan": hashlib.sha256(body).hexdigest(),
            "files": files, "allocatedBytes": allocated, "status": "planned"}, body


def _authority(packet):
    if packet.get("kind") == "ordinary-native-selected-media-v1":
        require("adoption" not in packet and isinstance(packet.get("ordinaryPlan"), str) and
                _SHA.fullmatch(packet["ordinaryPlan"]) and
                isinstance(packet.get("selectedMediaInventory"), list) and
                0 < len(packet["selectedMediaInventory"]) <= 256 and
                isinstance(packet.get("originalMedia"), list) and packet["originalMedia"] and
                isinstance(packet.get("selectedMedia"), list) and
                len(packet["selectedMedia"]) == len(packet["selectedMediaInventory"]),
                "missing independent native and selected media authority")
        return {"kind": packet["kind"], "ordinaryPlan": packet["ordinaryPlan"]}
    if packet.get("kind") == "legacy-closed-rans-retirement":
        adoption = packet["adoption"]
        require("ordinaryPlan" not in packet and isinstance(adoption, dict) and
                set(adoption) == {"inventorySha256", "scientificSha256", "originalStripSha256", "strippedAt"} and
                all(isinstance(adoption[k], str) and _SHA.fullmatch(adoption[k]) for k in
                    ("inventorySha256", "scientificSha256", "originalStripSha256")) and
                isinstance(adoption["strippedAt"], str) and bool(adoption["strippedAt"]),
                "invalid distinct legacy adoption authority")
        return {"kind": "legacy-closed-rans-retirement", **adoption}
    if packet.get("kind") == "cancelled-partial-retirement":
        adoption = packet["adoption"]
        require("ordinaryPlan" not in packet and isinstance(adoption, dict) and
                set(adoption) == {"version", "assignment", "terminalSha256", "scientificSha256", "mediaSha256",
                                  "planSha256", "mediaAuthoritySha256", "totalCases", "completedCases", "attempts"} and
                adoption["version"] == 1 and
                all(isinstance(adoption[k], str) and _SHA.fullmatch(adoption[k]) for k in
                    ("assignment", "terminalSha256", "scientificSha256", "mediaSha256", "planSha256",
                     "mediaAuthoritySha256")) and
                all(type(adoption[k]) is int and adoption[k] > 0 for k in ("totalCases", "completedCases", "attempts")) and
                adoption["totalCases"] > adoption["completedCases"] == adoption["attempts"],
                "invalid cancelled partial adoption authority")
        return {"kind": "cancelled-partial-retirement", **adoption}
    require("kind" not in packet and "adoption" not in packet and
            isinstance(packet.get("ordinaryPlan"), str) and _SHA.fullmatch(packet["ordinaryPlan"]),
            "missing completed file plan")
    require(not packet.get("selectedMedia") and not packet.get("selectedMediaInventory"),
            "selected media requires distinct retirement authority")
    return packet["ordinaryPlan"]


def _publish_journal(path, body):
    # TemporaryFile can return an unlinked file that cannot be published
    # through /proc/self/fd. Request a linkable inode in the pinned directory.
    # A filesystem without O_TMPFILE must fail before detaching anything.
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        with os.fdopen(os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=fd), "w+b") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
            os.link(f"/proc/self/fd/{stream.fileno()}", path.name, dst_dir_fd=fd, follow_symlinks=True)
            os.fsync(fd)
    finally:
        os.close(fd)


def _detach(source, dest):
    # Linux RENAME_NOREPLACE. Both directories live on the shared results filesystem.
    call = ctypes.CDLL(None, use_errno=True).renameat2
    if call(-100, os.fsencode(source), -100, os.fsencode(dest), 1):
        raise OSError(ctypes.get_errno(), "atomic detach refused")
    _sync(dest.parent)
    _sync(source.parent)


def _read_journal(path, plan, job, owner, ordinary, fence):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        st = os.fstat(stream.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size <= 4096 + 32 * _MAX_ENTRIES,
                "invalid retirement journal")
        body = stream.read(st.st_size + 1)
    require(hashlib.sha256(body).hexdigest() == plan and os.path.samestat(st, path.lstat()),
            "retirement journal changed")
    header, data = body.split(b"\n", 1)
    meta = json.loads(header)
    require(len(meta) == 7 and type(meta[0]) is int and meta[0] in (1, 2) and
            meta[1:5] == [job, owner, ordinary, fence] and len(data) % 32 == 0,
            "retirement authority changed")
    return {data[i:i+32] for i in range(0, len(data), 32)}, meta[5], meta[6], meta[0] == 2


def _finish(root, staged, journal, packet, fence):
    require(not os.path.lexists(root) and inode(root.parent) == packet["owner"]["jobs"], "execution returned")
    if os.path.lexists(staged):
        records, files, size, content = _read_journal(journal, packet["plan"], root.name, packet["owner"],
                                             _authority(packet), fence)
        require(files == packet["files"] and size == packet["allocatedBytes"] and
                staged.resolve(strict=True) == staged and staged.is_dir() and
                inode(staged) == packet["owner"]["job"], "detached owner changed")
        remaining, _, _ = _entries(staged, detached=True, content=content)
        require(remaining <= records and shutil.rmtree.avoids_symlink_attacks, "unverified file after detach")
        require(inode(staged) == packet["owner"]["job"], "detached tree replaced")
        shutil.rmtree(staged)
        _sync(staged.parent)
    if os.path.lexists(journal):
        _read_journal(journal, packet["plan"], root.name, packet["owner"], _authority(packet), fence)
        journal.unlink()
        _sync(journal.parent)
    require(not any(os.path.lexists(p) for p in (root, staged, journal)) and
            inode(root.parent) == packet["owner"]["jobs"] and _fence(staged.parent, root.name, set()) == fence,
            "execution was not completely retired")
    return {"version": 1, "job": root.name, "plan": packet["plan"], "files": packet["files"],
            "allocatedBytes": packet["allocatedBytes"], "status": "removed"}


@contextmanager
def _detach_gate(plan):
    """Keep the native owner locks across both sides of the short SQL fence."""
    require(_SHA.fullmatch(plan), "invalid detachment digest")
    suffix = b' ' + plan.encode('ascii') + b'\n'
    with os.fdopen(3, 'r+b', buffering=0) as channel:
        def exchange(stage, reply):
            message = stage + suffix
            require(channel.write(message) == len(message) and
                    channel.readline(96) == reply + suffix, "missing retirement authorization")
        exchange(b'ready', b'detach')
        # A long inventory check can outlast the live database session.
        # Require a fresh reply from the controller before publishing intent.
        yield lambda: exchange(b'verified', b'rename')
        # A lost commit reply leaves the durable journal and renamed tree for
        # the existing recovery path. Nothing may be unlinked before commit.
        exchange(b'detached', b'finish')


def retire(volume, packet, *, gate=None):
    job = packet["job"]
    action = packet["action"]
    plan = packet.get("plan")
    owner = packet["owner"]
    authority = _authority(packet)
    require(action in ("preview", "apply", "recover") and _UUID.fullmatch(job) and
            owner and
            (plan is None if action == "preview" else _SHA.fullmatch(plan)),
            "invalid retirement scope")
    root = volume / "jobs" / job
    submission = volume / "submissions" / job
    require(volume.is_absolute() and root.parent.resolve(strict=True) == root.parent and
            submission.resolve(strict=True) == submission and submission.is_dir() and
            inode(root.parent) == owner["jobs"] and submission.stat().st_dev == root.parent.stat().st_dev,
            "retirement root changed")
    staged = submission / ".retiring"
    journal = submission / ".retirement-intent"
    with _lock(submission / ".submission.lock"):
        # A crash can also leave a complete intent *before* rename. A
        # read-only replay may resume it only against exactly the same tree.
        allowed = {journal.name, staged.name} if action == "recover" else {journal.name}
        fence = _fence(submission, job, allowed)
        if action == "recover":
            # Never initiate a detach on recovery. A pre-detach interruption
            # requires a fresh authenticated preview, including remote restores.
            require(not os.path.lexists(root), "retirement requires fresh verification")
            if gate:
                with gate(plan) as confirm:
                    require(not os.path.lexists(root) and _fence(submission, job, allowed) == fence,
                            "recovery owner changed")
                    confirm()
            return _finish(root, staged, journal, packet, fence)
        allowed_root = _ROOT | {".stripped.json"} if packet.get("kind") == "legacy-closed-rans-retirement" else _ROOT
        require(root.resolve(strict=True) == root and root.is_dir() and set(os.listdir(root)) <= allowed_root,
                "unclassified job content")
        with named_owner(root, owner, True), _lock(root / ".publication.lock"):
            copies = _scientific(root, packet)
            content = bool(copies and copies.get("vtkContentSealed"))
            snapshot = {} if gate and action == "apply" else None
            records, files, size = _entries(root, copies=copies, content=content, snapshot=snapshot)
            if copies and "mediaAuthority" in copies:
                records.add(copies["mediaAuthority"])
            result, body = _seal(job, owner, authority, fence, files, size, records, content=content)
            del records
            require(inode(root) == owner["job"] and inode(root / ".execute.lock") == owner["lock"] and
                    inode(root.parent) == owner["jobs"] and _fence(submission, job, allowed) == fence,
                    "retirement owner changed")
            published = os.path.lexists(journal)
            if published:
                _read_journal(journal, result["plan"], job, owner, authority, fence)
            if action == "preview":
                return result
            require(plan == result["plan"], "working files changed after verification")
            with gate(plan) if gate else nullcontext() as confirm:
                if gate:
                    # Check all names, inode identities, modes, link targets,
                    # sizes and nanosecond times again after acquiring the
                    # database locks. _finish repeats the full sealed proof.
                    require(inode(root) == owner["job"] and inode(root.parent) == owner["jobs"]
                            and inode(root / ".execute.lock") == owner["lock"]
                            and _fence(submission, job, allowed) == fence,
                            "working files changed while waiting for retirement")
                    _verify_inventory(root, owner, snapshot, files, size)
                    if published:
                        _read_journal(journal, plan, job, owner, authority, fence)
                    confirm()
                if not published:
                    _publish_journal(journal, body)
                _detach(root, staged)
            return _finish(root, staged, journal, {**packet, "files": files, "allocatedBytes": size}, fence)


_CANCELLED = {".execute.lock", ".publication.lock", "cancelled", ".execution-not-started.json", "status.json"}

_STARTED_CANCELLED = {
    ".execute.lock", ".publication.lock", ".execution-owner.json", ".stripped.json",
    "cancelled", "cases", "meshes", "request.json", "result.json", "runtime.json", "status.json",
}
_STARTED_CANCELLED_FENCE = {".submission.lock", ".submission-accepted.json", ".submission-cancelled.json"}
_STARTED_CANCELLED_OPTIONAL_FENCE = ".submission-dispatching.json"


@contextmanager
def _optional_lock(path):
    """Lock a publication fence, creating it only after execute ownership.

    Older HZ roots predate the publication lock. The caller must already hold
    ``.execute.lock`` before entering this context; that ordering closes the
    create-versus-publish race while keeping preview read-only after exit.
    """
    created = False
    fd = None
    held = None
    try:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
            created = True
        held = os.fstat(fd)
        require(stat.S_ISREG(held.st_mode) and held.st_nlink == 1, "invalid publication lock")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(os.path.samestat(held, path.lstat()), "publication lock changed")
        yield created
    finally:
        if fd is not None:
            os.close(fd)
        if created and held is not None and os.path.lexists(path):
            try:
                if os.path.samestat(held, path.lstat()):
                    path.unlink()
                    _sync(path.parent)
            except FileNotFoundError:
                pass


def _started_cancelled_fence(directory, job, engine, allowed):
    names = set(os.listdir(directory)) - allowed
    require(names <= _STARTED_CANCELLED_FENCE | {_STARTED_CANCELLED_OPTIONAL_FENCE} and
            _STARTED_CANCELLED_FENCE <= names,
            "submission is not an accepted cancellation fence")
    accepted_raw, accepted = regular_json(directory / ".submission-accepted.json", 65536)
    cancelled_raw, cancelled = regular_json(directory / ".submission-cancelled.json", 65536)
    for value, state in ((accepted, "accepted"), (cancelled, "cancelled")):
        require(value.get("version") == 1 and value.get("job_id") == job and
                value.get("state") == state and value.get("recorded_at") and
                (directory / f".submission-{state}.json").lstat().st_nlink == 1,
                "submission fence differs")
    require(cancelled.get("requested_engine") == engine, "cancellation route differs")
    dispatching = None
    if _STARTED_CANCELLED_OPTIONAL_FENCE in names:
        dispatching_raw, dispatching = regular_json(directory / _STARTED_CANCELLED_OPTIONAL_FENCE, 65536)
        require(dispatching.get("version") == 1 and dispatching.get("job_id") == job and
                dispatching.get("state") == "dispatching" and
                _SHA.fullmatch(dispatching.get("request_sha256", "")) and
                (directory / _STARTED_CANCELLED_OPTIONAL_FENCE).lstat().st_nlink == 1,
                "submission dispatch fence differs")
    dispatch_digest = [hashlib.sha256(dispatching_raw).hexdigest()] if dispatching is not None else []
    return [inode(directory), inode(directory / ".submission.lock"),
            hashlib.sha256(accepted_raw).hexdigest(), hashlib.sha256(cancelled_raw).hexdigest(), *dispatch_digest]


def _zero_output_entries(root):
    """Bound the removable HZ tree without reading solver output into memory."""
    device = root.lstat().st_dev
    stack = [root]
    files = 0
    allocated = root.lstat().st_blocks * 512
    while stack:
        directory = stack.pop()
        with os.scandir(directory) as children:
            for child in children:
                st = child.stat(follow_symlinks=False)
                require(st.st_dev == device, "foreign mount in cancelled workspace")
                if stat.S_ISDIR(st.st_mode):
                    require(not stat.S_ISLNK(st.st_mode), "linked cancelled workspace directory")
                    stack.append(Path(child.path))
                else:
                    require(stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode),
                            "unexpected cancelled workspace entry")
                    require(st.st_nlink == 1, "shared cancelled workspace entry")
                files += 1
                require(files <= _MAX_ENTRIES, "cancelled workspace exceeds retirement limit")
                allocated += st.st_blocks * 512
    return files, allocated


def _started_cancelled_contents(directory, job, engine):
    require(directory.resolve(strict=True) == directory and directory.is_dir(),
            "invalid started cancellation directory")
    names = set(os.listdir(directory))
    require(names <= _STARTED_CANCELLED and {".execute.lock", "request.json", "status.json"} <= names,
            "unclassified cancelled workspace")
    for name in names:
        path = directory / name
        st = path.lstat()
        if name in {"cases", "meshes"}:
            require(stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode),
                    "cancelled workspace directory changed")
        else:
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1,
                    "invalid cancelled workspace metadata")
            if name in {".execute.lock", ".publication.lock"}:
                require(st.st_size == 0, "nonempty cancelled execution lock")
            elif name == "cancelled":
                require(st.st_size == 9 and path.read_bytes() == b"cancelled",
                        "invalid cancellation marker")
    _, request = regular_json(directory / "request.json", 2 * 1024**2)
    _, status = regular_json(directory / "status.json", 2 * 1024**2)
    require(request.get("execution_id") == job, "wrong cancelled execution request")
    require(status.get("job_id") == job and status.get("state") == status.get("phase") == "cancelled" and
            status.get("requested_engine") == engine and status.get("total_cases", 0) > 0 and
            status.get("completed_cases") == 0 and status.get("active_pids") == [] and
            status.get("cpu_tokens_held", 0) == status.get("cpu_tokens_waiting", 0) == 0 and
            status.get("active_solver") is None and status.get("active_case_slug") is None and
            not any(status.get(key) for key in ("forces", "polars", "results", "evidence_artifacts",
                                                "frame_track", "steady_history")),
            "cancelled workspace has execution state or evidence")
    if "result.json" in names:
        _, result = regular_json(directory / "result.json", 2 * 1024**2)
        require(result.get("job_id") == job and result.get("state") == "cancelled" and
                result.get("polars") == [] and not result.get("points") and
                not result.get("attempts") and not result.get("evidence_artifacts"),
                "cancelled workspace has a result")
    zero_output_workspace(directory, job)
    files, allocated = _zero_output_entries(directory)
    return files, allocated


def discard_started_cancellation(volume, packet, preview):
    """Remove a registered cancellation only after the zero-output proof."""
    job = packet["job"]
    engine = packet["engine"]
    require(isinstance(engine, dict) and engine.get("family") == "openfoam" and _UUID.fullmatch(job)
            and volume.is_absolute(), "invalid started cancellation owner")
    if "published" in packet:
        published = packet["published"]
        require(type(published) is dict and set(published) == {"status", "result"}, "invalid published cancellation")
        zero_output_metadata(published["status"], "status", job)
        if published["result"] is not None:
            zero_output_metadata(published["result"], "result", job)
    root = volume / "jobs" / job
    submission = volume / "submissions" / job
    staged = submission / ".retiring-explicit-cancellation-v1"
    require(root.parent.resolve(strict=True) == root.parent and submission.resolve(strict=True) == submission and
            submission.is_dir() and submission.stat().st_dev == root.parent.stat().st_dev,
            "unsafe started cancellation registration")
    with _lock(submission / ".submission.lock"):
        fence = _started_cancelled_fence(submission, job, engine, {staged.name})
        fresh = os.path.lexists(root)
        require(not (fresh and os.path.lexists(staged)), "both cancellation directories exist")
        if not fresh and not os.path.lexists(staged):
            return {"job": job, "status": "absent", "files": 0, "allocatedBytes": 0}
        if fresh:
            require(root.resolve(strict=True) == root and root.is_dir() and
                    root.stat().st_dev == submission.stat().st_dev, "unsafe execution root")
            owner = root.lstat()
            with _lock(root / ".execute.lock"), _optional_lock(root / ".publication.lock"):
                files, allocated = _started_cancelled_contents(root, job, engine)
                require(os.path.samestat(owner, root.lstat()) and
                        _started_cancelled_fence(submission, job, engine, {staged.name}) == fence,
                        "cancelled workspace owner changed")
                if preview:
                    return {"job": job, "status": "planned", "files": files, "allocatedBytes": allocated}
                _detach(root, staged)
                require(not os.path.lexists(root) and os.path.samestat(owner, staged.lstat()),
                        "cancelled workspace detach changed owner")
        require(staged.resolve(strict=True) == staged and staged.is_dir() and
                staged.stat().st_dev == submission.stat().st_dev and not os.path.lexists(root) and
                shutil.rmtree.avoids_symlink_attacks, "unverified cancelled stage")
        # A detached tree from an older peer has no trustworthy zero-output
        # proof. Revalidate it under both native locks before any replay unlink.
        with _lock(staged / ".execute.lock"), _optional_lock(staged / ".publication.lock"):
            files, allocated = _started_cancelled_contents(staged, job, engine)
            if preview:
                return {"job": job, "status": "interrupted", "files": 0, "allocatedBytes": 0}
            require(not os.path.lexists(root) and
                    _started_cancelled_fence(submission, job, engine, {staged.name}) == fence,
                    "cancelled workspace owner changed before unlink")
            shutil.rmtree(staged)
        _sync(submission)
        require(not os.path.lexists(root) and not os.path.lexists(staged) and
                _started_cancelled_fence(submission, job, engine, set()) == fence,
                "cancelled workspace was not retired")
        return {"job": job, "status": "removed", "files": files if fresh else 0,
                "allocatedBytes": allocated if fresh else 0}


def _started_cancelled_batch(volume, packet):
    require(type(packet["preview"]) is bool and 0 < len(packet["owners"]) <= 32,
            "invalid started cancellation batch")
    result = []
    for owner in packet["owners"]:
        try:
            result.append(discard_started_cancellation(volume, owner, packet["preview"]))
        except (JobRetentionRefused, OSError, KeyError, TypeError, ValueError, AttributeError):
            result.append({"job": owner["job"], "status": "held", "files": 0, "allocatedBytes": 0})
    return result


def _cancelled_contents(directory, job, engine, *, partial):
    require(directory.resolve(strict=True) == directory and directory.is_dir(), "invalid cancellation directory")
    names = set(os.listdir(directory))
    require(names <= _CANCELLED and (partial or names == _CANCELLED), "not an empty cancellation")
    leaves = {}
    for name in sorted(names):
        path = directory / name
        st = path.lstat()
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "invalid cancellation metadata")
        if name == "status.json":
            _, status = regular_json(path, 16384)
            require(status["job_id"] == job and status["state"] == status["phase"] == "cancelled" and
                    status["requested_engine"] == engine and status["message"] in ("cancelled", "cancelled before registration") and
                    status["total_cases"] == status["completed_cases"] == 0 and status["active_pids"] == [] and
                    status["cpu_tokens_held"] == status["cpu_tokens_waiting"] == 0 and
                    all(status[k] is None for k in ("active_case_slug", "active_solver", "active_aoa_deg", "task_id",
                        "started_at", "queued_at", "engine", "solver_budget_progress", "solver_budget_error")),
                    "cancellation has execution state")
        elif name == ".execution-not-started.json":
            _, proof = regular_json(path, 4096)
            require(proof == {"version": 1, "job_id": job}, "unmatched never-started marker")
        elif name == "cancelled":
            require(st.st_size == 9 and path.read_bytes() == b"cancelled", "invalid cancellation marker")
        else:
            require(st.st_size == 0, "unknown cancellation lock")
        leaves[name] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_blocks)
    return leaves


def discard_cancellation(volume, packet, preview):
    # This route accepts no solver content at all. It is disjoint from ordinary
    # (including failed) result retirement, and never opens a request or a case.
    job = packet["job"]
    engine = packet["engine"]
    require(isinstance(engine, dict) and engine.get("family") == "openfoam" and _UUID.fullmatch(job)
            and volume.is_absolute(), "invalid cancellation owner")
    root = volume / "jobs" / job
    submission = volume / "submissions" / job
    staged = submission / ".retiring-cancellation"
    require(root.parent.resolve(strict=True) == root.parent and submission.resolve(strict=True) == submission and
            submission.is_dir() and submission.stat().st_dev == root.parent.stat().st_dev, "unsafe registration")
    with _lock(submission / ".submission.lock"):
        require(set(os.listdir(submission)) - {staged.name} == {".submission.lock", ".submission-cancelled.json"},
                "submission is not a cancellation-only fence")
        fence = submission / ".submission-cancelled.json"
        raw, value = regular_json(fence, 4096)
        require(value["state"] == "cancelled" and value["version"] == 1 and value["job_id"] == job and
                value["requested_engine"] == engine and fence.lstat().st_nlink == 1, "wrong cancellation fence")
        fresh = os.path.lexists(root)
        require(not (fresh and os.path.lexists(staged)), "both cancellation directories exist")
        if not fresh and not os.path.lexists(staged):
            return {"job": job, "status": "absent", "files": 0, "allocatedBytes": 0}
        source = root if fresh else staged
        original = _cancelled_contents(source, job, engine, partial=not fresh)
        owner = inode(source)
        # A previous process may have crashed at any unlink after the atomic
        # rename. Only the exact remaining cancellation markers can be resumed.
        with ExitStack() as locks:
            for name in (".execute.lock", ".publication.lock"):
                if name in original:
                    locks.enter_context(_lock(source / name))
            require(owner == inode(source) and _cancelled_contents(source, job, engine, partial=not fresh) == original,
                    "changed cancellation markers")
            if not preview:
                if fresh:
                    _detach(source, staged)
                require(not os.path.lexists(root) and inode(staged) == owner and
                        regular_json(fence, 4096)[0] == raw and
                        _cancelled_contents(staged, job, engine, partial=not fresh) == original,
                        "cancellation changed after detach")
                for name in original:
                    (staged / name).unlink()
                staged.rmdir()
                _sync(submission)
                require(not os.path.lexists(root) and not os.path.lexists(staged) and
                        regular_json(fence, 4096)[0] == raw, "cancellation was not retired")
        return {"job": job, "status": "planned" if preview else "removed", "files": len(original),
                "allocatedBytes": sum(entry[-1] * 512 for entry in original.values())}


def _cancelled_batch(volume, packet):
    require(type(packet["preview"]) is bool and 0 < len(packet["owners"]) <= 32, "invalid cancellation batch")
    result = []
    for owner in packet["owners"]:
        try:
            result.append(discard_cancellation(volume, owner, packet["preview"]))
        except (JobRetentionRefused, OSError, KeyError, TypeError, ValueError, AttributeError):
            result.append({"job": owner["job"], "status": "held", "files": 0, "allocatedBytes": 0})
    return result


def main():
    try:
        raw = sys.stdin.buffer.read(4 * 1024**2 + 1)
        require(len(raw) <= 4 * 1024**2, "oversized retirement packet")
        packet = json.loads(raw)
        if packet.get("protocol") == "fenced-detach-v1":
            # An older peer sees no outer action and cannot unlink by mistake.
            inner = packet["packet"]
            require(inner["action"] in ("apply", "recover"), "invalid detachment request")
            response = {"result": retire(Path(sys.argv[1]), inner, gate=_detach_gate)}
        else:
            operation = (
                _cancelled_batch if packet["action"] == "cancelled-before-start" else
                _started_cancelled_batch if packet["action"] == "cancelled-zero-output" else
                retire
            )
            response = {"result": operation(Path(sys.argv[1]), packet)}
    except JobRetentionRefused as exc:
        response = {"refused": str(exc)[:180]}
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        response = {"refused": "retirement refused: " + type(exc).__name__}
    print(json.dumps(response))
