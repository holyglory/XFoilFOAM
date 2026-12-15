#!/usr/bin/env python3
"""Copy/verify ONE operator-approved closed HZ MPI case; never authorize cleanup.

Activation (hub operator, using ONLY its existing evidence bucket and ADC):
  1. Independently prove registration, closure and provenance. Supply source keys
     instanceId, solverId, engineJobId, planSha256, readbackSha256,
     scientificSha256, casePath. No job/config/database discovery is performed.
  2. Prepare /var/tmp/xfoilfoam-closed-hz-processor and its staging, work, proofs,
     scopes directories, owned by this operator, mode 0700, without links.
     Stage independent mode-0400 copies of processor.tar.zst and the EXACT
     native evidence_manifest.json at staging/<manifestSha256>/ (0700).
     The companion hz_processor_times.py creates the level-10 native archive;
     this helper never repacks, changes or reads the originals.
  3. Independently pin a canonical UTF-8 JSON scope at scopes/<scopeSha256>.json,
     mode 0400. Canonical means sorted keys, compact separators, trailing LF.
     Exact v1 keys: schemaVersion=1, purpose='closed-hz-processor-times', source,
     latestTime, rankCount, archive={sha256,byteSize,tarSha256,tarByteSize},
     manifest={sha256,byteSize,closedMemberCount,closedMemberSetSha256}.
     Member count INCLUDES the manifest; use native
     manifest_bundle_member_set_sha256 on its exact bytes. latestTime/rankCount
     must equal the shared validator's manifest. All hashes/sizes must come
     from the independent scope, not from this helper's staging observations.
  4. Run python scripts/deploy/hz_processor_custody.py --scope-sha256 SHA
     --instance-id ID --solver-id UUID --engine-job-id UUID --plan-sha256 SHA
     --readback-sha256 SHA --scientific-sha256 SHA --case-path cases/SLUG/transient_aN.
     Default: local verification ONLY; no storage initialization or network.
     Add --backup for create-only CAS + fresh full restore + immutable GCS
     scope/manifest/proof. Retain the returned receiptSha256 and generation.
     Add --verify-existing --receipt-sha256 SHA --generation DECIMAL instead
     to authenticate that receipt and its exact cloud generations afresh.
     Verify-existing needs scope + receipt, not the staged pair; it never uploads.

Callable interface: backup_processor_times(scope_sha256, source, backup=False),
verify_existing(scope_sha256, source, receipt_sha256, generation). The only
shared validation interface is hz_processor_times.validate_manifest(raw, source).
Scratch restores retain safe native permissions; original metadata remains in
the authenticated manifest/archive. Neither mode restores into a solver job.
Fixed separate namespace: solver-working-hz-processor-times/v1. No bucket,
prefix, credential, destination, scheduling, registration or deletion options.

Verification interface: check-closed-retention.sh engine includes
tests/test_hz_processor_custody.py. Tests exercise real native archive IO and
the existing fake GCS transport; an actual hub/cloud roundtrip still requires
the operator's explicit backup and separately pinned verify-existing invocation.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
import tarfile
import tempfile
import uuid

import google_crc32c
import zstandard

from airfoilfoam import evidence_store as native
import hz_processor_times


OPERATOR_ROOT = Path("/var/tmp/xfoilfoam-closed-hz-processor")
PREFIX = "solver-working-hz-processor-times/v1"
PURPOSE = "closed-hz-processor-times"
ARCHIVE = "processor.tar.zst"
MANIFEST = "evidence_manifest.json"
MAX_SCOPE_BYTES = 64 * 1024
MAX_RECEIPT_BYTES = 128 * 1024
MAX_CASE_BYTES = 12 * 1024**3
# The 12 GiB cap is on case files. Native PAX headers, padding, directories and
# the sidecar are additional bytes, with the companion's bounded allowance.
MAX_TAR_BYTES = MAX_CASE_BYTES + native.MAX_EVIDENCE_MANIFEST_BYTES + 50_000 * 16_384 + 1024**2
# Bound stored bytes as well, allowing incompressible Zstandard frame overhead.
MAX_STORED_BYTES = MAX_TAR_BYTES + MAX_TAR_BYTES // 128 + 1024**2
SHA = re.compile(r"[0-9a-f]{64}")
GENERATION = re.compile(r"[1-9][0-9]{0,39}")


class CustodyRefused(ValueError):
    """A refusal safe to print without provider/configuration/input payloads."""


def require(condition, message):
    if not condition:
        raise CustodyRefused(message)


def _keys(value, names):
    require(type(value) is dict and set(value) == set(names.split()), "fields differ from custody v1 contract")


def _sha(value):
    require(type(value) is str and SHA.fullmatch(value), "invalid SHA-256 pin")


def _integer(value, low, high):
    require(type(value) is int and low <= value <= high, "invalid integer pin")


def _generation(value):
    require(type(value) is str and GENERATION.fullmatch(value), "invalid generation pin")
    return int(value)


def _json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8") + b"\n"


def _json(raw, limit):
    require(type(raw) is bytes and 0 < len(raw) <= limit, "JSON size exceeds limit")

    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, "duplicate JSON field")
            result[key] = value
        return result

    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs)
        require(_json_bytes(value) == raw, "JSON is not canonical")
        return value
    except (UnicodeError, ValueError, RecursionError, TypeError, OverflowError) as exc:
        raise CustodyRefused("invalid canonical JSON") from exc


def validate_scope(raw, digest, source):
    """Validate the independently supplied scope, before decompressing anything."""
    _sha(digest)
    require(hashlib.sha256(raw).hexdigest() == digest, "scope digest mismatch")
    scope = _json(raw, MAX_SCOPE_BYTES)
    _keys(scope, "schemaVersion purpose source latestTime rankCount archive manifest")
    require(type(scope["schemaVersion"]) is int and scope["schemaVersion"] == 1
            and scope["purpose"] == PURPOSE, "unsupported custody scope")
    _keys(source, "instanceId solverId engineJobId planSha256 readbackSha256 scientificSha256 casePath")
    _keys(scope["source"], "instanceId solverId engineJobId planSha256 readbackSha256 scientificSha256 casePath")
    require(all(type(v) is str and v for v in source.values())
            and scope["source"] == source, "scope differs from operator source")
    require(re.fullmatch(r"[A-Za-z0-9._-]{1,128}", source["instanceId"]), "invalid instance pin")
    for key in ("solverId", "engineJobId"):
        require(str(uuid.UUID(source[key])) == source[key], "noncanonical UUID pin")
    for key in ("planSha256", "readbackSha256", "scientificSha256"):
        _sha(source[key])
    case = re.fullmatch(r"cases/([A-Za-z0-9._-]{1,255})/transient_a(0|[1-9][0-9]*)", source["casePath"])
    require(case and case[1] not in {".", ".."}, "invalid exact case pin")
    # Complete manifest, source and numeric-time validation stays shared.
    require(type(scope["latestTime"]) is str and 0 < len(scope["latestTime"]) <= 128,
            "invalid latest time pin")
    _integer(scope["rankCount"], 2, 16)
    archive, manifest = scope["archive"], scope["manifest"]
    _keys(archive, "sha256 byteSize tarSha256 tarByteSize")
    _keys(manifest, "sha256 byteSize closedMemberCount closedMemberSetSha256")
    for value in (archive["sha256"], archive["tarSha256"], manifest["sha256"], manifest["closedMemberSetSha256"]):
        _sha(value)
    _integer(archive["byteSize"], 1, MAX_STORED_BYTES)
    _integer(archive["tarByteSize"], 1, MAX_TAR_BYTES)
    _integer(manifest["byteSize"], 1, native.MAX_EVIDENCE_MANIFEST_BYTES)
    _integer(manifest["closedMemberCount"], 5, 50_001)
    native._require_remote_pointer_bounds(_pointer(scope))
    return scope


def _pointer(scope):
    archive = scope["archive"]
    return native.RemoteEvidencePointer(
        bucket="local-processor-verification", object_key=ARCHIVE, generation=1,
        stored_sha256=archive["sha256"], stored_size=archive["byteSize"],
        tar_sha256=archive["tarSha256"], tar_size=archive["tarByteSize"],
        crc32c="AAAAAA==", zstd_level=10, created_at="1970-01-01T00:00:00+00:00")


def _manifest(raw, scope):
    require(len(raw) == scope["manifest"]["byteSize"]
            and hashlib.sha256(raw).hexdigest() == scope["manifest"]["sha256"], "manifest differs from scope")
    manifest = hz_processor_times.validate_manifest(raw, scope["source"])
    require(scope["archive"]["tarByteSize"] <= sum(row["byteSize"] for row in manifest["files"])
            + len(raw) + len(manifest["files"]) * 16_384 + 1024**2, "tar exceeds bounded native overhead")
    require((manifest["latestTime"], manifest["rankCount"]) == (scope["latestTime"], scope["rankCount"]),
            "manifest time/rank pins differ")
    require(native.manifest_bundle_member_set_sha256(raw) == (
        scope["manifest"]["closedMemberCount"], scope["manifest"]["closedMemberSetSha256"]),
        "native closed membership differs from scope")
    return manifest


@contextmanager
def _directory(path):
    """Pin private directories without following any absolute-path component."""
    require(path.is_absolute() and ".." not in path.parts, "invalid private directory")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        st = os.fstat(fd)
        require(st.st_uid == os.geteuid() and stat.S_IMODE(st.st_mode) == 0o700,
                "private directory must be owned and mode 0700")
        yield fd
    finally:
        os.close(fd)


def _identity(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns,
            st.st_mode, st.st_uid, st.st_gid, st.st_nlink)


@contextmanager
def _regular(directory, name, limit, size=None):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                and stat.S_IMODE(st.st_mode) == 0o400 and 0 < st.st_size <= limit
                and (size is None or st.st_size == size), "input must be an independent mode-0400 pinned copy")
        yield fd, st
    finally:
        os.close(fd)


def _read(fd, size):
    with os.fdopen(os.dup(fd), "rb") as file:
        file.seek(0)
        raw = file.read(size + 1)
    require(len(raw) == size, "input size changed")
    return raw


def _file_digests(path, limit):
    sha, crc, size = hashlib.sha256(), google_crc32c.Checksum(), 0
    with Path(path).open("rb") as file:
        for block in iter(lambda: file.read(1024**2), b""):
            size += len(block)
            require(size <= limit, "file exceeds pinned size")
            sha.update(block)
            crc.update(block)
    return size, sha.hexdigest(), base64.b64encode(crc.digest()).decode("ascii")


@contextmanager
def _inputs(scope_sha256, source):
    _sha(scope_sha256)
    with ExitStack() as stack:
        paths = {name: OPERATOR_ROOT / name if name else OPERATOR_ROOT
                 for name in ("", "scopes", "staging", "work", "proofs")}
        dirs = {name: stack.enter_context(_directory(path)) for name, path in paths.items()}
        scope_name = scope_sha256 + ".json"
        fd, st = stack.enter_context(_regular(dirs["scopes"], scope_name, MAX_SCOPE_BYTES))
        raw = _read(fd, st.st_size)
        scope = validate_scope(raw, scope_sha256, source)
        snapshots = [(dirs["scopes"], scope_name, fd, st)]

        def unchanged():
            for name, path in paths.items():
                with _directory(path) as current:
                    require(os.path.samestat(os.fstat(current), os.fstat(dirs[name])), "private directory changed")
            for directory, name, handle, before in snapshots:
                require(_identity(before) == _identity(os.fstat(handle))
                        == _identity(os.stat(name, dir_fd=directory, follow_symlinks=False)), "pinned input changed")
            if "case" in dirs:
                require(set(os.listdir(dirs["case"])) == {ARCHIVE, MANIFEST}, "staged entries changed")

        yield stack, paths, dirs, snapshots, raw, scope, unchanged


def _headers(path, pointer, manifest):
    """Supplement native byte checks with exact names, directory scope and metadata."""
    files = {row["path"]: row for row in manifest["files"]}
    parents = {parent.as_posix() for name in files for parent in PurePosixPath(name).parents
               if parent.as_posix() != "."}
    seen = set()
    with Path(path).open("rb") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(compressed, read_across_frames=True) as raw:
            reader = native._DigestReader(raw, max_size=pointer.tar_size)
            with tarfile.open(fileobj=reader, mode="r|") as archive:
                for member in archive:
                    normalized = native._safe_tar_path(member.name).as_posix()
                    require(member.name == normalized and normalized not in seen, "aliased or duplicate tar name")
                    seen.add(normalized)
                    if member.isdir():
                        require(normalized in parents, "tar directory outside exact case membership")
                        continue
                    require(member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not member.issparse(),
                            "non-regular tar member")
                    require(normalized == MANIFEST or normalized in files, "tar file outside manifest")
                    if normalized == MANIFEST:
                        require(member.size <= native.MAX_EVIDENCE_MANIFEST_BYTES, "tar manifest exceeds limit")
                    if normalized in files:
                        row = files[normalized]
                        # Native tarfile PAX stores stat.st_mtime as seconds (a
                        # float). The exact original nanoseconds stay in JSON.
                        seconds, nanos = divmod(row["mtimeNs"], 1_000_000_000)
                        require((member.mode, member.uid, member.gid, member.size, member.mtime) == (
                            row["mode"], row["uid"], row["gid"], row["byteSize"], seconds + 1e-9 * nanos),
                            "tar metadata differs from manifest")
            while reader.read(1024**2):
                pass
            require((reader.size, reader.hexdigest()) == (pointer.tar_size, pointer.tar_sha256), "tar identity differs")
    require((set(files) | {MANIFEST}) <= seen, "tar members missing")


def _configured_store(work):
    # Existing hub settings and ADC only; deliberately no Settings/.env loader.
    bucket = os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET", "")
    require(re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", bucket), "configured evidence bucket name required")
    timeout = int(os.environ.get("AIRFOILFOAM_EVIDENCE_GCS_TIMEOUT_SECONDS", "900"))
    require(timeout >= 30, "invalid configured storage timeout")
    return native.EvidenceObjectStore(bucket, work / "cache", object_prefix=PREFIX, timeout_seconds=timeout)


def _json_metadata(scope_sha256, sha, size):
    return {"purpose": PURPOSE, "scope-sha256": scope_sha256, "sha256": sha, "byte-size": str(size)}


def _json_ref(store, ref, digest, name):
    _keys(ref, "bucket objectKey generation sha256 byteSize crc32c")
    require(name in {"scope.json", MANIFEST, "proof.json"} and ref["bucket"] == store.bucket_name
            and ref["objectKey"] == f"{PREFIX}/associations/{digest}/{name}", "foreign JSON object reference")
    _generation(ref["generation"])
    _sha(ref["sha256"])
    limit = native.MAX_EVIDENCE_MANIFEST_BYTES if name == MANIFEST else MAX_RECEIPT_BYTES
    _integer(ref["byteSize"], 1, limit)
    require(type(ref["crc32c"]) is str and len(ref["crc32c"]) == 8, "invalid JSON CRC pin")
    try:
        crc = base64.b64decode(ref["crc32c"], validate=True)
    except ValueError as exc:
        raise CustodyRefused("invalid JSON CRC pin") from exc
    require(len(crc) == 4 and base64.b64encode(crc).decode("ascii") == ref["crc32c"], "invalid JSON CRC pin")


def _get_json(store, ref, digest, name, work):
    _json_ref(store, ref, digest, name)
    blob = store.client.bucket(ref["bucket"]).blob(ref["objectKey"])
    metadata = _json_metadata(digest, ref["sha256"], ref["byteSize"])

    def check():
        require(str(blob.generation) == ref["generation"] and blob.size == ref["byteSize"]
                and blob.crc32c == ref["crc32c"] and blob.metadata == metadata
                and blob.content_type == "application/json", "immutable JSON metadata differs")

    blob.reload(timeout=store.timeout_seconds)
    check()
    restored = work / (name + ".readback")
    blob.download_to_filename(str(restored), if_generation_match=_generation(ref["generation"]),
                              checksum="crc32c", timeout=store.timeout_seconds)
    require(_file_digests(restored, ref["byteSize"]) == (ref["byteSize"], ref["sha256"], ref["crc32c"]),
            "immutable JSON readback differs")
    raw = restored.read_bytes()
    blob.reload(timeout=store.timeout_seconds)
    check()
    return raw


def _put_json(store, digest, name, raw, work):
    sha = hashlib.sha256(raw).hexdigest()
    ref = {"bucket": store.bucket_name, "objectKey": f"{PREFIX}/associations/{digest}/{name}",
           "generation": "1", "sha256": sha, "byteSize": len(raw),
           "crc32c": base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")}
    _json_ref(store, ref, digest, name)
    local = work / name
    with local.open("xb") as file:
        file.write(raw)
    blob = store.client.bucket(store.bucket_name).blob(ref["objectKey"])
    blob.metadata, blob.content_type = _json_metadata(digest, sha, len(raw)), "application/json"
    try:
        blob.upload_from_filename(str(local), if_generation_match=0, checksum="crc32c", timeout=store.timeout_seconds)
    except Exception as exc:
        if not native._is_precondition_failed(exc):
            raise native.EvidenceUploadError("processor association upload failed") from exc
    blob.reload(timeout=store.timeout_seconds)
    ref["generation"] = str(blob.generation)
    require(_get_json(store, ref, digest, name, work) == raw, "immutable JSON bytes differ")
    return ref


def _fresh_restore(store, pointer, scope, manifest_raw, manifest, work):
    require(store.object_prefix == PREFIX, "store namespace differs")
    path = store.materialize_remote_archive(pointer, work / ARCHIVE)
    _headers(path, pointer, manifest)
    destination = work / "restore"
    count = native.extract_verified_evidence_archive(path, destination, compression="zstd",
                                                    pointer=pointer, expected_manifest=manifest_raw)
    require(count + 1 == scope["manifest"]["closedMemberCount"], "restored member count differs")
    expected = {row["path"]: (row["byteSize"], row["sha256"]) for row in manifest["files"]}
    expected[MANIFEST] = (len(manifest_raw), hashlib.sha256(manifest_raw).hexdigest())
    actual = set()
    for item in destination.rglob("*"):
        require(not item.is_symlink(), "scratch restore contains a link")
        if item.is_dir():
            continue
        relative = item.relative_to(destination).as_posix()
        require(item.is_file() and relative in expected, "scratch restore contains an unexpected file")
        size, sha = expected[relative]
        require(_file_digests(item, size)[:2] == (size, sha), "scratch restored bytes differ")
        actual.add(relative)
    require(actual == set(expected), "scratch restore is incomplete")
    require((destination / MANIFEST).read_bytes() == manifest_raw, "scratch sidecar bytes differ")
    store.verify_remote_pointer(pointer)


def _proof(scope_sha256, scope, pointer, manifest_ref, scope_ref):
    archive = pointer.to_dict()
    archive.pop("createdAt")  # Observation time changes on replay; content/generation do not.
    return {"schemaVersion": 1, "purpose": PURPOSE, "scopeSha256": scope_sha256, "scope": scope,
            "archive": archive, "manifest": manifest_ref, "scopeObject": scope_ref,
            "verification": {"freshGenerationPinnedDownload": True, "exactSidecarBytes": True,
                             "fullScratchRestore": True, "closedMemberCount": scope["manifest"]["closedMemberCount"],
                             "closedMemberSetSha256": scope["manifest"]["closedMemberSetSha256"]},
            "authorizesCleanup": False, "authorizesRegistration": False}


def _publish_receipt(directory, digest, raw, work):
    local = work / "receipt.json"
    with local.open("xb") as file:
        file.write(raw)
        os.fchmod(file.fileno(), 0o400)
        file.flush()
        os.fsync(file.fileno())
    name = digest + ".json"
    try:
        os.link(local, name, dst_dir_fd=directory, follow_symlinks=False)
    except FileExistsError:
        pass
    # Drop only our scratch link; the receipt must be an independent file.
    local.unlink()
    with _regular(directory, name, MAX_RECEIPT_BYTES, len(raw)) as (fd, _):
        require(_read(fd, len(raw)) == raw, "existing receipt differs")
    os.fsync(directory)


def backup_processor_times(scope_sha256, source, *, backup=False):
    """Default is credentialless/local-only. Explicit backup always fresh-restores."""
    require(type(backup) is bool, "backup must be explicit boolean")
    with _inputs(scope_sha256, source) as (stack, paths, dirs, snapshots, scope_raw, scope, unchanged):
        paths["case"] = paths["staging"] / scope["manifest"]["sha256"]
        dirs["case"] = stack.enter_context(_directory(paths["case"]))
        require(set(os.listdir(dirs["case"])) == {ARCHIVE, MANIFEST}, "stage must contain exactly archive and manifest")
        handles = {}
        for name, row, limit in ((ARCHIVE, scope["archive"], MAX_STORED_BYTES),
                                 (MANIFEST, scope["manifest"], native.MAX_EVIDENCE_MANIFEST_BYTES)):
            fd, st = stack.enter_context(_regular(dirs["case"], name, limit, row["byteSize"]))
            snapshots.append((dirs["case"], name, fd, st))
            handles[name] = fd
        manifest_raw = _read(handles[MANIFEST], scope["manifest"]["byteSize"])
        manifest = _manifest(manifest_raw, scope)
        path = Path(f"/proc/self/fd/{handles[ARCHIVE]}")
        size, sha, crc = _file_digests(path, scope["archive"]["byteSize"])
        require((size, sha) == (scope["archive"]["byteSize"], scope["archive"]["sha256"]), "archive differs from scope")
        pointer = _pointer(scope)
        # Restrict names/types/count and header sizes before the native reader
        # builds its membership map from an untrusted archive.
        _headers(path, pointer, manifest)
        require(native._verify_archive_manifest_members(path, pointer, expected_manifest=manifest_raw) + 1
                == scope["manifest"]["closedMemberCount"], "native member count differs")
        unchanged()
        if not backup:
            return {"state": "verified-local-only", "scopeSha256": scope_sha256, "source": source,
                    "closedMemberCount": scope["manifest"]["closedMemberCount"],
                    "authorizesCleanup": False, "authorizesRegistration": False}
        with tempfile.TemporaryDirectory(prefix="processor-", dir=f"/proc/self/fd/{dirs['work']}") as temporary:
            work = Path(temporary)
            store = _configured_store(work)
            require(store.object_prefix == PREFIX, "store namespace differs")
            record = native.ArchiveRecord(path, sha, size, pointer.tar_sha256, pointer.tar_size, 10)
            pointer = store.upload_archive(record, work / "pointer.json")
            require(pointer.crc32c == crc, "remote CRC differs")
            _fresh_restore(store, pointer, scope, manifest_raw, manifest, work)
            unchanged()
            scope_ref = _put_json(store, scope_sha256, "scope.json", scope_raw, work)
            manifest_ref = _put_json(store, scope_sha256, MANIFEST, manifest_raw, work)
            proof = _proof(scope_sha256, scope, pointer, manifest_ref, scope_ref)
            unchanged()
            proof_ref = _put_json(store, scope_sha256, "proof.json", _json_bytes(proof), work)
            receipt = _json_bytes({**proof, "proofObject": proof_ref})
            store.verify_remote_pointer(pointer)
            unchanged()
            _publish_receipt(dirs["proofs"], scope_sha256, receipt, work)
            unchanged()
            return {"state": "verified-processor-copy", "scopeSha256": scope_sha256, "source": source,
                    "receiptSha256": hashlib.sha256(receipt).hexdigest(), "generation": str(pointer.generation),
                    "proof": proof_ref, "localProof": str(OPERATOR_ROOT / "proofs" / (scope_sha256 + ".json")),
                    "authorizesCleanup": False, "authorizesRegistration": False}


def verify_existing(scope_sha256, source, receipt_sha256, generation):
    """Read-only cloud verification pinned independently to receipt AND generation."""
    _sha(receipt_sha256)
    _generation(generation)
    with _inputs(scope_sha256, source) as (stack, paths, dirs, snapshots, scope_raw, scope, unchanged):
        name = scope_sha256 + ".json"
        fd, st = stack.enter_context(_regular(dirs["proofs"], name, MAX_RECEIPT_BYTES))
        snapshots.append((dirs["proofs"], name, fd, st))
        receipt_raw = _read(fd, st.st_size)
        require(hashlib.sha256(receipt_raw).hexdigest() == receipt_sha256, "receipt digest differs")
        receipt = _json(receipt_raw, MAX_RECEIPT_BYTES)
        _keys(receipt, "schemaVersion purpose scopeSha256 scope archive manifest scopeObject verification authorizesCleanup authorizesRegistration proofObject")
        archive = receipt["archive"]
        _keys(archive, "schemaVersion format bucket objectKey generation storedSha256 storedSize tarSha256 tarSize crc32c zstdLevel")
        require(archive["generation"] == generation, "archive generation differs from operator pin")
        pointer = native.RemoteEvidencePointer.from_dict({**archive, "createdAt": "1970-01-01T00:00:00+00:00"})
        require(archive == {k: v for k, v in pointer.to_dict().items() if k != "createdAt"}
                and pointer.zstd_level == 10 and (pointer.stored_sha256, pointer.stored_size, pointer.tar_sha256, pointer.tar_size)
                == (scope["archive"]["sha256"], scope["archive"]["byteSize"], scope["archive"]["tarSha256"], scope["archive"]["tarByteSize"]),
                "receipt archive differs from scope")
        body = _proof(scope_sha256, scope, pointer, receipt["manifest"], receipt["scopeObject"])
        require(_json_bytes(receipt) == _json_bytes({**body, "proofObject": receipt["proofObject"]}), "receipt binding differs")
        unchanged()
        with tempfile.TemporaryDirectory(prefix="verify-", dir=f"/proc/self/fd/{dirs['work']}") as temporary:
            work = Path(temporary)
            store = _configured_store(work)
            require(store.object_prefix == PREFIX, "store namespace differs")
            store._require_own_bucket(pointer)
            require(_get_json(store, receipt["proofObject"], scope_sha256, "proof.json", work) == _json_bytes(body),
                    "cloud proof differs from receipt")
            require(_get_json(store, receipt["scopeObject"], scope_sha256, "scope.json", work) == scope_raw,
                    "cloud scope differs from independent pin")
            manifest_raw = _get_json(store, receipt["manifest"], scope_sha256, MANIFEST, work)
            manifest = _manifest(manifest_raw, scope)
            _fresh_restore(store, pointer, scope, manifest_raw, manifest, work)
            unchanged()
        return {"state": "verified-existing-processor-copy", "scopeSha256": scope_sha256,
                "receiptSha256": receipt_sha256, "generation": generation,
                "freshVerifiedAt": datetime.now(timezone.utc).isoformat(),
                "authorizesCleanup": False, "authorizesRegistration": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope-sha256", required=True)
    for field in ("instance-id", "solver-id", "engine-job-id", "plan-sha256", "readback-sha256", "scientific-sha256", "case-path"):
        parser.add_argument("--" + field, required=True)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--backup", action="store_true")
    modes.add_argument("--verify-existing", action="store_true")
    parser.add_argument("--receipt-sha256")
    parser.add_argument("--generation")
    args = parser.parse_args(argv)
    source = {"instanceId": args.instance_id, "solverId": args.solver_id, "engineJobId": args.engine_job_id,
              "planSha256": args.plan_sha256, "readbackSha256": args.readback_sha256,
              "scientificSha256": args.scientific_sha256, "casePath": args.case_path}
    try:
        require(bool(args.receipt_sha256 and args.generation) == args.verify_existing
                and (args.verify_existing or (args.receipt_sha256 is None and args.generation is None)),
                "verify-existing requires receipt and generation pins exclusively")
        result = (verify_existing(args.scope_sha256, source, args.receipt_sha256, args.generation)
                  if args.verify_existing else backup_processor_times(args.scope_sha256, source, backup=args.backup))
    except Exception:
        # Provider/ADC errors and untrusted manifest text may contain secrets.
        print("Processor custody refused: input, storage or verification failed; originals remain unchanged.", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
