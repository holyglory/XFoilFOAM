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
verify_existing(scope_sha256, source, receipt_sha256, generation). For a standalone
stage, supply src/airfoilfoam/processor_file_restore.py beside hz_processor_times.py.
The companion retains validate_manifest(raw, source) as a compatible import.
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
from pathlib import Path
import re
import stat
import sys
import tempfile

import google_crc32c

from airfoilfoam import evidence_store as native
import hz_processor_times

# Use the companion's selected copy for both packaged and flat native stages.
_contract = hz_processor_times._contract
PREFIX = _contract.PREFIX
PURPOSE = _contract.PURPOSE
ARCHIVE = _contract.ARCHIVE
MANIFEST = _contract.MANIFEST
MAX_SCOPE_BYTES = _contract.MAX_SCOPE_BYTES
MAX_RECEIPT_BYTES = _contract.MAX_RECEIPT_BYTES
MAX_CASE_BYTES = _contract.MAX_CASE_BYTES
MAX_TAR_BYTES = _contract.MAX_TAR_BYTES
MAX_STORED_BYTES = _contract.MAX_STORED_BYTES
SHA = _contract.SHA
GENERATION = _contract.GENERATION
CustodyRefused = _contract.CustodyRefused
require = _contract.require
_keys = _contract._keys
_sha = _contract._sha
_integer = _contract._integer
_generation = _contract._generation
_json_bytes = _contract._json_bytes
_json = _contract._json
validate_scope = _contract.validate_scope
_pointer = _contract._pointer
_directory = _contract._directory
_identity = _contract._identity
_file_digests = _contract._file_digests
_headers = _contract._headers
_proof = _contract._proof

OPERATOR_ROOT = Path("/var/tmp/xfoilfoam-closed-hz-processor")


def _manifest(raw, scope):
    return _contract._manifest(raw, scope, hz_processor_times.validate_manifest)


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
    return _contract._json_ref(store.bucket_name, ref, digest, name)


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
    _contract._recover(path, pointer, scope, manifest_raw, manifest, work)
    store.verify_remote_pointer(pointer)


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
        receipt, pointer = _contract.validate_receipt(receipt_raw, receipt_sha256, scope_raw, scope, generation)
        body = _proof(scope_sha256, scope, pointer, receipt["manifest"], receipt["scopeObject"])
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
