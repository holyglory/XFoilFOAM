#!/usr/bin/env python3
"""Copy ONE parent-approved complete HZ pair into private forensic custody.

Caller contract (server operator only; existing server ADC/configuration):
  * Independently establish the registered source, exact case/unit/token/alpha,
    closed job and immutable report/stop references. A sibling report is only
    provenance: it confers no case ownership, registration or cleanup authority.
  * Supply the strict v1 scope described by validate_scope(), pinning the SHA-256
    of its EXACT JSON bytes, plus the expected instance, solver and engine job.
  * Prepare OPERATOR_ROOT and its scopes, staging, work and proofs directories,
    owned by this operator, mode 0700. Put scope at scopes/<digest>.json and ONLY
    engine_evidence.tar.zst + evidence_manifest.json at staging/<digest>/.
    Use independent regular copies (one link), mode 0400; never stage live trees.
  * Run --scope-sha256 DIGEST --expected-instance-id INSTANCE --expected-solver-id
    UUID --expected-engine-job-id UUID. Default is local verification only.
    --apply enables create-only GCS copies and an immutable separate proof.

No source discovery/retrieval, routes, database access, registration, deletion or
scientific acceptance. No bucket/prefix/credential arguments or env-file reads.
The fixed namespace is separate from canonical and orphan/partial quarantine.
Original archive and sidecar bytes are retained unchanged. Scope + exact sidecar
are also immutable cloud JSON objects so content deduplication never loses case
provenance. A proof is published only after fresh generation-pinned all-member,
sidecar, scope, CRC32C, size and digest checks. Every replay repeats those checks;
proofs are never cleanup receipts. Real GCS custody still needs operator-run
verification; tests use the existing evidence-store suite's fake transport.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

import google_crc32c

from airfoilfoam import evidence_store as native


OPERATOR_ROOT = Path("/var/tmp/xfoilfoam-held-hz-forensic")
FORENSIC_PREFIX = "solver-evidence-forensic-held-hz/v1"
PURPOSE = "held-hz-complete-pair-forensic-copy"
ARCHIVE = "engine_evidence.tar.zst"
MANIFEST = "evidence_manifest.json"
MAX_SCOPE_BYTES = 64 * 1024
SHA = re.compile(r"[0-9a-f]{64}")
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
INSTANCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
EVIDENCE_PATH = re.compile(r"cases/c[A-Za-z0-9.-]+_u[A-Za-z0-9.-]+/a[0-9]+/evidence")


class ForensicCopyRefused(ValueError):
    """An operator-safe refusal containing no provider or input payload text."""


def require(condition, message):
    if not condition:
        raise ForensicCopyRefused(message)


def _keys(value, keys):
    require(type(value) is dict and set(value) == set(keys.split()), "scope fields differ from the v1 contract")


def _digest(value):
    require(type(value) is str and SHA.fullmatch(value), "invalid SHA-256 pin")


def _uuid(value):
    require(type(value) is str and UUID.fullmatch(value), "invalid UUID pin")


def _instance(value):
    require(type(value) is str and INSTANCE.fullmatch(value), "invalid source instance pin")


def _integer(value, minimum=1):
    require(type(value) is int and minimum <= value <= 9_007_199_254_740_991, "invalid integer pin")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def validate_scope(raw, digest, instance_id, solver_id, engine_job_id):
    """Strict schema; member count INCLUDES the manifest, using the native set hash.

    source: instanceId (existing instance identifier), solverId, engineJobId,
            unitId, token (UUIDs), evidencePath, alpha (finite JSON number).
    archive: sha256, byteSize, tarSha256, tarByteSize.
    manifest: sha256, byteSize, closedMemberCount, closedMemberSetSha256.
    report: simJobId, assignmentSignature, sequence, contentSignature.
    stop: same fields as report, plus stoppedEngineJobId (the source job).
    report may identify a sibling job; never use it to infer an active pointer.
    Top level: schemaVersion=1, purpose=PURPOSE, source, archive, manifest,
               report, stop. The parent authenticates references, not this CLI.
    """
    _digest(digest)
    require(0 < len(raw) <= MAX_SCOPE_BYTES and hashlib.sha256(raw).hexdigest() == digest, "scope digest/size mismatch")
    scope = json.loads(raw, object_pairs_hook=_unique_pairs)
    _keys(scope, "schemaVersion purpose source archive manifest report stop")
    require(type(scope["schemaVersion"]) is int and scope["schemaVersion"] == 1 and scope["purpose"] == PURPOSE,
            "unsupported forensic scope")
    source = scope["source"]
    _keys(source, "instanceId solverId engineJobId unitId token evidencePath alpha")
    _instance(source["instanceId"])
    _instance(instance_id)
    for name in ("solverId", "engineJobId", "unitId", "token"):
        _uuid(source[name])
    for expected in (solver_id, engine_job_id):
        _uuid(expected)
    require((source["instanceId"], source["solverId"], source["engineJobId"]) == (instance_id, solver_id, engine_job_id),
            "source differs from expected registered identity")
    require(type(source["evidencePath"]) is str and len(source["evidencePath"]) <= 300
            and EVIDENCE_PATH.fullmatch(source["evidencePath"]), "unsafe original evidence path")
    require(type(source["alpha"]) in (int, float) and math.isfinite(source["alpha"]), "invalid alpha pin")
    archive, manifest = scope["archive"], scope["manifest"]
    _keys(archive, "sha256 byteSize tarSha256 tarByteSize")
    _keys(manifest, "sha256 byteSize closedMemberCount closedMemberSetSha256")
    for value in (archive["sha256"], archive["tarSha256"], manifest["sha256"], manifest["closedMemberSetSha256"]):
        _digest(value)
    for value in (archive["byteSize"], archive["tarByteSize"], manifest["byteSize"], manifest["closedMemberCount"]):
        _integer(value)
    require(manifest["byteSize"] <= native.MAX_EVIDENCE_MANIFEST_BYTES, "manifest exceeds native limit")
    for name in ("report", "stop"):
        row = scope[name]
        _keys(row, "simJobId assignmentSignature sequence contentSignature" + (" stoppedEngineJobId" if name == "stop" else ""))
        _uuid(row["simJobId"])
        _digest(row["assignmentSignature"])
        _digest(row["contentSignature"])
        _integer(row["sequence"])
    require(scope["stop"]["stoppedEngineJobId"] == engine_job_id, "stop reference is for another engine job")
    if scope["report"]["simJobId"] == scope["stop"]["simJobId"]:
        require(scope["stop"]["sequence"] >= scope["report"]["sequence"]
                and scope["stop"]["assignmentSignature"] == scope["report"]["assignmentSignature"], "inconsistent stopped report")
    # Apply the native stored/tar caps BEFORE reading or decompressing the pair.
    native._require_remote_pointer_bounds(_expected_pointer(scope))
    return scope


def _expected_pointer(scope):
    archive = scope["archive"]
    return native.RemoteEvidencePointer(
        bucket="local-forensic-verification", object_key=ARCHIVE, generation=1,
        stored_sha256=archive["sha256"], stored_size=archive["byteSize"],
        tar_sha256=archive["tarSha256"], tar_size=archive["tarByteSize"],
        crc32c="AAAAAA==", zstd_level=10, created_at="1970-01-01T00:00:00+00:00",
    )


def _identity(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_mode, st.st_uid, st.st_nlink)


@contextmanager
def _directory(path):
    """Open every absolute component without following symlinks."""
    require(path.is_absolute() and ".." not in path.parts, "operator path must be absolute")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        st = os.fstat(fd)
        require(st.st_uid == os.geteuid() and stat.S_IMODE(st.st_mode) == 0o700, "operator directory must be owned and mode 0700")
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _regular(directory, name, size):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                and stat.S_IMODE(st.st_mode) == 0o400 and st.st_size == size, "staged file must be an independent mode 0400 copy of the pinned size")
        yield fd, st
    finally:
        os.close(fd)


def _read(fd, size):
    with os.fdopen(os.dup(fd), "rb") as source:
        source.seek(0)
        data = source.read(size + 1)
    require(len(data) == size, "staged file size changed")
    return data


def _file_digests(fd, expected_size):
    sha, crc, size = hashlib.sha256(), google_crc32c.Checksum(), 0
    with os.fdopen(os.dup(fd), "rb") as source:
        source.seek(0)
        for block in iter(lambda: source.read(1024 * 1024), b""):
            sha.update(block)
            crc.update(block)
            size += len(block)
            require(size <= expected_size, "staged archive grew beyond its size pin")
    return size, sha.hexdigest(), base64.b64encode(crc.digest()).decode("ascii")


def _configured_store(work):
    # Read only existing, non-secret storage settings; never load .env or print
    # Settings/ADC exceptions. There is deliberately no user-supplied bucket.
    bucket = os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET", "")
    require(re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", bucket), "configured evidence bucket is required (bucket name only)")
    timeout = int(os.environ.get("AIRFOILFOAM_EVIDENCE_GCS_TIMEOUT_SECONDS", "900"))
    require(timeout >= 30, "invalid configured storage timeout")
    return native.EvidenceObjectStore(bucket, work / "cache", object_prefix=FORENSIC_PREFIX, timeout_seconds=timeout)


def _json_bytes(payload):
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8") + b"\n"


def _put_json(store, digest, name, payload, work):
    """Narrow create-only association storage on the SAME native GCS client.

    Only these three bounded JSON names can be written. Every hit, including a
    412 replay, is downloaded with its generation pin and byte-authenticated.
    """
    require(name in {"scope.json", MANIFEST, "proof.json"}, "unsupported forensic association")
    limit = native.MAX_EVIDENCE_MANIFEST_BYTES if name == MANIFEST else MAX_SCOPE_BYTES * 2
    require(0 < len(payload) <= limit, "forensic JSON exceeds limit")
    local = work / name
    local.write_bytes(payload)
    sha = hashlib.sha256(payload).hexdigest()
    crc = base64.b64encode(google_crc32c.Checksum(payload).digest()).decode("ascii")
    key = f"{FORENSIC_PREFIX}/associations/{digest}/{name}"
    blob = store.client.bucket(store.bucket_name).blob(key)
    metadata = {"purpose": PURPOSE, "scope-sha256": digest, "sha256": sha, "byte-size": str(len(payload))}
    blob.metadata, blob.content_type = metadata, "application/json"
    try:
        blob.upload_from_filename(str(local), if_generation_match=0, checksum="crc32c", timeout=store.timeout_seconds)
    except Exception as exc:
        if not native._is_precondition_failed(exc):
            raise native.EvidenceUploadError("forensic association upload failed") from exc
    blob.reload(timeout=store.timeout_seconds)
    generation = int(blob.generation)

    def check():
        require(generation > 0 and int(blob.generation) == generation and int(blob.size) == len(payload)
                and blob.crc32c == crc and blob.metadata == metadata and blob.content_type == "application/json",
                "immutable forensic association metadata differs")

    check()
    restored = work / (name + ".restored")
    blob.download_to_filename(str(restored), if_generation_match=generation, checksum="crc32c", timeout=store.timeout_seconds)
    with restored.open("rb") as file:
        got = file.read(len(payload) + 1)
    require(got == payload and hashlib.sha256(got).hexdigest() == sha
            and base64.b64encode(google_crc32c.Checksum(got).digest()).decode("ascii") == crc,
            "immutable forensic association bytes differ")
    blob.reload(timeout=store.timeout_seconds)
    check()
    return {"bucket": store.bucket_name, "objectKey": key, "generation": str(generation),
            "sha256": sha, "byteSize": len(payload), "crc32c": crc}


def _publish_proof(directory, digest, payload, work):
    """Publish complete proof without replacing an earlier or competing proof."""
    local = work / "local-proof.json"
    with local.open("xb") as file:
        file.write(payload)
        file.flush()
        os.fchmod(file.fileno(), 0o400)
        os.fsync(file.fileno())
    name = digest + ".json"
    try:
        os.link(local, name, dst_dir_fd=directory, follow_symlinks=False)
    except FileExistsError:
        pass
    finally:
        local.unlink()
    with _regular(directory, name, len(payload)) as (fd, _):
        require(_read(fd, len(payload)) == payload, "existing immutable local proof differs")
    os.fsync(directory)


def backup_pair(scope_sha256, expected_instance_id, expected_solver_id, expected_engine_job_id, *, apply=False):
    """Verify/copy exactly the staged pair; never traverse its original path."""
    _digest(scope_sha256)
    root = OPERATOR_ROOT
    stage_path = root / "staging" / scope_sha256
    with ExitStack() as stack:
        stack.enter_context(_directory(root))
        scopes_fd = stack.enter_context(_directory(root / "scopes"))
        stack.enter_context(_directory(root / "staging"))
        stage_fd = stack.enter_context(_directory(stage_path))
        # Scope reads are bounded before JSON parsing; no glob/rglob/walk.
        scope_name = scope_sha256 + ".json"
        size = os.stat(scope_name, dir_fd=scopes_fd, follow_symlinks=False).st_size
        require(0 < size <= MAX_SCOPE_BYTES, "scope exceeds limit")
        scope_fd, scope_st = stack.enter_context(_regular(scopes_fd, scope_name, size))
        raw = _read(scope_fd, size)
        scope = validate_scope(raw, scope_sha256, expected_instance_id, expected_solver_id, expected_engine_job_id)
        archive, manifest = scope["archive"], scope["manifest"]
        require(set(os.listdir(stage_fd)) == {ARCHIVE, MANIFEST}, "staging must contain exactly one archive/manifest pair")
        archive_fd, archive_st = stack.enter_context(_regular(stage_fd, ARCHIVE, archive["byteSize"]))
        manifest_fd, manifest_st = stack.enter_context(_regular(stage_fd, MANIFEST, manifest["byteSize"]))
        staged = ((scopes_fd, scope_name, scope_fd, scope_st), (stage_fd, ARCHIVE, archive_fd, archive_st),
                  (stage_fd, MANIFEST, manifest_fd, manifest_st))

        def unchanged():
            with _directory(stage_path) as current:
                require(os.path.samestat(os.fstat(current), os.fstat(stage_fd)), "staging directory changed")
            with _directory(root / "scopes") as current:
                require(os.path.samestat(os.fstat(current), os.fstat(scopes_fd)), "scope directory changed")
            require(set(os.listdir(stage_fd)) == {ARCHIVE, MANIFEST}, "staging entries changed")
            for directory, name, fd, before in staged:
                require(_identity(before) == _identity(os.fstat(fd))
                        == _identity(os.stat(name, dir_fd=directory, follow_symlinks=False)), "staged source changed")

        manifest_bytes = _read(manifest_fd, manifest["byteSize"])
        require(hashlib.sha256(manifest_bytes).hexdigest() == manifest["sha256"], "manifest digest mismatch")
        count, member_set = native.manifest_bundle_member_set_sha256(manifest_bytes)
        require((count, member_set) == (manifest["closedMemberCount"], manifest["closedMemberSetSha256"]), "closed manifest membership differs")
        stored_size, stored_sha, crc = _file_digests(archive_fd, archive["byteSize"])
        require((stored_size, stored_sha) == (archive["byteSize"], archive["sha256"]), "archive digest mismatch")
        # Only this internal pinned descriptor alias may be followed. The native
        # bounded streaming verifier checks the entire tar, including EOF.
        source_path = Path(f"/proc/self/fd/{archive_fd}")
        verified = native._verify_archive_manifest_members(source_path, _expected_pointer(scope), expected_manifest=manifest_bytes)
        require(verified + 1 == count, "native closed member count differs")
        unchanged()
        if not apply:
            return {"state": "verified-local-only", "scopeSha256": scope_sha256, "source": scope["source"], "closedMemberCount": count}

        proof_fd = stack.enter_context(_directory(root / "proofs"))
        work_fd = stack.enter_context(_directory(root / "work"))
        with tempfile.TemporaryDirectory(prefix="pair-", dir=f"/proc/self/fd/{work_fd}") as temporary:
            work = Path(temporary)
            store = _configured_store(work)
            require(store.object_prefix == FORENSIC_PREFIX, "forensic store prefix differs")
            record = native.ArchiveRecord(source_path, stored_sha, stored_size, archive["tarSha256"], archive["tarByteSize"], 10)
            pointer = store.upload_archive(record, work / "archive-pointer.json")
            require(pointer.crc32c == crc, "remote archive CRC differs")
            remote_count = store.verify_all_manifest_members(pointer, expected_manifest=manifest_bytes, fresh_download=True)
            require(remote_count + 1 == count, "fresh remote closed member count differs")
            store.verify_remote_pointer(pointer)
            unchanged()
            remote_scope = _put_json(store, scope_sha256, "scope.json", raw, work)
            remote_manifest = _put_json(store, scope_sha256, MANIFEST, manifest_bytes, work)
            archive_identity = pointer.to_dict()
            # upload_archive creates a new local observation timestamp on replay;
            # generation and content, not that timestamp, are immutable identity.
            archive_identity.pop("createdAt")
            proof = {"schemaVersion": 1, "purpose": PURPOSE, "scopeSha256": scope_sha256,
                     "scope": scope, "archive": archive_identity, "manifest": remote_manifest, "scopeObject": remote_scope,
                     "verification": {"freshGenerationPinnedDownload": True, "exactSidecarBytes": True,
                                      "closedMemberCount": count, "closedMemberSetSha256": member_set},
                     "authorizesRegistration": False, "authorizesCleanup": False}
            proof_bytes = _json_bytes(proof)
            unchanged()
            remote_proof = _put_json(store, scope_sha256, "proof.json", proof_bytes, work)
            unchanged()
            # The cloud body cannot refer to its own generation. The separate
            # immutable local proof pins that cloud object as well as its body.
            local_proof = _json_bytes({**proof, "proofObject": remote_proof})
            _publish_proof(proof_fd, scope_sha256, local_proof, work)
            return {"state": "verified-forensic-copy", "scopeSha256": scope_sha256, "source": scope["source"],
                    "proof": remote_proof, "localProof": str(root / "proofs" / (scope_sha256 + ".json")),
                    "freshVerifiedAt": datetime.now(timezone.utc).isoformat(), "authorizesCleanup": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope-sha256", required=True)
    parser.add_argument("--expected-instance-id", required=True)
    parser.add_argument("--expected-solver-id", required=True)
    parser.add_argument("--expected-engine-job-id", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = backup_pair(args.scope_sha256, args.expected_instance_id, args.expected_solver_id,
                             args.expected_engine_job_id, apply=args.apply)
    except ForensicCopyRefused as exc:
        print(f"Forensic copy refused: {exc}; source remains held.", file=sys.stderr)
        return 1
    except Exception:
        # Provider/ADC errors can carry private configuration. Keep them out of
        # operator stdout/stderr; failures never produce a success proof.
        print("Forensic copy refused: input, storage or verification failed; source remains held.", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
