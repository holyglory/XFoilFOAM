#!/usr/bin/env python3
"""Read-only native half of the single reviewed HUB time-file preview.

Run by hub-progressive-time-preview-cli.ts inside the existing HUB worker.
Only private temporary verification downloads are written. There is deliberately
no remove/strip/apply operation, marker, receipt, upload or database client.
"""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from decimal import Decimal, InvalidOperation
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import stat
import sys
import tempfile
import time
import types
from typing import Iterator

import airfoilfoam
from airfoilfoam import config, evidence_runtime, evidence_store, retention
from airfoilfoam.config import Settings
from airfoilfoam.evidence_runtime import evidence_pointer_path
from airfoilfoam.evidence_store import (
    EvidenceObjectStore, RemoteEvidencePointer, MAX_EVIDENCE_MANIFEST_BYTES,
    _manifest_expected_files_payload, _manifest_bundle_excludes_payload,
)

JOB = "5754e2ff-fcfd-4e93-95df-f3346d90ddcb"
MAX_INPUT = 1024 * 1024
MAX_MANIFEST = MAX_EVIDENCE_MANIFEST_BYTES
DEADLINE_SECONDS = 900
SHA = re.compile(r"[a-f0-9]{64}\Z")
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\Z")


class PreviewRefused(RuntimeError):
    pass


def require(value, reason):
    if not value:
        raise PreviewRefused(reason)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def reviewed_mapper(source):
    # Pin complete reader sets, including generation checks, decompression,
    # EOF, manifest exclusions and pointer resolution. Never mix revisions.
    modules = (airfoilfoam, config, evidence_runtime, evidence_store, retention)
    require(sha(b"\0".join(Path(m.__file__).read_bytes() for m in modules)) in {
        "cdea1c394293177fec40d7c2d4d0792f012daacc7a96ac06ac5c97a5e3cfa26d",  # fa203eb3
        "b9950ce64431ca9c43fcd8db9a74cdacf094832f176a65c8bac87e1522b92b98",  # 852182f7
    }, "worker-reader-drift")
    # The older worker lacks this one pure function. Bind its reviewed bytes
    # privately, without replacing an installed module or sending strip code.
    require(sha(source.encode()) == "27b64f971d4010e0c1452f93b91bf0a4d4b54447dd2da8824d77fa9f229407c5",
            "manifest-mapper-drift")
    module = types.ModuleType("_hub_time_preview_mapping")
    module.__dict__.update(
        Path=Path, Iterator=Iterator, json=json, re=re, JobRetentionRefused=retention.JobRetentionRefused,
        _manifest_bundle_excludes_payload=_manifest_bundle_excludes_payload,
        _manifest_expected_files_payload=_manifest_expected_files_payload,
    )
    exec(compile(source, "<reviewed-time-mapping>", "exec"), module.__dict__)
    return module._full_strip_manifest_members


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def relative(value):
    require(isinstance(value, str) and value and "\\" not in value, "unsafe-path")
    parts = value.split("/")
    require(not any(p in {"", ".", ".."} for p in parts), "unsafe-path")
    path = PurePosixPath(value)
    require(not path.is_absolute() and path.as_posix() == value, "unsafe-path")
    return path


@contextmanager
def opened(root, name, *, directory=False):
    """Resolve each component with openat/O_NOFOLLOW; never create a file."""
    parts = relative(name).parts
    with ExitStack() as stack:
        current = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, current)
        for i, part in enumerate(parts):
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            if i < len(parts) - 1 or directory:
                flags |= os.O_DIRECTORY
            current = os.open(part, flags, dir_fd=current)
            stack.callback(os.close, current)
        yield current


def identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_blocks)


def read_small(root, name, limit):
    with opened(root, name) as fd:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and before.st_size <= limit, "unsafe-metadata-file")
        raw = bytearray()
        while chunk := os.read(fd, min(1024 * 1024, limit + 1 - len(raw))):
            raw.extend(chunk)
            require(len(raw) <= limit, "metadata-size-limit")
        require(identity(before) == identity(os.fstat(fd)), "metadata-changed")
        return bytes(raw)


def controls(root):
    values = {}
    for name in ("request.json", "status.json", "result.json"):
        raw = read_small(root, name, MAX_MANIFEST)
        value = json.loads(raw)
        require(isinstance(value, dict), "invalid-native-metadata")
        if name != "request.json":
            require(value.get("job_id") == JOB, "native-job-identity")
            require(value.get("state") in {"failed", "cancelled", "completed", "done"}, "native-job-not-terminal")
        else:
            require(value.get("execution_id") == JOB, "native-request-identity")
        values[name] = sha(raw)
    return values


def checked_field(root, name, expected, deadline):
    """Authenticate the actual regular file and measure allocated blocks."""
    with opened(root, name) as fd:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, "unsafe-time-file")
        require(before.st_size == expected[0], "time-file-size")
        digest, size, header = hashlib.sha256(), 0, bytearray()
        while chunk := os.read(fd, 1024 * 1024):
            require(time.monotonic() < deadline, "deadline")
            digest.update(chunk)
            size += len(chunk)
            if len(header) < 65536:
                header.extend(chunk[:65536-len(header)])
        require(identity(before) == identity(os.fstat(fd)), "time-file-changed")
        require((size, digest.hexdigest()) == expected, "time-file-hash")
        # Numeric time directories also contain bookkeeping. Only native
        # OpenFOAM field objects are candidates; uniform/time and metadata stay.
        block = re.search(rb"\bFoamFile\s*\{([^}]{1,32768})\}", header)
        field = block is not None and re.search(
            rb"\bclass\s+(?:vol|surface|point)(?:Scalar|Vector|Tensor|SymmTensor|SphericalTensor)Field\s*;",
            block[1]) is not None
        if not field:
            return None
        return ({"path": name, "byteSize": str(size), "sha256": digest.hexdigest(),
                "allocatedBytes": str(before.st_blocks * 512),
                "device": str(before.st_dev), "inode": str(before.st_ino),
                "mtimeNs": str(before.st_mtime_ns), "ctimeNs": str(before.st_ctime_ns)}, identity(before))


def scope_checked(scope):
    require(isinstance(scope, dict) and scope.get("version") == 1
            and scope.get("mode") == "read-only" and scope.get("jobId") == JOB
            and SHA.fullmatch(str(scope.get("scopeSha256", ""))), "scope")
    require(sha(canonical({k: v for k, v in scope.items() if k != "scopeSha256"}))
            == scope["scopeSha256"], "scope-digest")
    archives = scope.get("archives")
    require(isinstance(archives, list) and len(archives) == 8, "eight-archives")
    for key in ("token", "unitId", "resultAttemptId", "archiveId", "blobId"):
        ids = [a.get(key) for a in archives]
        require(all(isinstance(v, str) and UUID.fullmatch(v) for v in ids)
                and len(set(ids)) == 8, "archive-identities")
    return archives


@contextmanager
def prepare_preview(scope, settings, mapper_source, *, store=None):
    map_members = reviewed_mapper(mapper_source)
    archives = scope_checked(scope)
    root = settings.job_dir(JOB)
    require(root.name == JOB and not root.is_symlink() and root.is_dir(), "native-job-root")
    deadline = time.monotonic() + DEADLINE_SECONDS
    # Open only the existing execution lock. The ordinary retention guard's
    # a+ mode would create a sidecar, so this preview uses its same flock with
    # O_RDONLY and O_NOFOLLOW instead.
    with opened(root, ".execute.lock") as lock, tempfile.TemporaryDirectory(prefix="hub-time-preview-") as temporary:
        require(stat.S_ISREG(os.fstat(lock).st_mode), "execution-lock-type")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PreviewRefused("execution-lock-held") from exc
        try:
            root_id = identity(root.lstat())
            before = controls(root)
            bucket = (settings.evidence_bucket or "").strip()
            require(bucket and all(a["remote"]["bucket"] == bucket for a in archives), "configured-bucket")
            resolved = store or EvidenceObjectStore(bucket, Path(temporary) / "cache",
                object_prefix=settings.evidence_object_prefix,
                timeout_seconds=min(settings.evidence_gcs_timeout_seconds, DEADLINE_SECONDS))
            files, pins, manifests, rechecks = {}, [], {}, []
            for archive in archives:
                require(time.monotonic() < deadline, "deadline")
                key = relative(archive["manifest"]["storageKey"])
                require(key.parts[:2] == ("jobs", JOB) and key.parts[-1] == "evidence_manifest.json", "manifest-storage-owner")
                local = Path(*key.parts[2:])
                require(len(local.parts) == 5 and local.parts[0] == "cases"
                        and local.parts[-2:] == ("evidence", "evidence_manifest.json")
                        and re.fullmatch(r"a[0-9]+", local.parts[2]), "manifest-native-owner")
                raw = read_small(root, local.as_posix(), MAX_MANIFEST)
                require(sha(raw) == archive["manifest"]["sha256"]
                        and str(len(raw)) == archive["manifest"]["byteSize"], "manifest-pin")
                manifest = json.loads(raw)
                evidence_dir = root / local.parent
                pointer_name = evidence_pointer_path(evidence_dir).relative_to(root).as_posix()
                pointer_raw = read_small(root, pointer_name, MAX_INPUT)
                pointer = RemoteEvidencePointer.from_dict(json.loads(pointer_raw))
                supplied = archive["remote"]
                actual = pointer.to_dict()
                require(all(str(actual.get(k)) == str(v) for k, v in supplied.items())
                        and set(supplied) == {"bucket", "objectKey", "generation", "storedSha256", "storedSize", "crc32c", "tarSha256", "tarSize"}, "remote-generation-pin")
                expected = _manifest_expected_files_payload(raw)
                excluded = _manifest_bundle_excludes_payload(raw)
                included = {p: v for p, v in expected.items() if p.split("/", 1)[0] not in excluded}
                inventory = {**included, "evidence_manifest.json": (len(raw), sha(raw))}
                tuples = [[p, str(v[0]), v[1]] for p, v in sorted(inventory.items(), key=lambda item:item[0].encode())]
                require(len(tuples) == archive["memberCount"]
                        and sha(json.dumps(tuples, ensure_ascii=False, separators=(",", ":")).encode()) == archive["memberSetSha256"], "database-member-inventory")
                count = resolved.verify_all_manifest_members(pointer, expected_manifest=raw, fresh_download=True)
                require(type(count) is int and count + 1 == archive["memberCount"], "full-member-restore-count")
                mapped = {}
                for path, value in map_members(root, evidence_dir, raw):
                    require(path not in mapped or mapped[path] == value, "ambiguous-native-mapping")
                    mapped[path] = value
                case = Path(manifest.get("casePath", ""))
                post = Path(manifest.get("postPath", ""))
                require(case.is_absolute() and post.is_absolute() and ".." not in case.parts
                        and ".." not in post.parts
                        and case.parts[-4:] == ("jobs", JOB, "cases", local.parts[1]), "manifest-case-owner")
                post_relative = post.relative_to(case)
                require(post_relative.parts == ("transient_" + local.parts[2],), "manifest-post-owner")
                for member, value in sorted(included.items()):
                    parts = relative(member).parts
                    if len(parts) != 3 or parts[0] != "time_directories":
                        continue
                    try:
                        numeric = Decimal(parts[1])
                    except InvalidOperation:
                        continue
                    if not numeric.is_finite() or numeric <= 0 or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.]*", parts[2]):
                        continue
                    if parts[2] in {"frames", "metadata", "evidence_manifest.json", "status.json", "result.json", "request.json"}:
                        continue
                    target = root / "cases" / local.parts[1] / post_relative / Path(*parts[1:])
                    require(mapped.get(target) == value, "exact-native-time-mapping")
                    name = target.relative_to(root).as_posix()
                    checked = checked_field(root, name, value, deadline)
                    if checked is None:
                        continue
                    item, initial_id = checked
                    require(name not in files, "overlapping-archive-time-owners")
                    files[name] = {**item, "archiveId": archive["archiveId"], "memberPath": member}
                    rechecks.append((name, initial_id))
                manifests[local.as_posix()] = sha(raw)
                manifests[pointer_name] = sha(pointer_raw)
                pins.append({"archiveId": archive["archiveId"], "blobId": archive["blobId"],
                             "generation": supplied["generation"], "verifiedMembers": count + 1})
            ordered = [files[name] for name in sorted(files)]
            require(ordered, "no-covered-time-fields")
            body = {"version": 1, "mode": "read-only", "jobId": JOB,
                    "scopeSha256": scope["scopeSha256"], "archives": pins, "files": ordered,
                    "logicalBytes": str(sum(int(f["byteSize"]) for f in ordered)),
                    "allocatedBytes": str(sum(int(f["allocatedBytes"]) for f in ordered)),
                    "activationAuthorized": False}
            preview = {**body, "inventorySha256": sha(canonical(body))}
            yield preview
            require(identity(root.lstat()) == root_id and controls(root) == before, "native-owner-changed")
            for name, expected_sha in manifests.items():
                require(sha(read_small(root, name, MAX_MANIFEST)) == expected_sha, "native-metadata-changed")
            for name, expected_id in rechecks:
                with opened(root, name) as fd:
                    require(identity(os.fstat(fd)) == expected_id, "time-file-changed-after-readback")
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def message(value):
    print(json.dumps(value, separators=(",", ":")), flush=True)


def serve(mapper_source, *, settings=None, store=None):
    def interrupted(signum, frame):
        raise PreviewRefused("deadline-or-abort")
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGALRM, interrupted)
    signal.setitimer(signal.ITIMER_REAL, DEADLINE_SECONDS)
    try:
        line = sys.stdin.buffer.readline(MAX_INPUT + 1)
        require(len(line) <= MAX_INPUT and line.endswith(b"\n"), "input-limit")
        scope = json.loads(line)
        with prepare_preview(scope, settings or Settings(), mapper_source, store=store) as preview:
            message({"kind": "prepared", "scopeSha256": scope["scopeSha256"]})
            line = sys.stdin.buffer.readline(4097)
            require(len(line) <= 4096 and line.endswith(b"\n"), "confirmation-missing")
            require(json.loads(line) == {"confirmScopeSha256": scope["scopeSha256"]}, "confirmation-owner")
        message({"kind": "complete", "scopeSha256": scope["scopeSha256"], "preview": preview})
        return 0
    except Exception as exc:
        # Never echo GCS/ADC/transport diagnostics, absolute paths or payloads.
        reason = str(exc) if isinstance(exc, PreviewRefused) else "verification-failed"
        error_class = type(exc).__name__
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", error_class):
            error_class = "VerificationError"
        message({"kind": "refused", "reason": reason, "errorClass": error_class})
        return 1
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == "__main__":
    sys.exit(serve(sys.argv[1] if len(sys.argv) == 2 else ""))
