"""One-shot, read-only consumer of a remotely forced processor custody probe.

The caller supplies authenticated local HZ Node bytes on stdin. This process
has no transport, store configuration, original-file lookup, registration or
removal path. Only newly created private scratch is written and discarded.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import stat
import struct
import sys
import uuid

from . import processor_file_restore as custody
from .evidence_store import _safe_extraction_capacity

HEADER = struct.Struct(">4sIIIQ")
MAX_REQUEST_BYTES = 4096
DEADLINE_SECONDS = 20 * 60
INTERRUPT_SIGNALS = {signal.SIGTERM, signal.SIGINT, signal.SIGALRM, signal.SIGXCPU}
UINT64_MAX = 2**64 - 1
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
REQUEST_KEYS = {"source", "scopeSha256", "receiptSha256", "generation", "proofGeneration"}


def require(condition, message):
    if not condition:
        raise custody.CustodyRefused(message)


def _compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def parse_pins(raw: str) -> dict:
    """Accept only the operator's complete, single compact JSON selector."""
    require(type(raw) is str and 0 < len(raw.encode("utf-8")) <= MAX_REQUEST_BYTES, "invalid probe request size")

    def pairs(items):
        value = {}
        for key, item in items:
            require(key not in value, "duplicate probe request field")
            value[key] = item
        return value

    try:
        pins = json.loads(raw, object_pairs_hook=pairs)
        require(_compact(pins) == raw.encode("utf-8"), "probe request must be compact JSON")
    except (UnicodeError, ValueError, TypeError, RecursionError, OverflowError) as exc:
        raise custody.CustodyRefused("invalid compact probe request") from exc
    require(type(pins) is dict and pins.keys() == REQUEST_KEYS, "probe request fields differ")
    source = pins["source"]
    require(type(source) is dict and source.keys() == custody.SOURCE_KEYS
            and all(type(value) is str for value in source.values()), "probe source fields differ")
    for key in ("instanceId", "solverId", "engineJobId"):
        require(UUID.fullmatch(source[key]), "noncanonical probe source UUID")
    custody._source(source)
    require(len(source["casePath"]) <= 512, "probe case path exceeds limit")
    for key in ("scopeSha256", "receiptSha256"):
        custody._sha(pins[key])
    for key in ("generation", "proofGeneration"):
        value = pins[key]
        require(type(value) is str and re.fullmatch(r"[1-9][0-9]{0,19}", value)
                and int(value) <= UINT64_MAX, "probe generation is not canonical uint64")
    return pins


def _exact(stream, size):
    parts, remaining = [], size
    while remaining:
        block = stream.read(min(remaining, custody.CHUNK))
        require(type(block) is bytes and 0 < len(block) <= remaining, "truncated processor frame")
        parts.append(block)
        remaining -= len(block)
    return b"".join(parts)


def _absolute(path):
    require(path.is_absolute() and ".." not in path.parts and str(path) == os.path.normpath(str(path)),
            "noncanonical probe directory")


@contextmanager
def _scratch(parent: Path, data_root: Path):
    _absolute(parent)
    _absolute(data_root)
    require(not parent.is_relative_to(data_root), "probe scratch must be outside solver data")
    # A signal after mkdir but before the cleanup guard (or during a context's
    # partial __enter__/__exit__) must not strand private scratch. Defer only
    # lifecycle operations; copying and verification retain the caller's mask.
    previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
    try:
        with custody._walk_directory(data_root):
            pass  # Reject a solver-volume alias before choosing independent scratch.
        with custody._walk_directory(parent) as descriptor:
            # Creation and cleanup use the pinned parent. Never remove an existing
            # name or follow a replaced path when unwinding a refusal/deadline.
            name = "processor-probe-" + uuid.uuid4().hex
            os.mkdir(name, 0o700, dir_fd=descriptor)
            created = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            try:
                path = parent / name
                with custody._directory(path) as private:
                    require(os.path.samestat(created, os.fstat(private))
                            and os.path.samestat(created, os.stat(name, dir_fd=descriptor, follow_symlinks=False)),
                            "probe scratch directory moved")
                    try:
                        # Unmask inside both cleanup guards: delivery of a pending
                        # signal here can fail __enter__ before the first yield.
                        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
                        yield path, private
                    finally:
                        signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
            finally:
                signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
                require(os.path.samestat(created, os.stat(name, dir_fd=descriptor, follow_symlinks=False)),
                        "probe scratch identity changed before cleanup")
                shutil.rmtree(name, dir_fd=descriptor)
    finally:
        # A teardown signal still refuses the probe, after removal and fd closure.
        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)


@dataclass(frozen=True)
class RestoredProcessorFrame:
    proof: dict
    manifest: dict
    directory: Path


@contextmanager
def restored_processor_frame(stream, pins: dict, *, data_root: Path, scratch_parent: Path = Path("/tmp")):
    """Authenticate the complete frame and lease its independent native restore.

    The caller must keep this context open while reading any restored member.
    Neither the proof nor the restored bytes grant registration or cleanup.
    """
    pins = parse_pins(_compact(pins).decode("utf-8"))
    magic, scope_size, receipt_size, manifest_size, archive_size = HEADER.unpack(_exact(stream, HEADER.size))
    require(magic == b"XFP1", "unsupported processor frame")
    require(0 < scope_size <= custody.MAX_SCOPE_BYTES and 0 < receipt_size <= custody.MAX_RECEIPT_BYTES
            and 0 < manifest_size <= custody.MAX_MANIFEST_BYTES and 0 < archive_size <= custody.MAX_STORED_BYTES,
            "processor frame exceeds native component bounds")
    scope_raw = _exact(stream, scope_size)
    receipt_raw = _exact(stream, receipt_size)
    manifest_raw = _exact(stream, manifest_size)
    scope = custody.validate_scope(scope_raw, pins["scopeSha256"], pins["source"])
    receipt, _pointer = custody.validate_receipt(receipt_raw, pins["receiptSha256"], scope_raw, scope, pins["generation"])
    require(receipt["proofObject"]["generation"] == pins["proofGeneration"], "proof generation differs from request")
    require(scope["archive"]["byteSize"] == archive_size and scope["manifest"]["byteSize"] == manifest_size,
            "processor frame lengths differ from scope")
    # Authenticate membership and reserve room for the stored copy plus a full
    # restore before writing even the first archive byte.
    custody._manifest(manifest_raw, scope)
    custody._json_ref_bytes(manifest_raw, receipt["manifest"])
    with _scratch(Path(scratch_parent), Path(data_root)) as (scratch, descriptor):
        required = archive_size + scope["archive"]["tarByteSize"]
        require(_safe_extraction_capacity(scratch / "verification") >= required, "insufficient independent probe scratch capacity")
        archive = scratch / custody.ARCHIVE_NAME
        fd = os.open(custody.ARCHIVE_NAME, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                     0o600, dir_fd=descriptor)
        with os.fdopen(fd, "wb") as destination:
            remaining = archive_size
            while remaining:
                block = _exact(stream, min(remaining, custody.CHUNK))
                destination.write(block)
                remaining -= len(block)
        require(stream.read(1) == b"", "extra bytes after processor frame")
        info = os.stat(custody.ARCHIVE_NAME, dir_fd=descriptor, follow_symlinks=False)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size == archive_size,
                "independent processor archive changed")
        manifest = custody.verified_processor_archive(
            archive, manifest_raw, scope_raw, receipt_raw,
            source=pins["source"], scope_sha256=pins["scopeSha256"], receipt_sha256=pins["receiptSha256"],
            generation=pins["generation"], work=scratch / "verification",
        )
        require(manifest["source"] == pins["source"], "verified processor source changed")
        yield RestoredProcessorFrame(_frame_proof(pins, scope), manifest, scratch / "verification" / "restore")


def _frame_proof(pins, scope):
    # No provider pointers, original paths, generations or file metadata cross
    # back into JS. This is a byte proof, never CFD acceptance or cleanup proof.
    return {
        "version": 1, "preview": True, "verified": True,
        "requestSha256": hashlib.sha256(_compact(pins)).hexdigest(),
        "sourceSha256": hashlib.sha256(custody._json_bytes(pins["source"])).hexdigest(),
        "scopeSha256": pins["scopeSha256"], "receiptSha256": pins["receiptSha256"],
        "manifestSha256": scope["manifest"]["sha256"], "archiveSha256": scope["archive"]["sha256"],
        "memberSetSha256": scope["manifest"]["closedMemberSetSha256"],
        "authorizesRegistration": False, "authorizesCleanup": False,
    }


def consume_processor_frame(stream, pins: dict, *, data_root: Path, scratch_parent: Path = Path("/tmp")) -> dict:
    """Return the original CLI proof only after its private scratch is removed."""
    with restored_processor_frame(stream, pins, data_root=data_root, scratch_parent=scratch_parent) as restored:
        proof = restored.proof
    return proof


def _resource_guard():
    # These are process bounds, in addition to the authoritative per-member,
    # stored-byte and uncompressed-byte limits in processor_file_restore.
    for kind, requested in ((resource.RLIMIT_CORE, 0), (resource.RLIMIT_NOFILE, 128),
                            (resource.RLIMIT_FSIZE, custody.MAX_STORED_BYTES),
                            (resource.RLIMIT_AS, 2 * 1024**3), (resource.RLIMIT_CPU, DEADLINE_SECONDS)):
        soft, hard = resource.getrlimit(kind)
        limit = min([requested] + [value for value in (soft, hard) if value != resource.RLIM_INFINITY])
        resource.setrlimit(kind, (limit, limit))


def main(*, data_root: Path = Path("/data/airfoilfoam"), scratch_parent: Path = Path("/tmp")):
    def interrupted(_signum, _frame):
        # Once refusing, a second signal must not interrupt the cleanup unwind.
        signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
        raise custody.CustodyRefused("processor probe interrupted")

    try:
        require(os.environ.get("AIRFOILFOAM_DEPLOYMENT_ROLE") == "remote-solver", "remote-solver probe required")
        require(len(sys.argv) == 3 and sys.argv[1] == "--preview", "expected --preview and compact probe pins")
        pins = parse_pins(sys.argv[2])
        for signum in INTERRUPT_SIGNALS:
            signal.signal(signum, interrupted)
        signal.alarm(DEADLINE_SECONDS)
        _resource_guard()
        result = consume_processor_frame(sys.stdin.buffer, pins, data_root=data_root, scratch_parent=scratch_parent)
        print(json.dumps({"result": result}, separators=(",", ":")), flush=True)
    except Exception:
        # Native/provider exceptions can contain object names or environment
        # details. None are part of the one-shot consumer's public metadata.
        print('{"refused":"Processor archive probe refused"}', flush=True)
        raise SystemExit(1)
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    main()
