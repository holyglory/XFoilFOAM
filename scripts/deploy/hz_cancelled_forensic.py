#!/usr/bin/env python3
"""Encode/restore ONE cancelled HZ job's next, unpublished interrupted package.

Operator interface (local files only; importing this file reads no settings):
  encode(job_root, scope, destination) -> detached proof dictionary
  verify(archive, independently_pinned_proof, new_restore_directory) -> receipt
  locked_job(job_root) -> context holding .execute.lock AND .publication.lock
  cleanup_guard(job_root) -> source_guard for retention; refuses forensic holds

scope has EXACT keys engineJobId, engineCaseSlug, evidencePath, hzJobStatus,
engineState, hubJobStatus, requestedAngleCount, deliveredAngleCount. evidencePath
is cases/<slug>/a<deliveredAngleCount>/evidence. The parent must independently
prove HZ cancellation, hub failure, exact unpublished-path ownership and absence
of result/attempt/export ownership, under its database locks. Supplied statuses
are attestations, not a substitute for those checks. Local failed status and
absence of active PIDs are checked again under both native job locks.

All declared files must survive locally with exact sizes/hashes. No donor,
partial-member recovery, manifest trimming, or canonical archive is produced.
The single .engine_evidence.tar.zst.<32hex>.tmp must be a premature-EOF Zstandard
stream. It is an OPAQUE original blob in the envelope, never a recovered tar.

Storage/DB belong to the parent: use the existing hub SDK to create-only PUT
this envelope in solver-evidence-partial/v1/sha256/HH/SHA.tar.zst. Pin the proof
independently, freshly download the EXACT object generation, then call verify
on that download. verify reads the frame to EOF and restores/authenticates EVERY
member in a NEW directory; it never restores into the job. Keep both job locks
and recheck database ownership throughout any subsequent custody transaction.
encode acquires its own locks; do not nest it inside locked_job. After encoding,
the parent reacquires locked_job and revalidates source/status and DB pins for
the storage/registration transaction. The hold is never a database receipt.

IMPORTANT: versioned migration 0077's corrupt_original guard requires gzip and
original/openfoam_evidence.tar.gz. This zstd/.tmp proof is NOT registerable by
that guard. The parent owns any separately reviewed DB/source contract change.
Do not disguise the blob as gzip or use complete-evidence orphan ownership.
Neither local verification nor upload authorizes cleanup. This module NEVER
deletes source bytes, clears its persistent retention hold, writes a database
acknowledgement, or creates attempt/result/export records. Exclude the whole job
from cleanup until exact DB acknowledgement and a fresh generation-pinned full
restore; use cleanup_guard with generic retention. Ordinary HZ retirement
inventory also refuses the forensic hold and original .tmp archive unless the
internal retire(..., interrupted_package=..., assignment_signature=...) path
validates the exact 0263 DB acknowledgement and matching post-ack cloud restore.
This opt-in is structured data from the server driver, never a new CLI flag.
retirement_binding documents the acknowledgement/readback contract;
validate_retirement is read-only and requires the caller's existing job locks.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import tarfile
import tempfile
import uuid

import zstandard
import google_crc32c

MANIFEST = "evidence_manifest.json"
HOLD = "hz_cancelled_forensic.retention-hold.json"
KIND = "cancelled_hz_interrupted_packaging"
TMP = re.compile(r"\.engine_evidence\.tar\.zst\.[0-9a-f]{32}\.tmp\Z")
SHA = re.compile(r"[0-9a-f]{64}\Z")
CHUNK = 64 * 1024
MAX_JSON = 64 * 1024**2
DB_BLOCKER = "0077 corrupt_original requires gzip and original/openfoam_evidence.tar.gz"


class ForensicRefused(ValueError):
    """The exact interrupted-packaging preservation contract was not proven."""


def require(condition, message):
    if not condition:
        raise ForensicRefused(message)


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n").encode()


def _json(raw):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            require(key not in value, "duplicate JSON key")
            value[key] = item
        return value
    require(len(raw) <= MAX_JSON, "JSON exceeds limit")
    return json.loads(raw, object_pairs_hook=unique)


def _relative(value):
    require(type(value) is str and value and not value.startswith("/")
            and "\\" not in value and all(ord(c) >= 32 and ord(c) != 127 for c in value)
            and all(p not in {"", ".", ".."} for p in value.split("/")), "unsafe relative path")
    return value


def _size(value):
    require(type(value) is int and 0 <= value <= 9_007_199_254_740_991, "invalid byte size/count")
    return value


def _scope(value):
    keys = {"engineJobId", "engineCaseSlug", "evidencePath", "hzJobStatus", "engineState",
            "hubJobStatus", "requestedAngleCount", "deliveredAngleCount"}
    require(type(value) is dict and set(value) == keys, "scope keys differ")
    require(type(value["engineJobId"]) is str
            and str(uuid.UUID(value["engineJobId"])) == value["engineJobId"], "invalid engine job id")
    slug = _relative(value["engineCaseSlug"])
    require("/" not in slug and re.fullmatch(r"[A-Za-z0-9._-]+", slug), "invalid case slug")
    requested, delivered = [_size(value[k]) for k in ("requestedAngleCount", "deliveredAngleCount")]
    require(0 <= delivered < requested, "scope has no next unpublished angle")
    require(value["evidencePath"] == f"cases/{slug}/a{delivered}/evidence", "not the next unpublished angle")
    require((value["hzJobStatus"], value["engineState"], value["hubJobStatus"])
            == ("cancelled", "failed", "failed"), "not a cancelled/failed HZ job")
    return value


def _directory(path):
    path = Path(path).absolute()
    require(path.resolve(strict=True) == path and path.is_dir(), "directory contains a link or is missing")
    return path


def _stamp(st):
    return (st.st_dev, st.st_ino, st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


@contextmanager
def _regular(root, relative):
    """Walk every component without following links; do not open devices/FIFOs."""
    with ExitStack() as stack:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        parts = _relative(relative).split("/")
        for name in parts[:-1]:
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            stack.callback(os.close, fd)
        source = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=fd)
        stack.callback(os.close, source)
        before = os.fstat(source)
        require(stat.S_ISREG(before.st_mode), "source is not a regular file")
        with os.fdopen(os.dup(source), "rb") as file:
            yield file, before
        require(_stamp(before) == _stamp(os.fstat(source))
                == _stamp(os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)), "source changed while reading")


def _identity(root, relative):
    digest, size = hashlib.sha256(), 0
    with _regular(root, relative) as (source, before):
        while chunk := source.read(CHUNK):
            digest.update(chunk)
            size += len(chunk)
    require(size == before.st_size, "source size changed")
    return {"path": relative, "sha256": digest.hexdigest(), "byteSize": size}


def _read(root, relative):
    with _regular(root, relative) as (source, before):
        require(before.st_size <= MAX_JSON, "JSON exceeds limit")
        raw = source.read(MAX_JSON + 1)
    require(len(raw) == before.st_size, "JSON size changed")
    return raw


def _members(raw):
    payload = _json(raw)
    require(type(payload) is dict and type(payload.get("files")) is list, "manifest has no files list")
    require(type(payload.get("schemaVersion")) is int and payload["schemaVersion"] in {1, 2}, "unsupported manifest schema")
    require(type(payload.get("bundleExcludes", [])) is list, "invalid bundle exclusions")
    rows = {}
    # Preserve ALL declarations, even those ordinarily excluded from canonical
    # bundles. Refuse missing bytes instead of silently shrinking the manifest.
    for row in payload["files"]:
        require(type(row) is dict, "invalid manifest row")
        path = _relative(row.get("path"))
        require(path not in rows and path.split("/", 1)[0] in {"openfoam", "time_directories", "VTK"},
                "duplicate or unsupported raw manifest member")
        require(type(row.get("sha256")) is str and SHA.fullmatch(row["sha256"]), "invalid member hash")
        rows[path] = {"path": path, "sha256": row["sha256"], "byteSize": _size(row.get("byteSize"))}
    require(rows and all(any(p.startswith(root + "/") for p in rows)
                         for root in ("openfoam", "time_directories")), "missing raw evidence roots")
    return [rows[p] for p in sorted(rows)]


def _member_set(rows):
    digest = hashlib.sha256()
    for row in sorted(rows, key=lambda x: x["path"]):
        digest.update(f'{row["path"]}\0{row["sha256"]}\0{row["byteSize"]}\n'.encode())
    return digest.hexdigest()


def _tree(root):
    rows = {}
    for directory, dirs, names in os.walk(root, followlinks=False):
        for name in sorted(dirs + names):
            path = Path(directory) / name
            st = path.lstat()
            require(stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode), "linked or special evidence entry")
            rows[path.relative_to(root).as_posix()] = _stamp(st)
    return rows


@contextmanager
def locked_job(job_root):
    root = _directory(job_root)
    root_stat = root.stat()
    with ExitStack() as stack:
        locks = []
        for name in (".execute.lock", ".publication.lock"):
            fd = os.open(root / name, os.O_RDWR | os.O_CREAT | os.O_NONBLOCK | os.O_NOFOLLOW, 0o600)
            stack.callback(os.close, fd)
            st = os.fstat(fd)
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "unsafe job lock")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ForensicRefused("execution/publication lock is held") from exc
            locks.append((name, fd, st))
        try:
            yield root
        finally:
            require(_directory(root) == root and os.path.samestat(root_stat, root.stat()), "job directory changed")
            for name, fd, st in locks:
                require(os.path.samestat(st, os.fstat(fd))
                        and os.path.samestat(st, (root / name).lstat()), "job lock inode changed")


def cleanup_guard(job_root):
    """Pass as retention's source_guard; a hold can only be cleared by the parent."""
    root = _directory(job_root)
    require(not os.path.lexists(root / HOLD), "forensic retention hold requires DB acknowledgement and fresh restore")
    require(not any(TMP.fullmatch(p.name) for p in root.glob("cases/*/a*/evidence/.*.tmp")),
            "interrupted package must be quarantined before cleanup")


def _hold(root, scope):
    raw = canonical({"schemaVersion": 1, "preservationKind": KIND, "scope": scope, "cleanupAuthorized": False})
    try:
        fd = os.open(root / HOLD, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400)
    except FileExistsError:
        require(_read(root, HOLD) == raw, "different forensic hold already owns this job")
    else:
        with os.fdopen(fd, "wb") as file:
            file.write(raw)
            file.flush()
            os.fsync(file.fileno())
        _sync(root)


def _sync(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _decode(source, output=None, *, interrupted=False):
    decoder = zstandard.ZstdDecompressor().decompressobj()
    size, digest = 0, hashlib.sha256()
    require(source.read(4) == b"\x28\xb5\x2f\xfd", "not a native Zstandard frame")
    source.seek(0)
    while chunk := source.read(CHUNK):
        require(not decoder.eof, "trailing data or multiple Zstandard frames")
        data = decoder.decompress(chunk)
        require(not decoder.unused_data, "trailing data or multiple Zstandard frames")
        digest.update(data)
        size += len(data)
        if output is not None:
            output.write(data)
    require((interrupted or size > 0) and decoder.eof != interrupted,
            "expected premature Zstandard EOF" if interrupted else "incomplete Zstandard frame")
    return size, digest.hexdigest()


class _Writer:
    def __init__(self, target):
        self.target, self.size, self.digest = target, 0, hashlib.sha256()

    def write(self, data):
        written = self.target.write(data)
        require(written == len(data), "short archive write")
        self.size += written
        self.digest.update(data)
        return written

    def flush(self):
        self.target.flush()


def _row(path, raw):
    return {"path": path, "byteSize": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def _report(scope, manifest_raw, expected, original_row, readable):
    return {
        "schemaVersion": 1, "preservationKind": KIND, "scope": scope,
        "cleanupAuthorized": False, "databaseRegistrationCompatible": False,
        "databaseRegistrationBlocker": DB_BLOCKER,
        "originalManifest": {**_row(MANIFEST, manifest_raw), "packagePath": "original/" + MANIFEST},
        "expectedMembers": expected,
        "retainedMembers": [{**r, "packagePath": "retained/" + r["path"],
                             "sources": [{"kind": "local_raw", "sourcePath": r["path"]}]} for r in expected],
        "missingMembers": [], "siblingDerivedMembers": [],
        "conservation": {"expectedMemberCount": len(expected), "retainedMemberCount": len(expected),
                         "missingMemberCount": 0, "expectedMemberSetSha256": _member_set(expected),
                         "retainedMemberSetSha256": _member_set(expected), "missingMemberSetSha256": _member_set([])},
        "sourceArchives": [{**original_row, "role": "corrupt_original", "jobId": scope["engineJobId"],
                            "evidencePath": scope["evidencePath"], "packagePath": "original/" + original_row["path"],
                            "compression": "zstd", "integrity": "truncated",
                            "terminalError": "zstd premature end of stream", "readableTarByteSize": readable}],
    }


def encode(job_root, scope, destination):
    scope = _scope(_json(canonical(scope)))
    destination = Path(destination).absolute()
    parent = _directory(destination.parent)
    require(destination.name not in {"engine_evidence.tar.zst", "openfoam_evidence.tar.gz", MANIFEST},
            "forensic output cannot use a canonical evidence name")
    require(not os.path.lexists(destination), "destination already exists")
    with locked_job(job_root) as root:
        require(root.name == scope["engineJobId"] and not destination.is_relative_to(root), "wrong job/output location")
        state = _json(_read(root, "status.json"))
        require(state.get("job_id") == root.name and state.get("state") == "failed"
                and state.get("active_pids") == []
                and type(state.get("completed_cases")) is int
                and state["completed_cases"] == scope["deliveredAngleCount"], "local job is not settled as scoped")
        evidence = _directory(root / scope["evidencePath"])
        evidence_stat = evidence.stat()
        before = _tree(evidence)
        names = [name for name in before if TMP.fullmatch(name)]
        require(len(names) == 1, "require exactly one original interrupted .tmp archive")
        original = names[0]
        _hold(root, scope)  # Persistent even when later authentication refuses.
        manifest_raw = _read(evidence, MANIFEST)
        expected = _members(manifest_raw)
        actual_files = {p for p, st in before.items() if stat.S_ISREG(st[2])}
        require(actual_files == {MANIFEST, original, *(r["path"] for r in expected)}, "unmanifested or missing source bytes")
        for row in expected:
            require(_identity(evidence, row["path"]) == row, "raw member differs from original manifest")
        original_row = _identity(evidence, original)
        with _regular(evidence, original) as (file, _):
            readable, _ = _decode(file, interrupted=True)
        report = _report(scope, manifest_raw, expected, original_row, readable)
        sources = {"original/" + MANIFEST: MANIFEST, "original/" + original: original,
                   **{"retained/" + r["path"]: r["path"] for r in expected}}
        payloads = {"recovery_report.json": canonical(report)}
        members = [{**_row(MANIFEST, manifest_raw), "path": "original/" + MANIFEST},
                   {**original_row, "path": "original/" + original},
                   *[{**r, "path": "retained/" + r["path"]} for r in expected]]
        members += [_row(name, raw) for name, raw in payloads.items()]
        members.sort(key=lambda r: r["path"])
        package_manifest = canonical({"schemaVersion": 2, "preservationKind": KIND, "bundleExcludes": [], "files": members})
        payloads[MANIFEST] = package_manifest
        fd, scratch_name = tempfile.mkstemp(prefix=".hz-forensic-", suffix=".tmp", dir=parent)
        scratch = Path(scratch_name)
        try:
            with os.fdopen(fd, "wb") as raw_output:
                stored = _Writer(raw_output)
                with zstandard.ZstdCompressor(level=10, write_checksum=True).stream_writer(stored, closefd=False) as compressed:
                    tar_output = _Writer(compressed)
                    with tarfile.open(fileobj=tar_output, mode="w|", format=tarfile.PAX_FORMAT) as tar:
                        sizes = {r["path"]: r["byteSize"] for r in members}
                        sizes[MANIFEST] = len(package_manifest)
                        for name in sorted(sizes):
                            info = tarfile.TarInfo(name)
                            info.size, info.mode, info.mtime = sizes[name], 0o400, 0
                            if name in payloads:
                                tar.addfile(info, io.BytesIO(payloads[name]))
                            else:
                                with _regular(evidence, sources[name]) as (source, _):
                                    tar.addfile(info, source)
                raw_output.flush()
                os.fsync(raw_output.fileno())
            proof = {"schemaVersion": 1, "report": report, "packageManifest": _row(MANIFEST, package_manifest),
                     "packageMembers": members, "packageMemberSetSha256": _member_set(members),
                     "archive": {"sha256": stored.digest.hexdigest(), "byteSize": stored.size,
                                 "tarSha256": tar_output.digest.hexdigest(), "tarByteSize": tar_output.size}}
            with tempfile.TemporaryDirectory(prefix=".hz-forensic-check-", dir=parent) as check:
                verify(scratch, proof, Path(check) / "restored")
            require(_directory(evidence) == evidence and os.path.samestat(evidence_stat, evidence.stat())
                    and _tree(evidence) == before, "source evidence changed during encoding")
            require(_json(_read(root, "status.json")) == state, "job status changed during encoding")
            scratch.chmod(0o400)
            os.link(scratch, destination)  # Atomic, create-only publication; never replace.
            _sync(parent)
            return proof
        finally:
            scratch.unlink(missing_ok=True)  # Only this invocation's private scratch.


def verify(archive, proof, restore_directory, *, existing_restore=False):
    """Authenticate a separately pinned envelope and restore all blobs to EOF.

    A parent may call this on a generation-pinned hub download; this function
    cannot itself establish remote generation, DB ownership or cleanup authority.
    """
    archive = Path(archive).absolute()
    parent = _directory(archive.parent)
    require(type(proof) is dict and type(proof.get("schemaVersion")) is int
            and proof["schemaVersion"] == 1, "invalid detached proof")
    record = proof["archive"]
    _size(record["tarByteSize"])
    require(_identity(parent, archive.name) == {"path": archive.name, "sha256": record["sha256"],
                                               "byteSize": _size(record["byteSize"])}, "envelope bytes differ from pinned proof")
    report = proof["report"]
    _scope(report["scope"])
    require(report["preservationKind"] == KIND and report["cleanupAuthorized"] is False
            and report["databaseRegistrationCompatible"] is False, "proof overstates custody")
    members = proof["packageMembers"]
    require(proof["packageMemberSetSha256"] == _member_set(members), "package member set differs")
    expected = {r["path"]: r for r in members + [proof["packageManifest"]]}
    require(len(expected) == len(members) + 1, "duplicate package member")
    for row in expected.values():
        _relative(row["path"])
        _size(row["byteSize"])
        require(type(row["sha256"]) is str and SHA.fullmatch(row["sha256"]), "invalid package member identity")
    restore = Path(restore_directory).absolute()
    require(all(p.name != report["scope"]["engineJobId"] for p in (restore, *restore.parents)),
            "restore must remain outside the solver job")
    _directory(restore.parent)
    if existing_restore:
        _directory(restore)
        tree = _retirement_tree(restore)
        require({p for p, st in tree.items() if stat.S_ISREG(st[2])} == set(expected),
                "restored file set differs")
    else:
        restore.mkdir(mode=0o700)  # Exclusive new destination, never a live case.
    with tempfile.TemporaryFile(dir=restore) as decoded:
        with _regular(parent, archive.name) as (source, _):
            size, digest = _decode(source, decoded)
        require(size == record["tarByteSize"] and digest == record["tarSha256"], "full tar identity differs")
        decoded.seek(0)
        seen = set()
        with tarfile.open(fileobj=decoded, mode="r:", ignore_zeros=True) as tar:
            for info in tar:
                name = _relative(info.name)
                require(info.isfile() and name in expected and name not in seen, "unexpected/linked/duplicate envelope member")
                require(info.size == expected[name]["byteSize"], "tar member size differs")
                seen.add(name)
                target = restore / name
                if not existing_restore:
                    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with ExitStack() as stack:
                    source = stack.enter_context(tar.extractfile(info))
                    if existing_restore:
                        output, _ = stack.enter_context(_regular(restore, name))
                    else:
                        output = stack.enter_context(target.open("xb"))
                    digest, size = hashlib.sha256(), 0
                    while chunk := source.read(CHUNK):
                        digest.update(chunk)
                        size += len(chunk)
                        if existing_restore:
                            require(output.read(len(chunk)) == chunk, "restored blob differs")
                        else:
                            output.write(chunk)
                    if existing_restore:
                        require(output.read(1) == b"", "restored blob size differs")
                require(size == info.size and digest.hexdigest() == expected[name]["sha256"], "restored blob differs")
                if not existing_restore:
                    target.chmod(0o400)
        require(seen == set(expected), "envelope omits required members")
    require(_json(_read(restore, "recovery_report.json")) == report, "detached report differs")
    wrapper = _json(_read(restore, MANIFEST))
    require(wrapper == {"schemaVersion": 2, "preservationKind": KIND, "bundleExcludes": [], "files": members},
            "package manifest differs")
    original_raw = _read(restore, "original/" + MANIFEST)
    original_members = _members(original_raw)
    require(_row(MANIFEST, original_raw) == {k: report["originalManifest"][k] for k in ("path", "sha256", "byteSize")}
            and original_members == report["expectedMembers"], "original manifest declarations differ")
    for row in original_members:
        require(expected.get("retained/" + row["path"]) == {**row, "path": "retained/" + row["path"]},
                "restored raw bytes differ from original declarations")
    originals = report["sourceArchives"]
    require(len(originals) == 1 and TMP.fullmatch(originals[0]["path"]), "original interrupted blob differs")
    original = originals[0]
    require(original["packagePath"] == "original/" + original["path"], "original blob path differs")
    require(_identity(restore, original["packagePath"]) == {k: original[k] for k in ("sha256", "byteSize")}
            | {"path": original["packagePath"]}, "original blob identity differs")
    with _regular(restore, original["packagePath"]) as (source, _):
        readable, _ = _decode(source, interrupted=True)
    require(readable == original["readableTarByteSize"], "interrupted stream extent differs")
    original_row = {k: original[k] for k in ("path", "sha256", "byteSize")}
    require(canonical(report) == canonical(_report(report["scope"], original_raw, original_members, original_row, readable)),
            "conservation/provenance report differs")
    require(seen == {MANIFEST, "recovery_report.json", "original/" + MANIFEST, original["packagePath"],
                     *("retained/" + r["path"] for r in original_members)}, "non-forensic envelope payload")
    return {"verified": True, "verificationScope": "local-only", "cleanupAuthorized": False,
            "databaseRegistrationCompatible": False, "restoredMemberCount": len(seen),
            "verificationMode": f"archive+manifest+all-members-restore:{len(members)}",
            "proofSha256": hashlib.sha256(canonical(proof)).hexdigest()}


# Deliberately incident-scoped. This does not authorize any generic hold bypass.
RETIREMENT_SCOPES = {
    "c299b38e-39f9-4f0c-8d76-e14e8ae6406b": (7, 6, 8427),
    "3450ac74-5852-4237-9f37-96d2ab485cc7": (4, 0, 9179),
}


def _timestamp(value):
    require(type(value) is str, "timestamp must be an ISO string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.utcoffset() is not None, "timestamp requires timezone")
    return parsed.astimezone(timezone.utc)


def _object(value, *, proof=False):
    keys = {"bucket", "key", "generation", "crc32c"} | (set() if proof else {"sha256", "byteSize"})
    require(type(value) is dict and set(value) == keys, "cloud object keys differ")
    for key in ("bucket", "key", "generation", "crc32c"):
        require(type(value[key]) is str and value[key] and all(32 <= ord(c) < 127 for c in value[key]),
                "invalid cloud object identity")
    require(re.fullmatch(r"[1-9][0-9]*", value["generation"]), "cloud generation is not pinned")
    require(len(base64.b64decode(value["crc32c"], validate=True)) == 4, "invalid cloud CRC32C")
    if not proof:
        require(type(value["sha256"]) is str and SHA.fullmatch(value["sha256"])
                and _size(value["byteSize"]) > 0, "invalid cloud digest/size")
    return value


def retirement_binding(package, *, job, signature, solver):
    """Validate driver-supplied 0263 structured data; no IO or DB/cloud authority.

    Call only after the driver has read the immutable authoritative DB row under
    its ownership locks. The Python CLI never accepts this opt-in.

    package = {"acknowledgement": exact_0263_row, "readback": {...}}. Dates in
    that row are ISO strings, as serialized by the TypeScript driver. readback
    has EXACT keys acknowledgementId, acknowledgementSha256, restoredAt,
    object, proofObject, archivePath, proofPath, restoreDirectory. object and
    proofObject copy the generation/CRC pins from registration. The three paths
    are private LOCAL downloads and a complete restore made after BOTH row
    timestamps, outside every solver job. The driver owns the authoritative DB
    read and GCS generation provenance; Python cannot manufacture either.

    acknowledgementSha256 is SHA256(canonical(exact_0263_row)); scopeSha256 is
    SHA256(canonical(registration.scope)). canonical includes its trailing LF.
    For apply, the driver freshly downloads/restores both same generations to
    NEW paths and replaces readback, retaining the exact immutable row. Native
    plan binding omits those local paths and restoredAt to allow that refresh.
    """
    require(type(package) is dict and set(package) == {"acknowledgement", "readback"}, "invalid retirement opt-in")
    ack = package["acknowledgement"]
    require(type(ack) is dict and set(ack) == {"id", "registration", "verifiedAt", "createdAt"},
            "acknowledgement keys differ")
    require(str(uuid.UUID(ack["id"])) == ack["id"], "invalid acknowledgement id")
    _timestamp(ack["verifiedAt"])
    _timestamp(ack["createdAt"])
    r = ack["registration"]
    fields = {"simJobId", "engineJobId", "dispatchEpochId", "dispatchGenerationId", "promiseId", "registeredSolverId",
              "sourceInstanceId", "engineCaseSlug", "scopeCasesPath", "interruptedAoaDeg", "deliveredCaseCount",
              "dispatchSignature", "scope", "scopeSha256", "proofSha256", "proofByteSize", "proofObject",
              "originalManifestSha256", "originalManifestByteSize", "truncatedOriginalSha256", "truncatedOriginalByteSize",
              "declaredMemberSetSha256", "declaredMemberCount", "retainedMemberSetSha256", "retainedMemberCount",
              "missingMemberSetSha256", "missingMemberCount", "siblingDerivedMemberCount", "packageMemberSetSha256",
              "packageMemberCount", "object", "verification", "provenance"}
    require(type(r) is dict and set(r) == fields, "registration keys differ")
    require(job in RETIREMENT_SCOPES and r["simJobId"] == r["engineJobId"] == job
            and r["registeredSolverId"] == solver and r["dispatchSignature"] == signature
            and type(signature) is str and SHA.fullmatch(signature), "assignment differs")
    for field in ("dispatchEpochId", "dispatchGenerationId", "promiseId", "registeredSolverId"):
        require(str(uuid.UUID(r[field])) == r[field], "invalid assignment UUID")
    scope = _scope(r["scope"])
    requested, delivered, count = RETIREMENT_SCOPES[job]
    require(scope == {"engineJobId": job, "engineCaseSlug": "c2_u166",
                      "evidencePath": f"cases/c2_u166/a{delivered}/evidence", "hzJobStatus": "cancelled",
                      "engineState": "failed", "hubJobStatus": "failed", "requestedAngleCount": requested,
                      "deliveredAngleCount": delivered} and r["engineCaseSlug"] == "c2_u166"
            and r["scopeCasesPath"] == scope["evidencePath"] and _size(r["deliveredCaseCount"]) == delivered,
            "incident scope differs")
    require(type(r["interruptedAoaDeg"]) in (int, float)
            and -180 <= r["interruptedAoaDeg"] <= 180, "invalid interrupted angle")
    for name in fields:
        if name.endswith("Sha256"):
            require(type(r[name]) is str and SHA.fullmatch(r[name]), "invalid registration digest")
        elif name.endswith(("Count", "ByteSize")):
            _size(r[name])
    require(r["scopeSha256"] == hashlib.sha256(canonical(scope)).hexdigest()
            and r["declaredMemberCount"] == r["retainedMemberCount"] == count
            and r["declaredMemberSetSha256"] == r["retainedMemberSetSha256"]
            and r["missingMemberCount"] == r["siblingDerivedMemberCount"] == 0
            and r["missingMemberSetSha256"] == _member_set([])
            and r["packageMemberCount"] == count + 3, "registration conservation differs")
    require(type(r["verification"]) is dict and r["verification"].get("generationPinned") is True
            and r["verification"].get("allMembersRestored") is True
            and r["verification"] == {"mode": f"archive+manifest+all-members-restore:{count + 3}",
                                 "restoredMemberCount": count + 4, "generationPinned": True, "allMembersRestored": True},
            "registration verification differs")
    provenance = r["provenance"]
    require(type(provenance) is dict and set(provenance) == {"codec", "codecVersion", "operationId", "actor", "reason", "sourceInstanceId"}
            and provenance["codec"] == "hz_cancelled_forensic" and type(provenance["codecVersion"]) is int
            and provenance["codecVersion"] == 1 and provenance["sourceInstanceId"] == r["sourceInstanceId"]
            and all(type(provenance[k]) is str and provenance[k].strip() for k in ("operationId", "actor", "reason", "sourceInstanceId")),
            "registration provenance differs")
    obj, proof_obj = _object(r["object"]), _object(r["proofObject"], proof=True)
    require((obj["bucket"], obj["key"]) != (proof_obj["bucket"], proof_obj["key"]), "proof must be independently pinned")
    readback = package["readback"]
    require(type(readback) is dict and set(readback) == {"acknowledgementId", "acknowledgementSha256", "restoredAt",
                "object", "proofObject", "archivePath", "proofPath", "restoreDirectory"}, "readback keys differ")
    ack_sha = hashlib.sha256(canonical(ack)).hexdigest()
    require(readback["acknowledgementId"] == ack["id"] and readback["acknowledgementSha256"] == ack_sha
            and _timestamp(readback["restoredAt"]) > max(_timestamp(ack["verifiedAt"]), _timestamp(ack["createdAt"]))
            and readback["object"] == obj and readback["proofObject"] == proof_obj, "post-ack generation readback differs")
    return {"acknowledgementId": ack["id"], "acknowledgementSha256": ack_sha, "registration": r}


def _no_mounts(root):
    """Device IDs/ismount miss bind mounts on the same filesystem."""
    root = Path(root).absolute()
    escapes = {"040": " ", "011": "\t", "012": "\n", "134": chr(92)}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, separator, _ = line.partition(" - ")
        fields = left.split()
        require(separator and len(fields) >= 6, "unreadable mount identity")
        name = re.sub(r"\\(040|011|012|134)", lambda m: escapes[m[1]], fields[4])
        mount = Path(name)
        require(mount.is_absolute() and not mount.is_relative_to(root), "mounted quarantine path")


def _retirement_tree(root):
    root = _directory(root)
    device = root.stat().st_dev
    _no_mounts(root)
    tree = _tree(root)
    for name, st in tree.items():
        path = root / name
        require(st[0] == device, "mounted evidence entry")
        require(not stat.S_ISREG(st[2]) or path.lstat().st_nlink == 1, "hard-linked evidence entry")
    return tree


def _download_identity(path):
    path = Path(path).absolute()
    parent = _directory(path.parent)
    _no_mounts(path)
    crc = google_crc32c.Checksum()
    with _regular(parent, path.name) as (source, before):
        require(before.st_nlink == 1 and not os.path.ismount(path), "linked/mounted download")
        sha, size = hashlib.sha256(), 0
        while chunk := source.read(CHUNK):
            sha.update(chunk)
            crc.update(chunk)
            size += len(chunk)
    require(size == before.st_size, "download changed")
    return {"sha256": sha.hexdigest(), "byteSize": size, "crc32c": base64.b64encode(crc.digest()).decode()}


def validate_readback(package, *, job, signature, solver):
    """Authenticate the exact post-ack downloads even on committed replay."""
    binding = retirement_binding(package, job=job, signature=signature, solver=solver)
    r, readback = binding["registration"], package["readback"]
    for name in ("archivePath", "proofPath", "restoreDirectory"):
        path = Path(readback[name]).absolute()
        require(all(p.name != job for p in (path, *path.parents)),
                "cloud readback must remain outside the solver job")
    proof_path = Path(readback["proofPath"]).absolute()
    proof_raw = _read(_directory(proof_path.parent), proof_path.name)
    require(_download_identity(proof_path) == {"sha256": r["proofSha256"], "byteSize": r["proofByteSize"],
                                             "crc32c": r["proofObject"]["crc32c"]}, "proof download differs")
    require(hashlib.sha256(proof_raw).hexdigest() == r["proofSha256"], "detached proof changed while reading")
    proof = _json(proof_raw)
    require(_download_identity(readback["archivePath"]) == {k: r["object"][k] for k in ("sha256", "byteSize", "crc32c")},
            "envelope download differs")
    receipt = verify(readback["archivePath"], proof, readback["restoreDirectory"], existing_restore=True)
    require(receipt["restoredMemberCount"] == r["verification"]["restoredMemberCount"]
            and receipt["verificationMode"] == r["verification"]["mode"]
            and proof["archive"]["sha256"] == r["object"]["sha256"]
            and proof["archive"]["byteSize"] == r["object"]["byteSize"]
            and proof["packageMemberSetSha256"] == r["packageMemberSetSha256"]
            and len(proof["packageMembers"]) == r["packageMemberCount"]
            and proof["report"]["scope"] == r["scope"], "restored registration differs")
    return binding, proof


def validate_retirement(job_root, package, *, job, signature, solver):
    """Read-only validation inside retirement's execute/publication/submission locks.

    The driver owns DB authority and generation-pinned cloud downloads. Native
    code rechecks BOTH downloads, the complete restored envelope and exact local
    originals. Paths and restore times are deliberately absent from the returned
    binding so a second fresh post-ack restore produces the same preview plan.
    """
    root = _directory(job_root)
    _no_mounts(root)
    binding, proof = validate_readback(package, job=job, signature=signature, solver=solver)
    r = binding["registration"]
    scope = r["scope"]
    require(_read(root, HOLD) == canonical({"schemaVersion": 1, "preservationKind": KIND,
                                          "scope": scope, "cleanupAuthorized": False}), "bound retention hold differs")
    evidence = _directory(root / scope["evidencePath"])
    before = _retirement_tree(evidence)
    manifest_raw = _read(evidence, MANIFEST)
    expected = _members(manifest_raw)
    originals = proof["report"]["sourceArchives"]
    require(len(originals) == 1 and TMP.fullmatch(originals[0]["path"]), "interrupted original differs")
    original = originals[0]["path"]
    require({p for p, st in before.items() if stat.S_ISREG(st[2])} == {MANIFEST, original, *(row["path"] for row in expected)},
            "local interrupted file set differs")
    require(_row(MANIFEST, manifest_raw)["sha256"] == r["originalManifestSha256"]
            and len(manifest_raw) == r["originalManifestByteSize"]
            and len(expected) == r["declaredMemberCount"]
            and _member_set(expected) == r["declaredMemberSetSha256"], "local manifest differs")
    for row in expected:
        require(_identity(evidence, row["path"]) == row, "local raw member differs")
    original_row = _identity(evidence, original)
    require(original_row["sha256"] == r["truncatedOriginalSha256"]
            and original_row["byteSize"] == r["truncatedOriginalByteSize"], "local truncated original differs")
    with _regular(evidence, original) as (source, _):
        readable, _ = _decode(source, interrupted=True)
    require(proof["report"] == _report(scope, manifest_raw, expected, original_row, readable), "local forensic proof differs")
    manifest = _json(manifest_raw)
    request, state = _json(_read(root, "request.json")), _json(_read(root, "status.json"))
    angles = request["aoa"]["angles"]
    index = scope["deliveredAngleCount"]
    require(type(angles) is list and len(angles) == scope["requestedAngleCount"]
            and all(type(a) in (int, float) and -180 <= a <= 180 for a in angles)
            and len(set(angles)) == len(angles) and angles[index] == r["interruptedAoaDeg"] == manifest["aoaDeg"],
            "requested/interrupted angles differ")
    case = f"/data/airfoilfoam/jobs/{job}/cases/c2_u166"
    require(manifest["casePath"] == case and manifest["postPath"] == case + f"/transient_a{index}"
            and manifest["methodKey"] == "openfoam.urans"
            and not any((manifest.get("media") or {}).get(k) for k in ("instantaneous", "mean", "video", "requestedFields")),
            "interrupted solver/media differs")
    require(request["execution_id"] == job and state["job_id"] == job and state["state"] == "failed"
            and state["active_pids"] == [] and type(state["completed_cases"]) is int
            and state["completed_cases"] == index and type(state["total_cases"]) is int
            and state["total_cases"] == len(angles), "local interrupted job differs")
    require(_retirement_tree(evidence) == before, "local evidence changed during validation")
    return {**binding, "originalTmpPath": scope["evidencePath"] + "/" + original}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    encoder = commands.add_parser("encode")
    encoder.add_argument("--job-root", required=True, type=Path)
    encoder.add_argument("--scope", required=True, type=Path)
    encoder.add_argument("--scope-sha256", required=True)
    encoder.add_argument("--output", required=True, type=Path)
    verifier = commands.add_parser("verify")
    verifier.add_argument("--archive", required=True, type=Path)
    verifier.add_argument("--proof", required=True, type=Path)
    verifier.add_argument("--proof-sha256", required=True)
    verifier.add_argument("--restore-directory", required=True, type=Path)
    args = parser.parse_args()
    pinned = args.scope if args.command == "encode" else args.proof
    raw = _read(_directory(pinned.absolute().parent), pinned.name)
    pin = args.scope_sha256 if args.command == "encode" else args.proof_sha256
    require(type(pin) is str and SHA.fullmatch(pin) and hashlib.sha256(raw).hexdigest() == pin, "independent JSON pin differs")
    result = (encode(args.job_root, _json(raw), args.output) if args.command == "encode"
              else verify(args.archive, _json(raw), args.restore_directory))
    print(canonical(result).decode(), end="")


if __name__ == "__main__":
    main()
