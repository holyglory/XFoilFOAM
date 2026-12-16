"""Shared native processor-file custody validation and independent scratch restore.

This module does not load configuration, access cloud storage, change a solver
case, publish evidence, or grant registration/removal authority. Operator scripts
retain their import APIs while sharing this exact v1 wire contract.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from decimal import Context, Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import tarfile
import uuid

import google_crc32c
import zstandard

from airfoilfoam import evidence_store as native


MAX_FILES = 50_000
MAX_CASE_BYTES = 12 * 1024**3
MAX_MANIFEST_BYTES = native.MAX_EVIDENCE_MANIFEST_BYTES
CHUNK = 1024**2
PURPOSE = "closed-hz-processor-times"
ARCHIVE_NAME = ARCHIVE = "processor.tar.zst"
MANIFEST_NAME = MANIFEST = "evidence_manifest.json"
SOURCE_KEYS = {
    "instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256",
    "scientificSha256", "casePath",
}
FILE_KEYS = {"path", "byteSize", "sha256", "mode", "uid", "gid", "mtimeNs"}
FIELDS = {
    "rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
    "uniform/time", "uniform/cumulativeContErr",
    "uniform/functionObjects/functionObjectProperties",
}
FIELD_DIRS = {"uniform", "uniform/functionObjects"}
SHA = re.compile(r"[0-9a-f]{64}")
TIME = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
CASE = re.compile(r"cases/([A-Za-z0-9._-]+)/transient_a(0|[1-9][0-9]*)")
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOATIME


PREFIX = "solver-working-hz-processor-times/v1"
MAX_SCOPE_BYTES = 64 * 1024
MAX_RECEIPT_BYTES = 128 * 1024
# The 12 GiB cap is on case files. Native PAX headers, padding, directories and
# the sidecar are additional bytes, with the companion's bounded allowance.
MAX_TAR_BYTES = MAX_CASE_BYTES + MAX_MANIFEST_BYTES + MAX_FILES * 16_384 + CHUNK
# Bound stored bytes as well, allowing incompressible Zstandard frame overhead.
MAX_STORED_BYTES = MAX_TAR_BYTES + MAX_TAR_BYTES // 128 + 1024**2
GENERATION = re.compile(r"[1-9][0-9]{0,39}")


class CustodyRefused(ValueError):
    """A refusal safe to print without provider/configuration/input payloads."""


def require(condition, message):
    if not condition:
        raise CustodyRefused(message)


def _json_bytes(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")


def _source(source):
    require(type(source) is dict and source.keys() == SOURCE_KEYS, "source keys differ")
    require(all(type(v) is str for v in source.values()), "source values must be strings")
    require(re.fullmatch(r"[A-Za-z0-9._-]{1,128}", source["instanceId"]), "invalid instanceId")
    for key in ("solverId", "engineJobId"):
        try:
            parsed = uuid.UUID(source[key])
        except ValueError as exc:
            raise ValueError(f"invalid {key}") from exc
        require(str(parsed) == source[key], f"noncanonical {key}")
    for key in ("planSha256", "readbackSha256", "scientificSha256"):
        require(SHA.fullmatch(source[key]), f"invalid {key}")
    case = CASE.fullmatch(source["casePath"])
    require(case and case[1] not in {".", ".."} and len(case[1]) <= 255,
             "invalid exact casePath")
    return dict(source)


def _time(value):
    require(type(value) is str and len(value) <= 64 and TIME.fullmatch(value),
             "invalid positive numeric time")
    try:
        number = Decimal(value, context=Context(traps=[InvalidOperation]))
    except InvalidOperation as exc:
        raise ValueError("invalid numeric time") from exc
    require(number.is_finite() and number > 0, "time must be positive and finite")
    return number


def _manifest_integer(value, name, minimum=None, maximum=None):
    require(type(value) is int and (minimum is None or value >= minimum)
             and (maximum is None or value <= maximum), f"invalid {name}")


def validate_manifest(raw: bytes, source: dict) -> dict:
    """Validate the hub/HZ wire contract against *operator-verified* provenance.

    No provenance is inferred from configuration or trusted from the sidecar.
    Reject noncanonical JSON, unknown metadata, aliases, incomplete rank/time
    coverage, latest fields, unsafe paths, and payloads beyond the pilot caps.
    Return the parsed manifest; all invalid inputs raise ValueError.
    """
    expected_source = _source(source)
    manifest = _json(raw, MAX_MANIFEST_BYTES)
    _keys(manifest, "schemaVersion purpose source latestTime rankCount files")
    require(type(manifest["schemaVersion"]) is int and manifest["schemaVersion"] == 1
             and manifest["purpose"] == PURPOSE, "unsupported manifest purpose/version")
    require(_source(manifest["source"]) == expected_source, "manifest source differs")
    latest = _time(manifest["latestTime"])
    ranks = manifest["rankCount"]
    _manifest_integer(ranks, "rankCount", 2, 16)
    files = manifest["files"]
    require(type(files) is list and 0 < len(files) <= MAX_FILES, "invalid file count")
    prefix = expected_source["casePath"] + "/"
    groups = {rank: {} for rank in range(ranks)}
    aliases = {latest: manifest["latestTime"]}
    previous = ""
    total = 0
    for row in files:
        require(type(row) is dict and row.keys() == FILE_KEYS, "file keys differ")
        path = row["path"]
        require(type(path) is str and path.startswith(prefix) and previous < path,
                 "file paths must be unique, sorted and inside the exact case")
        previous = path
        match = re.fullmatch(r"processor(0|[1-9][0-9]*)/([^/]+)/(.+)", path[len(prefix):])
        require(match and match[3] in FIELDS, "unapproved processor member")
        rank, name, field = int(match[1]), match[2], match[3]
        require(rank < ranks, "processor rank outside rankCount")
        number = _time(name)
        require(number < latest, "processor time is not older than latestTime")
        require(aliases.setdefault(number, name) == name, "numeric time alias")
        groups[rank].setdefault(name, set()).add(field)
        _manifest_integer(row["byteSize"], "byteSize", 0, MAX_CASE_BYTES)
        require(type(row["sha256"]) is str and SHA.fullmatch(row["sha256"]), "invalid file sha256")
        _manifest_integer(row["mode"], "mode", 0, 0o7777)
        _manifest_integer(row["uid"], "uid", 0, 2**32 - 1)
        _manifest_integer(row["gid"], "gid", 0, 2**32 - 1)
        _manifest_integer(row["mtimeNs"], "mtimeNs")
        total += row["byteSize"]
        require(total <= MAX_CASE_BYTES, "case exceeds 12 GiB")
    times = set(groups[0])
    require(times and all(set(group) == times for group in groups.values()),
             "incomplete rank/time coverage")
    require(all({"U", "p"} <= fields for group in groups.values() for fields in group.values()),
             "every rank/time requires U and p")
    return manifest


def _keys(value, names):
    require(type(value) is dict and set(value) == set(names.split()), "fields differ from custody v1 contract")


def _sha(value):
    require(type(value) is str and SHA.fullmatch(value), "invalid SHA-256 pin")


def _integer(value, low, high):
    _manifest_integer(value, "integer pin", low, high)


def _generation(value):
    require(type(value) is str and GENERATION.fullmatch(value), "invalid generation pin")
    return int(value)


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
    require(type(raw) is bytes and 0 < len(raw) <= MAX_SCOPE_BYTES, "invalid scope bytes")
    require(hashlib.sha256(raw).hexdigest() == digest, "scope digest mismatch")
    scope = _json(raw, MAX_SCOPE_BYTES)
    _keys(scope, "schemaVersion purpose source latestTime rankCount archive manifest")
    require(type(scope["schemaVersion"]) is int and scope["schemaVersion"] == 1
            and scope["purpose"] == PURPOSE, "unsupported custody scope")
    require(_source(scope["source"]) == _source(source), "scope differs from operator source")
    _time(scope["latestTime"])
    _integer(scope["rankCount"], 2, 16)
    archive, manifest = scope["archive"], scope["manifest"]
    _keys(archive, "sha256 byteSize tarSha256 tarByteSize")
    _keys(manifest, "sha256 byteSize closedMemberCount closedMemberSetSha256")
    for value in (archive["sha256"], archive["tarSha256"], manifest["sha256"], manifest["closedMemberSetSha256"]):
        _sha(value)
    _integer(archive["byteSize"], 1, MAX_STORED_BYTES)
    _integer(archive["tarByteSize"], 1, MAX_TAR_BYTES)
    _integer(manifest["byteSize"], 1, MAX_MANIFEST_BYTES)
    _integer(manifest["closedMemberCount"], 5, MAX_FILES + 1)
    native._require_remote_pointer_bounds(_pointer(scope))
    return scope


def _pointer(scope):
    archive = scope["archive"]
    return native.RemoteEvidencePointer(
        bucket="local-processor-verification", object_key=ARCHIVE, generation=1,
        stored_sha256=archive["sha256"], stored_size=archive["byteSize"],
        tar_sha256=archive["tarSha256"], tar_size=archive["tarByteSize"],
        crc32c="AAAAAA==", zstd_level=10, created_at="1970-01-01T00:00:00+00:00")


def _manifest(raw, scope, validator=validate_manifest):
    require(type(raw) is bytes and len(raw) == scope["manifest"]["byteSize"]
            and hashlib.sha256(raw).hexdigest() == scope["manifest"]["sha256"], "manifest differs from scope")
    manifest = validator(raw, scope["source"])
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
    with _walk_directory(path) as fd:
        st = os.fstat(fd)
        require(st.st_uid == os.geteuid() and stat.S_IMODE(st.st_mode) == 0o700,
                "private directory must be owned and mode 0700")
        yield fd


def _identity(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns,
            st.st_mode, st.st_uid, st.st_gid, st.st_nlink)


def _file_digests(path, limit):
    sha, crc, size = hashlib.sha256(), google_crc32c.Checksum(), 0
    with Path(path).open("rb") as file:
        for block in iter(lambda: file.read(1024**2), b""):
            size += len(block)
            require(size <= limit, "file exceeds pinned size")
            sha.update(block)
            crc.update(block)
    return size, sha.hexdigest(), base64.b64encode(crc.digest()).decode("ascii")


class _ProcessorTarInfo(tarfile.TarInfo):
    """Reject extensions before tarfile can buffer their attacker-supplied sizes."""

    @classmethod
    def fromtarfile(cls, archive):
        try:
            return super().fromtarfile(archive)
        except tarfile.EOFHeaderError:
            require(archive.fileobj.read(tarfile.BLOCKSIZE) == bytes(tarfile.BLOCKSIZE),
                    "missing second tar terminator")
            raise
        except tarfile.HeaderError as exc:
            # tarfile otherwise treats a malformed header after valid members as EOF.
            raise CustodyRefused("invalid native tar header") from exc

    def _proc_member(self, archive):
        if self.type == tarfile.XHDTYPE:
            require(self.name == "././@PaxHeader" and 0 < self.size <= 16_384
                    and not getattr(archive, "_processor_pax", False), "invalid native tar extension")
            archive._processor_pax = True
            try:
                return super()._proc_member(archive)
            finally:
                archive._processor_pax = False
        require(self.type in (tarfile.DIRTYPE, tarfile.REGTYPE), "non-native tar member type")
        return super()._proc_member(archive)


def _headers(path, pointer, manifest):
    """Supplement native byte checks with exact names, directory scope and metadata."""
    files = {row["path"]: row for row in manifest["files"]}
    parents = {parent.as_posix() for name in files for parent in PurePosixPath(name).parents
               if parent.as_posix() != "."}
    seen = set()
    with Path(path).open("rb") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(compressed, read_across_frames=True) as raw:
            reader = native._DigestReader(raw, max_size=pointer.tar_size)
            with tarfile.open(fileobj=reader, mode="r|", tarinfo=_ProcessorTarInfo) as archive:
                for member in archive:
                    require(not archive.pax_headers, "global tar headers are not native processor metadata")
                    require(set(member.pax_headers) <= {"path", "size", "uid", "gid", "uname", "gname", "mtime"}
                            and not member.linkname, "unsupported native tar metadata")
                    normalized = native._safe_tar_path(member.name).as_posix()
                    native_name = normalized + ("/" if member.isdir() else "")
                    require(member.name == normalized and normalized not in seen
                            and member.pax_headers.get("path", native_name) == native_name,
                            "aliased or duplicate tar name")
                    seen.add(normalized)
                    if member.isdir():
                        require(normalized in parents and member.size == 0, "tar directory outside exact case membership")
                        continue
                    require(member.type == tarfile.REGTYPE and not member.issparse(),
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
                # tarfile stops at its first zero header. Consume its buffered
                # tail as well, refusing hidden members after that terminator.
                while block := archive.fileobj.read(CHUNK):
                    require(block.count(0) == len(block), "non-padding bytes after tar terminator")
            require((reader.size, reader.hexdigest()) == (pointer.tar_size, pointer.tar_sha256), "tar identity differs")
    require(seen == set(files) | parents | {MANIFEST}, "tar members missing")
    return parents


def _json_ref(bucket, ref, digest, name):
    _keys(ref, "bucket objectKey generation sha256 byteSize crc32c")
    require(name in {"scope.json", MANIFEST, "proof.json"} and ref["bucket"] == bucket
            and ref["objectKey"] == f"{PREFIX}/associations/{digest}/{name}", "foreign JSON object reference")
    _generation(ref["generation"])
    _sha(ref["sha256"])
    limit = {MANIFEST: MAX_MANIFEST_BYTES, "scope.json": MAX_SCOPE_BYTES, "proof.json": MAX_RECEIPT_BYTES}[name]
    _integer(ref["byteSize"], 1, limit)
    _crc(ref["crc32c"])


def _proof(scope_sha256, scope, pointer, manifest_ref, scope_ref):
    archive = pointer.to_dict()
    archive.pop("createdAt")  # Observation time changes on replay; content/generation do not.
    return {"schemaVersion": 1, "purpose": PURPOSE, "scopeSha256": scope_sha256, "scope": scope,
            "archive": archive, "manifest": manifest_ref, "scopeObject": scope_ref,
            "verification": {"freshGenerationPinnedDownload": True, "exactSidecarBytes": True,
                             "fullScratchRestore": True, "closedMemberCount": scope["manifest"]["closedMemberCount"],
                             "closedMemberSetSha256": scope["manifest"]["closedMemberSetSha256"]},
            "authorizesCleanup": False, "authorizesRegistration": False}


def _crc(value):
    require(type(value) is str and len(value) == 8, "invalid CRC32C pin")
    try:
        decoded = base64.b64decode(value, validate=True)
    except ValueError as exc:
        raise CustodyRefused("invalid CRC32C pin") from exc
    require(len(decoded) == 4 and base64.b64encode(decoded).decode("ascii") == value,
            "invalid CRC32C pin")


def _json_ref_bytes(raw, ref):
    require(type(raw) is bytes and (len(raw), hashlib.sha256(raw).hexdigest(),
            base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii"))
            == (ref["byteSize"], ref["sha256"], ref["crc32c"]), "JSON bytes differ from receipt")


def validate_receipt(raw, digest, scope_raw, scope, generation):
    """Authenticate the exact native receipt without any configuration or IO."""
    _sha(digest)
    _generation(generation)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_RECEIPT_BYTES, "invalid receipt bytes")
    require(hashlib.sha256(raw).hexdigest() == digest, "receipt digest differs")
    receipt = _json(raw, MAX_RECEIPT_BYTES)
    _keys(receipt, "schemaVersion purpose scopeSha256 scope archive manifest scopeObject verification "
                   "authorizesCleanup authorizesRegistration proofObject")
    archive = receipt["archive"]
    _keys(archive, "schemaVersion format bucket objectKey generation storedSha256 storedSize "
                   "tarSha256 tarSize crc32c zstdLevel")
    _integer(archive["schemaVersion"], 1, 1)
    _integer(archive["zstdLevel"], 10, 10)
    _integer(archive["storedSize"], 1, MAX_STORED_BYTES)
    _integer(archive["tarSize"], 1, MAX_TAR_BYTES)
    _sha(archive["storedSha256"])
    _sha(archive["tarSha256"])
    _crc(archive["crc32c"])
    _generation(archive["generation"])
    require(archive["generation"] == generation, "archive generation differs from operator pin")
    require(type(archive["bucket"]) is str
            and re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", archive["bucket"]),
            "invalid receipt bucket")
    stored_sha = archive["storedSha256"]
    require(archive["objectKey"] == f"{PREFIX}/sha256/{stored_sha[:2]}/{stored_sha}.tar.zst",
            "receipt archive outside exact content-addressed namespace")
    pointer = native.RemoteEvidencePointer.from_dict({**archive, "createdAt": "1970-01-01T00:00:00+00:00"})
    require(archive == {k: v for k, v in pointer.to_dict().items() if k != "createdAt"}
            and (pointer.stored_sha256, pointer.stored_size, pointer.tar_sha256, pointer.tar_size)
            == (scope["archive"]["sha256"], scope["archive"]["byteSize"],
                scope["archive"]["tarSha256"], scope["archive"]["tarByteSize"]),
            "receipt archive differs from scope")
    native._require_remote_pointer_bounds(pointer)
    scope_sha256 = hashlib.sha256(scope_raw).hexdigest()
    for key, name in (("manifest", MANIFEST), ("scopeObject", "scope.json"), ("proofObject", "proof.json")):
        _json_ref(pointer.bucket, receipt[key], scope_sha256, name)
    body = _proof(scope_sha256, scope, pointer, receipt["manifest"], receipt["scopeObject"])
    require(raw == _json_bytes({**body, "proofObject": receipt["proofObject"]}),
            "receipt binding differs")
    _json_ref_bytes(scope_raw, receipt["scopeObject"])
    _json_ref_bytes(_json_bytes(body), receipt["proofObject"])
    require((receipt["manifest"]["byteSize"], receipt["manifest"]["sha256"])
            == (scope["manifest"]["byteSize"], scope["manifest"]["sha256"]), "receipt manifest differs from scope")
    return receipt, pointer


def _recover(path, pointer, scope, manifest_raw, manifest, work):
    """Verify native headers, extract every member, then re-read every disk file."""
    try:
        parents = _headers(path, pointer, manifest)
    except (tarfile.TarError, zstandard.ZstdError, OverflowError) as exc:
        raise CustodyRefused("invalid native processor archive") from exc
    destination = work / "restore"
    count = native.extract_verified_evidence_archive(path, destination, compression="zstd",
                                                    pointer=pointer, expected_manifest=manifest_raw)
    require(count + 1 == scope["manifest"]["closedMemberCount"], "restored member count differs")
    expected = {row["path"]: (row["byteSize"], row["sha256"]) for row in manifest["files"]}
    expected[MANIFEST] = (len(manifest_raw), hashlib.sha256(manifest_raw).hexdigest())
    root = destination.lstat()
    require(stat.S_ISDIR(root.st_mode), "scratch restore root changed")
    actual = set()
    for item in destination.rglob("*"):
        info = item.lstat()
        require(not stat.S_ISLNK(info.st_mode), "scratch restore contains a link")
        relative = item.relative_to(destination).as_posix()
        if stat.S_ISDIR(info.st_mode):
            require(relative in parents, "scratch restore contains an unexpected directory")
            continue
        require(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
                and info.st_nlink == 1 and relative in expected,
                "scratch restore contains an unexpected file or alias")
        size, sha = expected[relative]
        require(_file_digests(item, size)[:2] == (size, sha), "scratch restored bytes differ")
        actual.add(relative)
    require(actual == set(expected), "scratch restore is incomplete")
    require((destination / MANIFEST).read_bytes() == manifest_raw, "scratch sidecar bytes differ")
    require(os.path.samestat(root, destination.lstat()), "scratch restore root changed")


@contextmanager
def _walk_directory(path):
    """Pin an absolute directory through link-free components, including its parents."""
    require(path.is_absolute() and ".." not in path.parts, "invalid absolute directory")
    descriptor = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in path.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        yield descriptor
    finally:
        os.close(descriptor)


def _scratch_location(work, source):
    require(work.is_absolute() and ".." not in work.parts, "invalid scratch path")
    # The caller owns placement outside solver data; reject the exact supplied
    # case/job even when there are no live markers or files to discover there.
    case = PurePosixPath(source["casePath"]).parts
    parts = work.parts
    for index in range(len(parts)):
        require(parts[index:index + len(case)] != case
                and parts[index:index + 2] != ("jobs", source["engineJobId"]),
                "scratch must be outside the source job and case")


def verified_processor_archive(
    archive_path: Path, manifest_raw: bytes, scope_raw: bytes, receipt_raw: bytes,
    *, source: dict, scope_sha256: str, receipt_sha256: str, generation: str, work: Path,
) -> dict:
    """Recover supplied native v1 artifacts into a new independent ``work/restore``.

    ``archive_path`` must be an independent regular file with no path links.
    ``work`` is an absolute scratch directory outside solver data. It must be
    absent or empty, owned and mode 0700, separate from the input archive.
    Recovered files retain safe scratch permissions. The returned manifest
    preserves the authenticated original metadata.

    Pass the exact native manifest and scope bytes and the complete local
    receipt including proofObject. The cloud proof.json alone lacks this
    reference. The caller supplies generation-pinned downloads, the original
    seven source values, both independent SHA-256 pins, and the archive
    generation as a canonical positive decimal string.
    This verifies supplied bytes and pointer bindings, not remote availability,
    registration, scientific eligibility, or permission to remove any source.
    Failures never return a manifest; retained scratch is not a success receipt.
    Native extraction may discard its own incomplete output on error.
    """
    scope = validate_scope(scope_raw, scope_sha256, source)
    receipt, pointer = validate_receipt(receipt_raw, receipt_sha256, scope_raw, scope, generation)
    manifest = _manifest(manifest_raw, scope)
    _json_ref_bytes(manifest_raw, receipt["manifest"])
    archive_path, work = Path(archive_path), Path(work)
    require(archive_path.is_absolute() and ".." not in archive_path.parts, "invalid archive path")
    _scratch_location(work, scope["source"])
    require(not archive_path.is_relative_to(work), "input archive must be outside empty scratch")
    with _walk_directory(archive_path.parent) as archive_dir:
        descriptor = os.open(archive_path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                             dir_fd=archive_dir)
        try:
            before = os.fstat(descriptor)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                    and before.st_size == pointer.stored_size, "archive must be an independent pinned copy")
            # Match materialize_remote_archive's stored-byte proof without
            # initializing a store or doing a second cloud read.
            pinned = Path(f"/proc/self/fd/{descriptor}")
            require(_file_digests(pinned, pointer.stored_size)
                    == (pointer.stored_size, pointer.stored_sha256, pointer.crc32c),
                    "archive identity or CRC32C differs")
            with _walk_directory(work.parent) as parent:
                try:
                    os.mkdir(work.name, mode=0o700, dir_fd=parent)
                except FileExistsError:
                    pass
                with _directory(work) as scratch:
                    require(os.path.samestat(os.fstat(scratch), os.stat(work.name, dir_fd=parent, follow_symlinks=False)),
                            "scratch parent changed")
                    with os.scandir(scratch) as entries:
                        require(next(entries, None) is None, "scratch must be new and empty")
                    # Native readers reopen this pinned descriptor, never a
                    # user-controlled pathname; all writes stay in pinned scratch.
                    _recover(pinned, pointer, scope, manifest_raw, manifest, Path(f"/proc/self/fd/{scratch}"))
                    require(_identity(before) == _identity(os.fstat(descriptor))
                            == _identity(os.stat(archive_path.name, dir_fd=archive_dir, follow_symlinks=False)),
                            "input archive changed during recovery")
                    with _walk_directory(archive_path.parent) as current:
                        require(os.path.samestat(os.fstat(current), os.fstat(archive_dir)), "archive directory changed")
                    with _directory(work) as current:
                        require(os.path.samestat(os.fstat(current), os.fstat(scratch)), "scratch directory changed")
        finally:
            os.close(descriptor)
    return manifest
