"""Copy/verify one closed HZ case's old MPI fields; never reclaim or publish.

The operator supplies verified provenance and holds the existing job lock for
the whole call. This module does not establish registration, closure, auth, or
scientific eligibility. ``job_root`` is the existing ``<data>/jobs/<UUID>``;
``staging`` is a new, empty, operator-owned 0700 directory outside ``<data>``.
It may be supplied empty or created here under an existing parent. All output,
including the retained ``payload`` mirror, stays there, even on failure.

The sidecar and bundled native evidence_manifest.json have identical canonical
bytes. Exact permission/owner/nanosecond metadata lives in that manifest (native
tar timestamps alone may round nanoseconds). There is deliberately no CLI,
configuration lookup, cloud access, receipt update, or removal operation.
"""

from __future__ import annotations

import contextlib
from decimal import Context, Decimal, InvalidOperation
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat

# A private native stage supplies the reviewed module beside this script.
# Normal source and package users import the very same file from airfoilfoam.
if Path(__file__).with_name("processor_file_restore.py").is_file():
    import processor_file_restore as _contract
else:
    from airfoilfoam import processor_file_restore as _contract

# Preserve the companion API used by hz_processor_stage and the custody helper.
MAX_FILES = _contract.MAX_FILES
MAX_CASE_BYTES = _contract.MAX_CASE_BYTES
MAX_MANIFEST_BYTES = _contract.MAX_MANIFEST_BYTES
CHUNK = _contract.CHUNK
PURPOSE = _contract.PURPOSE
ARCHIVE_NAME = _contract.ARCHIVE_NAME
MANIFEST_NAME = _contract.MANIFEST_NAME
SOURCE_KEYS = _contract.SOURCE_KEYS
FILE_KEYS = _contract.FILE_KEYS
FIELDS = _contract.FIELDS
FIELD_DIRS = _contract.FIELD_DIRS
SHA = _contract.SHA
TIME = _contract.TIME
CASE = _contract.CASE
_DIR_FLAGS = _contract._DIR_FLAGS
_FILE_FLAGS = _contract._FILE_FLAGS
_require = _contract.require
_canonical = _contract._json_bytes
_source = _contract._source
_time = _contract._time
_integer = _contract._manifest_integer
validate_manifest = _contract.validate_manifest


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _absolute(path, *, existing=True):
    path = Path(path)
    _require(path.is_absolute() and ".." not in path.parts
             and path.resolve(strict=existing) == path, "redirected or relative path")
    return path


@contextlib.contextmanager
def _open_under(root_fd, relative, *, directory=False, noatime=True):
    """Open every component without following links; pin the actual inode."""
    parts = Path(relative).parts
    _require(not Path(relative).is_absolute() and all(p not in {".", ".."} for p in parts),
             "invalid relative path")
    with contextlib.ExitStack() as stack:
        current = root_fd
        for index, part in enumerate(parts):
            flags = _DIR_FLAGS if directory or index < len(parts) - 1 else _FILE_FLAGS
            if noatime:
                flags |= os.O_NOATIME
            current = os.open(part, flags, dir_fd=current)
            stack.callback(os.close, current)
        yield current


@contextlib.contextmanager
def _open_absolute(path, *, noatime=True):
    with contextlib.ExitStack() as stack:
        root_fd = os.open("/", _DIR_FLAGS)
        stack.callback(os.close, root_fd)
        # Merely opening ancestors does not read their entries. O_NOATIME on
        # system-owned ancestors would needlessly require CAP_FOWNER; retain
        # it on the actual source/staging inode before listing that directory.
        with _open_under(root_fd, path.relative_to("/").as_posix(), directory=True,
                         noatime=False) as descriptor:
            pinned = os.open(".", _DIR_FLAGS | (os.O_NOATIME if noatime else 0), dir_fd=descriptor)
            stack.callback(os.close, pinned)
            yield pinned


def _regular(descriptor):
    info = os.fstat(descriptor)
    _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
             "linked or special file")
    _require(not os.listxattr(descriptor), "extended attributes cannot be represented")
    return info


def _file_identity(root_fd, relative):
    with _open_under(root_fd, relative) as descriptor:
        return _identity(_regular(descriptor))


def _read_file(root_fd, relative, *, output=None, limit=MAX_CASE_BYTES, headroom=None):
    with _open_under(root_fd, relative) as descriptor:
        info = _regular(descriptor)
        _require(info.st_dev == os.fstat(root_fd).st_dev, "file crosses the pinned filesystem")
        _require(info.st_size <= limit, "file exceeds remaining case byte bound")
        digest, size = hashlib.sha256(), 0
        while chunk := os.read(descriptor, CHUNK):
            size += len(chunk)
            _require(size <= info.st_size, "source file grew while reading")
            digest.update(chunk)
            if output is not None:
                if headroom is not None:
                    headroom(len(chunk))
                remaining = memoryview(chunk)
                while remaining:
                    written = os.write(output, remaining)
                    _require(written > 0, "short staging write")
                    remaining = remaining[written:]
        _require(size == info.st_size and _identity(_regular(descriptor)) == _identity(info),
                 "file changed while reading")
    with _open_under(root_fd, relative) as descriptor:
        _require(_identity(_regular(descriptor)) == _identity(info), "source inode changed")
    return {
        "path": relative, "byteSize": size, "sha256": digest.hexdigest(),
        "mode": stat.S_IMODE(info.st_mode), "uid": info.st_uid, "gid": info.st_gid,
        "mtimeNs": info.st_mtime_ns,
    }, _identity(info)


def _inventory(root_fd, source):
    states, files = {}, []
    total = 0

    def directory(relative, *, list_names=False):
        with _open_under(root_fd, relative, directory=True) as descriptor:
            info = os.fstat(descriptor)
            _require(info.st_dev == os.fstat(root_fd).st_dev, "directory crosses the pinned filesystem")
            before = _identity(info)
            names = []
            if list_names:
                with os.scandir(descriptor) as entries:
                    for entry in entries:
                        names.append(entry.name)
                        _require(len(names) <= MAX_FILES + 32, "directory entry count exceeds bound")
            _require(_identity(os.fstat(descriptor)) == before, "directory changed during inventory")
        _require(relative not in states or states[relative] == before, "directory inode changed")
        states[relative] = before
        return sorted(names)

    def numeric_times(relative, names):
        times, values = {}, set()
        for name in names:
            if name == "0":
                continue
            try:
                Decimal(name, context=Context(traps=[InvalidOperation]))
            except InvalidOperation:
                continue
            number = _time(name)
            _require(number not in values, "numeric time alias")
            values.add(number)
            times[name] = number
            directory(relative + "/" + name)
        return times

    def latest_fields(relative):
        # Witness metadata only: do not read or copy latest field bytes.
        for field in ("U", "p"):
            name = relative + "/" + field
            with _open_under(root_fd, name) as descriptor:
                info = os.fstat(descriptor)
                _require(stat.S_ISREG(info.st_mode) and info.st_dev == os.fstat(root_fd).st_dev,
                         "latest U/p witness is not a plain file on the pinned filesystem")
                states[name] = _identity(info)

    def collect(relative, suffix=""):
        nonlocal total
        folder = relative + ("/" + suffix if suffix else "")
        names = directory(folder, list_names=True)
        if not suffix:
            _require({"U", "p"} <= set(names), "every old processor time requires U and p")
        for name in names:
            member = suffix + "/" + name if suffix else name
            if member in FIELD_DIRS:
                collect(relative, member)
            else:
                _require(member in FIELDS, "unapproved entry in old processor time")
                _require(len(files) < MAX_FILES, "file count exceeds 50000")
                row, identity = _read_file(root_fd, relative + "/" + member,
                                           limit=MAX_CASE_BYTES - total)
                states[row["path"]] = identity
                files.append(row)
                total += row["byteSize"]

    case = source["casePath"]
    directory("")
    directory("cases")
    directory(str(Path(case).parent))
    names = directory(case, list_names=True)
    processors = [name for name in names if name.startswith("processor")]
    ranks = len(processors)
    _require(2 <= ranks <= 16 and set(processors) == {f"processor{i}" for i in range(ranks)},
             "processor ranks must be contiguous, unaliased and between 2 and 16")
    combined = numeric_times(case, names)
    _require(len(combined) >= 2, "case requires latest and at least one old positive time")
    latest = max(combined, key=combined.get)
    latest_fields(case + "/" + latest)
    for rank in range(ranks):
        relative = f"{case}/processor{rank}"
        times = numeric_times(relative, directory(relative, list_names=True))
        _require(times == combined, "processor and reconstructed numeric time sets differ")
        latest_fields(relative + "/" + latest)
        for time_name in sorted(times):
            if time_name != latest:
                collect(relative + "/" + time_name)
    manifest = {
        "schemaVersion": 1, "purpose": PURPOSE, "source": dict(source),
        "latestTime": latest, "rankCount": ranks,
        "files": sorted(files, key=lambda row: row["path"]),
    }
    validate_manifest(_canonical(manifest), source)
    return manifest, states


def _headroom(staging, required):
    usage = shutil.disk_usage(staging)
    reserve = max(4 * 1024**3, usage.total // 10)
    _require(usage.free >= reserve + required, "insufficient staging disk headroom")


def _fd_path(descriptor, relative=""):
    # Native archiving uses paths. Anchor them to the pinned private directory,
    # so replacing a pathname cannot redirect any output outside that inode.
    return Path(f"/proc/self/fd/{descriptor}") / relative


@contextlib.contextmanager
def _new_file(root_fd, relative):
    parts = Path(relative).parts
    with contextlib.ExitStack() as stack:
        parent = root_fd
        for part in parts[:-1]:
            try:
                os.mkdir(part, mode=0o700, dir_fd=parent)
            except FileExistsError:
                pass
            parent = os.open(part, _DIR_FLAGS, dir_fd=parent)
            stack.callback(os.close, parent)
            info = os.fstat(parent)
            _require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700,
                     "staging parent is not private")
        descriptor = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
                             | os.O_CLOEXEC, 0o600, dir_fd=parent)
        stack.callback(os.close, descriptor)
        yield descriptor


def _write_manifest(root_fd, raw):
    with _new_file(root_fd, MANIFEST_NAME) as descriptor:
        remaining = memoryview(raw)
        while remaining:
            count = os.write(descriptor, remaining)
            _require(count > 0, "short manifest write")
            remaining = remaining[count:]
        os.fsync(descriptor)


def _read_manifest(root_fd):
    with _open_under(root_fd, MANIFEST_NAME) as descriptor:
        before = _identity(_regular(descriptor))
        _require(before[6] <= MAX_MANIFEST_BYTES, "oversized staged manifest")
        chunks, size = [], 0
        while chunk := os.read(descriptor, CHUNK):
            size += len(chunk)
            _require(size <= MAX_MANIFEST_BYTES, "oversized staged manifest")
            chunks.append(chunk)
        _require(_identity(_regular(descriptor)) == before, "staged manifest changed")
        return b"".join(chunks)


def prepare(job_root: Path, source: dict, staging: Path) -> dict:
    """Stage and freshly verify one exact partition; preserve all originals.

    Caller must hold the existing source lock and provide closed registered HZ
    ownership plus the three verified provenance digests. Refusals leave all
    earlier receipts and any partial staging output intact. Success returns
    JSON-ready manifest/archive SHA-256 and sizes; it grants no cleanup right.
    """
    from airfoilfoam.evidence_store import (
        create_tar_zst, manifest_bundle_member_set_sha256, verify_local_archive_manifest_members,
    )

    provenance = _source(source)
    job_root = _absolute(job_root)
    staging = _absolute(staging, existing=False)
    _require(job_root.name == provenance["engineJobId"] and job_root.parent.name == "jobs",
             "source root is not the exact engineJobId under jobs")
    solved_data = job_root.parent.parent
    _require(not staging.is_relative_to(solved_data) and not solved_data.is_relative_to(staging),
             "staging must be outside solved data")
    with _open_absolute(job_root) as root_fd:
        before = _identity(os.fstat(root_fd))

        def source_unchanged():
            _require(_absolute(job_root) == job_root and _identity(job_root.lstat()) == before
                     and _identity(os.fstat(root_fd)) == before and _source(source) == provenance,
                     "source root or supplied provenance changed")

        manifest, identities = _inventory(root_fd, provenance)
        source_unchanged()
        raw = _canonical(manifest)
        total = sum(row["byteSize"] for row in manifest["files"])
        # Bound both the mirror and incompressible archive, including generous
        # PAX/header/padding overhead, before creating any payload bytes.
        tar_bound = total + len(raw) + len(manifest["files"]) * 16_384 + CHUNK
        if not staging.exists():
            with _open_absolute(_absolute(staging.parent), noatime=False) as parent_fd:
                os.mkdir(staging.name, mode=0o700, dir_fd=parent_fd)
        with _open_absolute(staging) as stage_fd:
            stage_info = os.fstat(stage_fd)
            stage_identity = (stage_info.st_dev, stage_info.st_ino, stage_info.st_mode,
                              stage_info.st_uid, stage_info.st_gid)

            def stage_unchanged():
                _absolute(staging)
                current = staging.lstat()
                _require((current.st_dev, current.st_ino, current.st_mode, current.st_uid, current.st_gid)
                         == stage_identity, "private staging directory changed")

            _require(stage_info.st_uid == os.geteuid() and stat.S_IMODE(stage_info.st_mode) == 0o700
                     and not os.listdir(stage_fd), "staging must be private, owned and empty")
            stage_path = _fd_path(stage_fd)
            required = total + 2 * tar_bound + 2 * len(raw)
            _headroom(stage_path, required)
            os.mkdir("payload", mode=0o700, dir_fd=stage_fd)
            with _open_under(stage_fd, "payload", directory=True) as payload_fd:
                staged_identities = {}

                def payload_unchanged():
                    _require(os.path.samestat(
                        os.fstat(payload_fd), os.stat("payload", dir_fd=stage_fd, follow_symlinks=False),
                    ), "private payload directory changed")

                def copy_headroom(count):
                    nonlocal required
                    stage_unchanged()
                    payload_unchanged()
                    _headroom(stage_path, required)
                    required -= count

                for row in manifest["files"]:
                    source_unchanged()
                    with _new_file(payload_fd, row["path"]) as output:
                        copied, identity = _read_file(root_fd, row["path"], output=output,
                                                      headroom=copy_headroom)
                        _require(copied == row and identity == identities[row["path"]],
                                 "source file changed during copy")
                        info = os.fstat(output)
                        if (info.st_uid, info.st_gid) != (row["uid"], row["gid"]):
                            os.fchown(output, row["uid"], row["gid"])
                        os.fchmod(output, row["mode"])
                        os.utime(output, ns=(row["mtimeNs"], row["mtimeNs"]))
                        os.fsync(output)
                        staged_identities[row["path"]] = _identity(_regular(output))
                _write_manifest(payload_fd, raw)
                _write_manifest(stage_fd, raw)
                stage_unchanged()
                payload_unchanged()
                source_unchanged()
                _headroom(stage_path, 2 * tar_bound)
                archive_path = _fd_path(stage_fd, ARCHIVE_NAME)
                created = create_tar_zst(_fd_path(payload_fd), archive_path, level=10)
                _require(created.tar_size <= min(tar_bound, MAX_CASE_BYTES)
                         and created.stored_size <= MAX_CASE_BYTES + MAX_CASE_BYTES // 128 + CHUNK,
                         "archive exceeds preflight capacity bound")
                archive_identity = _file_identity(stage_fd, ARCHIVE_NAME)
                verified, count = verify_local_archive_manifest_members(
                    archive_path, expected_manifest=raw, level=10,
                )
                _require(created == verified and count == len(manifest["files"]),
                         "fresh native archive verification differs")
                _require(_file_identity(stage_fd, ARCHIVE_NAME) == archive_identity,
                         "archive inode changed during verification")
                for row in manifest["files"]:
                    copied, identity = _read_file(payload_fd, row["path"])
                    _require(copied == row and identity == staged_identities[row["path"]],
                             "staged bytes, metadata or inode differ")
                _require(_read_manifest(stage_fd) == raw == _read_manifest(payload_fd),
                         "staged manifests differ")
                validate_manifest(raw, provenance)
                after_manifest, after_identities = _inventory(root_fd, provenance)
                _require(after_manifest == manifest and after_identities == identities,
                         "source files, directories or latest witnesses changed")
                source_unchanged()
                stage_unchanged()
                payload_unchanged()
                _require(set(os.listdir(stage_fd)) == {"payload", ARCHIVE_NAME, MANIFEST_NAME},
                         "private staging entries changed")
                _headroom(stage_path, 0)
                os.fsync(payload_fd)
            os.fsync(stage_fd)
    closed_count, closed_sha = manifest_bundle_member_set_sha256(raw)
    return {
        "fileCount": len(manifest["files"]), "uncompressedByteSize": total,
        "latestTime": manifest["latestTime"], "rankCount": manifest["rankCount"],
        "manifest": {"path": MANIFEST_NAME, "sha256": hashlib.sha256(raw).hexdigest(),
                     "byteSize": len(raw), "closedMemberCount": closed_count,
                     "closedMemberSetSha256": closed_sha},
        "archive": {"path": ARCHIVE_NAME, "sha256": verified.stored_sha256,
                    "byteSize": verified.stored_size, "tarSha256": verified.tar_sha256,
                    "tarByteSize": verified.tar_size, "zstdLevel": 10},
    }
