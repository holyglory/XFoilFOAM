"""Fail-closed reads for locally retained held raw evidence.

The caller creates the marker only after it has completed the custody and
database checks for one exact job.  This module does not create that trust
record or query a database.  It authenticates the marker, pins the local
archive and manifest, and delegates archive and member verification to the
native evidence-store readers before exposing one requested member.
"""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
import hashlib
import hmac
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import stat
import tempfile
from dataclasses import dataclass
from typing import Any, Iterator
import uuid

from . import evidence_store as native


MARKER_NAME = ".held-unpacked-read-v1.json"
ARCHIVE_NAME = "engine_evidence.tar.zst"
MANIFEST_NAME = "evidence_manifest.json"
REMOTE_POINTER_NAME = "engine_evidence.remote.json"
HELD_RAW_SOURCE = "local-archive"

_ARCHIVE_ROOTS = frozenset(("openfoam", "time_directories"))
_MARKER_FIELDS = frozenset(
    (
        "schemaVersion",
        "jobId",
        "evidencePath",
        "scopeSha256",
        "planSha256",
        "archiveSha256",
        "archiveBytes",
        "tarSha256",
        "tarBytes",
        "manifestSha256",
        "manifestBytes",
        "signature",
    )
)
_SIGNED_MARKER_FIELDS = _MARKER_FIELDS - {"signature"}
_SHA256 = re.compile(r"[0-9a-f]{64}")
_EVIDENCE_PATH = re.compile(
    r"cases/c[A-Za-z0-9.-]+_u[A-Za-z0-9.-]+/a[0-9]+/evidence"
)
_MAX_MARKER_BYTES = 64 * 1024
_CHUNK_SIZE = 1024 * 1024


class HeldRawRestoreError(ValueError):
    """The held marker, tree, archive, or requested member is not usable."""


def _refuse() -> None:
    raise HeldRawRestoreError("held raw evidence is unavailable")


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            _refuse()
        result[key] = value
    return result


def _sha256(value: object) -> str:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        _refuse()
    return value


def _positive_integer(value: object) -> int:
    if type(value) is not int or value <= 0:
        _refuse()
    return value


def _canonical_uuid(value: object) -> str:
    if type(value) is not str:
        _refuse()
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        _refuse()
    if str(parsed) != value:
        _refuse()
    return value


def _safe_relative(value: object) -> str:
    if type(value) is not str or not value or value != value.strip():
        _refuse()
    if value.startswith("/") or "\\" in value or "\0" in value:
        _refuse()
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value:
        _refuse()
    if any(part in {"", ".", ".."} for part in path.parts):
        _refuse()
    return value


def _marker_payload(raw: bytes, job_id: str, token: object) -> dict[str, Any]:
    if not raw or len(raw) > _MAX_MARKER_BYTES:
        _refuse()
    try:
        payload = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError, HeldRawRestoreError):
        _refuse()
    if type(payload) is not dict or set(payload) != _MARKER_FIELDS:
        _refuse()
    if payload.get("schemaVersion") != 1 or type(payload.get("schemaVersion")) is not int:
        _refuse()
    if _canonical_uuid(payload.get("jobId")) != job_id:
        _refuse()
    evidence_path = payload.get("evidencePath")
    if (
        type(evidence_path) is not str
        or _EVIDENCE_PATH.fullmatch(evidence_path) is None
    ):
        _refuse()
    for name in (
        "scopeSha256",
        "planSha256",
        "archiveSha256",
        "tarSha256",
        "manifestSha256",
    ):
        _sha256(payload.get(name))
    for name in ("archiveBytes", "tarBytes", "manifestBytes"):
        _positive_integer(payload.get(name))
    _sha256(payload.get("signature"))
    if type(token) is not str or not token:
        _refuse()
    try:
        secret = token.encode("utf-8")
        signed = json.dumps(
            {name: payload[name] for name in _SIGNED_MARKER_FIELDS},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
    except (UnicodeEncodeError, TypeError, ValueError):
        _refuse()
    expected = hmac.new(secret, b"held-raw-v1\n" + signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(payload["signature"], expected):
        _refuse()
    return payload


def _identity(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        stat.S_IFMT(info.st_mode),
        info.st_uid,
        info.st_gid,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _directory_identity(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        stat.S_IFMT(info.st_mode),
        info.st_uid,
        info.st_gid,
        info.st_nlink,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _pin_directory(path: Path, device: int) -> tuple[Path, tuple[int, ...]]:
    try:
        info = os.lstat(path)
    except OSError:
        _refuse()
    if (
        stat.S_ISLNK(info.st_mode)
        or not stat.S_ISDIR(info.st_mode)
        or info.st_dev != device
    ):
        _refuse()
    return path, _directory_identity(info)


def _pin_tree(job_root: Path, evidence_path: str, member: str) -> tuple[Path, list[tuple[Path, tuple[int, ...]]]]:
    try:
        root_info = os.lstat(job_root)
    except OSError:
        _refuse()
    if stat.S_ISLNK(root_info.st_mode) or not stat.S_ISDIR(root_info.st_mode):
        _refuse()
    device = root_info.st_dev
    snapshots: list[tuple[Path, tuple[int, ...]]] = [
        (job_root, _directory_identity(root_info))
    ]
    current = job_root
    for part in PurePosixPath(evidence_path).parts:
        current = current / part
        current, snapshot = _pin_directory(current, device)
        snapshots.append((current, snapshot))
    evidence_dir = current
    member_path = PurePosixPath(member)
    for part in member_path.parts[:-1]:
        current = current / part
        current, snapshot = _pin_directory(current, device)
        snapshots.append((current, snapshot))
    return evidence_dir, snapshots


def _check_directories(snapshots: list[tuple[Path, tuple[int, ...]]]) -> None:
    for path, expected in snapshots:
        try:
            info = os.lstat(path)
        except OSError:
            _refuse()
        if (
            stat.S_ISLNK(info.st_mode)
            or not stat.S_ISDIR(info.st_mode)
            or _directory_identity(info) != expected
        ):
            _refuse()


def _open_pinned_regular(path: Path, device: int) -> tuple[int, tuple[int, ...]]:
    descriptor = -1
    try:
        before = os.lstat(path)
        if (
            stat.S_ISLNK(before.st_mode)
            or not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_dev != device
        ):
            _refuse()
        descriptor = os.open(
            path,
            os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
        )
        after = os.fstat(descriptor)
        if _identity(before) != _identity(after):
            os.close(descriptor)
            _refuse()
    except HeldRawRestoreError:
        raise
    except OSError:
        if descriptor >= 0:
            os.close(descriptor)
        _refuse()
    return descriptor, _identity(after)


@contextmanager
def _pinned_regular(path: Path, device: int) -> Iterator[tuple[int, tuple[int, ...]]]:
    descriptor, identity = _open_pinned_regular(path, device)
    try:
        yield descriptor, identity
    finally:
        os.close(descriptor)


def _read_pinned(descriptor: int, expected_size: int, maximum: int) -> tuple[bytes, tuple[int, ...]]:
    try:
        initial = os.fstat(descriptor)
        if (
            not stat.S_ISREG(initial.st_mode)
            or initial.st_nlink != 1
            or initial.st_size != expected_size
            or expected_size > maximum
        ):
            _refuse()
        chunks: list[bytes] = []
        offset = 0
        while offset < expected_size:
            chunk = os.pread(descriptor, min(_CHUNK_SIZE, expected_size - offset), offset)
            if not chunk:
                _refuse()
            chunks.append(chunk)
            offset += len(chunk)
        final = os.fstat(descriptor)
        if _identity(initial) != _identity(final) or offset != expected_size:
            _refuse()
        return b"".join(chunks), _identity(initial)
    except HeldRawRestoreError:
        raise
    except OSError:
        _refuse()


def _digest_pinned(descriptor: int, expected_size: int) -> tuple[str, tuple[int, ...]]:
    try:
        initial = os.fstat(descriptor)
        if (
            not stat.S_ISREG(initial.st_mode)
            or initial.st_nlink != 1
            or initial.st_size != expected_size
        ):
            _refuse()
        digest = hashlib.sha256()
        offset = 0
        while offset < expected_size:
            chunk = os.pread(descriptor, min(_CHUNK_SIZE, expected_size - offset), offset)
            if not chunk:
                _refuse()
            digest.update(chunk)
            offset += len(chunk)
        final = os.fstat(descriptor)
        if _identity(initial) != _identity(final) or offset != expected_size:
            _refuse()
        return digest.hexdigest(), _identity(initial)
    except HeldRawRestoreError:
        raise
    except OSError:
        _refuse()


def _is_held_member_path(relative: str) -> bool:
    parts = PurePosixPath(relative).parts
    return (
        len(parts) >= 6
        and parts[0] == "cases"
        and _EVIDENCE_PATH.fullmatch("/".join(parts[:4])) is not None
        and parts[4] in _ARCHIVE_ROOTS
    )


def _pointer_exists(evidence_dir: Path) -> bool:
    try:
        os.lstat(evidence_dir / REMOTE_POINTER_NAME)
    except FileNotFoundError:
        return False
    except OSError:
        _refuse()
    return True


def _archive_pointer(marker: dict[str, Any]) -> native.RemoteEvidencePointer:
    pointer = native.RemoteEvidencePointer(
        bucket="held-local-evidence",
        object_key=ARCHIVE_NAME,
        generation=1,
        stored_sha256=marker["archiveSha256"],
        stored_size=marker["archiveBytes"],
        tar_sha256=marker["tarSha256"],
        tar_size=marker["tarBytes"],
        crc32c="AAAAAA==",
        zstd_level=10,
        created_at="1970-01-01T00:00:00+00:00",
    )
    native._require_remote_pointer_bounds(pointer)
    return pointer


def _extract_member(
    archive_descriptor: int,
    marker: dict[str, Any],
    manifest_bytes: bytes,
    member: str,
    expected_member: tuple[int, str],
    temporary: tempfile.TemporaryDirectory[str],
) -> tuple[int, str, Path]:
    archive_path = Path(f"/proc/self/fd/{archive_descriptor}")
    pointer = _archive_pointer(marker)
    try:
        os.lseek(archive_descriptor, 0, os.SEEK_SET)
        record, _ = native.verify_local_archive_manifest_members(
            archive_path,
            expected_manifest=manifest_bytes,
            level=pointer.zstd_level,
        )
        if (
            record.stored_sha256 != marker["archiveSha256"]
            or record.stored_size != marker["archiveBytes"]
            or record.tar_sha256 != marker["tarSha256"]
            or record.tar_size != marker["tarBytes"]
        ):
            _refuse()
        destination = Path(temporary.name) / "member"
        os.lseek(archive_descriptor, 0, os.SEEK_SET)
        native.extract_verified_evidence_archive(
            archive_path,
            destination,
            compression="zstd",
            include_prefixes=(member,),
            pointer=pointer,
            expected_manifest=manifest_bytes,
        )
    except HeldRawRestoreError:
        raise
    except Exception:
        _refuse()
    extracted = destination.joinpath(*PurePosixPath(member).parts)
    try:
        for root, directories, files in os.walk(destination, topdown=True, followlinks=False):
            root_path = Path(root)
            for name in directories:
                info = os.lstat(root_path / name)
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                    _refuse()
            for name in files:
                path = root_path / name
                info = os.lstat(path)
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    _refuse()
                if path != extracted and path != destination / MANIFEST_NAME:
                    _refuse()
        with _pinned_regular(extracted, os.stat(destination).st_dev) as (member_fd, _):
            actual_sha, _ = _digest_pinned(member_fd, expected_member[0])
            if actual_sha != expected_member[1]:
                _refuse()
            return expected_member[0], expected_member[1], extracted
    except HeldRawRestoreError:
        raise
    except OSError:
        _refuse()


@dataclass
class HeldRawMember:
    """One verified member held until the response iterator reaches EOF."""

    descriptor: int
    temporary: tempfile.TemporaryDirectory[str]
    byte_size: int
    sha256: str
    plan_sha256: str
    _closed: bool = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            os.close(self.descriptor)
        finally:
            self.temporary.cleanup()

    def iter_bytes(self) -> Iterator[bytes]:
        try:
            offset = 0
            while offset < self.byte_size:
                chunk = os.pread(
                    self.descriptor,
                    min(_CHUNK_SIZE, self.byte_size - offset),
                    offset,
                )
                if not chunk:
                    raise HeldRawRestoreError("held raw evidence changed while reading")
                offset += len(chunk)
                yield chunk
            if offset != self.byte_size:
                raise HeldRawRestoreError("held raw evidence changed while reading")
        finally:
            self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def marker_request(job_root: Path, requested_path: str, target: Path) -> bool:
    """Return whether a file URL names the private marker, including aliases."""

    marker = Path(job_root) / MARKER_NAME
    normalized = posixpath.normpath(requested_path.replace("\\", "/"))
    return normalized == MARKER_NAME or Path(target) == marker


def local_target_is_safe(job_root: Path, requested_path: str, target: Path) -> bool:
    """Keep the ordinary direct-file branch limited to real held members."""

    try:
        relative = _safe_relative(requested_path)
    except HeldRawRestoreError:
        normalized = posixpath.normpath(requested_path.replace("\\", "/"))
        return not _is_held_member_path(normalized)
    if not _is_held_member_path(relative):
        return True
    candidate = Path(job_root) / relative
    try:
        root_info = os.lstat(job_root)
        info = os.lstat(candidate)
    except OSError:
        return False
    return (
        Path(target) == candidate
        and not stat.S_ISLNK(info.st_mode)
        and stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_dev == root_info.st_dev
    )


def read_held_raw_member(
    *,
    job_root: Path,
    job_id: str,
    requested_path: str,
    target: Path,
    settings: Any,
    preflight: bool = False,
) -> HeldRawMember | None:
    """Read one held raw member, or return ``None`` for ordinary paths.

    A missing marker is a refusal for an exact held layout without a remote
    pointer.  Returning ``None`` is reserved for ordinary paths and the
    existing remote-pointer branch, so the caller cannot accidentally widen
    this read-through into a general archive reader.
    """

    try:
        return _read_held_raw_member(
            job_root=job_root,
            job_id=job_id,
            requested_path=requested_path,
            target=target,
            settings=settings,
            preflight=preflight,
        )
    except HeldRawRestoreError:
        raise
    except Exception:
        raise HeldRawRestoreError("held raw evidence is unavailable") from None


def _read_held_raw_member(
    *,
    job_root: Path,
    job_id: str,
    requested_path: str,
    target: Path,
    settings: Any,
    preflight: bool,
) -> HeldRawMember | None:
    relative: str
    try:
        relative = _safe_relative(requested_path)
    except HeldRawRestoreError:
        normalized = posixpath.normpath(requested_path.replace("\\", "/"))
        if preflight or _is_held_member_path(normalized):
            raise
        return None
    if not _is_held_member_path(relative):
        if preflight:
            _refuse()
        return None
    parts = PurePosixPath(relative).parts
    evidence_relative = "/".join(parts[:4])
    evidence_dir = Path(job_root) / evidence_relative
    pointer_present = _pointer_exists(evidence_dir)
    if pointer_present:
        if preflight:
            _refuse()
        return None

    marker_path = Path(job_root) / MARKER_NAME
    try:
        marker_lstat = os.lstat(marker_path)
    except FileNotFoundError:
        _refuse()
    except OSError:
        _refuse()
    if stat.S_ISLNK(marker_lstat.st_mode) or not stat.S_ISREG(marker_lstat.st_mode):
        _refuse()

    member = "/".join(parts[4:])
    if member.split("/", 1)[0] not in _ARCHIVE_ROOTS or len(PurePosixPath(member).parts) < 2:
        _refuse()

    evidence_dir, snapshots = _pin_tree(Path(job_root), evidence_relative, member)
    try:
        target_relative = Path(target).relative_to(Path(job_root)).as_posix()
    except ValueError:
        _refuse()
    if target_relative != relative:
        _refuse()
    if Path(job_root).name != job_id:
        _refuse()
    requested_target = Path(job_root) / relative
    try:
        requested_info = os.lstat(requested_target)
    except FileNotFoundError:
        requested_info = None
    except OSError:
        _refuse()
    if requested_info is not None and (
        stat.S_ISLNK(requested_info.st_mode)
        or not stat.S_ISREG(requested_info.st_mode)
        or requested_info.st_nlink != 1
        or requested_info.st_dev != snapshots[0][1][0]
    ):
        _refuse()

    marker_device = snapshots[0][1][0]
    archive_path = evidence_dir / ARCHIVE_NAME
    manifest_path = evidence_dir / MANIFEST_NAME
    with ExitStack() as stack:
        marker_fd, _ = stack.enter_context(_pinned_regular(marker_path, marker_device))
        marker_bytes, _ = _read_pinned(
            marker_fd,
            marker_lstat.st_size,
            _MAX_MARKER_BYTES,
        )
        marker = _marker_payload(
            marker_bytes,
            job_id,
            getattr(settings, "control_plane_token", None),
        )
        if marker["evidencePath"] != evidence_relative:
            _refuse()
        _archive_pointer(marker)
        archive_fd, _ = stack.enter_context(
            _pinned_regular(archive_path, marker_device)
        )
        manifest_fd, _ = stack.enter_context(
            _pinned_regular(manifest_path, marker_device)
        )
        manifest_bytes, _ = _read_pinned(
            manifest_fd,
            marker["manifestBytes"],
            native.MAX_EVIDENCE_MANIFEST_BYTES,
        )
        if hashlib.sha256(manifest_bytes).hexdigest() != marker["manifestSha256"]:
            _refuse()
        try:
            expected_files = native._manifest_expected_files_payload(manifest_bytes)
            excluded = native._manifest_bundle_excludes_payload(manifest_bytes)
        except Exception:
            _refuse()
        if member not in expected_files or member.split("/", 1)[0] in excluded:
            _refuse()
        expected_member = expected_files[member]
        archive_sha, _ = _digest_pinned(archive_fd, marker["archiveBytes"])
        if archive_sha != marker["archiveSha256"]:
            _refuse()
        if _pointer_exists(evidence_dir):
            _refuse()
        _check_directories(snapshots)

        temporary = tempfile.TemporaryDirectory(prefix="held-raw-")
        try:
            byte_size, member_sha, _ = _extract_member(
                archive_fd,
                marker,
                manifest_bytes,
                member,
                expected_member,
                temporary,
            )
            final_archive_sha, _ = _digest_pinned(archive_fd, marker["archiveBytes"])
            final_manifest_bytes, _ = _read_pinned(
                manifest_fd,
                marker["manifestBytes"],
                native.MAX_EVIDENCE_MANIFEST_BYTES,
            )
            final_marker_bytes, _ = _read_pinned(
                marker_fd,
                marker_lstat.st_size,
                _MAX_MARKER_BYTES,
            )
            if (
                final_archive_sha != marker["archiveSha256"]
                or final_manifest_bytes != manifest_bytes
                or final_marker_bytes != marker_bytes
                or _pointer_exists(evidence_dir)
            ):
                _refuse()
            _check_directories(snapshots)
            member_path = Path(temporary.name) / "member" / Path(member)
            member_fd, member_info = _open_pinned_regular(
                member_path,
                os.stat(Path(temporary.name)).st_dev,
            )
            if member_info[6] != byte_size or member_sha != expected_member[1]:
                os.close(member_fd)
                _refuse()
        except Exception:
            temporary.cleanup()
            raise
        return HeldRawMember(
            descriptor=member_fd,
            temporary=temporary,
            byte_size=byte_size,
            sha256=member_sha,
            plan_sha256=marker["planSha256"],
        )
