"""Verify/remove one held HZ tree's byte-exact expanded archive duplicates.

The caller holds the existing native job lock throughout planning/application,
and establishes the exact DB acknowledgement, fresh generation-pinned cloud
proof and availability of archive readers. This function establishes none of
those permissions. There is no CLI, storage client, database or receipt writer.

Default: fully authenticate and return a plan without removing anything.
Apply: supply that exact plan SHA-256 and a callback returning literally True.
Verify: verify_only=True requires no expanded files and authenticates the pair.
Only regular, singly linked manifest files below openfoam/time_directories are
removed. Other local entries (including media) refuse the operation. Empty
known directories remain; shared meshes, restart state and other jobs outside
the exact evidence path are never scanned.

All content reads stream from pinned descriptors, without extracting archives.
Mutation-relevant metadata (including owner, group, links and nanosecond times)
is checked; access time is excluded because verification itself reads files.
Unlinks are not a filesystem transaction: the caller's lock must exclude
writers. Any drift/interruption raises, never reports success or resumes a
partial set; a new apply always requires the entire original expanded set.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import stat
from typing import Callable

from airfoilfoam import evidence_store as native


_spec = importlib.util.spec_from_file_location(
    "_hz_held_scope_contract", Path(__file__).with_name("backup-held-hz-evidence.py")
)
_contract = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_contract)
ARCHIVE, MANIFEST = _contract.ARCHIVE, _contract.MANIFEST
_ROOTS = {"openfoam", "time_directories"}
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
_CHUNK = 1024 * 1024


class HeldUnpackedRefused(ValueError):
    """The exact held duplicate set could not be established or authorized."""


def _require(ok, message):
    if not ok:
        raise HeldUnpackedRefused(message)


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _anchor(info):
    # Ancestors outside this job may contain other jobs. Never list them or
    # depend on their changing directory sizes, times or child counts.
    return _identity(info)[:5]


def _regular(info, device, size):
    _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
             and info.st_dev == device and info.st_size == size,
             "file is linked, special, on another device or has the wrong size")


def _digest_fd(descriptor, size, *, collect=False):
    digest, offset, chunks = hashlib.sha256(), 0, []
    while chunk := os.pread(descriptor, min(_CHUNK, size + 1 - offset), offset):
        offset += len(chunk)
        _require(offset <= size, "file grew while reading")
        digest.update(chunk)
        if collect:
            chunks.append(chunk)
    _require(offset == size, "file shortened while reading")
    return digest.hexdigest(), b"".join(chunks) if collect else None


class _Tree:
    def __init__(self, stack, job_root, scope):
        self.checks = []
        parent = os.open("/", _DIR_FLAGS)
        stack.callback(os.close, parent)
        self.checks.append((None, "/", parent, _anchor, _anchor(os.fstat(parent))))
        for index, name in enumerate(job_root.parts[1:], 1):
            parent = self._pin(stack, parent, name,
                               _identity if index == len(job_root.parts) - 1 else _anchor)
        self.device = os.fstat(parent).st_dev
        for name in scope["source"]["evidencePath"].split("/"):
            parent = self._pin(stack, parent, name, _identity, self.device)
        self.evidence = parent
        self.pair = {}
        for name, pins in ((ARCHIVE, scope["archive"]), (MANIFEST, scope["manifest"])):
            before = os.stat(name, dir_fd=parent, follow_symlinks=False)
            _regular(before, self.device, pins["byteSize"])
            descriptor = os.open(name, _FILE_FLAGS, dir_fd=parent)
            stack.callback(os.close, descriptor)
            _require(_identity(before) == _identity(os.fstat(descriptor)), "pair changed while opening")
            self.checks.append((parent, name, descriptor, _identity, _identity(before)))
            self.pair[name] = descriptor
        self.check()

    def _pin(self, stack, parent, name, key, device=None):
        before = os.stat(name, dir_fd=parent, follow_symlinks=False)
        _require(stat.S_ISDIR(before.st_mode) and (device is None or before.st_dev == device),
                 "directory is redirected, special or on another device")
        descriptor = os.open(name, _DIR_FLAGS, dir_fd=parent)
        stack.callback(os.close, descriptor)
        _require(key(before) == key(os.fstat(descriptor)), "directory changed while opening")
        self.checks.append((parent, name, descriptor, key, key(before)))
        return descriptor

    def check(self):
        for parent, name, descriptor, key, before in self.checks:
            current = os.stat(name, dir_fd=parent, follow_symlinks=False)
            _require(before == key(os.fstat(descriptor)) == key(current), "pinned tree or pair changed")

    @contextmanager
    def directory(self, relative, expected=None):
        with ExitStack() as stack:
            parent, parts = self.evidence, []
            for name in relative.split("/") if relative else ():
                parts.append(name)
                before = os.stat(name, dir_fd=parent, follow_symlinks=False)
                _require(stat.S_ISDIR(before.st_mode) and before.st_dev == self.device,
                         "expanded directory is redirected or on another device")
                if expected is not None:
                    _require(_identity(before) == expected["/".join(parts)], "expanded directory changed")
                child = os.open(name, _DIR_FLAGS, dir_fd=parent)
                stack.callback(os.close, child)
                _require(_identity(before) == _identity(os.fstat(child)), "directory changed while opening")
                parent = child
            yield parent

    def authenticate(self, scope):
        self.check()
        pins = scope["manifest"]
        sha, raw = _digest_fd(self.pair[MANIFEST], pins["byteSize"], collect=True)
        _require(sha == pins["sha256"], "manifest digest mismatch")
        count, digest = native.manifest_bundle_member_set_sha256(raw)
        _require((count, digest) == (pins["closedMemberCount"], pins["closedMemberSetSha256"]),
                 "closed manifest membership differs")
        pins = scope["archive"]
        sha, _ = _digest_fd(self.pair[ARCHIVE], pins["byteSize"])
        _require(sha == pins["sha256"], "archive digest mismatch")
        count = native._verify_archive_manifest_members(
            Path(f"/proc/self/fd/{self.pair[ARCHIVE]}"), _contract._expected_pointer(scope),
            expected_manifest=raw,
        )
        _require(count + 1 == scope["manifest"]["closedMemberCount"], "native closed member count differs")
        self.check()
        return raw


def _members(raw):
    manifest = json.loads(raw, object_pairs_hook=_contract._unique_pairs)
    excluded = native._manifest_bundle_excludes_payload(raw)
    expected, directories = {}, set()
    for row in manifest["files"]:
        relative = row["path"]
        _require(type(relative) is str and relative and "\\" not in relative and "\0" not in relative
                 and not relative.startswith("/")
                 and all(part not in {"", ".", ".."} for part in relative.split("/")),
                 "noncanonical manifest path")
        if relative.split("/", 1)[0] not in _ROOTS:
            continue
        _require("/" in relative and relative.split("/", 1)[0] not in excluded,
                 "expanded member is not bundled")
        _require(type(row["byteSize"]) is int and row["byteSize"] >= 0,
                 "invalid expanded member size")
        _contract._digest(row["sha256"])
        _require(relative not in expected, "duplicate expanded manifest member")
        expected[relative] = (row["byteSize"], row["sha256"])
        directories.update(str(parent) for parent in PurePosixPath(relative).parents if str(parent) != ".")
    _require(not (set(expected) & directories), "file/directory manifest collision")
    return expected, directories


def _inventory(tree, members, allowed_directories, *, hash_files=False):
    """Inventory only this evidence tree; never follow an unexpected entry."""
    files, directories, pending = {}, {}, [""]
    while pending:
        relative = pending.pop()
        with tree.directory(relative) as directory:
            before = _identity(os.fstat(directory))
            # Stop on the first unexpected name without loading an unbounded
            # directory listing. The authenticated manifest bounds inventory.
            with os.scandir(directory) as entries:
                for entry in entries:
                    name = entry.name
                    path = f"{relative}/{name}" if relative else name
                    if not relative and name in {ARCHIVE, MANIFEST}:
                        continue
                    _require(path in members or path in allowed_directories, "unexpected evidence entry")
                    info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                    if path in allowed_directories:
                        _require(stat.S_ISDIR(info.st_mode) and info.st_dev == tree.device,
                                 "expanded directory is redirected or on another device")
                        pending.append(path)
                        directories[path] = _identity(info)
                        continue
                    size, sha = members[path]
                    _regular(info, tree.device, size)
                    if hash_files:
                        descriptor = os.open(name, _FILE_FLAGS, dir_fd=directory)
                        try:
                            _require(_identity(info) == _identity(os.fstat(descriptor)), "member changed while opening")
                            actual, _ = _digest_fd(descriptor, size)
                            _require(actual == sha, "expanded member digest mismatch")
                            _require(_identity(info) == _identity(os.fstat(descriptor))
                                     == _identity(os.stat(name, dir_fd=directory, follow_symlinks=False)),
                                     "expanded member changed while reading")
                        finally:
                            os.close(descriptor)
                    files[path] = _identity(info)
            _require(before == _identity(os.fstat(directory)), "inventory directory changed")
            if relative:
                _require(directories[relative] == before, "inventory directory changed")
    _require(set(files) == set(members), "expanded member set is incomplete")
    tree.check()
    return files, directories


def _recheck(tree, members, directories, files):
    actual_files, actual_directories = _inventory(tree, members, set(directories))
    _require(actual_files == files and actual_directories == directories,
             "expanded metadata or links changed")


def _plan_digest(document):
    # Match the scope contract's canonical JSON without retaining another
    # full serialized inventory or creating an extraction/staging directory.
    digest = hashlib.sha256()
    encoder = json.JSONEncoder(sort_keys=True, separators=(",", ":"), allow_nan=False)
    for chunk in encoder.iterencode(document):
        digest.update(chunk.encode("utf-8"))
    digest.update(b"\n")
    return digest.hexdigest()


def held_unpacked(
    job_root: Path, scope_bytes: bytes, *, scope_sha256: str,
    expected_instance_id: str, expected_solver_id: str, expected_engine_job_id: str,
    expected_plan: str | None = None, verify_only: bool = False,
    authorize: Callable[[dict], object] | None = None,
) -> dict:
    """Return six camelCase fields; refusal raises instead of returning success.

    state is planned, removed or verified. planSha256 hashes the exact canonical
    JSON (sorted keys, compact separators, trailing LF) passed to authorize.
    duplicateBytes/duplicateCount describe this invocation's expanded set;
    removedBytes is zero unless every unlink and final verification succeeds.
    """
    _require(type(scope_bytes) is bytes and type(verify_only) is bool, "invalid input types")
    scope = _contract.validate_scope(scope_bytes, scope_sha256, expected_instance_id,
                                     expected_solver_id, expected_engine_job_id)
    job_root = Path(job_root)
    _require(job_root.is_absolute() and job_root.anchor == "/" and ".." not in job_root.parts
             and job_root.name == expected_engine_job_id, "expected one absolute engine job root")
    _require(not verify_only or (expected_plan is None and authorize is None), "ambiguous verification mode")
    if expected_plan is not None:
        _contract._digest(expected_plan)
    with ExitStack() as stack:
        tree = _Tree(stack, job_root, scope)
        raw = tree.authenticate(scope)
        members, allowed_directories = _members(raw)
        if verify_only:
            members = {}
        files, directories = _inventory(tree, members, allowed_directories, hash_files=True)
        _recheck(tree, members, directories, files)
        plan = {
            "schemaVersion": 1, "purpose": "held-hz-unpacked-duplicates",
            "jobRoot": str(job_root), "scopeSha256": scope_sha256, "source": dict(scope["source"]),
            "archive": dict(scope["archive"]), "manifest": dict(scope["manifest"]),
            "pinnedEntries": [{"name": name, "identity": list(before)}
                              for _, name, _, _, before in tree.checks],
            "directories": [{"path": path, "identity": list(identity)}
                            for path, identity in sorted(directories.items())],
            "files": [{"path": path, "byteSize": members[path][0], "sha256": members[path][1],
                       "identity": list(identity)} for path, identity in sorted(files.items())],
        }
        digest = _plan_digest(plan)
        result = {"planSha256": digest, "removedBytes": 0,
                  "duplicateBytes": sum(size for size, _ in members.values()), "duplicateCount": len(files),
                  "scopeSha256": scope_sha256, "state": "verified" if verify_only else "planned"}
        if expected_plan is None:
            return result
        _require(expected_plan == digest, "plan digest mismatch")
        _require(callable(authorize), "explicit authorization callback required")
        _require(authorize(plan) is True, "authorization refused")
        _require(_plan_digest(plan) == digest, "authorization changed plan document")
        _recheck(tree, members, directories, files)
        for path in sorted(files):
            # Recheck the ENTIRE surviving set and pair before EVERY unlink,
            # including links and late changes outside the next file's parent.
            _recheck(tree, members, directories, files)
            parent, name = path.rsplit("/", 1)
            with tree.directory(parent, directories) as directory:
                descriptor = os.open(name, _FILE_FLAGS, dir_fd=directory)
                try:
                    _require(files[path] == _identity(os.fstat(descriptor))
                             == _identity(os.stat(name, dir_fd=directory, follow_symlinks=False)),
                             "member changed before unlink")
                    tree.check()
                    os.unlink(name, dir_fd=directory)
                    _require(os.fstat(descriptor).st_nlink == 0, "removed member acquired another link")
                    after = _identity(os.fstat(directory))
                    _require(after[:6] == directories[parent][:6], "parent identity changed during unlink")
                    directories[parent] = after
                finally:
                    os.close(descriptor)
            del files[path]
            del members[path]
        _recheck(tree, members, directories, files)
        _require(tree.authenticate(scope) == raw, "surviving sidecar changed")
        _recheck(tree, members, directories, files)
        result.update(state="removed", removedBytes=result["duplicateBytes"])
        return result
