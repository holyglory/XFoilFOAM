"""Separately commanded release of authenticated duplicate MPI working fields.

``prepare_processor_file_release`` is read-only and grants no cleanup authority.
The operator sweeper must persist its EXACT returned intent, independently grant
that intent cleanup authority and prove the installed original-file/maintenance
readers before calling ``release_processor_files``. Registration is insufficient.

Each invocation uses a fresh generation-pinned transfer. Keep
``restored_processor_frame`` leased throughout the call; a saved probe result
after scratch teardown is not a byte source. The caller owns
the database transaction/authority and the ORIGINAL .execute.lock followed by
.publication.lock, exclusive and nonblocking. All native writers must respect
that exclusion: POSIX unlink has no compare-inode variant. The callback must
positively recheck those locks, registered ownership, acknowledged stops,
continuation/checkpoint exclusions, ordinary/scientific custody, reader proof
and the durable intent. It receives the exact initially missing paths on replay;
only an intent-owned absence is permissible. BeforeRemove must durably establish
ownership of the pending unlink, including a crash before AfterRemove.

Only manifest-listed regular leaves are unlinked, relative to pinned parents.
No directories, receipts, results, configuration or registration are written.
Directory fsync makes each removal durable. An interruption returns no success;
the unchanged durable intent can revalidate a missing prefix. Restored/replaced
inodes require a new plan. Measured allocated bytes describe unlinked inodes,
not filesystem-wide net recovery or a permission for any further cleanup.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path, PurePosixPath
import stat
from typing import Callable

from . import processor_file_inventory as inventory
from . import processor_file_recovery as recovery
from . import processor_file_restore as custody
from .processor_file_probe import RestoredProcessorFrame, parse_pins, _compact


PURPOSE = "closed-hz-processor-file-release"
# The unchanged 64 MiB manifest cap plus exact stat/listing/allocation witnesses.
# This bounds auxiliary metadata without reducing the 50,000-file case limit.
MAX_INTENT_BYTES = 4 * custody.MAX_MANIFEST_BYTES
_INTENT_KEYS = ("version purpose jobRoot pinsJson proof manifest inventorySha256 "
                "authoritySha256 readerSha256 ancestors local allocation")
_FIXED_DIRECTORY = (0, 1, 5, 6, 7, 8)


@dataclass(frozen=True)
class ProcessorReleaseCheck:
    """Immutable request to the operator's authority/intent/lock verifier.

    ``phase`` is preflight, beforeRemove, afterRemove, or complete. ``path`` is
    set only for a removal. ``missing_paths`` is the initial replay inventory,
    never a caller assertion or an authorization supplied by registration.
    Return exactly True; truthy objects, unavailable authority and drift refuse.
    """

    intent_sha256: str
    authority_sha256: str
    reader_sha256: str
    phase: str
    path: str | None
    missing_paths: tuple[str, ...]


def processor_release_intent_bytes(intent: dict) -> bytes:
    """Serialize the exact prepared value for immutable persistence and apply."""
    raw = inventory._canonical(intent)
    custody.require(len(raw) <= MAX_INTENT_BYTES, "processor release intent exceeds bound")
    return raw


def processor_release_intent_sha256(intent: bytes) -> str:
    """Digest the exact immutable intent bytes persisted by the separate sweeper."""
    custody.require(type(intent) is bytes and 0 < len(intent) <= MAX_INTENT_BYTES,
                    "processor release intent requires bounded immutable bytes")
    raw = intent
    return hashlib.sha256(raw).hexdigest()


def _pins(raw, manifest, proof):
    # Preserve the exact compact request text across canonical JSON/JSONB
    # persistence: requestSha256 authenticates its original field order too.
    parsed = parse_pins(raw)
    custody.require(parsed["source"] == manifest["source"]
                    and parsed["scopeSha256"] == proof["scopeSha256"]
                    and parsed["receiptSha256"] == proof["receiptSha256"]
                    and hashlib.sha256(raw.encode("utf-8")).hexdigest() == proof["requestSha256"],
                    "processor release pins differ from the authenticated frame")
    return parsed


class _ReleaseTree(recovery._RecoveryTree):
    def released(self, parent, descriptor, name):
        before, after = self.states[parent], custody._identity(os.fstat(descriptor))
        custody.require(all(before[index] == after[index] for index in _FIXED_DIRECTORY),
                        "processor release parent identity changed")
        expected = [entry for entry in self.names[parent] if entry != name]
        custody.require(len(expected) + 1 == len(self.names[parent]),
                        "processor release leaf was not present")
        with os.scandir(descriptor) as entries:
            actual = []
            for entry in entries:
                actual.append(entry.name)
                custody.require(len(actual) <= custody.MAX_FILES + 32,
                                "processor release directory exceeds bound")
        custody.require(sorted(actual) == expected
                        and custody._identity(os.fstat(descriptor)) == after,
                        "processor release directory changed unexpectedly")
        relative = parent + "/" + name
        identity = self.states.pop(relative)
        self.inodes.pop(tuple(identity[:2]))
        self.states[parent], self.names[parent] = after, expected

    def protected(self):
        # These include the closed native records, original locks, latest U/p,
        # time zero, mesh/configuration and reconstructed-state witnesses.
        for relative in sorted(self.witnesses):
            if stat.S_ISDIR(self.states[relative][5]):
                with self.directory(relative):
                    pass
            else:
                with self.file(relative):
                    pass


@contextmanager
def _inspection(job_root, frame):
    manifest, proof, manifest_raw, proof_raw = inventory._frame(frame)
    inventory._absolute(job_root)
    custody.require(job_root.parent.name == "jobs" and job_root.name == manifest["source"]["engineJobId"],
                    "processor release root is not the exact engine job under jobs")
    restored, data_root = frame.directory, job_root.parent.parent
    custody.require(not restored.is_relative_to(data_root) and not data_root.is_relative_to(restored),
                    "processor release requires independent scratch")

    def frame_unchanged(*, full):
        custody.require(frame.directory == restored and inventory._canonical(frame.proof) == proof_raw,
                        "processor release frame changed")
        # The inspected manifest is already a private parsed copy. Rehashing
        # all 50,000 rows per leaf would be quadratic. Its authenticated proof
        # is small and remains pinned at every boundary; check the caller's
        # complete mapping at full preflight/final checkpoints as well.
        if full:
            custody.require(inventory._canonical(frame.manifest) == manifest_raw,
                            "processor release frame changed")

    try:
        with inventory._root(job_root) as (local_fd, local_path_check, ancestors), \
                inventory._root(restored) as (remote_fd, remote_path_check, _):
            local = _ReleaseTree(local_fd, manifest["files"])
            remote = inventory._Tree(remote_fd, scratch=True)
            root = os.fstat(remote_fd)
            custody.require(root.st_uid == os.geteuid() and stat.S_IMODE(root.st_mode) == 0o700,
                            "processor release restore is not private scratch")
            inventory._restored_tree(remote, manifest_raw, manifest)
            inventory._local_tree(local, manifest)
            missing = tuple(row["path"] for row in local.missing(manifest["files"]))
            absent, allocation = set(missing), []
            # Authenticate every source and every surviving original BEFORE
            # the first unlink, even if the damaged member is the last one.
            for row in manifest["files"]:
                remote.read(row["path"], row["byteSize"], row["sha256"])
                if row["path"] not in absent:
                    local.read(row["path"], row["byteSize"], row["sha256"], original=row)
                    with local.file(row["path"]) as (_, info):
                        allocation.append([row["path"], info.st_blocks * 512])
            custody.require(not local.inodes.keys() & remote.inodes.keys(),
                            "processor release scratch aliases the native inventory")
            inventory_sha = hashlib.sha256(inventory._canonical({
                "version": 1, "jobRoot": str(job_root), "ancestors": ancestors,
                "scopeSha256": proof["scopeSha256"], "receiptSha256": proof["receiptSha256"],
                "manifest": manifest, "local": local.snapshot(),
            })).hexdigest()
            recovery._closed_bindings(local, manifest["source"])

            def recheck(*, full=True):
                if full:
                    remote.recheck()
                    local.recheck()
                else:
                    local.protected()
                local_path_check()
                remote_path_check()
                frame_unchanged(full=full)

            recheck()
            yield manifest, proof, local, remote, ancestors, missing, allocation, inventory_sha, recheck
            recheck()
    except OSError as exc:
        raise custody.CustodyRefused("processor release path or durable removal unavailable or changed") from exc


def prepare_processor_file_release(job_root: Path, frame: RestoredProcessorFrame, *, pins: dict,
                                   authority_sha256: str, reader_sha256: str) -> dict:
    """Read-only qualification; persist the returned value before separate apply.

    authority_sha256 pins the operator's registered-owner/ordinary/scientific
    authority. reader_sha256 pins independently verified deployed download AND
    maintenance-read evidence. Neither opaque digest is itself an authorization.
    Both archive/proof generations are bound through pins and requestSha256.
    """
    custody._sha(authority_sha256)
    custody._sha(reader_sha256)
    with _inspection(job_root, frame) as inspection:
        manifest, proof, local, _, ancestors, missing, allocation, inventory_sha, recheck = inspection
        pins_raw = _compact(pins).decode("utf-8")
        _pins(pins_raw, manifest, proof)
        custody.require(not missing, "new processor release intent requires every original")
        intent = {
            "version": 1, "purpose": PURPOSE, "jobRoot": str(job_root), "pinsJson": pins_raw,
            "proof": proof, "manifest": manifest, "inventorySha256": inventory_sha,
            "authoritySha256": authority_sha256, "readerSha256": reader_sha256,
            "ancestors": ancestors, "local": local.snapshot(), "allocation": allocation,
        }
        # Return detached JSON values, not mutable aliases into a leased frame.
        intent = custody._json(inventory._canonical(intent), MAX_INTENT_BYTES)
        recheck()
    return intent


def _intent(intent, digest, job_root, manifest, proof):
    custody._sha(digest)
    custody.require(processor_release_intent_sha256(intent) == digest, "processor release intent digest differs")
    value = custody._json(intent, MAX_INTENT_BYTES)
    custody._keys(value, _INTENT_KEYS)
    custody.require(type(value["version"]) is int and value["version"] == 1 and value["purpose"] == PURPOSE
                    and value["jobRoot"] == str(job_root)
                    and inventory._canonical(value["manifest"]) == inventory._canonical(manifest)
                    and inventory._canonical(value["proof"]) == inventory._canonical(proof),
                    "processor release intent scope differs")
    for key in ("inventorySha256", "authoritySha256", "readerSha256"):
        custody._sha(value[key])
    _pins(value["pinsJson"], manifest, proof)
    custody._keys(value["local"], "entries directories preservedWitnesses")
    custody.require(all(type(value["local"][key]) is list for key in value["local"])
                    and type(value["allocation"]) is list
                    and len(value["allocation"]) == len(manifest["files"]), "invalid processor release inventory")
    for allocation, row in zip(value["allocation"], manifest["files"]):
        custody.require(type(allocation) is list and len(allocation) == 2 and allocation[0] == row["path"]
                        and type(allocation[1]) is int and allocation[1] >= 0,
                        "invalid processor release allocation")
    return value


def _same_inventory(local, intent, ancestors, missing, allocation):
    """Only intent-owned covered absence and its parent timestamps may differ."""
    custody.require(inventory._canonical(ancestors) == inventory._canonical(intent["ancestors"]),
                    "processor release absolute ancestors differ")
    expected = intent["local"]
    actual = custody._json(inventory._canonical(local.snapshot()), MAX_INTENT_BYTES)
    absent = set(missing)
    parents = {str(PurePosixPath(path).parent) for path in missing}
    # Validate structure before converting untrusted stored pairs to mappings.
    for key, width in (("entries", 9), ("directories", None)):
        previous = None
        for pair in expected[key]:
            custody.require(type(pair) is list and len(pair) == 2 and type(pair[0]) is str
                            and (previous is None or previous < pair[0]) and type(pair[1]) is list,
                            "invalid processor release snapshot")
            previous = pair[0]
            if width is not None:
                custody.require(len(pair[1]) == width and all(type(n) is int for n in pair[1]),
                                "invalid processor release identity")
            else:
                custody.require(all(type(name) is str for name in pair[1])
                                and pair[1] == sorted(set(pair[1])), "invalid processor release listing")
    entries = dict(expected["entries"])
    custody.require(absent <= entries.keys(), "processor release absence outside intent")
    for path, identity in actual["entries"]:
        if path in parents:
            original = entries.get(path)
            custody.require(original is not None and stat.S_ISDIR(original[5])
                            and all(identity[i] == original[i] for i in _FIXED_DIRECTORY),
                            "processor release directory binding differs")
            identity[:] = original
    remaining = {
        "entries": [pair for pair in expected["entries"] if pair[0] not in absent],
        "directories": [[parent, [name for name in names if parent + "/" + name not in absent]]
                        for parent, names in expected["directories"]],
        "preservedWitnesses": expected["preservedWitnesses"],
    }
    custody.require(inventory._canonical(actual) == inventory._canonical(remaining),
                    "processor release inventory, closed bindings or latest state differs")
    custody.require(allocation == [pair for pair in intent["allocation"] if pair[0] not in absent],
                    "processor release allocated bytes differ")


def release_processor_files(job_root: Path, frame: RestoredProcessorFrame, *, intent: bytes,
                            intent_sha256: str, authorize: Callable[[ProcessorReleaseCheck], bool],
                            apply: bool) -> dict:
    """Revalidate one exact durable intent; optionally unlink only covered leaves.

    ``intent`` is the immutable canonical bytes returned by
    ``processor_release_intent_bytes`` and durably persisted by the caller.
    They are authenticated once; neither callbacks nor caller-owned mappings
    can mutate the parsed private plan. No default apply or default authority.
    The caller must independently verify
    the separate intent and cleanup grant, never derive them from registration.
    Before each unlink and after it, authorization and preserved native state
    are rechecked. Replay authenticates the complete source and every survivor;
    newly restored files cannot be removed using their old inode identities.
    """
    custody.require(type(apply) is bool and callable(authorize), "explicit processor release apply and authority required")
    manifest, proof, _, _ = inventory._frame(frame)
    value = _intent(intent, intent_sha256, job_root, manifest, proof)

    def authorized(phase, path=None, missing=()):
        check = ProcessorReleaseCheck(intent_sha256, value["authoritySha256"], value["readerSha256"],
                                      phase, path, missing)
        try:
            accepted = authorize(check)
        except Exception as exc:
            raise custody.CustodyRefused("processor release authority or intent ownership unavailable") from exc
        custody.require(accepted is True, "processor release authority or intent ownership unavailable")

    removed_count = removed_bytes = removed_allocation = 0
    with _inspection(job_root, frame) as inspection:
        manifest, proof, local, remote, ancestors, missing, allocation, current_sha, recheck = inspection
        _same_inventory(local, value, ancestors, missing, allocation)
        if not missing:
            custody.require(current_sha == value["inventorySha256"], "processor release full inventory digest differs")
        authorized("preflight", missing=missing)
        recheck()
        if apply:
            absent, allocations = set(missing), dict(value["allocation"])
            for row in manifest["files"]:
                if row["path"] in absent:
                    continue
                authorized("beforeRemove", row["path"], missing)
                recheck(full=False)
                # Rehash the target after the authority callback, then pin its
                # named parent and inode again at the actual unlink boundary.
                remote.read(row["path"], row["byteSize"], row["sha256"])
                local.read(row["path"], row["byteSize"], row["sha256"], original=row)
                if removed_count == 0:
                    recheck()
                path = PurePosixPath(row["path"])
                parent = str(path.parent)
                with local.directory(parent) as directory:
                    descriptor = os.open(path.name, custody._FILE_FLAGS, dir_fd=directory)
                    try:
                        info = os.fstat(descriptor)
                        custody.require(custody._identity(info) == local.states[row["path"]]
                                        and stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                                        and not os.listxattr(descriptor)
                                        and info.st_blocks * 512 == allocations[row["path"]]
                                        and custody._identity(os.stat(path.name, dir_fd=directory, follow_symlinks=False))
                                        == custody._identity(info), "processor release target changed before removal")
                        os.unlink(path.name, dir_fd=directory)
                        after = os.fstat(descriptor)
                        custody.require(after.st_nlink == 0 and after.st_dev == info.st_dev and after.st_ino == info.st_ino
                                        and after.st_size == info.st_size and after.st_mtime_ns == info.st_mtime_ns
                                        and after.st_mode == info.st_mode and after.st_uid == info.st_uid
                                        and after.st_gid == info.st_gid, "processor release inode changed during removal")
                        os.fsync(directory)
                        local.released(parent, directory, path.name)
                    finally:
                        os.close(descriptor)
                removed_count += 1
                removed_bytes += row["byteSize"]
                removed_allocation += allocations[row["path"]]
                authorized("afterRemove", row["path"], missing)
                recheck(full=False)
            # Flush all covered parents even on a replay after unlink/fsync
            # interruption; a durable intent is retained by the caller.
            for parent in sorted(local.covered):
                with local.directory(parent) as descriptor:
                    os.fsync(descriptor)
        recheck()
        authorized("complete", missing=missing)
        recheck()
    return {
        "version": 1, "verified": True, "applied": apply, "intentSha256": intent_sha256,
        "casePath": manifest["source"]["casePath"], "scopeSha256": proof["scopeSha256"],
        "receiptSha256": proof["receiptSha256"], "fileCount": len(manifest["files"]),
        "byteSize": sum(row["byteSize"] for row in manifest["files"]),
        "missingCount": len(missing), "removedCount": removed_count, "removedBytes": removed_bytes,
        "removedAllocatedBytes": removed_allocation, "latestTime": manifest["latestTime"],
        "rankCount": manifest["rankCount"], "authorizesCleanup": False,
    }
