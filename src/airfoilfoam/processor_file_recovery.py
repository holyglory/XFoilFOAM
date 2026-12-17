"""Add missing closed-job processor members from a still-leased native restore.

The caller holds both existing nonblocking job locks and verifies exact database
custody, registration and ordinary/scientific authorization before and after this
call. A frame is a byte source, never that authorization. No directories, binding
records or cleanup receipts are created here. All original directory scaffolding
must survive; only manifest-covered missing regular files can be added.

Linux O_TMPFILE and procfs provide atomic no-replace publication without named
partial files or an unlink/replacement path. Unsupported filesystems refuse the
write. An interruption may leave a fully verified prefix of restored members;
replay authenticates every present member again before adding anything else.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import signal
import sys

from . import processor_file_inventory as inventory
from . import processor_file_restore as custody
from .processor_file_probe import (
    RestoredProcessorFrame, DEADLINE_SECONDS, INTERRUPT_SIGNALS,
    _exact, _resource_guard, parse_pins, restored_processor_frame,
)


_INTENT = "closed_progressive_duplicate_files.intent.json"
_COMPLETE = "closed_progressive_duplicate_files.complete.json"


class _RecoveryTree(inventory._Tree):
    """Use the unchanged inventory shape verifier with absent covered leaves.

    Only covered file basenames are supplied virtually. Missing directories and
    all unexpected real entries still fail the original exact shape check.
    ``names`` and ``states`` always describe the actual, inspected local tree.
    """

    def __init__(self, descriptor, rows):
        super().__init__(descriptor)
        self.covered = {}
        self.field_entries = {}
        for row in rows:
            path = PurePosixPath(row["path"])
            self.covered.setdefault(str(path.parent), set()).add(path.name)
            # Within an old processor time, even an empty undeclared field
            # directory is unexpected. Never infer it from an allowed label.
            for index in range(5, len(path.parts)):
                parent = "/".join(path.parts[:index])
                self.field_entries.setdefault(parent, set()).add(path.parts[index])

    def listing(self, relative):
        actual = super().listing(relative)
        if relative in self.field_entries:
            expected = self.field_entries[relative]
            directories = expected - self.covered.get(relative, set())
            custody.require(set(actual) <= expected and directories <= set(actual),
                            "processor recovery field directory shape differs")
        return sorted(set(actual) | self.covered.get(relative, set()))

    def missing(self, rows):
        return [row for row in rows
                if PurePosixPath(row["path"]).name not in self.names[str(PurePosixPath(row["path"]).parent)]]

    def published(self, parent, descriptor, name):
        # A regular-file addition changes only its immediate directory's size
        # and timestamps. Never adopt different ownership, permissions, links,
        # inode or any other directory-entry change as our own write.
        before, after = self.states[parent], custody._identity(os.fstat(descriptor))
        fixed = (0, 1, 5, 6, 7, 8)
        custody.require(all(before[index] == after[index] for index in fixed),
                        "processor recovery parent identity changed")
        expected = sorted([*self.names[parent], name])
        custody.require(len(expected) == len(set(expected)), "processor recovery target already existed")
        with os.scandir(descriptor) as entries:
            names = []
            for entry in entries:
                names.append(entry.name)
                custody.require(len(names) <= custody.MAX_FILES + 32, "processor recovery directory exceeds bound")
        custody.require(sorted(names) == expected, "processor recovery directory changed unexpectedly")
        custody.require(custody._identity(os.fstat(descriptor)) == after,
                        "processor recovery directory changed while publishing")
        self.states[parent], self.names[parent] = after, expected


def _record(tree, name, limit):
    def pairs(items):
        result = {}
        for key, value in items:
            custody.require(key not in result, "duplicate closed-job binding field")
            result[key] = value
        return result

    def constant(_):
        raise custody.CustodyRefused("invalid closed-job binding constant")

    with tree.file(name) as (descriptor, info):
        custody.require(0 < info.st_size <= limit, "closed-job binding exceeds bound")
        blocks, size = [], 0
        while block := os.read(descriptor, min(custody.CHUNK, info.st_size + 1 - size)):
            blocks.append(block)
            size += len(block)
            custody.require(size <= info.st_size, "closed-job binding grew")
        custody.require(size == info.st_size, "closed-job binding is truncated")
        try:
            value = json.loads(b"".join(blocks).decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant)
        except (ValueError, UnicodeError, RecursionError, OverflowError) as exc:
            raise custody.CustodyRefused("invalid closed-job binding") from exc
    custody.require(type(value) is dict, "invalid closed-job binding object")
    return value


def _closed_bindings(tree, source):
    # Pin every top-level original, including the lock files and any existing
    # ordinary binding/receipt. Preserve scaffolding shallowly, as inventory
    # does; do not reinterpret historical CPU counts as active execution.
    names = tree.listing("")
    custody.require({".execute.lock", ".publication.lock"} <= set(names),
                    "processor recovery requires both existing native lock bindings")
    for name in names:
        tree.preserve(name)
    request = _record(tree, "request.json", 2 * 1024**2)
    status = _record(tree, "status.json", 1024**2)
    runtime = _record(tree, "runtime.json", 1024**2)
    state, job = status.get("state"), source["engineJobId"]
    custody.require(request.get("execution_id") == job
                    and status.get("job_id") == runtime.get("job_id") == job
                    and type(state) is str and state in {"completed", "failed", "cancelled"}
                    and status.get("phase") == runtime.get("phase") == state
                    and type(runtime.get("process_count")) is int and runtime["process_count"] == 0
                    and runtime.get("processes", []) == [] and status.get("active_pids", []) == [],
                    "processor recovery requires the exact closed native job")
    records = [status, runtime]
    if "result.json" in names:
        result = _record(tree, "result.json", 128 * 1024**2)
        custody.require(result.get("job_id") == job and result.get("state") == state,
                        "closed-job result binding differs")
        records.append(result)
    custody.require(not any(record.get(key) for record in records
                            for key in ("active", "partial", "stale", "is_partial")),
                    "closed-job binding reports unfinished work")
    intent = _record(tree, _INTENT, 32 * 1024**2)
    complete = _record(tree, _COMPLETE, 65536)
    custody.require(set(intent) == {"job_id", "plan", "files", "allocationBaseline"}
                    and set(complete) == {"job_id", "plan", "files", "bytes"}
                    and intent.get("job_id") == complete.get("job_id") == job
                    and intent.get("plan") == complete.get("plan") == source["planSha256"]
                    and type(intent.get("files")) is list and intent["files"]
                    and type(complete.get("files")) is int and complete["files"] == len(intent["files"])
                    and type(complete.get("bytes")) is int and complete["bytes"] >= 0,
                    "closed ordinary plan binding differs")
    total, previous, owns_case = 0, "", False
    for row in intent["files"]:
        custody.require(type(row) is list and len(row) == 3, "invalid closed ordinary plan member")
        name, digest, size = row
        custody.require(type(name) is str and previous < name and "\\" not in name
                        and all(part not in {"", ".", ".."} for part in name.split("/"))
                        and not any(ord(c) < 32 or ord(c) == 127 for c in name)
                        and name.startswith("cases/") and len(name.split("/")) >= 4
                        and not any(part.startswith("processor") for part in name.split("/"))
                        and type(digest) is str and custody.SHA.fullmatch(digest)
                        and type(size) is int and size >= 0, "invalid closed ordinary plan member")
        previous, total = name, total + size
        owns_case |= name.startswith(source["casePath"] + "/")
    custody.require(owns_case and total == complete["bytes"], "closed ordinary plan case or size differs")


def _digest(descriptor, row):
    sha, count = hashlib.sha256(), 0
    while block := os.read(descriptor, min(custody.CHUNK, row["byteSize"] + 1 - count)):
        count += len(block)
        custody.require(count <= row["byteSize"], "processor recovery member grew")
        sha.update(block)
    custody.require(count == row["byteSize"] and sha.hexdigest() == row["sha256"],
                    "processor recovery member bytes differ")


@contextmanager
def _staged_member(remote, row, parent):
    custody.require(hasattr(os, "O_TMPFILE"), "atomic processor recovery is unavailable")
    descriptor = os.open(".", os.O_TMPFILE | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NOATIME,
                         0o600, dir_fd=parent)
    try:
        with remote.file(row["path"]) as (source, info):
            custody.require(info.st_size == row["byteSize"], "processor recovery source size differs")
            sha, count = hashlib.sha256(), 0
            while block := os.read(source, min(custody.CHUNK, row["byteSize"] + 1 - count)):
                count += len(block)
                custody.require(count <= row["byteSize"], "processor recovery source grew")
                sha.update(block)
                custody.require(os.write(descriptor, block) == len(block), "short processor recovery write")
            custody.require(count == row["byteSize"] and sha.hexdigest() == row["sha256"],
                            "processor recovery source bytes differ")
        info = os.fstat(descriptor)
        if (info.st_uid, info.st_gid) != (row["uid"], row["gid"]):
            os.fchown(descriptor, row["uid"], row["gid"])
        os.fchmod(descriptor, row["mode"])
        os.utime(descriptor, ns=(row["mtimeNs"], row["mtimeNs"]))
        info = os.fstat(descriptor)
        custody.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 0
                        and info.st_dev == os.fstat(parent).st_dev and info.st_size == row["byteSize"]
                        and (stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid, info.st_mtime_ns)
                        == (row["mode"], row["uid"], row["gid"], row["mtimeNs"])
                        and not os.listxattr(descriptor), "staged processor recovery metadata differs")
        os.fsync(descriptor)
        os.lseek(descriptor, 0, os.SEEK_SET)
        _digest(descriptor, row)
        custody.require(custody._identity(os.fstat(descriptor)) == custody._identity(info),
                        "staged processor recovery member changed")
        yield descriptor
    finally:
        os.close(descriptor)


def restore_processor_files(job_root: Path, frame: RestoredProcessorFrame, *, apply: bool) -> dict:
    """Verify availability, optionally replay exact missing files without replacement.

    ``missingCount``/``missingBytes`` describe the initial inventory;
    ``restoredCount``/``restoredBytes`` describe additions in this invocation.
    Dry runs read only, including for a completely absent covered file set.
    Success requires stable bindings and preserved/latest witnesses throughout.
    This function never acquires locks, authorizes cleanup or publishes results.
    """
    custody.require(type(apply) is bool, "processor recovery apply must be a boolean")
    manifest, proof, manifest_raw, proof_raw = inventory._frame(frame)
    inventory._absolute(job_root)
    custody.require(job_root.parent.name == "jobs" and job_root.name == manifest["source"]["engineJobId"],
                    "processor recovery root is not the exact engine job under jobs")
    restored, data_root = frame.directory, job_root.parent.parent
    custody.require(not restored.is_relative_to(data_root) and not data_root.is_relative_to(restored),
                    "processor recovery requires independent scratch")

    def frame_unchanged():
        custody.require(frame.directory == restored and inventory._canonical(frame.manifest) == manifest_raw
                        and inventory._canonical(frame.proof) == proof_raw, "processor recovery frame changed")

    rows = manifest["files"]
    try:
        with inventory._root(job_root) as (local_fd, local_path_check, _), \
                inventory._root(restored) as (remote_fd, remote_path_check, _):
            local, remote = _RecoveryTree(local_fd, rows), inventory._Tree(remote_fd, scratch=True)
            root = os.fstat(remote_fd)
            custody.require(root.st_uid == os.geteuid() and stat.S_IMODE(root.st_mode) == 0o700,
                            "processor recovery restore is not private scratch")
            inventory._restored_tree(remote, manifest_raw, manifest)
            _closed_bindings(local, manifest["source"])
            inventory._local_tree(local, manifest)
            missing = local.missing(rows)
            missing_names = {row["path"] for row in missing}
            # Authenticate the ENTIRE source and every already-present original
            # before creating even an anonymous destination inode.
            for row in rows:
                remote.read(row["path"], row["byteSize"], row["sha256"])
                if row["path"] not in missing_names:
                    local.read(row["path"], row["byteSize"], row["sha256"], original=row)
            custody.require(not local.inodes.keys() & remote.inodes.keys(),
                            "processor recovery scratch aliases the native inventory")
            remote.recheck()
            local.recheck()
            local_path_check()
            remote_path_check()
            frame_unchanged()
            if apply:
                for row in missing:
                    path = PurePosixPath(row["path"])
                    parent = str(path.parent)
                    with local.directory(parent) as directory:
                        with _staged_member(remote, row, directory) as descriptor:
                            local_path_check()
                            remote_path_check()
                            frame_unchanged()
                            # Reopen the named parent chains after copying too;
                            # an open descriptor alone survives directory moves.
                            with local.directory(parent), remote.directory(parent):
                                pass
                            custody.require(custody._identity(os.fstat(directory)) == local.states[parent],
                                            "processor recovery parent changed before publication")
                            # linkat via procfs follows only our own open anonymous
                            # inode. The destination is relative to the pinned
                            # existing parent and link never replaces an entry.
                            os.link(f"/proc/self/fd/{descriptor}", path.name,
                                    dst_dir_fd=directory, follow_symlinks=True)
                            custody.require(custody._identity(os.stat(path.name, dir_fd=directory, follow_symlinks=False))
                                            == custody._identity(os.fstat(descriptor))
                                            and os.fstat(descriptor).st_nlink == 1,
                                            "published processor recovery member changed")
                            os.fsync(directory)
                            local.published(parent, directory, path.name)
                # Flush validated existing files too: a replay may follow a
                # previous interruption immediately after a successful link.
                for row in rows:
                    local.read(row["path"], row["byteSize"], row["sha256"], original=row)
                    with local.file(row["path"]) as (descriptor, _):
                        os.fsync(descriptor)
                for parent in sorted(local.covered):
                    with local.directory(parent) as descriptor:
                        os.fsync(descriptor)
            remote.recheck()
            local.recheck()
            local_path_check()
            remote_path_check()
            frame_unchanged()
    except OSError as exc:
        raise custody.CustodyRefused("processor recovery path or durable publication unavailable or changed") from exc
    missing_bytes = sum(row["byteSize"] for row in missing)
    return {
        "version": 1, "verified": True, "applied": apply,
        "casePath": manifest["source"]["casePath"], "scopeSha256": proof["scopeSha256"],
        "receiptSha256": proof["receiptSha256"], "fileCount": len(rows),
        "byteSize": sum(row["byteSize"] for row in rows),
        "missingCount": len(missing), "missingBytes": missing_bytes,
        "restoredCount": len(missing) if apply else 0, "restoredBytes": missing_bytes if apply else 0,
        "latestTime": manifest["latestTime"], "rankCount": manifest["rankCount"],
        "authorizesCleanup": False,
    }


@contextmanager
def _maintenance_owner(job_root):
    """Lease both existing native locks; never create or replace a binding."""
    with inventory._root(job_root) as (root, path_check, _):
        opened = []
        try:
            for name in (".execute.lock", ".publication.lock"):
                descriptor = os.open(name, custody._FILE_FLAGS, dir_fd=root)
                opened.append((name, descriptor, custody._identity(os.fstat(descriptor))))
                info = os.fstat(descriptor)
                custody.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                                "processor recovery requires existing regular native locks")
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)

            def recheck():
                path_check()
                for name, descriptor, identity in opened:
                    custody.require(custody._identity(os.fstat(descriptor)) == identity
                                    == custody._identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                                    "processor recovery native lock binding changed")

            recheck()
            yield recheck
            recheck()
        finally:
            for _name, descriptor, _identity in reversed(opened):
                os.close(descriptor)


def main(*, data_root: Path = Path("/data/airfoilfoam"), scratch_parent: Path = Path("/tmp")):
    """One exact maintenance restore, authorized over a separate private pipe.

    The ready message is emitted only after complete authenticated restoration
    and read-only recovery preflight. The parent then rechecks the registered
    authority in a database-only transaction before closing fd 3 with the exact
    requested mode. Both native locks and the ORIGINAL scratch lease remain
    open across that recheck and the complete recovery call.
    """
    def interrupted(_signum, _frame):
        signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
        raise custody.CustodyRefused("processor recovery interrupted")

    try:
        custody.require(os.environ.get("AIRFOILFOAM_DEPLOYMENT_ROLE") == "remote-solver",
                        "remote-solver recovery required")
        custody.require(len(sys.argv) == 3 and sys.argv[1] in {"--restore-dry-run", "--restore-apply"},
                        "expected one exact processor recovery mode and compact pins")
        mode, pins = sys.argv[1], parse_pins(sys.argv[2])
        for signum in INTERRUPT_SIGNALS:
            signal.signal(signum, interrupted)
        signal.alarm(DEADLINE_SECONDS)
        _resource_guard()
        inventory._absolute(data_root)
        job_root = data_root / "jobs" / pins["source"]["engineJobId"]
        with os.fdopen(3, "rb", buffering=0) as control, _maintenance_owner(job_root) as owner:
            with restored_processor_frame(sys.stdin.buffer, pins, data_root=data_root,
                                          scratch_parent=scratch_parent) as frame:
                restore_processor_files(job_root, frame, apply=False)
                owner()
                print(json.dumps({"ready": frame.proof}, separators=(",", ":")), flush=True)
                expected = (mode + "\n").encode("ascii")
                custody.require(_exact(control, len(expected)) == expected and control.read(1) == b"",
                                "processor recovery lacks current database authorization")
                owner()
                result = restore_processor_files(job_root, frame, apply=mode == "--restore-apply")
                owner()
        print(json.dumps({"result": result}, separators=(",", ":")), flush=True)
    except Exception:
        print('{"refused":"Processor archive recovery refused"}', flush=True)
        raise SystemExit(1)
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    main()
