"""Private sweeper peer for one explicitly commanded closed HZ processor case.

This module is not installed into the engine and registers no HTTP operation.
The sweeper must independently verify its LOCAL deployed original and maintenance
readers. Its installed command currently refuses that prerequisite. Never use
this peer as evidence that those readers have been deployed.

The complete newly authenticated frame and both original native locks remain
leased across the two short database-only fences. Only a separate apply with
the exact preview digest can create metadata or unlink a leaf. One immutable
plan/grant and one bounded, chained, append-only journal live OUTSIDE jobs on
the mounted durable volume. A synced B record owns a possible interrupted
unlink; unexplained absence, a torn journal or a different inode refuses replay.
No SQL, network or per-leaf IPC occurs inside the removal callback.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import struct
import sys

from . import processor_file_inventory as inventory
from . import processor_file_recovery as recovery
from . import processor_file_release as release
from . import processor_file_restore as custody
from .processor_file_probe import (
    DEADLINE_SECONDS, INTERRUPT_SIGNALS, _resource_guard, parse_pins, restored_processor_frame,
)


DIRECTORY = "processor-file-release-v1"
MAX_CONTROL_BYTES = 64 * 1024
HEADER = 68
RECORD = struct.Struct(">cI32s")
_DIR_KEY = inventory._directory_key


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _control(stream):
    raw = stream.readline(MAX_CONTROL_BYTES + 1)
    custody.require(raw.endswith(b"\n") and 0 < len(raw) <= MAX_CONTROL_BYTES,
                    "processor release control exceeds bound or is incomplete")
    return custody._json(raw, MAX_CONTROL_BYTES)


def _ack(stream, phase, digest):
    value = _control(stream)
    custody._keys(value, "authorize intentSha256")
    custody.require(value == {"authorize": phase, "intentSha256": digest},
                    "processor release has no exact current database fence")


def _emit(value):
    print(json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False), flush=True)


def _mounted(data_root):
    """The configured durable volume itself must be a writable real mount.

    st_dev equality alone accepts an unmounted container layer. Bind mounts
    may share their parent's device, so inspect mountinfo instead. No fallback
    to scratch, the container layer, a job directory or a caller path exists.
    """
    inventory._absolute(data_root)
    found = []
    with open("/proc/self/mountinfo", "r", encoding="utf-8") as source:
        for line in source:
            fields = line.rstrip("\n").split(" ")
            if len(fields) < 10 or "-" not in fields:
                continue
            path = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), fields[4])
            if path == str(data_root):
                separator = fields.index("-")
                found.append((fields[5].split(","), fields[separator + 1]))
    custody.require(len(found) == 1 and "rw" in found[0][0]
                    and found[0][1] not in {"tmpfs", "ramfs", "overlay", "proc", "sysfs"},
                    "processor release metadata requires its mounted durable volume")
    with inventory._root(data_root) as (descriptor, check, _):
        info = os.fstat(descriptor)
        custody.require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) & 0o022 == 0,
                        "durable volume ownership is unsafe")
        check()


def _reader(value, pins, proof, manifest, authority):
    """Validate complete evidence supplied by the independent sweeper verifier.

    This is binding/shape validation, not a deployment verifier. Neither the
    native proof nor this function can attest an engine that was not exercised.
    """
    custody._keys(value, "version purpose pins authoritySha256 proof deployment DOWNLOAD MAINTENANCE")
    # Mapping equality aliases booleans with numbers, even in nested fields.
    # Bind the same exact JSON types as the immutable native release intent.
    pins_raw, proof_raw = inventory._canonical(pins), inventory._canonical(proof)
    custody.require(type(value["version"]) is int and value["version"] == 1
                    and value["purpose"] == "closed-hz-processor-deployed-readers"
                    and inventory._canonical(value["pins"]) == pins_raw
                    and inventory._canonical(value["proof"]) == proof_raw
                    and value["authoritySha256"] == authority, "deployed reader case or proof differs")
    deployed = value["deployment"]
    custody._keys(deployed, "buildId sourceRevision sourceSha256")
    custody.require(type(deployed["buildId"]) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", deployed["buildId"])
                    and type(deployed["sourceRevision"]) is str
                    and re.fullmatch(r"[a-f0-9]{40}", deployed["sourceRevision"]), "deployed reader source/build unavailable")
    custody._sha(deployed["sourceSha256"])
    download = value["DOWNLOAD"]
    custody._keys(download, "route path byteSize sha256 status contentSha256 gcsGeneration workingFilePlan")
    custody.require(download["route"] == "/jobs/{job_id}/files/{path:path}"
                    and type(download["status"]) is int and download["status"] == 200
                    and type(download["byteSize"]) is int and download["byteSize"] >= 0
                    and download["contentSha256"] == download["sha256"]
                    and download["gcsGeneration"] == pins["generation"]
                    and download["workingFilePlan"] == pins["source"]["planSha256"], "original download proof differs")
    custody._sha(download["sha256"])
    custody.require(any((row["path"], row["byteSize"], row["sha256"])
                        == (download["path"], download["byteSize"], download["sha256"])
                        for row in manifest["files"]), "original download is outside registered release membership")
    maintenance = value["MAINTENANCE"]
    custody._keys(maintenance, "operation proof result")
    custody.require(maintenance["operation"] == "restore-dry-run"
                    and inventory._canonical(maintenance["proof"]) == proof_raw,
                    "deployed maintenance proof differs")
    result = maintenance["result"]
    custody._keys(result, "version verified applied casePath scopeSha256 receiptSha256 fileCount byteSize "
                  "missingCount missingBytes restoredCount restoredBytes latestTime rankCount authorizesCleanup")
    expected = {"version": 1, "verified": True, "applied": False, "casePath": pins["source"]["casePath"],
                "scopeSha256": pins["scopeSha256"], "receiptSha256": pins["receiptSha256"],
                "fileCount": len(manifest["files"]), "byteSize": sum(row["byteSize"] for row in manifest["files"]),
                "restoredCount": 0, "restoredBytes": 0, "latestTime": manifest["latestTime"],
                "rankCount": manifest["rankCount"], "authorizesCleanup": False}
    custody.require(all(type(result[key]) is type(item) and result[key] == item for key, item in expected.items())
                    and type(result["missingCount"]) is int and 0 <= result["missingCount"] <= expected["fileCount"]
                    and type(result["missingBytes"]) is int and 0 <= result["missingBytes"] <= expected["byteSize"],
                    "deployed maintenance inventory differs")
    return _sha(inventory._canonical(value))


class _Metadata:
    """No-replace immutable publication and a single write-ahead journal.

    Journal records contain an index and hash chain, not copies of paths,
    manifests or PG snapshots. At most 100001 records cover the full existing
    50000-leaf cap. Every pre-unlink record and post-unlink record is fsynced.
    A partial record is preserved and refuses; restore remains independent.
    """

    def __init__(self, data_root, pins, digest, *, create):
        self.data_root, self.pins, self.digest, self.create = data_root, pins, digest, create
        self.stack = ExitStack()
        self.anchors, self.files = [], {}
        self.journal = None
        self.done, self.pending, self.completed = 0, False, False
        self.armed = False

    def __enter__(self):
        try:
            root, check, _ = self.stack.enter_context(inventory._root(self.data_root))
            self.path_check, self.device = check, os.fstat(root).st_dev
            info = os.fstat(root)
            custody.require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) & 0o022 == 0,
                            "durable volume ownership is unsafe")
            descriptor = root
            case_hash = _sha(self.pins["source"]["casePath"].encode("utf-8"))
            for name in (DIRECTORY, self.pins["source"]["engineJobId"], case_hash):
                descriptor = self._directory(descriptor, name)
            self.case = descriptor
            try:
                lock = os.open(".owner.lock", os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                               0o600, dir_fd=descriptor) if self.create else None
            except FileExistsError:
                lock = None
            if lock is None:
                lock = os.open(".owner.lock", custody._FILE_FLAGS, dir_fd=descriptor)
            self.stack.callback(os.close, lock)
            self._regular(lock)
            custody.require(os.fstat(lock).st_size == 0, "processor release metadata lock has another owner")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.lock, self.lock_identity = lock, custody._identity(os.fstat(lock))
            if self.create:
                os.fsync(lock)
                os.fsync(descriptor)
            try:
                os.stat(self.digest, dir_fd=descriptor, follow_symlinks=False)
                self.existed = True
            except FileNotFoundError:
                self.existed = False
            self.directory = self._directory(descriptor, self.digest)
            self.check()
            return self
        except BaseException:
            self.stack.close()
            raise

    def __exit__(self, *exc):
        try:
            self.check()
        finally:
            self.stack.close()
        return False

    def _directory(self, parent, name):
        if self.create:
            try:
                os.mkdir(name, 0o700, dir_fd=parent)
                os.fsync(parent)
            except FileExistsError:
                pass
        before = os.stat(name, dir_fd=parent, follow_symlinks=False)
        custody.require(stat.S_ISDIR(before.st_mode), "linked processor release metadata directory")
        child = os.open(name, custody._DIR_FLAGS, dir_fd=parent)
        self.stack.callback(os.close, child)
        info = os.fstat(child)
        custody.require(_DIR_KEY(info) == _DIR_KEY(before) and info.st_dev == self.device
                        and info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700
                        and not os.listxattr(child), "processor release metadata directory identity differs")
        self.anchors.append((parent, name, child, _DIR_KEY(info)))
        return child

    def _regular(self, descriptor):
        info = os.fstat(descriptor)
        custody.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_dev == self.device
                        and info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o600
                        and not os.listxattr(descriptor), "unsafe processor release metadata inode")
        return info

    def check(self):
        self.path_check()
        for parent, name, descriptor, identity in self.anchors:
            custody.require(_DIR_KEY(os.fstat(descriptor)) == identity
                            == _DIR_KEY(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                            "processor release metadata path changed")
        custody.require(custody._identity(self._regular(self.lock)) == self.lock_identity
                        == custody._identity(os.stat(".owner.lock", dir_fd=self.case, follow_symlinks=False)),
                        "processor release metadata lock changed")
        for name, (descriptor, identity) in self.files.items():
            custody.require(custody._identity(self._regular(descriptor)) == identity
                            == custody._identity(os.stat(name, dir_fd=self.directory, follow_symlinks=False)),
                            "processor release metadata changed")
        with os.scandir(self.directory) as entries:
            custody.require(all(entry.name in {"intent.json", "grant.json", "progress.bin"} for entry in entries),
                            "processor release metadata has a competing owner")

    def read(self, name, limit):
        descriptor = os.open(name, custody._FILE_FLAGS, dir_fd=self.directory)
        self.stack.callback(os.close, descriptor)
        info = self._regular(descriptor)
        custody.require(0 < info.st_size <= limit, "processor release metadata exceeds bound")
        chunks, size = [], 0
        while block := os.read(descriptor, min(custody.CHUNK, info.st_size + 1 - size)):
            chunks.append(block)
            size += len(block)
            custody.require(size <= info.st_size, "processor release metadata grew")
        custody.require(size == info.st_size and custody._identity(os.fstat(descriptor)) == custody._identity(info),
                        "processor release metadata bytes changed")
        self.files[name] = descriptor, custody._identity(info)
        return b"".join(chunks)

    def publish(self, name, raw, limit):
        custody.require(self.create and type(raw) is bytes and 0 < len(raw) <= limit,
                        "processor release immutable publication is unavailable")
        try:
            previous = self.read(name, limit)
        except FileNotFoundError:
            previous = None
        if previous is not None:
            custody.require(previous == raw, "processor release refuses another immutable owner")
            return
        custody.require(hasattr(os, "O_TMPFILE"), "atomic processor release metadata publication unavailable")
        descriptor = os.open(".", os.O_TMPFILE | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW,
                             0o600, dir_fd=self.directory)
        try:
            view = memoryview(raw)
            while view:
                count = os.write(descriptor, view[:custody.CHUNK])
                custody.require(count > 0, "short processor release metadata write")
                view = view[count:]
            os.fsync(descriptor)
            custody.require(os.fstat(descriptor).st_nlink == 0, "processor release metadata aliases another file")
            self.check()
            os.link(f"/proc/self/fd/{descriptor}", name, dst_dir_fd=self.directory, follow_symlinks=True)
            os.fsync(self.directory)
        finally:
            os.close(descriptor)
        custody.require(self.read(name, limit) == raw, "processor release publication readback differs")

    def open_journal(self, intent, grant):
        self.rows = intent["manifest"]["files"]
        header = b"XFR1" + bytes.fromhex(self.digest) + hashlib.sha256(grant).digest()
        self.maximum_journal = HEADER + (2 * len(self.rows) + 1) * RECORD.size
        if self.create:
            try:
                os.stat("progress.bin", dir_fd=self.directory, follow_symlinks=False)
            except FileNotFoundError:
                self.publish("progress.bin", header, self.maximum_journal)
        raw = self.read("progress.bin", self.maximum_journal)
        custody.require(raw[:HEADER] == header and (len(raw) - HEADER) % RECORD.size == 0,
                        "processor release journal is torn or belongs to another grant")
        self.chain = hashlib.sha256(header).digest()
        for offset in range(HEADER, len(raw), RECORD.size):
            tag, index, chain = RECORD.unpack(raw[offset:offset + RECORD.size])
            custody.require(not self.completed and chain == hashlib.sha256(self.chain + tag + struct.pack(">I", index)).digest(),
                            "processor release journal hash or terminal order differs")
            self._advance(tag, index)
            self.chain = chain
        descriptor = os.open("progress.bin", os.O_RDWR | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                             dir_fd=self.directory) if self.create else self.files["progress.bin"][0]
        if self.create:
            self.stack.callback(os.close, descriptor)
            custody.require(custody._identity(self._regular(descriptor)) == self.files["progress.bin"][1],
                            "processor release journal replaced")
        self.journal = descriptor
        self.files["progress.bin"] = descriptor, custody._identity(os.fstat(descriptor))
        self.check()

    def _advance(self, tag, index):
        custody.require(type(index) is int and index == self.done, "processor release journal skipped a leaf")
        if tag == b"B":
            custody.require(not self.pending and self.done < len(self.rows), "duplicate processor release write-ahead")
            self.pending = True
        elif tag == b"A":
            custody.require(self.pending and self.done < len(self.rows), "processor release journal lacks write-ahead")
            self.pending = False
            self.done += 1
        elif tag == b"C":
            custody.require(not self.pending and self.done == len(self.rows), "processor release completion is premature")
            self.completed = True
        else:
            raise custody.CustodyRefused("unknown processor release journal operation")

    def append(self, tag):
        custody.require(self.create and not self.completed, "processor release journal is read-only or complete")
        self.check()
        index = self.done
        chain = hashlib.sha256(self.chain + tag + struct.pack(">I", index)).digest()
        raw = RECORD.pack(tag, index, chain)
        custody.require(os.fstat(self.journal).st_size + len(raw) <= self.maximum_journal,
                        "processor release journal exceeds bound")
        # A partial append is forensic material. Never truncate or repair it.
        custody.require(os.write(self.journal, raw) == len(raw), "short processor release journal append")
        os.fsync(self.journal)
        self.files["progress.bin"] = self.journal, custody._identity(self._regular(self.journal))
        self._advance(tag, index)
        self.chain = chain
        self.check()

    def authorize(self, check, owner):
        owner()
        self.check()
        custody.require(check.intent_sha256 == self.digest and check.authority_sha256 == self.authority
                        and check.reader_sha256 == self.reader_sha, "processor release callback grant differs")
        if check.phase == "preflight":
            custody.require(not self.preflight and check.path is None, "duplicate processor release preflight")
            missing = tuple(row["path"] for row in self.rows[:self.done])
            allowed = (missing, missing + (self.rows[self.done]["path"],)) if self.pending else (missing,)
            custody.require(check.missing_paths in allowed, "processor release absence has no durable authorized leaf operation")
            if self.completed:
                custody.require(len(check.missing_paths) == len(self.rows), "completed processor release inventory differs")
            if self.create and self.pending and len(check.missing_paths) == self.done + 1:
                self.append(b"A")
            self.preflight = True
            self.initial_missing = check.missing_paths
        else:
            custody.require(self.preflight and check.missing_paths == self.initial_missing,
                            "processor release replay inventory changed")
            if check.phase in {"beforeRemove", "afterRemove"}:
                custody.require(self.create and self.done < len(self.rows) and check.path == self.rows[self.done]["path"],
                                "processor release callback leaf is outside exact journal sequence")
                if check.phase == "beforeRemove":
                    custody.require(not self.armed, "processor release callback already armed")
                    if not self.pending:
                        self.append(b"B")
                    self.armed = True
                else:
                    custody.require(self.armed, "processor release callback has no current removal")
                    self.append(b"A")
                    self.armed = False
            else:
                custody.require(check.phase == "complete" and check.path is None,
                                "unknown processor release callback phase")
                if self.create:
                    custody.require(self.done == len(self.rows) and not self.pending and not self.armed,
                                    "processor release left an incomplete leaf operation")
        owner()
        return True

    def measure(self):
        self.check()
        # Include the directory inodes as well as file extents. Ancestor
        # directory costs are shared; these are costs, never net free space.
        values = [os.fstat(descriptor) for _, _, descriptor, _ in self.anchors]
        values.append(os.fstat(self.lock))
        values.extend(os.fstat(descriptor) for descriptor, _ in self.files.values())
        return {"logicalBytes": sum(info.st_size for info in values),
                "allocatedBytes": sum(info.st_blocks * 512 for info in values),
                "intentBytes": os.fstat(self.files["intent.json"][0]).st_size,
                "grantBytes": os.fstat(self.files["grant.json"][0]).st_size,
                "maximumJournalBytes": self.maximum_journal}


@contextmanager
def _metadata(data_root, pins, digest, *, create):
    with _Metadata(data_root, pins, digest, create=create) as metadata:
        yield metadata


def _operation(data_root, pins, mode, context, control, frame, owner):
    authority, state = context["authoritySha256"], context["stateSha256"]
    for digest in (authority, state):
        custody._sha(digest)
    reader_sha = _reader(context["reader"], pins, frame.proof, frame.manifest, authority)
    expected = context["expectedIntentSha256"]
    custody.require(expected is None if mode == "preview" else type(expected) is str,
                    "processor release requires independent exact intent CAS")
    if expected is not None:
        custody._sha(expected)
    job = data_root / "jobs" / pins["source"]["engineJobId"]
    grant = inventory._canonical({"version": 1, "purpose": release.PURPOSE, "pinsJson": json.dumps(pins, separators=(",", ":")),
                                 "authoritySha256": authority, "stateSha256": state, "reader": context["reader"]})
    with ExitStack() as stack:
        metadata = None
        if mode == "preview":
            intent = release.prepare_processor_file_release(job, frame, pins=pins, authority_sha256=authority,
                                                           reader_sha256=reader_sha)
            raw = release.processor_release_intent_bytes(intent)
            digest = release.processor_release_intent_sha256(raw)
        else:
            digest = expected
            # Inspect an existing plan without creating even an empty directory.
            case_hash = _sha(pins["source"]["casePath"].encode("utf-8"))
            path = data_root / DIRECTORY / pins["source"]["engineJobId"] / case_hash / digest
            try:
                with inventory._root(path):
                    pass
                exists = True
            except FileNotFoundError:
                exists = False
            if exists:
                metadata = stack.enter_context(_metadata(data_root, pins, digest, create=False))
                try:
                    raw = metadata.read("intent.json", release.MAX_INTENT_BYTES)
                except FileNotFoundError:
                    custody.require(mode == "apply", "processor release readback lacks its immutable intent")
                    intent = release.prepare_processor_file_release(job, frame, pins=pins, authority_sha256=authority,
                                                                   reader_sha256=reader_sha)
                    raw = release.processor_release_intent_bytes(intent)
                custody.require(release.processor_release_intent_sha256(raw) == digest,
                                "stored processor release plan differs from explicit CAS")
                intent = custody._json(raw, release.MAX_INTENT_BYTES)
                try:
                    saved_grant = metadata.read("grant.json", MAX_CONTROL_BYTES)
                except FileNotFoundError:
                    custody.require(mode == "apply", "processor release readback lacks its immutable grant")
                else:
                    custody.require(saved_grant == grant, "processor release grant or deployed reader evidence changed")
                try:
                    metadata.open_journal(intent, grant)
                except FileNotFoundError:
                    custody.require(mode == "apply", "processor release readback lacks its durable leaf progress")
            else:
                custody.require(mode == "apply", "processor release readback requires an existing durable plan")
                intent = release.prepare_processor_file_release(job, frame, pins=pins, authority_sha256=authority,
                                                               reader_sha256=reader_sha)
                raw = release.processor_release_intent_bytes(intent)
                custody.require(release.processor_release_intent_sha256(raw) == digest,
                                "processor release inventory differs from explicit CAS")
        owner()
        # Send only the authenticated path vector once. PG checks these exact
        # keys against all scientific storage references in two bulk fences;
        # no second durable manifest or per-leaf database read is introduced.
        _emit({"ready": {"proof": frame.proof, "intentSha256": digest,
                         "paths": [row["path"] for row in frame.manifest["files"]]}})
        _ack(control, "before", digest)
        owner()
        replayed = metadata is not None
        if mode == "apply":
            # Reopen under a writable metadata lease only AFTER the independent
            # explicit apply and its fresh DB/reader fence. No SQL remains open.
            stack.close()
            metadata = stack.enter_context(_metadata(data_root, pins, digest, create=True))
            metadata.publish("intent.json", raw, release.MAX_INTENT_BYTES)
            metadata.publish("grant.json", grant, MAX_CONTROL_BYTES)
            metadata.open_journal(intent, grant)
        if metadata is not None:
            metadata.authority, metadata.reader_sha, metadata.preflight = authority, reader_sha, False

        def authorize(check):
            owner()
            if metadata is not None:
                return metadata.authorize(check, owner)
            custody.require(mode == "preview" and check.intent_sha256 == digest
                            and check.authority_sha256 == authority and check.reader_sha256 == reader_sha
                            and not check.missing_paths and check.path is None
                            and check.phase in {"preflight", "complete"}, "preview cannot authorize removal or absence")
            return True

        result = release.release_processor_files(job, frame, intent=raw, intent_sha256=digest,
                                                 authorize=authorize, apply=mode == "apply")
        owner()
        missing = set(metadata.initial_missing) if metadata is not None else set()
        result.update({"mode": mode, "readerSha256": reader_sha,
                       "eligibleAllocatedBytes": sum(pair[1] for pair in intent["allocation"]),
                       "missingBytes": sum(row["byteSize"] for row in frame.manifest["files"] if row["path"] in missing),
                       "missingAllocatedBytes": sum(count for path, count in intent["allocation"] if path in missing),
                       "complete": mode == "apply" or bool(metadata is not None and metadata.completed),
                       "replayed": replayed,
                       "metadata": metadata.measure() if metadata is not None else {
                           "logicalBytes": 0, "allocatedBytes": 0,
                           "intentBytes": len(raw), "grantBytes": len(grant),
                           "maximumJournalBytes": HEADER + (2 * len(frame.manifest["files"]) + 1) * RECORD.size}})
        _emit({"checked": result, "proof": frame.proof})
        _ack(control, "after", digest)
        owner()
        if mode == "apply" and not metadata.completed:
            metadata.append(b"C")
            result["metadata"] = metadata.measure()
        return result


def main(*, data_root: Path = Path("/data/airfoilfoam"), scratch_parent: Path = Path("/tmp")):
    def interrupted(_signum, _frame):
        signal.pthread_sigmask(signal.SIG_BLOCK, INTERRUPT_SIGNALS)
        raise custody.CustodyRefused("processor release interrupted")

    try:
        custody.require(os.environ.get("AIRFOILFOAM_DEPLOYMENT_ROLE") == "remote-solver", "remote-solver release required")
        custody.require(len(sys.argv) == 3 and sys.argv[1] in {"--preview", "--apply", "--readback"},
                        "one explicit processor release mode and exact pins required")
        mode, pins = sys.argv[1][2:], parse_pins(sys.argv[2])
        for signum in INTERRUPT_SIGNALS:
            signal.signal(signum, interrupted)
        signal.alarm(DEADLINE_SECONDS)
        _resource_guard()
        _mounted(data_root)
        with os.fdopen(3, "rb", buffering=0) as control:
            context = _control(control)
            custody._keys(context, "version authoritySha256 stateSha256 expectedIntentSha256 reader")
            custody.require(type(context["version"]) is int and context["version"] == 1, "unsupported processor release context")
            job = data_root / "jobs" / pins["source"]["engineJobId"]
            with recovery._maintenance_owner(job) as owner:
                with restored_processor_frame(sys.stdin.buffer, pins, data_root=data_root, scratch_parent=scratch_parent) as frame:
                    result = _operation(data_root, pins, mode, context, control, frame, owner)
                    owner()
        _emit({"result": result})
    except Exception:
        _emit({"refused": "Processor working-file release refused"})
        raise SystemExit(1)
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    main()
