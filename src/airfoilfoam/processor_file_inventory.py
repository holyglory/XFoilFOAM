"""Read-only identity proof for one closed case's duplicated old MPI fields.

The caller holds the existing retention job lock, establishes closed-job/DB
ownership and registration, and keeps ``restored_processor_frame`` open for
the entire call. Its authenticated manifest owns the original file metadata;
the independent restore deliberately has safe scratch metadata instead.

Only declared old processor fields are read. Reconstructed time directories,
latest U/p files and non-time scaffolding are preserved metadata witnesses,
as in the original processor-copy inventory. Scaffolding is not traversed.
Every opened file and listed directory uses O_NOATIME; nothing is written.
The digest describes inspected bytes and identities, never future stability,
scientific acceptance, registration or permission to remove anything.
"""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from decimal import Context, Decimal, InvalidOperation
import hashlib
import os
from pathlib import Path, PurePosixPath
import stat

from . import processor_file_restore as custody
from .processor_file_probe import RestoredProcessorFrame, UUID


_DIR_FLAGS = custody._DIR_FLAGS | os.O_NOATIME
_PROOF_KEYS = ("version preview verified requestSha256 sourceSha256 scopeSha256 "
               "receiptSha256 manifestSha256 archiveSha256 memberSetSha256 "
               "authorizesRegistration authorizesCleanup")


def _canonical(value):
    try:
        return custody._json_bytes(value)
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError) as exc:
        raise custody.CustodyRefused("invalid processor inventory metadata") from exc


def _absolute(path):
    custody.require(isinstance(path, Path) and path.anchor == "/" and ".." not in path.parts,
                    "processor inventory requires an absolute unaliased directory")


def _directory_key(info):
    # Ancestors above the inspected tree may contain unrelated active jobs.
    # Pin their names/inodes/permissions, without requiring their timestamps
    # to stand still when a sibling job or an independent scratch is created.
    return info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid


@contextmanager
def _root(path):
    """Keep absolute ancestors open and check every named link on exit."""
    _absolute(path)
    with ExitStack() as stack:
        descriptor = os.open("/", custody._DIR_FLAGS)
        stack.callback(os.close, descriptor)
        anchors = [(Path("/"), descriptor, None, None, _directory_key(os.fstat(descriptor)))]
        absolute = Path("/")
        for index, name in enumerate(path.parts[1:], 1):
            absolute /= name
            before = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            custody.require(stat.S_ISDIR(before.st_mode), "linked or special inventory ancestor")
            flags = _DIR_FLAGS if index == len(path.parts) - 1 else custody._DIR_FLAGS
            child = os.open(name, flags, dir_fd=descriptor)
            stack.callback(os.close, child)
            identity = _directory_key(os.fstat(child))
            custody.require(identity == _directory_key(before)
                            == _directory_key(os.stat(name, dir_fd=descriptor, follow_symlinks=False)),
                            "inventory ancestor changed while opening")
            anchors.append((absolute, child, descriptor, name, identity))
            descriptor = child

        def recheck():
            for _path, fd, parent, name, identity in anchors:
                custody.require(_directory_key(os.fstat(fd)) == identity,
                                "inventory ancestor identity changed")
                if parent is not None:
                    custody.require(_directory_key(os.stat(name, dir_fd=parent, follow_symlinks=False)) == identity,
                                    "inventory absolute path substituted")

        recheck()
        yield descriptor, recheck, [(str(p), key) for p, _fd, _parent, _name, key in anchors[:-1]]
        recheck()


class _Tree:
    """Bounded no-follow reads and a final identity/listing recheck."""

    def __init__(self, descriptor, *, scratch=False):
        self.root = descriptor
        self.device = os.fstat(descriptor).st_dev
        self.scratch = scratch
        self.states = {}
        self.names = {}
        self.inodes = {}
        self.witnesses = set()
        self._remember("", os.fstat(descriptor))

    def _remember(self, relative, info):
        custody.require(info.st_dev == self.device, "inventory crosses the pinned filesystem")
        identity = custody._identity(info)
        custody.require(self.states.setdefault(relative, identity) == identity,
                        "inventory inode or metadata changed")
        inode = info.st_dev, info.st_ino
        custody.require(self.inodes.setdefault(inode, relative) == relative,
                        "inventory contains an inode alias")

    @contextmanager
    def directory(self, relative):
        path = PurePosixPath(relative)
        custody.require(not path.is_absolute() and ".." not in path.parts
                        and (not relative or path.as_posix() == relative), "invalid inventory member path")
        with ExitStack() as stack:
            # A fresh open file description also gives every root listing its
            # own directory cursor; dup/scandir of the pinned root can share
            # an exhausted offset with an earlier inventory pass.
            current = os.open(".", _DIR_FLAGS, dir_fd=self.root)
            stack.callback(os.close, current)
            prefix = ""
            self._remember("", os.fstat(self.root))
            self._remember("", os.fstat(current))
            opened = [("", current)]
            for part in path.parts:
                prefix = prefix + "/" + part if prefix else part
                before = os.stat(part, dir_fd=current, follow_symlinks=False)
                custody.require(stat.S_ISDIR(before.st_mode), "linked or special inventory directory")
                child = os.open(part, _DIR_FLAGS, dir_fd=current)
                stack.callback(os.close, child)
                info = os.fstat(child)
                custody.require(custody._identity(before) == custody._identity(info)
                                == custody._identity(os.stat(part, dir_fd=current, follow_symlinks=False)),
                                "inventory directory substituted while opening")
                self._remember(prefix, info)
                current = child
                opened.append((prefix, current))
            yield current
            for name, fd in reversed(opened):
                self._remember(name, os.fstat(fd))

    def listing(self, relative):
        with self.directory(relative) as descriptor:
            names = []
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    names.append(entry.name)
                    custody.require(len(names) <= custody.MAX_FILES + 32,
                                    "inventory directory entry count exceeds bound")
            names.sort()
            custody.require(self.names.setdefault(relative, names) == names,
                            "inventory directory entries changed")
        return names

    @contextmanager
    def file(self, relative):
        path = PurePosixPath(relative)
        custody.require(not path.is_absolute() and path.parts and ".." not in path.parts
                        and path.as_posix() == relative, "invalid inventory file path")
        parent = path.parent.as_posix() if len(path.parts) > 1 else ""
        with self.directory(parent) as directory:
            before = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            custody.require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                            "linked or special inventory file")
            descriptor = os.open(path.name, custody._FILE_FLAGS, dir_fd=directory)
            try:
                info = os.fstat(descriptor)
                custody.require(custody._identity(info) == custody._identity(before)
                                and stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                                "inventory file substituted while opening")
                custody.require(not os.listxattr(descriptor), "inventory file has unrepresented extended attributes")
                if self.scratch:
                    custody.require(stat.S_IMODE(info.st_mode) == 0o600 and info.st_uid == os.geteuid(),
                                    "restored inventory file has unsafe scratch metadata")
                self._remember(relative, info)
                yield descriptor, info
                custody.require(custody._identity(info) == custody._identity(os.fstat(descriptor))
                                == custody._identity(os.stat(path.name, dir_fd=directory, follow_symlinks=False)),
                                "inventory file changed during inspection")
            finally:
                os.close(descriptor)

    def read(self, relative, size, digest, *, original=None):
        with self.file(relative) as (descriptor, info):
            custody.require(info.st_size == size, "inventory file size differs from manifest")
            if original is not None:
                custody.require((stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid, info.st_mtime_ns)
                                == (original["mode"], original["uid"], original["gid"], original["mtimeNs"]),
                                "local inventory metadata differs from authenticated manifest")
            sha, count = hashlib.sha256(), 0
            while block := os.read(descriptor, min(custody.CHUNK, size + 1 - count)):
                count += len(block)
                custody.require(count <= size, "inventory file grew while reading")
                sha.update(block)
            custody.require(count == size and sha.hexdigest() == digest,
                            "inventory file bytes differ from authenticated manifest")

    def witness(self, relative):
        # Like the copy source, latest U/p are metadata witnesses, not payload.
        with self.file(relative):
            pass
        self.witnesses.add(relative)

    def preserve(self, relative):
        path = PurePosixPath(relative)
        with self.directory(path.parent.as_posix()) as parent:
            info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            with self.directory(relative):
                pass
            self.witnesses.add(relative)
        else:
            self.witness(relative)

    def recheck(self):
        # Reopen files first, then check all directory entries and identities
        # back to the root. Parent state detects substitutions during this pass.
        states = dict(self.states)
        for relative, identity in sorted(states.items()):
            if stat.S_ISREG(identity[5]):
                with self.file(relative):
                    pass
        for relative, identity in sorted(states.items(), key=lambda item: (-len(PurePosixPath(item[0]).parts), item[0])):
            if stat.S_ISDIR(identity[5]):
                if relative in self.names:
                    self.listing(relative)
                else:
                    with self.directory(relative):
                        pass
        custody.require(self.states == states, "inventory inspection set changed")

    def snapshot(self):
        return {"entries": sorted(self.states.items()), "directories": sorted(self.names.items()),
                "preservedWitnesses": sorted(self.witnesses)}


def _frame(frame):
    custody.require(type(frame) is RestoredProcessorFrame, "authenticated restored processor frame required")
    custody._keys(frame.proof, _PROOF_KEYS)
    proof_raw = _canonical(frame.proof)
    proof = custody._json(proof_raw, custody.MAX_SCOPE_BYTES)
    custody.require(type(proof["version"]) is int and proof["version"] == 1
                    and proof["preview"] is True and proof["verified"] is True
                    and proof["authorizesRegistration"] is False and proof["authorizesCleanup"] is False,
                    "processor frame is not a read-only authenticated proof")
    for key in ("requestSha256", "sourceSha256", "scopeSha256", "receiptSha256",
                "manifestSha256", "archiveSha256", "memberSetSha256"):
        custody._sha(proof[key])
    custody._keys(frame.manifest, "schemaVersion purpose source latestTime rankCount files")
    source = custody._source(frame.manifest["source"])
    custody.require(all(UUID.fullmatch(source[key]) for key in ("instanceId", "solverId", "engineJobId")),
                    "noncanonical processor inventory source UUID")
    manifest_raw = _canonical(frame.manifest)
    manifest = custody.validate_manifest(manifest_raw, source)
    custody.require(hashlib.sha256(manifest_raw).hexdigest() == proof["manifestSha256"]
                    and hashlib.sha256(_canonical(source)).hexdigest() == proof["sourceSha256"]
                    and custody.native.manifest_bundle_member_set_sha256(manifest_raw)[1] == proof["memberSetSha256"],
                    "processor frame manifest or source differs from authenticated proof")
    _absolute(frame.directory)
    return manifest, proof, manifest_raw, proof_raw


def _restored_tree(tree, manifest_raw, manifest):
    expected = {"": set()}
    for name in [custody.MANIFEST_NAME, *(row["path"] for row in manifest["files"])]:
        parent = ""
        parts = name.split("/")
        for index, part in enumerate(parts):
            expected.setdefault(parent, set()).add(part)
            if index < len(parts) - 1:
                parent = parent + "/" + part if parent else part
                expected.setdefault(parent, set())
    for relative, names in sorted(expected.items()):
        custody.require(set(tree.listing(relative)) == names, "restored inventory tree differs from manifest")
    tree.read(custody.MANIFEST_NAME, len(manifest_raw), hashlib.sha256(manifest_raw).hexdigest())


def _numeric_times(tree, relative, names):
    times, values = {}, set()
    for name in names:
        if name == "0":
            continue
        try:
            Decimal(name, context=Context(traps=[InvalidOperation]))
        except InvalidOperation:
            continue
        number = custody._time(name)
        custody.require(number not in values, "numeric time alias in local inventory")
        values.add(number)
        times[name] = number
        with tree.directory(relative + "/" + name):
            pass
    return times


def _local_tree(tree, manifest):
    case, latest, ranks = manifest["source"]["casePath"], manifest["latestTime"], manifest["rankCount"]
    expected_files = {row["path"] for row in manifest["files"]}
    expected_times = {name[len(case) + 1:].split("/")[1] for name in expected_files} | {latest}
    names = tree.listing(case)
    processors = {name for name in names if name.startswith("processor")}
    custody.require(processors == {f"processor{rank}" for rank in range(ranks)},
                    "local processor rank set differs from authenticated manifest")
    combined = _numeric_times(tree, case, names)
    custody.require(set(combined) == expected_times and max(combined, key=combined.get) == latest,
                    "local reconstructed time set or latest time differs from manifest")
    actual_files = set()

    def collect(relative, suffix=""):
        folder = relative + ("/" + suffix if suffix else "")
        children = tree.listing(folder)
        if not suffix:
            custody.require({"U", "p"} <= set(children), "old processor time requires U and p")
        for child in children:
            member = suffix + "/" + child if suffix else child
            if member in custody.FIELD_DIRS:
                collect(relative, member)
            else:
                name = relative + "/" + member
                custody.require(member in custody.FIELDS and name in expected_files,
                                "unapproved or unlisted old processor field")
                custody.require(len(actual_files) < custody.MAX_FILES, "local processor file count exceeds bound")
                actual_files.add(name)

    def preserved(relative, children, times, partitions=()):
        for name in children:
            if name not in times and name not in partitions:
                tree.preserve(relative + "/" + name)
        for field in ("U", "p"):
            tree.witness(relative + "/" + latest + "/" + field)

    preserved(case, names, combined, processors)
    for rank in range(ranks):
        relative = f"{case}/processor{rank}"
        children = tree.listing(relative)
        times = _numeric_times(tree, relative, children)
        custody.require(times == combined, "processor and reconstructed numeric time sets differ")
        preserved(relative, children, times)
        for time in sorted(times):
            if time != latest:
                collect(relative + "/" + time)
    custody.require(actual_files == expected_files, "local processor fields are missing from the exact inventory")


def verify_local_processor_inventory(job_root: Path, frame: RestoredProcessorFrame) -> dict:
    """Verify one locked, closed job against its still-leased remote restore.

    Local mode/uid/gid/mtime_ns must equal the authenticated original metadata.
    Scratch metadata is checked for safe extraction and pinned across reads,
    rather than confused with original metadata. The digest includes the full
    local stat identities (including ctime_ns, never atime), directory listings,
    preserved witnesses, canonical manifest and authenticated scope/receipt.
    Fresh scratch inode/timestamp choices do not affect that local digest.
    Closure, lock ownership, DB custody and authorization remain caller duties.
    """
    manifest, proof, manifest_raw, proof_raw = _frame(frame)
    _absolute(job_root)
    custody.require(job_root.parent.name == "jobs" and job_root.name == manifest["source"]["engineJobId"],
                    "local root is not the exact engine job UUID under jobs")
    restored = frame.directory
    data_root = job_root.parent.parent
    custody.require(not restored.is_relative_to(data_root) and not data_root.is_relative_to(restored),
                    "processor restore must be independent of solver data")
    try:
        with _root(job_root) as (local_fd, local_path_check, ancestors), _root(restored) as (remote_fd, remote_path_check, _):
            local, remote = _Tree(local_fd), _Tree(remote_fd, scratch=True)
            remote_root = os.fstat(remote_fd)
            custody.require(remote_root.st_uid == os.geteuid() and stat.S_IMODE(remote_root.st_mode) == 0o700,
                            "processor restore root is not private scratch")
            _restored_tree(remote, manifest_raw, manifest)
            _local_tree(local, manifest)
            for row in manifest["files"]:
                remote.read(row["path"], row["byteSize"], row["sha256"])
                local.read(row["path"], row["byteSize"], row["sha256"], original=row)
            custody.require(not local.inodes.keys() & remote.inodes.keys(),
                            "processor restore aliases the original inventory")
            inventory_sha = hashlib.sha256(_canonical({
                "version": 1, "jobRoot": str(job_root), "ancestors": ancestors,
                "scopeSha256": proof["scopeSha256"], "receiptSha256": proof["receiptSha256"],
                "manifest": manifest, "local": local.snapshot(),
            })).hexdigest()
            remote.recheck()
            local.recheck()
            local_path_check()
            remote_path_check()
            custody.require(frame.directory == restored and _canonical(frame.manifest) == manifest_raw
                            and _canonical(frame.proof) == proof_raw, "supplied processor frame changed")
    except OSError as exc:
        raise custody.CustodyRefused("processor inventory path unavailable or changed") from exc
    return {
        "version": 1, "casePath": manifest["source"]["casePath"],
        "scopeSha256": proof["scopeSha256"], "receiptSha256": proof["receiptSha256"],
        "fileCount": len(manifest["files"]), "byteSize": sum(row["byteSize"] for row in manifest["files"]),
        "latestTime": manifest["latestTime"], "rankCount": manifest["rankCount"],
        "inventorySha256": inventory_sha, "authorizesCleanup": False,
    }
