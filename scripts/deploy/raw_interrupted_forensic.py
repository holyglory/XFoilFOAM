"""Private raw-only operator library; deliberately no CLI or live-source adapter.

The trusted driver supplies exact independent scope/binding/inventory pins and
``authority(scope)``: a context manager holding authenticated job, assignment,
stop, DB and engine locks. It yields a zero-argument revalidation function.
It must prove the selected unpublished ownership, stopped producer/namespace,
and the complete selected mesh closure. JSON assertions are NOT that authority.
For cloud operations ``cloud(scope)`` must hold the existing authenticated hub
operator binding, check the configured bucket and confirmed workload account,
and yield the existing configured native EvidenceObjectStore. No credentials,
roles, routes or caller-selected buckets are introduced here.

inspect_source -> independently review/pin inventory -> encode -> copy_to_google
-> independently pin receipt -> restore_from_google. Every restore is new and
authenticates ALL bytes. Symlinks survive ONLY as inventory metadata: no restore
creates/follows them. This is a forensic outer envelope, never engine evidence,
an interrupted-package registration, a result, a claim or a cleanup receipt.
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import posixpath
import re
import stat
import struct
import tarfile
import tempfile
import zlib

# The private, hash-pinned SSH bootstrap can supply this already verified module
# in memory. HZ must not need a helper file, bytecode cache or temporary tree.
if "_pinned_raw_contract" in globals():
    base = _pinned_raw_contract
else:
    _spec = importlib.util.spec_from_file_location("_raw_forensic_contract", Path(__file__).with_name("backup-held-hz-evidence.py"))
    base = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(base)
require = base.require
PURPOSE = "raw-interrupted-forensic-copy-v1"
PREFIX = base.FORENSIC_PREFIX + "/raw-interrupted/v2"
FORMAT = "raw-interrupted-ustar-gzip-v2"
SUFFIX = ".raw-forensic.tar.gz"
MAX_JSON = 16 * 1024**2
MAX_ENTRIES = 100_000
MAX_BYTES = 16 * 1024**3
MAX_STREAM = MAX_BYTES + 2 * MAX_JSON + MAX_ENTRIES * 1024
MAX_ENVELOPE = MAX_STREAM + (MAX_STREAM + 999) // 1000 + 65536
GZIP_HEADER = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff"
PARALLEL_GZIP_MIN_BYTES = 64 * 1024**2
DEFLATE_BLOCK_BYTES = 1024**2
DEFLATE_WORKERS = 4
DEFLATE_IN_FLIGHT = 2 * DEFLATE_WORKERS
SCOPE = "forensic_scope.json"
INVENTORY = "forensic_inventory.json"
REFUSED = "Raw forensic operation refused; original custody remains required"
MESH_LINK = r"meshes/[A-Za-z0-9][A-Za-z0-9_-]*/recipe-[a-f0-9]{64}/constant/polyMesh"
_AUTHORITY = ContextVar("raw_forensic_authority", default=None)
_CLOUD = ContextVar("raw_forensic_cloud", default=None)


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False) + "\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def parsed(raw, pin):
    base._digest(pin)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_JSON and sha(raw) == pin, "independent JSON pin differs")
    value = json.loads(raw, object_pairs_hook=base._unique_pairs)
    require(canonical(value) == raw, "JSON must use exact canonical bytes")
    return value


def relative(path):
    require(type(path) is str and 0 < len(path) <= 240 and "\\" not in path
            and all(32 <= ord(c) < 127 for c in path)
            and all(p not in {"", ".", ".."} and len(p) <= 100 for p in path.split("/")), "unsafe path")
    for part in path.split("/"):
        require((not part.startswith(".") or re.fullmatch(r"\.engine_evidence\.tar\.zst\.[a-f0-9]{32}\.tmp", part)) and not re.search(
            r"(?i)(^|[_.-])(credentials?|settings|secrets?|service.account|id_rsa|id_ed25519)([_.-]|$)|\.(pem|key)$", part),
            "private configuration is outside raw scope")
    require(path.split("/")[0] in {"cases", "meshes"}, "only job cases and meshes are supported")
    return path


def scope_input(raw, pins):
    base._keys(pins, "scopeSha256 bindingSha256")
    base._digest(pins["bindingSha256"])
    scope = parsed(raw, pins["scopeSha256"])
    base._keys(scope, "schemaVersion purpose binding selection")
    require(type(scope["schemaVersion"]) is int and scope["schemaVersion"] == 1 and scope["purpose"] == PURPOSE,
            "wrong forensic purpose")
    b = scope["binding"]
    base._keys(b, "sourceInstanceId registeredSolverId engineJobId engineSourceSha256 assignmentSignature epochId generationId promiseId units completedCases stop")
    require(sha(canonical(b)) == pins["bindingSha256"], "independent authenticated binding differs")
    base._instance(b["sourceInstanceId"])
    for key in ("registeredSolverId", "engineJobId", "epochId", "generationId", "promiseId"):
        base._uuid(b[key])
    for key in ("engineSourceSha256", "assignmentSignature"):
        base._digest(b[key])
    require(type(b["units"]) is list and 0 < len(b["units"]) <= 512, "invalid ordered assignment units")
    units, tokens = set(), set()
    for unit in b["units"]:
        base._keys(unit, "unitId token alpha")
        for key in ("unitId", "token"):
            base._uuid(unit[key])
        require(unit["unitId"] not in units and unit["token"] not in tokens and type(unit["alpha"]) in (int, float)
                and -180 <= unit["alpha"] <= 180, "invalid unit identity")
        units.add(unit["unitId"])
        tokens.add(unit["token"])
    base._integer(b["completedCases"], 0)
    require(b["completedCases"] < len(units), "no unpublished next angle")
    stop = b["stop"]
    base._keys(stop, "simJobId assignmentSignature sequence contentSignature stoppedEngineJobId")
    require(stop["simJobId"] == stop["stoppedEngineJobId"] == b["engineJobId"]
            and stop["assignmentSignature"] == b["assignmentSignature"], "stop scope differs")
    base._integer(stop["sequence"])
    base._digest(stop["contentSignature"])
    s = scope["selection"]
    base._keys(s, "kind roots unitId")
    roots = s["roots"]
    require(type(roots) is list and 0 < len(roots) <= 64 and len(set(roots)) == len(roots), "invalid scope roots")
    for path in roots:
        relative(path)
    require(not any(a != b and b.startswith(a + "/") for a in roots for b in roots), "overlapping roots")
    if s["kind"] == "whole-unreported-job":
        require(roots == ["cases", "meshes"] and s["unitId"] is None and b["completedCases"] == 0,
                "whole job scope is not zero-output")
    else:
        require(s["kind"] == "next-unreported-angle" and s["unitId"] == b["units"][b["completedCases"]]["unitId"]
                and re.fullmatch(r"cases/[A-Za-z0-9_.-]+/transient_a" + str(b["completedCases"]), roots[0])
                and all(re.fullmatch(r"meshes/[A-Za-z0-9_.-]+", p) or re.fullmatch(MESH_LINK, p)
                        for p in roots[1:]), "unpublished angle scope differs")
    return scope


@contextmanager
def authorized(raw, pins, authority):
    scope = scope_input(raw, pins)
    require(callable(authority), "authenticated source authority is required")
    held = _AUTHORITY.get()
    if held:
        require(held[:2] == (pins["scopeSha256"], authority), "nested source authority differs")
        require(held[2]() is True, "source authority changed")
        yield scope, held[2]
        require(held[2]() is True, "source authority changed")
        return
    with authority(scope) as recheck:
        require(callable(recheck) and recheck() is True, "source authority refused")
        token = _AUTHORITY.set((pins["scopeSha256"], authority, recheck))
        try:
            yield scope, recheck
            require(canonical(scope) == raw and recheck() is True, "source authority changed")
        finally:
            _AUTHORITY.reset(token)


@contextmanager
def cloud_store(cloud, scope):
    require(callable(cloud), "authenticated hub binding is required")
    held = _CLOUD.get()
    if held:
        require(held[:2] == (sha(canonical(scope)), cloud), "nested cloud authority differs")
        yield held[2]
        return
    with cloud(scope) as store:
        token = _CLOUD.set((sha(canonical(scope)), cloud, store))
        try:
            yield store
        finally:
            _CLOUD.reset(token)


@contextmanager
def directory(path, *, private=False):
    path = Path(path)
    require(path.is_absolute() and ".." not in path.parts, "absolute unlinked directory required")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for name in path.parts[1:]:
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        st = os.fstat(fd)
        require(st.st_uid == os.geteuid() and (not private or stat.S_IMODE(st.st_mode) == 0o700), "directory ownership differs")
        yield fd
        # Reopen by name without following links. The held descriptor alone
        # would miss a directory renamed/replaced during the operation.
        check = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
        try:
            for name in path.parts[1:]:
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=check)
                os.close(check)
                check = child
            require(os.path.samestat(st, os.fstat(check)), "directory path identity changed")
        finally:
            os.close(check)
    finally:
        os.close(fd)


@contextmanager
def opened(root, path, *, flags=os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK):
    parts = relative(path).split("/")
    fd = os.dup(root)
    try:
        for name in parts[:-1]:
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        child = os.open(parts[-1], flags, dir_fd=fd)
        try:
            before = os.fstat(child)
            yield child, before
            require(base._identity(before) == base._identity(os.fstat(child))
                    == base._identity(os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)), "source identity changed")
        finally:
            os.close(child)
    finally:
        os.close(fd)


def snapshot(root, scope):
    rows, stamps = [], {"": base._identity(os.fstat(root))}
    device = os.fstat(root).st_dev
    total_bytes = 0

    def visit(parent, name, path):
        nonlocal total_bytes
        relative(path)
        st = os.stat(name, dir_fd=parent, follow_symlinks=False)
        require(st.st_dev == device and st.st_uid == os.geteuid(), "foreign source ownership/device")
        stamps[path] = base._identity(st)
        require(len(stamps) <= MAX_ENTRIES, "raw inventory exceeds bounds")
        if stat.S_ISDIR(st.st_mode):
            rows.append({"path": path, "kind": "directory"})
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            try:
                require(base._identity(os.fstat(fd)) == stamps[path], "directory identity changed")
                for child in sorted(os.listdir(fd)):
                    visit(fd, child, path + "/" + child)
                require(base._identity(os.fstat(fd)) == stamps[path], "directory changed during inventory")
            finally:
                os.close(fd)
        elif stat.S_ISLNK(st.st_mode):
            rows.append({"path": path, "kind": "symlink", "target": os.readlink(name, dir_fd=parent)})
        else:
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "special/shared source file")
            total_bytes += st.st_size
            require(0 <= st.st_size <= total_bytes <= MAX_BYTES, "raw bytes exceed bounds")
            with opened(root, path) as (fd, before):
                require(base._identity(before) == stamps[path], "file identity changed")
                size, digest, _ = base._file_digests(fd, st.st_size)
            require(size == st.st_size, "file size changed")
            rows.append({"path": path, "kind": "file", "byteSize": size, "sha256": digest})
        require(base._identity(os.stat(name, dir_fd=parent, follow_symlinks=False)) == stamps[path], "source entry changed")

    for path in scope["selection"]["roots"]:
        parts = path.split("/")
        fd = os.dup(root)
        try:
            for index, name in enumerate(parts[:-1]):
                fd2 = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = fd2
                stamps["/".join(parts[:index + 1])] = base._identity(os.fstat(fd))
            visit(fd, parts[-1], path)
        finally:
            os.close(fd)
    rows.sort(key=lambda r: r["path"])
    validate_rows(rows, scope)
    require(base._identity(os.fstat(root)) == stamps[""], "job directory changed")
    return rows, stamps


def link_target(row, scope):
    """Resolve metadata only. Never open, dereference or rewrite this target."""
    target = row["target"]
    require(type(target) is str and target and "\\" not in target
            and all(32 <= ord(c) < 127 for c in target), "unsafe link metadata")
    if target.startswith("/"):
        prefix = "/data/airfoilfoam/jobs/" + scope["binding"]["engineJobId"] + "/"
        require(target.startswith(prefix) and row["path"].startswith("cases/")
                and row["path"].endswith("/constant/polyMesh"), "absolute link source or job differs")
        target = target[len(prefix):]
        require(re.fullmatch(MESH_LINK, target), "absolute link is not an exact job mesh recipe")
        return target
    return posixpath.normpath(posixpath.join(posixpath.dirname(row["path"]), target))


def validate_rows(rows, scope):
    require(type(rows) is list and 0 < len(rows) <= MAX_ENTRIES, "invalid inventory size")
    mapped = {}
    total = 0
    for row in rows:
        require(type(row) is dict, "invalid inventory row")
        path = relative(row.get("path"))
        require(path not in mapped and any(path == r or path.startswith(r + "/") for r in scope["selection"]["roots"]), "unscoped/duplicate path")
        kind = row.get("kind")
        base._keys(row, "path kind" + (" byteSize sha256" if kind == "file" else " target" if kind == "symlink" else ""))
        require(kind in {"file", "directory", "symlink"}, "unsupported inventory kind")
        if kind == "file":
            base._integer(row["byteSize"], 0)
            base._digest(row["sha256"])
            total += row["byteSize"]
        mapped[path] = row
    require(total <= MAX_BYTES and any(r["kind"] == "file" for r in rows), "raw bytes exceed bounds or are absent")
    require(all(r in mapped and mapped[r]["kind"] == "directory" for r in scope["selection"]["roots"]), "selected directory is missing")
    for path, row in mapped.items():
        for parent in Path(path).parents:
            name = parent.as_posix()
            if name in mapped:
                require(mapped[name]["kind"] == "directory", "entry is beneath a non-directory")
        if row["kind"] == "symlink":
            seen = {path}
            while row["kind"] == "symlink":
                target = link_target(row, scope)
                require(target in mapped and target not in seen, "link escapes selected closure or cycles")
                require(not row["target"].startswith("/") or mapped[target]["kind"] == "directory",
                        "absolute mesh target is not an inventoried real directory")
                seen.add(target)
                row = mapped[target]
    require([r["path"] for r in rows] == sorted(mapped), "inventory order differs")


def inspect_source(job_root, scope_bytes, *, pins, authority):
    with authorized(scope_bytes, pins, authority) as (scope, _), directory(job_root) as root:
        require(Path(job_root).name == scope["binding"]["engineJobId"], "job root differs")
        rows, before = snapshot(root, scope)
        require(snapshot(root, scope) == (rows, before), "source changed between inventories")
        return canonical({"schemaVersion": 1, "purpose": PURPOSE, "scopeSha256": pins["scopeSha256"], "entries": rows})


def inventory_input(raw, pin, scope, scope_sha):
    inv = parsed(raw, pin)
    base._keys(inv, "schemaVersion purpose scopeSha256 entries")
    require(type(inv["schemaVersion"]) is int and inv["schemaVersion"] == 1
            and inv["purpose"] == PURPOSE and inv["scopeSha256"] == scope_sha, "inventory provenance differs")
    validate_rows(inv["entries"], scope)
    return inv["entries"]


def stream_size(scope_bytes, inventory_bytes):
    """Exact USTAR record length, derived only from approved metadata/files."""
    rows = json.loads(inventory_bytes, object_pairs_hook=base._unique_pairs)["entries"]
    sizes = [len(scope_bytes), len(inventory_bytes), *[row["byteSize"] for row in rows if row["kind"] == "file"]]
    size = sum(512 + ((n + 511) // 512) * 512 for n in sizes) + 1024
    result = ((size + 10239) // 10240) * 10240
    require(0 < result <= MAX_STREAM, "approved stream exceeds bounds")
    return result


def envelope_limit(stream_bytes):
    base._integer(stream_bytes)
    require(stream_bytes <= MAX_STREAM, "approved stream exceeds bounds")
    return stream_bytes + (stream_bytes + 999) // 1000 + 65536


def envelope_proof(proof, scope_bytes, inventory_bytes, pins, inventory_sha256):
    base._keys(proof, "scopeSha256 inventorySha256 envelopeFormat envelopeSha256 envelopeBytes streamSha256 streamBytes authorizesRegistration authorizesCleanup")
    for key in ("envelopeSha256", "streamSha256"):
        base._digest(proof[key])
    base._integer(proof["envelopeBytes"])
    require(proof["scopeSha256"] == pins["scopeSha256"] and proof["inventorySha256"] == inventory_sha256
            and proof["envelopeFormat"] == FORMAT and type(proof["streamBytes"]) is int
            and proof["streamBytes"] == stream_size(scope_bytes, inventory_bytes)
            and 18 <= proof["envelopeBytes"] <= envelope_limit(proof["streamBytes"])
            and proof["authorizesRegistration"] is False and proof["authorizesCleanup"] is False,
            "compressed envelope pins differ from approved inventory")
    return proof


def cloud_metadata(pins, inventory_sha256, proof):
    return {"scope-sha256": pins["scopeSha256"], "inventory-sha256": inventory_sha256,
            "envelope-format": FORMAT, "stream-sha256": proof["streamSha256"], "stream-byte-size": str(proof["streamBytes"])}


def _deflate_block(block, history, final):
    # Raw DEFLATE has no dictionary header. The ordinary decoder already has
    # these exact preceding USTAR bytes in its sliding window. A sync flush
    # ends a non-final block on a byte boundary without terminating the stream.
    compressor = zlib.compressobj(9, wbits=-zlib.MAX_WBITS, zdict=history)
    return compressor.compress(block) + compressor.flush(zlib.Z_FINISH if final else zlib.Z_SYNC_FLUSH)


@contextmanager
def _gzip_writer(stored, stream_bytes):
    """Yield a write function for one v2 member of exactly the approved size."""
    if stream_bytes < PARALLEL_GZIP_MIN_BYTES:
        with gzip.GzipFile(filename="", mode="wb", fileobj=stored, compresslevel=9, mtime=0) as compressed:
            yield compressed.write
        return

    stored.write(GZIP_HEADER)
    pending = deque()
    buffer = bytearray()
    remaining, crc, history = stream_bytes, 0, b""

    def emit():
        # Only the caller writes to the authenticated sink. A view keeps its
        # 64 KiB transport slicing from copying the remainder on each frame.
        stored.write(memoryview(pending.popleft().result()))

    def write(data):
        nonlocal remaining, crc, history
        require(len(data) <= remaining, "TAR exceeds approved inventory bound")
        crc = zlib.crc32(data, crc)
        view = memoryview(data)
        while view:
            take = min(len(view), DEFLATE_BLOCK_BYTES - len(buffer))
            buffer.extend(view[:take])
            view = view[take:]
            remaining -= take
            if len(buffer) == DEFLATE_BLOCK_BYTES or remaining == 0:
                # Bound queued, running AND completed blocks even if the first
                # worker is slow or the controller stops reading.
                pending.append(pool.submit(_deflate_block, bytes(buffer), history, remaining == 0))
                history = bytes(buffer[-32768:])
                buffer.clear()
                if len(pending) == DEFLATE_IN_FLIGHT:
                    emit()
        return len(data)

    pool = ThreadPoolExecutor(max_workers=DEFLATE_WORKERS, thread_name_prefix="raw-deflate")
    try:
        yield write
        require(remaining == 0, "TAR shorter than approved inventory")
        while pending:
            emit()
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
        pending.clear()
    # Gzip's ISIZE wraps at 4 GiB. Separate full-length pins remain mandatory.
    stored.write(struct.pack("<II", crc, stream_bytes & 0xFFFFFFFF))


def stream_capture(job_root, scope_bytes, inventory_bytes, output, *, pins, inventory_sha256, authority):
    """Read-only source encoder: deterministic gzip of the exact bounded TAR.

    No path is created or modified. A trusted controller must authenticate the
    stream, fully restore it, and obtain the final paired identity recheck before
    sealing it as a captured snapshot. This return value alone is not that seal.
    """
    with authorized(scope_bytes, pins, authority) as (scope, _), directory(job_root) as root:
        require(Path(job_root).name == scope["binding"]["engineJobId"], "job root differs")
        rows = inventory_input(inventory_bytes, inventory_sha256, scope, pins["scopeSha256"])
        actual, before = snapshot(root, scope)
        require(actual == rows, "independently reviewed inventory differs")
        limit = stream_size(scope_bytes, inventory_bytes)
        class Stored:
            size = 0
            digest = hashlib.sha256()
            def write(self, data):
                self.size += len(data)
                require(self.size <= envelope_limit(limit), "compressed envelope exceeds bounds")
                written = output.write(data)
                require(written == len(data), "incomplete envelope stream write")
                self.digest.update(data)
                return written
            def flush(self):
                output.flush()
        stored = Stored()
        class Stream:
            size = 0
            digest = hashlib.sha256()
            def write(self, data):
                self.size += len(data)
                require(self.size <= limit, "TAR exceeds approved inventory bound")
                self.digest.update(data)
                return compress(data)
            def flush(self):
                pass  # No chunk-dependent Z_SYNC_FLUSH records in the envelope.
        stream = Stream()
        with _gzip_writer(stored, limit) as compress:
            with tarfile.open(fileobj=stream, mode="w|", format=tarfile.USTAR_FORMAT) as tar:
                for name, raw in ((SCOPE, scope_bytes), (INVENTORY, inventory_bytes)):
                    info = tarfile.TarInfo(name)
                    info.size, info.mode = len(raw), 0o400
                    tar.addfile(info, io.BytesIO(raw))
                for row in rows:
                    if row["kind"] == "file":
                        info = tarfile.TarInfo("files/" + row["path"])
                        info.size, info.mode = row["byteSize"], 0o400
                        with opened(root, row["path"]) as (fd, st), os.fdopen(os.dup(fd), "rb") as source:
                            require(base._identity(st) == before[row["path"]], "source file changed before encoding")
                            tar.addfile(info, source)
                            require(not source.read(1), "source grew during encoding")
        stored.flush()
        require(stream.size == limit, "TAR length differs from approved inventory")
        require(snapshot(root, scope) == (actual, before), "source changed during encoding")
        return {"scopeSha256": pins["scopeSha256"], "inventorySha256": inventory_sha256,
                "envelopeFormat": FORMAT, "envelopeSha256": stored.digest.hexdigest(), "envelopeBytes": stored.size,
                "streamSha256": stream.digest.hexdigest(), "streamBytes": stream.size,
                "authorizesRegistration": False, "authorizesCleanup": False}


def encode(job_root, scope_bytes, inventory_bytes, destination, *, pins, inventory_sha256, authority):
    with authorized(scope_bytes, pins, authority) as (scope, _), directory(job_root) as root:
        require(Path(job_root).name == scope["binding"]["engineJobId"], "job root differs")
        rows = inventory_input(inventory_bytes, inventory_sha256, scope, pins["scopeSha256"])
        actual, before = snapshot(root, scope)
        require(actual == rows, "independently reviewed inventory differs")
        destination = Path(destination)
        require(not destination.is_relative_to(Path(job_root)), "output is inside source job")
        require(destination.name.endswith(SUFFIX), "use an explicit compressed raw forensic envelope name")
        with directory(destination.parent, private=True), tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
            archive = Path(scratch) / ("snapshot" + SUFFIX)
            with archive.open("xb") as output:
                proof = stream_capture(job_root, scope_bytes, inventory_bytes, output,
                    pins=pins, inventory_sha256=inventory_sha256, authority=authority)
                output.flush()
                os.fsync(output.fileno())
            archive.chmod(0o400)
            restore(archive, scope_bytes, inventory_bytes, Path(scratch) / "verify", pins=pins,
                    inventory_sha256=inventory_sha256, envelope_sha256=proof["envelopeSha256"],
                    envelope_bytes=proof["envelopeBytes"], stream_sha256=proof["streamSha256"],
                    stream_bytes=proof["streamBytes"], authority=authority)
            require(snapshot(root, scope) == (actual, before), "source changed during encoding")
            os.link(archive, destination, follow_symlinks=False)
            with directory(destination.parent, private=True) as parent:
                os.fsync(parent)
            return proof


def _inflate_verified(source_fd, output, *, stream_sha256, stream_bytes):
    """One fixed-header gzip member, exact bounded output, CRC/ISIZE and EOF.

    No gzip convenience reader (which accepts concatenation), unlimited flush,
    auto-detection or extraction is used. Inventory authenticates the exact
    expansion size before this function is entered.
    """
    decoder, digest, size = zlib.decompressobj(16 + zlib.MAX_WBITS), hashlib.sha256(), 0
    os.lseek(source_fd, 0, os.SEEK_SET)
    try:
        with os.fdopen(os.dup(source_fd), "rb") as source:
            header = source.read(10)
            require(header == GZIP_HEADER, "gzip header is not deterministic forensic format")
            pending = header
            while True:
                if not pending:
                    pending = source.read(64 * 1024)
                require(pending, "gzip is truncated")
                block = decoder.decompress(pending, min(1024 * 1024, stream_bytes - size + 1))
                size += len(block)
                require(size <= stream_bytes, "gzip exceeds approved inventory expansion")
                require(output.write(block) == len(block), "incomplete decompressed stream write")
                digest.update(block)
                require(not decoder.unused_data, "concatenated or trailing gzip bytes")
                if decoder.eof:
                    require(not decoder.unconsumed_tail and source.read(1) == b"", "trailing gzip bytes")
                    break
                tail = decoder.unconsumed_tail
                require(block or len(tail) < len(pending), "gzip made no bounded progress")
                pending = tail
        require(size == stream_bytes and digest.hexdigest() == stream_sha256, "decompressed stream pins differ")
        output.flush()
        os.fsync(output.fileno())
    except zlib.error:
        raise ValueError(REFUSED) from None


def restore(archive, scope_bytes, inventory_bytes, destination, *, pins, inventory_sha256,
            envelope_sha256, envelope_bytes, stream_sha256, stream_bytes, authority):
    with authorized(scope_bytes, pins, authority) as (scope, _):
        rows = inventory_input(inventory_bytes, inventory_sha256, scope, pins["scopeSha256"])
        proof = envelope_proof({"scopeSha256": pins["scopeSha256"], "inventorySha256": inventory_sha256,
            "envelopeFormat": FORMAT, "envelopeSha256": envelope_sha256, "envelopeBytes": envelope_bytes,
            "streamSha256": stream_sha256, "streamBytes": stream_bytes,
            "authorizesRegistration": False, "authorizesCleanup": False}, scope_bytes, inventory_bytes, pins, inventory_sha256)
        archive, destination = Path(archive), Path(destination)
        require(all(p.name != scope["binding"]["engineJobId"] for p in (destination, *destination.parents)), "restore is inside solver job")
        with directory(archive.parent, private=True) as parent, base._regular(parent, archive.name, envelope_bytes) as (fd, before):
            require(base._file_digests(fd, envelope_bytes)[:2] == (envelope_bytes, envelope_sha256), "envelope digest differs")
            # Authenticate the entire exact expansion BEFORE creating the
            # restore directory. This scratch is controller/Hub only, never HZ.
            with tempfile.TemporaryDirectory(dir=archive.parent) as scratch:
                tar_path = Path(scratch) / "verified.tar"
                with tar_path.open("xb") as output:
                    os.fchmod(output.fileno(), 0o400)
                    _inflate_verified(fd, output, stream_sha256=stream_sha256, stream_bytes=stream_bytes)
                with directory(Path(scratch), private=True) as unpacked, base._regular(unpacked, tar_path.name, stream_bytes) as (tar_fd, tar_before):
                    require(base._file_digests(tar_fd, stream_bytes)[:2] == (stream_bytes, stream_sha256), "decompressed disk bytes differ")
                    os.lseek(tar_fd, 0, os.SEEK_SET)
                    _restore_tar(tar_fd, scope_bytes, inventory_bytes, rows, destination)
                    require(base._identity(tar_before) == base._identity(os.fstat(tar_fd)), "decompressed stream identity changed")
            require(base._identity(before) == base._identity(os.fstat(fd)), "envelope identity changed")
            # Empty source directories and ALL link records survive in the exact
            # inventory. No link is ever made, traversed or used as a write path.
            return {**proof,
                    "restoredFiles": sum(r["kind"] == "file" for r in rows),
                    "verifiedLinks": sum(r["kind"] == "symlink" for r in rows)}


def _restore_tar(fd, scope_bytes, inventory_bytes, rows, destination):
    with directory(destination.parent, private=True) as parent:
        os.mkdir(destination.name, mode=0o700, dir_fd=parent)
    expected = [(SCOPE, scope_bytes), (INVENTORY, inventory_bytes)] + [
        ("files/" + r["path"], r) for r in rows if r["kind"] == "file"]
    with directory(destination, private=True) as restored, os.fdopen(os.dup(fd), "rb") as source, tarfile.open(fileobj=source, mode="r:") as tar:
        for row in rows:
            if row["kind"] == "directory":
                os.close(make_dirs(restored, "files/" + row["path"]))
        end = 0
        for name, value in expected:
            member = tar.next()
            require(member is not None and member.name == name and member.type == tarfile.REGTYPE
                    and not member.pax_headers and member.size == (len(value) if type(value) is bytes else value["byteSize"]), "envelope members differ")
            extracted = tar.extractfile(member)
            digest, size = hashlib.sha256(), 0
            parent = make_dirs(restored, posixpath.dirname(name))
            try:
                output_fd = os.open(posixpath.basename(name), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400, dir_fd=parent)
            finally:
                os.close(parent)
            with os.fdopen(output_fd, "wb") as output:
                while chunk := extracted.read(1024 * 1024):
                    size += len(chunk)
                    digest.update(chunk)
                    require(output.write(chunk) == len(chunk), "incomplete restored member write")
                output.flush()
                os.fsync(output.fileno())
            require(size == member.size and digest.hexdigest() == (sha(value) if type(value) is bytes else value["sha256"]), "restored member digest differs")
            end = ((member.offset_data + member.size + 511) // 512) * 512
        require(tar.next() is None, "extra envelope member")
        source.seek(end)
        tail = source.read(10240 + 1024)
        require(1024 <= len(tail) <= 10240 and not any(tail) and not source.read(1), "envelope EOF differs")
        check_restored(restored, {name: (len(v), sha(v)) if type(v) is bytes else (v["byteSize"], v["sha256"])
                                  for name, v in expected})


def make_dirs(root, path):
    """Owner-only descriptor-relative writes; never follow a restored link."""
    fd = os.dup(root)
    try:
        for name in path.split("/") if path else []:
            require(name not in {"", ".", ".."}, "unsafe restore component")
            try:
                os.mkdir(name, 0o700, dir_fd=fd)
            except FileExistsError:
                pass
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
            st = os.fstat(fd)
            require(st.st_uid == os.geteuid() and stat.S_IMODE(st.st_mode) == 0o700, "restore directory is not private")
        return os.dup(fd)
    finally:
        os.close(fd)


def check_restored(root, expected):
    remaining = dict(expected)
    def visit(fd, prefix):
        before = base._identity(os.fstat(fd))
        for name in sorted(os.listdir(fd)):
            path = prefix + name
            st = os.stat(name, dir_fd=fd, follow_symlinks=False)
            require(st.st_uid == os.geteuid(), "restored owner differs")
            if stat.S_ISDIR(st.st_mode):
                require(stat.S_IMODE(st.st_mode) == 0o700, "restored directory is not private")
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    visit(child, path + "/")
                finally:
                    os.close(child)
            else:
                require(path in remaining, "unexpected restored entry")
                size, digest = remaining.pop(path)
                with base._regular(fd, name, size) as (source, _):
                    require(base._file_digests(source, size)[:2] == (size, digest), "restored disk bytes differ")
        require(base._identity(os.fstat(fd)) == before, "restored directory changed")
        os.fsync(fd)
    visit(root, "")
    require(not remaining, "restored files are missing")


def check_blob(store, blob, ref, metadata, etag=None):
    base._keys(ref, "bucket key generation sha256 byteSize crc32c")
    base._digest(ref["sha256"])
    base._integer(ref["byteSize"])
    require(ref["bucket"] == store.bucket_name == os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET")
            and store.object_prefix == base.FORENSIC_PREFIX and ref["key"].startswith(PREFIX + "/")
            and type(ref["generation"]) is str and re.fullmatch(r"[1-9][0-9]{0,19}", ref["generation"])
            and int(ref["generation"]) <= 18_446_744_073_709_551_615, "configured cloud identity differs")
    expected = {**metadata, "sha256": ref["sha256"], "byte-size": str(ref["byteSize"]), "purpose": PURPOSE}
    kwargs = {"if_generation_match": int(ref["generation"]), "timeout": store.timeout_seconds}
    if etag is not None:
        kwargs["if_etag_match"] = etag
    blob.reload(**kwargs)
    require(str(blob.generation) == ref["generation"] and blob.size == ref["byteSize"]
            and blob.crc32c == ref["crc32c"] and blob.metadata == expected
            and blob.content_type == "application/octet-stream"
            and not getattr(blob, "content_encoding", None) and bool(blob.etag), "remote forensic identity differs")
    return blob.etag


def fresh_download(store, ref, metadata, destination):
    require(type(ref["byteSize"]) is int and 0 < ref["byteSize"] <= (
        MAX_JSON if ref["key"].endswith(".json") else MAX_ENVELOPE), "cloud object exceeds bounds")
    blob = store.client.bucket(store.bucket_name).blob(ref["key"], generation=int(ref["generation"]))
    etag = check_blob(store, blob, ref, metadata)
    with Path(destination).open("xb") as output:
        os.fchmod(output.fileno(), 0o400)
        class Bounded:
            size = 0
            def write(self, data):
                self.size += len(data)
                require(self.size <= ref["byteSize"], "cloud download exceeds exact size")
                return output.write(data)
            def __getattr__(self, name):
                return getattr(output, name)
        bounded = Bounded()
        blob.download_to_file(bounded, if_generation_match=int(ref["generation"]), if_etag_match=etag,
            checksum="crc32c", raw_download=True, retry=None, timeout=store.timeout_seconds)
        output.flush()
        os.fsync(output.fileno())
        require(bounded.size == ref["byteSize"], "cloud download is incomplete")
    with Path(destination).open("rb") as source:
        require(base._file_digests(source.fileno(), ref["byteSize"])
                == (ref["byteSize"], ref["sha256"], ref["crc32c"]), "fresh cloud bytes differ")
    check_blob(store, blob, ref, metadata, etag)
    return blob, etag


def _remote(store, path, key, metadata, verify_download=None):
    require(store.bucket_name == os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET")
            and store.object_prefix == base.FORENSIC_PREFIX and key.startswith(PREFIX + "/"), "configured private destination differs")
    path = Path(path)
    with directory(path.parent, private=True) as parent, base._regular(parent, path.name, path.stat().st_size) as (fd, before):
        size, digest, crc = base._file_digests(fd, before.st_size)
        expected = {**metadata, "sha256": digest, "byte-size": str(size), "purpose": PURPOSE}
        blob = store.client.bucket(store.bucket_name).blob(key)
        blob.metadata, blob.content_type = expected, "application/octet-stream"
        try:
            blob.upload_from_filename(str(path), if_generation_match=0, checksum="crc32c", timeout=store.timeout_seconds)
        except Exception as exc:
            if not base.native._is_precondition_failed(exc):
                raise ValueError(REFUSED) from None
        blob.reload(timeout=store.timeout_seconds)
        ref = {"bucket": store.bucket_name, "key": key, "generation": str(blob.generation), "sha256": digest, "byteSize": size, "crc32c": crc}
        with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
            downloaded = Path(scratch) / "download"
            blob, etag = fresh_download(store, ref, metadata, downloaded)
            if verify_download:
                verify_download(downloaded, Path(scratch))
            check_blob(store, blob, ref, metadata, etag)
        require(base._identity(before) == base._identity(os.fstat(fd)), "local upload input changed")
        return ref


def cloud_boundary(operation):
    def run(*args, **kwargs):
        try:
            return operation(*args, **kwargs)
        except Exception:
            raise ValueError(REFUSED) from None
    return run


@cloud_boundary
def copy_to_google(archive, scope_bytes, inventory_bytes, *, pins, inventory_sha256,
                   envelope_sha256, envelope_bytes, stream_sha256, stream_bytes, authority, cloud):
    """Trusted driver's only write: two immutable private objects; no DB writes.

    cloud(scope) is mandatory, supplies the EXISTING configured SDK/account and
    must refuse any changed/revoked hub operator/source binding. The separately
    saved returned canonical receipt and its SHA are the restore trust anchor.
    """
    with authorized(scope_bytes, pins, authority) as (scope, _):
        with tempfile.TemporaryDirectory(prefix="raw-forensic-") as temporary:
            work = Path(temporary)
            # Verify the ORIGINAL envelope completely before any cloud write.
            verification = restore(archive, scope_bytes, inventory_bytes, work / "local", pins=pins,
                inventory_sha256=inventory_sha256, envelope_sha256=envelope_sha256, envelope_bytes=envelope_bytes,
                stream_sha256=stream_sha256, stream_bytes=stream_bytes, authority=authority)
            with cloud_store(cloud, scope) as store:
                metadata = cloud_metadata(pins, inventory_sha256, verification)
                key = f'{PREFIX}/{pins["scopeSha256"]}/{envelope_sha256}.tar.gz'
                def verify_download(download, scratch):
                    require(restore(download, scope_bytes, inventory_bytes, scratch / "restored", pins=pins,
                        inventory_sha256=inventory_sha256, envelope_sha256=envelope_sha256,
                        envelope_bytes=envelope_bytes, stream_sha256=stream_sha256, stream_bytes=stream_bytes,
                        authority=authority) == verification, "cloud restoration differs")
                remote = _remote(store, archive, key, metadata, verify_download)
                receipt = {"schemaVersion": 2, "purpose": PURPOSE, "pins": pins,
                           "inventorySha256": inventory_sha256, "object": remote, "verification": verification,
                           "authorizesRegistration": False, "authorizesCleanup": False}
                body = canonical(receipt)
                proof = work / "receipt.json"
                proof.write_bytes(body)
                proof.chmod(0o400)
                proof_ref = _remote(store, proof, f'{PREFIX}/{pins["scopeSha256"]}/{sha(body)}.json', metadata)
                return canonical({**receipt, "proofObject": proof_ref})


@cloud_boundary
def restore_from_google(receipt_bytes, *, receipt_sha256, scope_bytes, inventory_bytes, pins,
                        inventory_sha256, destination, authority, cloud):
    """Fresh generation-pinned all-file restore using independently pinned inputs.

    No bucket, key, generation, scope or owner is discovered from a latest object.
    Provider error payloads must not cross the trusted operator's diagnostics.
    """
    try:
        with authorized(scope_bytes, pins, authority) as (scope, _):
            receipt = parsed(receipt_bytes, receipt_sha256)
            base._keys(receipt, "schemaVersion purpose pins inventorySha256 object verification authorizesRegistration authorizesCleanup proofObject")
            require(receipt["schemaVersion"] == 2 and receipt["purpose"] == PURPOSE and receipt["pins"] == pins
                    and receipt["inventorySha256"] == inventory_sha256 and receipt["authorizesRegistration"] is False
                    and receipt["authorizesCleanup"] is False, "receipt provenance differs")
            rows = inventory_input(inventory_bytes, inventory_sha256, scope, pins["scopeSha256"])
            verification = receipt["verification"]
            envelope_proof({key: value for key, value in verification.items() if key not in {"restoredFiles", "verifiedLinks"}},
                           scope_bytes, inventory_bytes, pins, inventory_sha256)
            require(type(verification["restoredFiles"]) is int and verification["restoredFiles"] == sum(row["kind"] == "file" for row in rows)
                    and type(verification["verifiedLinks"]) is int and verification["verifiedLinks"] == sum(row["kind"] == "symlink" for row in rows),
                    "remote verification inventory counts differ")
            require(receipt["object"]["sha256"] == verification["envelopeSha256"]
                    and receipt["object"]["byteSize"] == verification["envelopeBytes"], "remote envelope pins differ")
            with cloud_store(cloud, scope) as store, tempfile.TemporaryDirectory(prefix="raw-forensic-restore-") as temporary:
                work = Path(temporary)
                refs = [("proofObject", ".json"), ("object", ".tar.gz")]
                checks = []
                for field, suffix in refs:
                    ref = receipt[field]
                    base._keys(ref, "bucket key generation sha256 byteSize crc32c")
                    base._digest(ref["sha256"])
                    base._integer(ref["byteSize"])
                    require(ref["byteSize"] <= (MAX_JSON if field == "proofObject" else envelope_limit(verification["streamBytes"]))
                            and ref["bucket"] == store.bucket_name == os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET")
                            and store.object_prefix == base.FORENSIC_PREFIX
                            and ref["key"] == f'{PREFIX}/{pins["scopeSha256"]}/{ref["sha256"]}{suffix}'
                            and type(ref["generation"]) is str and re.fullmatch(r"[1-9][0-9]{0,19}", ref["generation"]), "cloud reference differs")
                    target = work / field
                    metadata = cloud_metadata(pins, inventory_sha256, verification)
                    blob, etag = fresh_download(store, ref, metadata, target)
                    checks.append((blob, ref, metadata, etag))
                proof = {k: v for k, v in receipt.items() if k != "proofObject"}
                require((work / "proofObject").read_bytes() == canonical(proof), "remote proof differs")
                result = restore(work / "object", scope_bytes, inventory_bytes, destination, pins=pins,
                    inventory_sha256=inventory_sha256, envelope_sha256=receipt["object"]["sha256"],
                    envelope_bytes=receipt["object"]["byteSize"], stream_sha256=verification["streamSha256"],
                    stream_bytes=verification["streamBytes"], authority=authority)
                require(result == receipt["verification"], "fresh restoration differs")
                for blob, ref, metadata, etag in checks:
                    check_blob(store, blob, ref, metadata, etag)
                return result
    except Exception:
        raise ValueError(REFUSED) from None
