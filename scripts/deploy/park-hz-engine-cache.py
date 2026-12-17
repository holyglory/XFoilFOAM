#!/usr/bin/env python3
"""Bounded HZ mesh-cache parking for a report rewrite or solver admission, with exact restoration."""
import argparse
import base64
import contextlib
import ctypes
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import select
import shutil
import signal
import stat
import struct
import subprocess
import sys
import time
import uuid
import zipfile
import zlib

WORKER = "hz-solver2-worker-1"
VOLUME = Path("/var/lib/docker/volumes/hz-solver2_results/_data")
NAMESPACE = Path("engines/openfoam_opencfd_2606_numerics-2/mesh")
SHA = re.compile(r"[0-9a-f]{64}")
CHUNK = 1024 * 1024
GIB = 1024**3
ADMISSION = "hz-solver-admission"
ADMISSION_MEMBERS = 32000 * 32  # Includes manifests and every evidence sidecar; never truncate an entry.
ADMISSION_VERIFY_RESERVE = 64 * CHUNK


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def fsync_dir(p):
    fd = os.open(p, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(p, data):
    tmp = p.with_name("." + p.name + "." + uuid.uuid4().hex)
    with tmp.open("x") as out:
        json.dump(data, out, sort_keys=True, separators=(",", ":"))
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, p)
    fsync_dir(p.parent)


def read(p):
    return json.loads(p.read_bytes())


def free(path):
    s = os.statvfs(path)
    return s.f_bavail * s.f_frsize


def regular_dir(path):
    return path.is_absolute() and path.resolve(strict=True) == path and path.is_dir()


def identity(s):
    return [s.st_dev, s.st_ino, s.st_ctime_ns, s.st_mtime_ns, s.st_size, s.st_mode, s.st_uid, s.st_gid]


def meta(path):
    s = path.lstat()
    return {"mode": stat.S_IMODE(s.st_mode), "uid": s.st_uid, "gid": s.st_gid, "mtime": s.st_mtime_ns,
            "attrs": {k: base64.b64encode(os.getxattr(path, k, follow_symlinks=False)).decode()
                      for k in os.listxattr(path, follow_symlinks=False)}}


def set_meta(path, m):
    s = path.lstat()
    if (s.st_uid, s.st_gid) != (m["uid"], m["gid"]):
        os.chown(path, m["uid"], m["gid"], follow_symlinks=False)
    os.chmod(path, m["mode"])
    wanted = m["attrs"]
    for k in os.listxattr(path, follow_symlinks=False):
        if k not in wanted:
            os.removexattr(path, k, follow_symlinks=False)
    for k, v in wanted.items():
        os.setxattr(path, k, base64.b64decode(v), follow_symlinks=False)
    os.utime(path, ns=(s.st_atime_ns, m["mtime"]), follow_symlinks=False)
    require(meta(path) == m, f"Restored metadata differs: {path.name}")


def stream(src, out=None, limit=None, space=None):
    h = hashlib.sha256()
    size = 0
    while block := src.read(CHUNK):
        size += len(block)
        require(limit is None or size <= limit, "Member exceeds bound")
        h.update(block)
        if out is not None:
            if space:
                directory, reserve = space
                require(free(directory) >= reserve + len(block) + 8192, "Filesystem reserve reached during copy")
            out.write(block)
    return h.hexdigest(), size


def walk(entry):
    require(regular_dir(entry), "Mesh entry is not a plain directory")
    dirs, files = {}, {}
    stack = [entry]
    device = entry.stat().st_dev
    while stack:
        d = stack.pop()
        dirs[str(d.relative_to(entry))] = meta(d)
        for f in d.iterdir():
            s = f.lstat()
            require(s.st_dev == device, "Nested filesystem in mesh cache")
            if stat.S_ISDIR(s.st_mode):
                stack.append(f)
            else:
                require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1, "Linked or special cache member")
                files[str(f.relative_to(entry))] = (identity(s), s.st_blocks * 512)
    return dirs, files


def fast_identity(entry, item):
    require(identity(entry.stat()) == item["root"], "Source directory changed at cutover")
    seen = set()
    pending = [entry]
    while pending:
        directory = pending.pop()
        rel = str(directory.relative_to(entry))
        require(rel in item["dirs"] and directory.stat().st_mtime_ns == item["dirs"][rel]["mtime"],
                "Changed source directory at cutover")
        with os.scandir(directory) as children:
            for child in children:
                path = Path(child.path)
                state = child.stat(follow_symlinks=False)
                if stat.S_ISDIR(state.st_mode):
                    pending.append(path)
                else:
                    name = str(path.relative_to(entry))
                    require(name in item["files"] and state.st_nlink == 1 and identity(state) == item["files"][name]["id"],
                            "Original payload inode changed at cutover")
                    seen.add(name)
    require(seen == set(item["files"]), "Missing source member at cutover")


def inventory(entry, key=None):
    key = entry.name if key is None else key
    dirs, files = walk(entry)
    manifest = entry / "manifest.json"
    require("manifest.json" in files and files["manifest.json"][0][4] <= 4 * CHUNK, "Invalid mesh manifest")
    raw = manifest.read_bytes()
    v = json.loads(raw)
    require(v["schemaVersion"] == 1 and v["kind"] == "mesh" and SHA.fullmatch(key)
            and v["key"] == key and v["engineNamespace"] == "openfoam:opencfd:2606:numerics-2",
            "Unexpected mesh identity")
    hashes = {"manifest.json": hashlib.sha256(raw).hexdigest()}
    payload = 0
    for item in v["files"]:
        name = item["path"]
        require(name in files and name not in hashes and name.startswith(("polyMesh/", "meshEvidence/"))
                and SHA.fullmatch(item["sha256"]) and files[name][0][4] == item["byteSize"], "Invalid mesh member")
        hashes[name] = item["sha256"]
        payload += item["byteSize"]
    require(set(hashes) == set(files) and payload == v["byteSize"] and payload > 0, "Undeclared or missing mesh bytes")
    return {"key": key, "root": identity(entry.stat()), "dirs": dirs,
            "files": {n: {"id": s, "meta": meta(entry / n), "sha": hashes[n]} for n, (s, _) in files.items()},
            "allocated": sum(sz for _, sz in files.values()) + sum((entry / n).stat().st_blocks * 512 for n in dirs),
            "payload": payload, "lru": files["manifest.json"][0][3]}


def bound(guard):
    w = guard["workspace"]
    require(guard["role"] == "remote-solver" and guard["target"] == "public.progressive_worker_reports"
            and guard["worker"]["disk"]["source"] == "/dev/md4" and not guard.get("touched"), "Wrong rewrite guard")
    fields = ["replacementBytes", "indexScratchBytes", "additionalWalBytes", "externalGrowthBytes", "stopFreeBytes"]
    require(all(type(w[k]) is int and w[k] >= 0 for k in fields) and w["stopFreeBytes"] > 0
            and sum(w[k] for k in fields) == w["requiredBytes"], "Invalid rewrite budget")
    return w["requiredBytes"]


def select_entries(root, dest, guard, margin, reserve, max_bytes, max_entries, min_age, protected=(), attestation=None, copy_all=False):
    require(regular_dir(root) and regular_dir(dest) and root.stat().st_dev != dest.stat().st_dev,
            "Parking and data must be on distinct filesystems")
    require(margin >= 0 and reserve > 0 and max_bytes > 0 and max_entries > 0 and min_age >= 0, "Invalid bounds")
    mesh = root / NAMESPACE
    require(regular_dir(mesh) and mesh.stat().st_dev == root.stat().st_dev, "Unexpected cache layout")
    required = bound(guard) + margin
    start_free = free(root)
    target = max(0, required - start_free)
    entries, total, stored = [], 0, 0
    allowed = None
    if attestation is not None:
        require(not attestation["issues"] and attestation["device"] == root.stat().st_dev and
                attestation["sourceCompletedBytes"] == attestation["allSourceMemberBytesRead"], "Incomplete source attestation")
        allowed = {}
        for a in attestation["entries"]:
            rel = Path(a["entry"])
            require(rel.parent == NAMESPACE and SHA.fullmatch(rel.name) and rel.name not in allowed, "Invalid attested mesh identity")
            allowed[rel.name] = a
    require(not copy_all or allowed is not None, "A full safety copy requires attested originals")
    if target or copy_all:
        cutoff = time.time_ns() - int(min_age * 86400 * 1e9)
        candidates = []
        for e in mesh.iterdir():
            if not SHA.fullmatch(e.name) or e.name in protected or (allowed is not None and e.name not in allowed):
                continue
            require(not e.is_symlink(), "Unexpected linked mesh entry")
            stamp = (e / "manifest.json").stat(follow_symlinks=False).st_mtime_ns
            if stamp <= cutoff:
                candidates.append((stamp, e))
        for stamp, e in sorted(candidates):
            item = inventory(e)
            require(stamp == item["lru"], "LRU changed during selection")
            if allowed is not None:
                a = allowed[e.name]
                require(item["files"]["manifest.json"]["sha"] == a["manifestSha256"] and stamp == a["mtimeNs"]
                        and item["root"][:2] == [a["device"], a["inode"]] and item["allocated"] == a["allocated"]
                        and item["payload"] == a["payload"], "Source differs from independently verified mesh")
            if len(entries) >= max_entries or total + item["allocated"] > max_bytes:
                break
            entries.append(item)
            total += item["allocated"]
            # ZIP_STORED, individual plain members. Include names, central directory, catalog and allocation rounding.
            stored += sum(f["id"][4] + 2 * len(n.encode()) + 256 for n, f in item["files"].items()) + 8192
            if not copy_all and total >= target:
                break
    if copy_all:
        require(len(entries) == len(allowed), "Attested safety page changed, is protected, or exceeds the supplied bounds")
    require(copy_all or total >= target, f"Cold mesh selection falls short by {target-total} bytes")
    if entries:
        stored += len(json.dumps(entries, sort_keys=True, separators=(",", ":")).encode()) + 65536
    require(not entries or free(dest) >= stored + reserve, "Insufficient independent parking space")
    return {"version": 1, "run": uuid.uuid4().hex, "root": str(root), "rootId": identity(root.stat())[:2],
            "destDevice": dest.stat().st_dev, "required": required, "margin": margin, "reserve": reserve,
            "initialFree": start_free, "expectedReturn": total, "parkingCeiling": stored, "entries": entries}


def admission_limits(margin, reserve, max_bytes, max_entries, min_age):
    require(type(margin) is int and 0 < margin <= 12 * GIB, "Supply an explicit solver-admission margin of at most 12 GiB (8 GiB recommended)")
    require(type(reserve) is int and reserve >= 48 * GIB, "Preserve at least 48 GiB on the HZ root filesystem")
    require(type(max_bytes) is int and 0 < max_bytes <= 60 * GIB, "Solver-admission pages are limited to 60 GiB allocated and original bytes")
    require(type(max_entries) is int and 0 < max_entries <= 32000, "Solver-admission pages are limited to 32000 entries")
    require(math.isfinite(min_age) and min_age >= 30, "Solver-admission meshes must be unused for at least 30 days")
    return {"margin": margin, "reserve": reserve, "maxBytes": max_bytes, "maxEntries": max_entries, "minAgeDays": min_age}


def admission_disk(path):
    # Match maintenance_disk: f_bfree and f_bsize are not the admission inputs.
    s = os.statvfs(path)
    total, available = s.f_frsize * s.f_blocks, s.f_frsize * s.f_bavail
    require(total > 0 and 0 <= available <= total, "Invalid solver-admission filesystem measurement")
    minimum = total // 20 + 1  # used_pct must be strictly below 95, including an exact 95% boundary.
    return {"total_bytes": total, "free_bytes": available, "used_pct": 100.0 * (1.0 - available / total),
            "requiredFreeBytes": minimum, "shortfallBytes": max(0, minimum - available)}


def admission_storage(root, dest):
    paths = {"volume": root.parent, "cache": root, "namespace": root / NAMESPACE, "parking": dest}
    result = {}
    for name, path in paths.items():
        require(regular_dir(path), "Solver-admission storage is not a plain directory: " + name)
        result[name] = {"path": str(path), "id": identity(path.stat())[:2], "totalBytes": admission_disk(path)["total_bytes"]}
    device = result["cache"]["id"][0]
    require(all(result[n]["id"][0] == device and result[n]["totalBytes"] == result["cache"]["totalBytes"]
                for n in ("volume", "namespace")) and result["parking"]["id"][0] != device,
            "Solver-admission storage devices or namespace differ")
    return result


def worker_admission_storage(owner):
    # Only identities and statvfs values leave the worker; no settings or requests are printed.
    code = """import json, os
from pathlib import Path
from airfoilfoam.config import get_settings
s = get_settings()
data, cache = Path(s.data_dir), Path(s.resolved_cache_dir())
mesh = Path(s.resolved_engine_cache_dir()) / 'mesh'
if (str(data), str(cache), str(mesh)) != ('/data/airfoilfoam', '/data/airfoilfoam/cache',
        '/data/airfoilfoam/cache/engines/openfoam_opencfd_2606_numerics-2/mesh'):
    raise ValueError('HZ maintenance disk and mesh namespace differ')
rows = {}
for name, path in [('volume', data), ('cache', cache), ('namespace', mesh)]:
    st, v = path.stat(), os.statvfs(path)
    rows[name] = {'id': [st.st_dev, st.st_ino], 'totalBytes': v.f_frsize * v.f_blocks}
print(json.dumps(rows))
"""
    return json.loads(docker("exec", owner["container"], "python", "-B", "-c", code))


def admission_guard(root, dest):
    require(root == VOLUME / "cache" and root.stat().st_dev == Path("/var/lib/docker").stat().st_dev
            and dest.stat().st_dev == Path("/var/tmp").stat().st_dev, "Solver-admission parking is bounded to the HZ deployment")
    owner = engine()
    require(SHA.fullmatch(owner["container"]) and owner["started"], "Unbound HZ worker container generation")
    storage = admission_storage(root, dest)
    installed = worker_admission_storage(owner)
    require(installed == {n: {k: storage[n][k] for k in ("id", "totalBytes")}
                          for n in ("volume", "cache", "namespace")}, "Worker maintenance disk and host cache differ")
    scope = worker_call(owner, "inspect")
    require(engine() == owner and admission_storage(root, dest) == storage, "HZ deployment changed during admission measurement")
    return {"version": 1, "kind": ADMISSION + "-guard", "binding": {"worker": owner, "storage": storage},
            "disk": admission_disk(root), "reader": scope, "observedAtNs": time.time_ns()}


def same_admission_binding(previous, current):
    require(previous["version"] == current["version"] == 1 and previous["kind"] == current["kind"] == ADMISSION + "-guard"
            and previous["binding"] == current["binding"], "Solver-admission deployment, worker generation, device, inode or total changed")


def admission_target(guard, margin):
    disk = guard["disk"]
    total, available = disk["total_bytes"], disk["free_bytes"]
    require(type(total) is int and type(available) is int and total > 0 and 0 <= available <= total
            and disk["requiredFreeBytes"] == total // 20 + 1
            and disk["shortfallBytes"] == max(0, total // 20 + 1 - available), "Invalid solver-admission guard arithmetic")
    return disk["requiredFreeBytes"] + (margin if disk["shortfallBytes"] else 0)


@contextlib.contextmanager
def admission_source_lock(root):
    # The independent attestation is read-only, including when the cache lock is absent.
    path = root / ".evict.lock"
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        s = os.fstat(fd)
        require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and s.st_dev == root.stat().st_dev,
                "Unexpected mesh eviction lock")
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        yield
        require(identity(os.fstat(fd))[:2] == identity(path.lstat())[:2], "Mesh eviction lock was replaced")
    finally:
        os.close(fd)


def admission_proof(item):
    manifest_sha = item["files"]["manifest.json"]["sha"]
    members = [[n, f["id"][4], f["sha"]] for n, f in sorted(item["files"].items())]
    proof = hashlib.sha256(json.dumps([manifest_sha, members], separators=(",", ":")).encode()).hexdigest()
    return {"entry": str(NAMESPACE / item["key"]), "manifestSha256": manifest_sha, "inventory": item,
            "memberCount": len(members), "sourceBytes": sum(m[1] for m in members), "membersSha256": proof}


def admission_compression():
    return {"method": "ZIP_DEFLATED", "level": 1, "wbits": -15,
            "zlibVersion": zlib.ZLIB_VERSION, "zlibRuntimeVersion": zlib.ZLIB_RUNTIME_VERSION}


def admission_zip_layout(item, members):
    """Exact seekable ZipFile/force_zip64 headers, with fixed ZipInfo defaults."""
    require(set(members) == set(item["files"]), "Incomplete compressed member proof")
    rows, offset = [], 0
    for name, f in sorted(item["files"].items()):
        p = members[name]
        require(set(p) == {"compressedBytes", "compressedSha256", "crc32"}
                and type(p["compressedBytes"]) is int and p["compressedBytes"] > 0
                and SHA.fullmatch(p["compressedSha256"]) and type(p["crc32"]) is int
                and 0 <= p["crc32"] <= 0xffffffff, "Invalid compressed member proof")
        size, compressed = f["id"][4], p["compressedBytes"]
        # A proof may include expansion, but cannot claim an unbounded DEFLATE stream.
        require(type(size) is int and 0 <= size <= 60 * GIB
                and compressed <= size + (size // 16383 + 1) * 16 + 128,
                "Compressed member exceeds its expansion bound")
        try:
            encoded, flags = name.encode("ascii"), 0
        except UnicodeEncodeError:
            encoded, flags = name.encode("utf-8"), 0x800
        require(0 < len(encoded) <= 65535, "ZIP member name exceeds its header bound")
        local = struct.pack("<4s5H3I2H", b"PK\x03\x04", 45, flags, zipfile.ZIP_DEFLATED, 0, 33,
                            p["crc32"], 0xffffffff, 0xffffffff, len(encoded), 20)
        local += encoded + struct.pack("<HHQQ", 1, 16, size, compressed)
        values = []
        if size > zipfile.ZIP64_LIMIT or compressed > zipfile.ZIP64_LIMIT:
            values.extend((size, compressed))
            size32 = compressed32 = 0xffffffff
        else:
            size32, compressed32 = size, compressed
        offset32 = offset
        if offset > zipfile.ZIP64_LIMIT:
            values.append(offset)
            offset32 = 0xffffffff
        extra = struct.pack("<HH" + "Q" * len(values), 1, 8 * len(values), *values) if values else b""
        central = struct.pack("<4s6H3I5H2I", b"PK\x01\x02", (3 << 8) | 45, 45, flags,
                              zipfile.ZIP_DEFLATED, 0, 33, p["crc32"], compressed32, size32,
                              len(encoded), len(extra), 0, 0, 0, 0o600 << 16, offset32) + encoded + extra
        rows.append((name, offset, local, compressed, central))
        offset += len(local) + compressed
    central_offset, central_size, count = offset, sum(len(r[4]) for r in rows), len(rows)
    trailer = b""
    if count > 65535 or central_offset > zipfile.ZIP64_LIMIT or central_size > zipfile.ZIP64_LIMIT:
        trailer = struct.pack("<4sQ2H2I4Q", b"PK\x06\x06", 44, 45, 45, 0, 0,
                              count, count, central_size, central_offset)
        trailer += struct.pack("<4sIQI", b"PK\x06\x07", 0, central_offset + central_size, 1)
    trailer += struct.pack("<4s4H2IH", b"PK\x05\x06", 0, 0, min(count, 65535), min(count, 65535),
                           min(central_size, 0xffffffff), min(central_offset, 0xffffffff), 0)
    return rows, central_offset, trailer


def admission_archive_proof(item, members):
    rows, central_offset, trailer = admission_zip_layout(item, members)
    headers = hashlib.sha256()
    for row in rows:
        headers.update(row[2])
    for row in rows:
        headers.update(row[4])
    headers.update(trailer)
    return {"members": members, "zipBytes": central_offset + sum(len(r[4]) for r in rows) + len(trailer),
            "headersSha256": headers.hexdigest()}


def prove_admission_compression(entry, item):
    """Read every original byte; count/hash the exact raw DEFLATE stream without writing it."""
    exact(entry, item)
    members = {}
    for name, f in sorted(item["files"].items()):
        compressor = zlib.compressobj(1, zlib.DEFLATED, -15)
        raw_sha, compressed_sha = hashlib.sha256(), hashlib.sha256()
        size, compressed_size, crc = 0, 0, 0
        fd = os.open(entry / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        with os.fdopen(fd, "rb") as src:
            require(identity(os.fstat(src.fileno())) == f["id"], "Original member changed before compression proof")
            while block := src.read(CHUNK):
                size += len(block)
                require(size <= f["id"][4], "Original member exceeds compression proof bound")
                raw_sha.update(block)
                crc = zlib.crc32(block, crc)
                compressed = compressor.compress(block)
                compressed_sha.update(compressed)
                compressed_size += len(compressed)
            compressed = compressor.flush()
            compressed_sha.update(compressed)
            compressed_size += len(compressed)
            require(identity(os.fstat(src.fileno())) == f["id"] and size == f["id"][4]
                    and raw_sha.hexdigest() == f["sha"], "Original member checksum changed during compression proof")
        members[name] = {"compressedBytes": compressed_size, "compressedSha256": compressed_sha.hexdigest(), "crc32": crc}
    exact(entry, item)
    return admission_archive_proof(item, members)


def admission_control_reserve(entries, zip_proofs):
    # Plan, atomic JSON replacement, prepared seals and retirement/restore journals coexist.
    metadata = len(json.dumps([entries, zip_proofs], sort_keys=True, separators=(",", ":")).encode())
    return 4 * (metadata + len(entries) * 512) + ADMISSION_VERIFY_RESERVE


def admission_ceiling(entries, zip_proofs):
    if not entries:
        return 0
    require(set(zip_proofs) == {i["key"] for i in entries}, "Incomplete compressed ZIP page")
    require(sum(len(i["files"]) for i in entries) <= ADMISSION_MEMBERS, "Solver-admission page exceeds the member bound")
    for item in entries:
        proof = zip_proofs[item["key"]]
        require(proof == admission_archive_proof(item, proof["members"]), "ZIP size or full header proof differs")
    return sum(zip_proofs[i["key"]]["zipBytes"] + 8192 for i in entries) + admission_control_reserve(entries, zip_proofs)


def attest_solver_admission(root, dest, guard, margin, reserve, max_bytes, max_entries, min_age, refresh_guard):
    limits = admission_limits(margin, reserve, max_bytes, max_entries, min_age)
    admission_target(guard, margin)
    entries, allocated, source_bytes = [], 0, 0
    zip_proofs, member_count = {}, 0
    if guard["disk"]["shortfallBytes"]:
        require(free(dest) >= reserve, "HZ root filesystem reserve reached")
        cutoff = time.time_ns() - int(min_age * 86400 * 1e9)
        protected = set(guard["reader"]["meshKeys"])
        candidates = []
        for entry in (root / NAMESPACE).iterdir():
            if not SHA.fullmatch(entry.name) or entry.name in protected:
                continue  # No job trees, tmp directories, locks or steady-solution seeds enter this page.
            require(not entry.is_symlink() and regular_dir(entry), "Linked or special attestation entry")
            manifest = entry / "manifest.json"
            require(stat.S_ISREG(manifest.lstat().st_mode), "Linked or special mesh manifest")
            stamp = manifest.stat().st_mtime_ns
            if stamp <= cutoff:
                candidates.append((stamp, entry))
        readers = open_cache_readers({e.name for _, e in candidates}) if candidates else set()
        for stamp, entry in sorted(candidates):
            if entry.name in readers:
                continue
            if len(entries) >= max_entries:
                break
            item = inventory(entry)
            require(stamp == item["lru"], "Mesh last use changed during attestation")
            member_bytes = sum(f["id"][4] for f in item["files"].values())
            if allocated + item["allocated"] > max_bytes or source_bytes + member_bytes > max_bytes:
                break
            require(member_count + len(item["files"]) <= ADMISSION_MEMBERS,
                    "Solver-admission page exceeds the member bound; select a smaller explicit page")
            zip_proofs[item["key"]] = prove_admission_compression(entry, item)
            entries.append(item)
            allocated += item["allocated"]
            source_bytes += member_bytes
            member_count += len(item["files"])
            if len(entries) % 128 == 0:
                print(json.dumps({"attestedEntries": len(entries), "sourceBytesRead": source_bytes,
                                  "compressedZipBytes": sum(p["zipBytes"] for p in zip_proofs.values())}),
                      file=sys.stderr, flush=True)
    fresh = refresh_guard()
    same_admission_binding(guard, fresh)
    # No safety copies or space release are justified once ordinary admission is clear.
    if not fresh["disk"]["shortfallBytes"]:
        entries, allocated = [], 0
        zip_proofs = {}
    keys = {i["key"] for i in entries}
    require(not keys.intersection(fresh["reader"]["meshKeys"]) and not (keys and open_cache_readers(keys)),
            "A mesh became active or acquired a reader during attestation")
    for item in entries:
        exact(root / NAMESPACE / item["key"], item)
    target = admission_target(fresh, margin)
    require(allocated >= max(0, target - fresh["disk"]["free_bytes"]), "Cold attested meshes cannot cover the solver-admission gap and margin")
    ceiling = admission_ceiling(entries, zip_proofs) + (4 * len(json.dumps(fresh, sort_keys=True).encode()) if entries else 0)
    require(not entries or free(dest) >= reserve + ceiling, "Insufficient independent parking space")
    proofs = [admission_proof(item) for item in entries]
    completed = sum(p["sourceBytes"] for p in proofs)
    return {"version": 1, "kind": ADMISSION + "-attestation", "guard": fresh, "limits": limits, "issues": [],
            "entries": proofs, "entryCount": len(proofs), "memberCount": sum(p["memberCount"] for p in proofs),
            "sourceCompletedBytes": completed, "allSourceMemberBytesRead": completed,
            "allocatedBytes": allocated, "payloadBytes": sum(i["payload"] for i in entries),
            "compression": admission_compression(), "zipProofs": zip_proofs,
            "compressedZipBytes": sum(p["zipBytes"] for p in zip_proofs.values()), "parkingCeiling": ceiling}


def select_solver_admission(root, dest, guard, margin, reserve, max_bytes, max_entries, min_age, attestation, copy_all=False):
    limits = admission_limits(margin, reserve, max_bytes, max_entries, min_age)
    same_admission_binding(attestation["guard"], guard)
    require(attestation["version"] == 1 and attestation["kind"] == ADMISSION + "-attestation"
            and attestation["issues"] == [] and attestation["limits"] == limits
            and attestation["compression"] == admission_compression(), "Invalid solver-admission source attestation, compression or bounds")
    require(all(type(attestation[k]) is int and attestation[k] >= 0 for k in (
        "entryCount", "memberCount", "sourceCompletedBytes", "allSourceMemberBytesRead", "allocatedBytes", "payloadBytes")),
        "Invalid attested byte or member count")
    proofs = attestation["entries"]
    require(attestation["entryCount"] == len(proofs) <= max_entries, "Invalid attested entry count")
    originals = [p["inventory"] for p in proofs]
    zip_proofs = attestation["zipProofs"]
    require(all(SHA.fullmatch(i["key"]) and p == admission_proof(i) for p, i in zip(proofs, originals))
            and len({i["key"] for i in originals}) == len(originals), "Attested mesh proof is not bound to its manifest")
    require(attestation["sourceCompletedBytes"] == attestation["allSourceMemberBytesRead"] == sum(p["sourceBytes"] for p in proofs)
            and attestation["sourceCompletedBytes"] <= max_bytes
            and attestation["memberCount"] == sum(p["memberCount"] for p in proofs)
            and attestation["allocatedBytes"] == sum(i["allocated"] for i in originals) <= max_bytes
            and attestation["payloadBytes"] == sum(i["payload"] for i in originals), "Incomplete attested member counts or bytes")
    require(set(zip_proofs) == {i["key"] for i in originals}
            and attestation["compressedZipBytes"] == sum(p["zipBytes"] for p in zip_proofs.values())
            and attestation["parkingCeiling"] == admission_ceiling(originals, zip_proofs)
                + (4 * len(json.dumps(attestation["guard"], sort_keys=True).encode()) if originals else 0),
            "Incomplete attested compressed bytes or full ZIP headers")
    target = admission_target(guard, margin)
    needed = max(0, target - guard["disk"]["free_bytes"])
    entries, allocated = [], 0
    protected = set(guard["reader"]["meshKeys"])
    readers = set()
    started = time.monotonic()
    if needed:
        require(free(dest) >= reserve, "HZ root filesystem reserve reached")
        readers = open_cache_readers({i["key"] for i in originals}) if originals else set()
        cutoff = time.time_ns() - int(min_age * 86400 * 1e9)
        for item in sorted(originals, key=lambda i: (i["lru"], i["key"])):
            if item["key"] in protected or item["key"] in readers:
                require(not copy_all, "An attested safety mesh is active or has an open reader")
                continue
            require(item["lru"] <= cutoff, "Attested mesh is too recent")
            entry = root / NAMESPACE / item["key"]
            require(prove_admission_compression(entry, item) == zip_proofs[item["key"]],
                    "Attested compressed sizes or bytes differ from the original")
            entries.append(item)
            allocated += item["allocated"]
            if not copy_all and allocated >= needed:
                break
    require(allocated >= needed, "Fresh solver-admission gap exceeds the attested cold page")
    zip_proofs = {i["key"]: zip_proofs[i["key"]] for i in entries}
    ceiling = admission_ceiling(entries, zip_proofs) + (4 * len(json.dumps(guard, sort_keys=True).encode()) if entries else 0)
    require(not entries or free(dest) >= reserve + ceiling, "Insufficient independent parking space")
    return {"version": 1, "mode": ADMISSION, "run": uuid.uuid4().hex, "root": str(root), "rootId": identity(root.stat())[:2],
            "destDevice": dest.stat().st_dev, "required": target, "margin": margin, "reserve": reserve,
            "initialFree": guard["disk"]["free_bytes"], "expectedReturn": allocated, "parkingCeiling": ceiling, "entries": entries,
            "admissionGuard": guard, "limits": limits, "compression": admission_compression(), "zipProofs": zip_proofs,
            "activeTaskCount": guard["reader"]["tasks"],
            "protectedMeshKeys": len(protected), "externalOpenMeshes": sorted(readers), "metadataRecheckSeconds": time.monotonic() - started}


def recheck_admission_plan(plan, guard, originals=True):
    require(plan.get("mode") == ADMISSION and "dbIdentity" not in plan, "Wrong solver-admission parking plan")
    same_admission_binding(plan["admissionGuard"], guard)
    limits = plan["limits"]
    require(plan["compression"] == admission_compression()
            and set(plan["zipProofs"]) == {i["key"] for i in plan["entries"]}
            and plan["parkingCeiling"] == admission_ceiling(plan["entries"], plan["zipProofs"])
                + (4 * len(json.dumps(plan["admissionGuard"], sort_keys=True).encode()) if plan["entries"] else 0),
            "Saved compressed page or full ZIP header proof differs")
    cutoff = time.time_ns() - int(limits["minAgeDays"] * 86400 * 1e9)
    require(limits == admission_limits(plan["margin"], plan["reserve"], limits["maxBytes"], limits["maxEntries"], limits["minAgeDays"])
            and len(plan["entries"]) <= limits["maxEntries"]
            and len({i["key"] for i in plan["entries"]}) == len(plan["entries"])
            and all(SHA.fullmatch(i["key"]) and i["lru"] <= cutoff for i in plan["entries"])
            and sum(f["id"][4] for i in plan["entries"] for f in i["files"].values()) <= limits["maxBytes"]
            and sum(i["allocated"] for i in plan["entries"]) == plan["expectedReturn"] <= limits["maxBytes"],
            "Saved solver-admission page exceeds its bounds")
    root = Path(plan["root"])
    dest = Path(guard["binding"]["storage"]["parking"]["path"])
    require(admission_storage(root, dest) == guard["binding"]["storage"], "Solver-admission storage changed")
    require(not plan["entries"] or free(dest) >= plan["reserve"] + admission_control_reserve(plan["entries"], plan["zipProofs"]),
            "HZ root filesystem reserve or verification headroom reached")
    if originals:
        keys = {i["key"] for i in plan["entries"]}
        require(not keys.intersection(guard["reader"]["meshKeys"]) and not (keys and open_cache_readers(keys)),
                "An attested mesh is active or has an open reader")
        for item in plan["entries"]:
            exact(root / NAMESPACE / item["key"], item)


def summarize(plan):
    return {k: plan[k] for k in ("run", "required", "margin", "reserve", "initialFree", "expectedReturn", "parkingCeiling")} | {
        "observedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "selectedKeysAndManifestsSha256": hashlib.sha256("".join(
            q["key"] + " " + q["files"]["manifest.json"]["sha"] + "\n" for q in plan["entries"]
        ).encode()).hexdigest(), "entries": len(plan["entries"]), "activeTasks": plan.get("activeTaskCount"),
        "protectedMeshKeys": plan.get("protectedMeshKeys"), "attestationSha256": plan.get("attestation"),
        "metadataRecheckSeconds": plan.get("metadataRecheckSeconds"), "externalOpenMeshes": plan.get("externalOpenMeshes"),
        "youngestLruNs": max((i["lru"] for i in plan["entries"]), default=None), "dataVolume": plan["rootId"][0], "parkingVolume": plan["destDevice"]} | (
            {"mode": ADMISSION, "disk": plan["admissionGuard"]["disk"], "binding": plan["admissionGuard"]["binding"]}
            if plan.get("mode") == ADMISSION else {})


def exact(entry, expected, hashes=False):
    actual = inventory(entry)
    require(actual == expected, f"Cache identity, LRU, or members changed: {expected['key']}")
    if hashes:
        for n, f in expected["files"].items():
            with (entry / n).open("rb") as src:
                require(stream(src, limit=f["id"][4]) == (f["sha"], f["id"][4]), "Original member checksum changed")


def verified_admission_headers(path, item, proof):
    require(proof == admission_archive_proof(item, proof["members"]), "Compressed ZIP proof differs")
    rows, central_offset, trailer = admission_zip_layout(item, proof["members"])
    require(path.stat().st_size == proof["zipBytes"], "Compressed ZIP size or trailing bytes differ")
    with path.open("rb") as src:
        for name, offset, local, compressed_size, _ in rows:
            require(src.tell() == offset and src.read(len(local)) == local, "Compressed ZIP local header differs")
            h, remaining = hashlib.sha256(), compressed_size
            while remaining:
                block = src.read(min(CHUNK, remaining))
                require(block, "Truncated compressed ZIP member")
                h.update(block)
                remaining -= len(block)
            require(h.hexdigest() == proof["members"][name]["compressedSha256"], "Compressed ZIP member bytes differ")
        require(src.tell() == central_offset, "Compressed ZIP central directory offset differs")
        for row in rows:
            require(src.read(len(row[4])) == row[4], "Compressed ZIP central header differs")
        require(src.read(len(trailer)) == trailer and src.read(1) == b"", "Compressed ZIP end records differ")


def verified_zip(path, item, restore_to=None, floor=0, zip_proof=None):
    if zip_proof is not None:
        verified_admission_headers(path, item, zip_proof)
    with zipfile.ZipFile(path, "r") as z:
        require(len(z.infolist()) == len(item["files"]) and set(z.namelist()) == set(item["files"]), "Parked member inventory differs")
        if restore_to is not None:
            restore_to.mkdir()
            for n in sorted(item["dirs"], key=lambda x: len(Path(x).parts)):
                (restore_to / n).mkdir(exist_ok=True)
        for n, f in item["files"].items():
            size = f["id"][4]
            zi = z.getinfo(n)
            method = zipfile.ZIP_DEFLATED if zip_proof is not None else zipfile.ZIP_STORED
            require(zi.compress_type == method and zi.file_size == size, "Wrong parking format or length")
            if zip_proof is not None:
                require(zi.compress_size == zip_proof["members"][n]["compressedBytes"], "Compressed expansion length differs")
            if restore_to is not None:
                require(free(restore_to) >= floor + size + 8192, "Insufficient restoration headroom")
            with z.open(zi) as src, ((restore_to / n).open("xb") if restore_to else contextlib.nullcontext()) as out:
                require(stream(src, out, size, (restore_to, floor) if restore_to else None) == (f["sha"], size), "Independent archive checksum differs")
                if out:
                    out.flush()
                    os.fsync(out.fileno())
            if restore_to:
                set_meta(restore_to / n, f["meta"])
                with (restore_to / n).open("rb") as saved:
                    os.fsync(saved.fileno())
        if restore_to:
            for n in sorted(item["dirs"], key=lambda x: len(Path(x).parts), reverse=True):
                set_meta(restore_to / n, item["dirs"][n])
                fsync_dir(restore_to / n)


class AdmissionZipWriter:
    """Guard actual compressed writes, including flushes and headers, rather than raw sizes."""
    def __init__(self, out, directory, floor):
        self.out, self.directory, self.floor = out, directory, floor

    def write(self, data):
        require(free(self.directory) >= self.floor + len(data) + 8192, "Parking reserve reached during compressed write")
        written = self.out.write(data)
        require(written == len(data), "Incomplete compressed ZIP write")
        return written

    def tell(self):
        return self.out.tell()

    def seek(self, offset, whence=0):
        return self.out.seek(offset, whence)

    def flush(self):
        self.out.flush()


def prepare(run, plan, recheck=None):
    root = Path(plan["root"])
    solver_admission = plan.get("mode") == ADMISSION
    copy_floor = plan["reserve"] + (admission_control_reserve(plan["entries"], plan["zipProofs"]) if solver_admission else 0)
    require(run.parent.stat().st_dev == plan["destDevice"] and root.stat().st_dev != plan["destDevice"], "Parking mount changed")
    if recheck:
        recheck("start")
    if not run.exists():
        run.mkdir(mode=0o700)
        fsync_dir(run.parent)
    require(regular_dir(run) and run.stat().st_uid == os.geteuid() and stat.S_IMODE(run.stat().st_mode) == 0o700,
            "Run directory is not private and owned")
    if (run / "plan.json").exists():
        require(read(run / "plan.json") == plan, "Different parking plan already exists")
    else:
        require(not any(run.iterdir()), "Run directory is occupied")
        require(free(run) >= plan["reserve"] + plan["parkingCeiling"], "Parking space changed before preparation")
        write_json(run / "plan.json", plan)
    previous = read(run / "prepared.json") if (run / "prepared.json").exists() else None
    if previous:
        require(previous["planSha256"] == hashlib.sha256((run / "plan.json").read_bytes()).hexdigest() and
                set(previous["zips"]) == {q["key"] for q in plan["entries"]}, "Sealed safety receipt differs")
    seals = {}
    before_available = free(run)
    reused = 0
    for number, item in enumerate(plan["entries"], 1):
        if recheck:
            recheck("entry")
        key = item["key"]
        zip_proof = plan["zipProofs"][key] if solver_admission else None
        final = run / (key + ".zip")
        if final.exists() or final.is_symlink():
            st = final.lstat()
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_dev == plan["destDevice"],
                    "Parking ZIP is not an independent regular file")
            if solver_admission:
                exact(root / NAMESPACE / key, item, hashes=True)
                exact(root / NAMESPACE / key, item)
            if previous and solver_admission:
                require(st.st_size == previous["zips"][key][1], "Sealed parking ZIP bytes changed")
            verified_zip(final, item, zip_proof=zip_proof)
            reused += 1
            with final.open("rb") as src:
                seals[key] = list(stream(src))
            if previous:
                require(seals[key] == previous["zips"][key], "Sealed parking ZIP bytes changed")
            continue
        require(not previous, "Sealed parking ZIP is missing")
        src = root / NAMESPACE / key
        exact(src, item)
        temp = run / (key + ".part")
        if temp.exists() or temp.is_symlink():
            st = temp.lstat()
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid(), "Unexpected incomplete ZIP")
            temp.unlink()
        with temp.open("xb") as dest:
            method = zipfile.ZIP_DEFLATED if solver_admission else zipfile.ZIP_STORED
            options = {"compresslevel": 1} if solver_admission else {}
            archive_out = AdmissionZipWriter(dest, run, copy_floor) if solver_admission else dest
            with zipfile.ZipFile(archive_out, "w", method, allowZip64=True, **options) as z:
                members = sorted(item["files"].items()) if solver_admission else item["files"].items()
                for n, f in members:
                    size = f["id"][4]
                    needed = zip_proof["zipBytes"] - dest.tell() if solver_admission else size
                    require(free(run) >= copy_floor + needed + 8192, "Parking reserve reached")
                    with (src / n).open("rb") as original, z.open(n, "w", force_zip64=True) as out:
                        space = None if solver_admission else (run, copy_floor)
                        require(stream(original, out, size, space) == (f["sha"], size), "Source checksum differs")
            dest.flush()
            os.fsync(dest.fileno())
        exact(src, item)
        verified_zip(temp, item, zip_proof=zip_proof)
        with temp.open("rb") as src:
            seals[key] = list(stream(src))
        os.replace(temp, final)
        fsync_dir(run)
        if number % 128 == 0:
            print(json.dumps({"verifiedSafetyZips": number, "pageEntries": len(plan["entries"]),
                              "parkingAvailable": free(run)}), file=sys.stderr, flush=True)
    for item in plan["entries"]:
        fast_identity(root / NAMESPACE / item["key"], item)
    require(free(run) >= copy_floor, "Parking filesystem reserve reached")
    if recheck:
        recheck("seal")
    if previous:
        return {"verifiedEntries": len(seals), "reusedSealedCopy": True, "retiredBytes": 0}
    write_json(run / "prepared.json", {"planSha256": hashlib.sha256((run / "plan.json").read_bytes()).hexdigest(),
                                      "count": len(plan["entries"]), "zips": seals, "reusedVerifiedZips": reused,
                                      "verifiedPayloadBytes": sum(q["payload"] for q in plan["entries"]),
                                      "verifiedPayloadMembers": sum(len(q["files"])-1 for q in plan["entries"]),
                                      "zipBytes": sum(v[1] for v in seals.values()),
                                      "zipAllocatedBytes": sum((run / (key+".zip")).stat().st_blocks*512 for key in seals),
                                      "dataDevice":root.stat().st_dev, "parkingDevice":run.stat().st_dev,
                                      "parkingAvailableBeforeCopy":before_available, "parkingAvailableAfterCopy":free(run),
                                      "allOriginalIdentitiesRechecked": True, "retiredBytes": 0})
    return {"verifiedEntries": len(seals), "reusedSealedCopy": False, "retiredBytes": 0}


def load_prepared(run):
    require(regular_dir(run) and run.stat().st_uid == os.geteuid() and stat.S_IMODE(run.stat().st_mode) == 0o700,
            "Private run path changed")
    seal = read(run / "prepared.json")
    raw = (run / "plan.json").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == seal["planSha256"], "Prepared selection changed")
    plan = json.loads(raw)
    require(len(plan["entries"]) == seal["count"] and all(SHA.fullmatch(q["key"]) for q in plan["entries"]) and
            {q["key"] for q in plan["entries"]} == set(seal["zips"]), "Invalid sealed archive keys")
    root = Path(plan["root"])
    require(regular_dir(root) and identity(root.stat())[:2] == plan["rootId"] and
            run.stat().st_dev == plan["destDevice"] != root.stat().st_dev, "Bound storage mount changed")
    return plan


def hold_for(root, plan):
    require(re.fullmatch("[0-9a-f]{32}", plan["run"]), "Invalid parking identifier")
    hold = root.parent / (".hz-cache-parking-" + plan["run"])
    hold.mkdir(mode=0o700, exist_ok=True)
    require(regular_dir(hold) and hold.stat().st_dev == root.stat().st_dev and hold.stat().st_uid == os.geteuid()
            and stat.S_IMODE(hold.stat().st_mode) == 0o700, "Invalid private hold")
    return hold


def noreplace(source, dest):
    fn = ctypes.CDLL(None, use_errno=True).renameat2
    if fn(-100, os.fsencode(source), -100, os.fsencode(dest), 1) != 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e), str(dest))


def same_restored(entry, item, preserve_newer_lru=False):
    actual = inventory(entry, item["key"])
    require(actual["key"] == item["key"] and actual["dirs"] == item["dirs"] and
            set(actual["files"]) == set(item["files"]), "Regenerated entry or directory metadata differs")
    for n, f in actual["files"].items():
        source = item["files"][n]
        expected_meta = dict(source["meta"])
        if preserve_newer_lru and n == "manifest.json":
            expected_meta["mtime"] = max(expected_meta["mtime"], f["meta"]["mtime"])
        require(f["meta"] == expected_meta and f["sha"] == source["sha"], "Regenerated member differs")
        with (entry / n).open("rb") as src:
            require(stream(src, limit=source["id"][4]) == (source["sha"], source["id"][4]), "Restored payload differs")


def admission_noop(guard):
    return {"mode": ADMISSION, "parkedEntries": 0, "sourceAllocatedBytes": 0, "retiredBytes": 0,
            "requiredBytes": guard["disk"]["requiredFreeBytes"], "currentAvailableBytes": guard["disk"]["free_bytes"],
            "meetsRequiredBytes": True, "noOp": "Solver admission is already clear"}


def admission_prefix(items, guard, margin):
    needed = max(0, admission_target(guard, margin) - guard["disk"]["free_bytes"])
    keys, allocated = [], 0
    protected = set(guard["reader"]["meshKeys"])
    for item in items:
        if allocated >= needed:
            break
        if item["key"] in protected:
            continue
        keys.append(item["key"])
        allocated += item["allocated"]
    require(allocated >= needed, "Fresh solver-admission gap exceeds the verified prepared page")
    return keys


def verified_admission_zip(run, plan, item, seal=None):
    path = run / (item["key"] + ".zip")
    s = path.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and s.st_dev == plan["destDevice"],
            "Solver-admission ZIP is not an independent regular file")
    before = identity(s)
    seal = read(run / "prepared.json")["zips"][item["key"]] if seal is None else seal
    require(s.st_size == seal[1] == plan["zipProofs"][item["key"]]["zipBytes"], "Verified parking ZIP changed")
    with path.open("rb") as src:
        require(list(stream(src, limit=seal[1])) == seal, "Verified parking ZIP changed")
    verified_zip(path, item, zip_proof=plan["zipProofs"][item["key"]])
    require(identity(path.lstat()) == before, "Solver-admission ZIP changed during independent readback")


def park(run, fence, latest=None, get_protected=None, refresh_guard=None):
    plan = load_prepared(run)
    solver_admission = plan.get("mode") == ADMISSION
    if solver_admission:
        require(latest is not None and refresh_guard is not None, "Supply a fresh HZ solver-admission guard")
        recheck_admission_plan(plan, latest, originals=False)
        target = admission_target(latest, plan["margin"])
    else:
        target = plan["required"] if latest is None else bound(latest) + plan["margin"]
    if latest is not None and not solver_admission:
        require(latest["identity"][:5] == plan["dbIdentity"], "Rewrite relation identity changed")
    root = Path(plan["root"])
    mesh = root / NAMESPACE
    journal = run / "retiring.json"
    if journal.exists():
        keys = read(journal)["keys"]
    elif solver_admission:
        if not latest["disk"]["shortfallBytes"]:
            return admission_noop(latest)
        # Authenticate the entire sealed safety page before sizing a prefix.
        # Concurrent growth during these full reads can then use verified spares.
        recheck_admission_plan(plan, latest)
        keys = [item["key"] for item in plan["entries"]]
    else:
        required = max(0, target - free(root))
        keys, blocks = [], 0
        protected = get_protected() if required and get_protected else set()
        for item in plan["entries"]:
            if blocks >= required:
                break
            if item["key"] in protected:
                continue
            keys.append(item["key"])
            blocks += item["allocated"]
        require(blocks >= required, "Fresh data-volume gap exceeds prepared page")
    selected = set(keys)
    items = [item for item in plan["entries"] if item["key"] in selected]
    require(len(set(keys)) == len(keys) == len(items), "Invalid parking journal")
    if (run / "restored.json").exists():
        raise ValueError("This parking run is already restored")
    if (run / "parked.json").exists():
        saved = read(run / "parked.json")
        if latest is not None:
            return {**saved, "requiredBytes": target, "currentAvailableBytes": free(root), "meetsRequiredBytes": free(root) >= target}
        return saved
    hold = hold_for(root, plan) if items else None
    seal = read(run / "prepared.json")["zips"]
    switched = run / "switched.json"
    for item in items:
        if solver_admission:
            verified_admission_zip(run, plan, item, seal[item["key"]])
        else:
            with (run / (item["key"] + ".zip")).open("rb") as src:
                require(list(stream(src)) == seal[item["key"]], "Verified parking ZIP changed")
        src = mesh / item["key"]
        if not switched.exists() and (not journal.exists() or src.exists()):
            exact(src, item, hashes=solver_admission)
            if solver_admission:
                exact(src, item)
        if solver_admission and (hold / item["key"]).exists():
            require(identity((hold / item["key"]).stat())[:2] == item["root"][:2], "Wrong retired original mesh")
            same_restored(hold / item["key"], item)
    verified_candidates = None
    if solver_admission:
        fresh = refresh_guard()
        recheck_admission_plan(plan, fresh, originals=False)
        target = admission_target(fresh, plan["margin"])
        if not fresh["disk"]["shortfallBytes"]:
            require(not journal.exists(), "Admission is clear; restore the interrupted parking run instead of releasing more bytes")
            return admission_noop(fresh)
        if not journal.exists():
            # Every original and ZIP in this page has passed full byte readback.
            # Size from the final measurement, never from the preflight's old gap.
            protected = set(fresh["reader"]["meshKeys"])
            verified_candidates = [i for i in items if i["key"] not in protected]
            keys = admission_prefix(verified_candidates, fresh, plan["margin"])
            selected = set(keys)
            items = [i for i in items if i["key"] in selected]
        else:
            require(not set(keys).intersection(fresh["reader"]["meshKeys"]), "A retiring mesh became active")
    before = free(root)
    if items and not switched.exists():
        # Fence all verified eligible spares too, so disk growth during reader
        # fencing can use them without doing any full reads inside the fence.
        fence_keys = {r["key"] for r in (verified_candidates if verified_candidates is not None else items)}
        with fence(fence_keys) as guard:
            if solver_admission:
                disk = admission_disk(root)
                require(disk["shortfallBytes"] > 0, "Solver admission cleared before cutover; no meshes retired")
                target = disk["requiredFreeBytes"] + plan["margin"]
                if verified_candidates is not None:
                    keys = admission_prefix(verified_candidates, dict(fresh, disk=disk), plan["margin"])
                    selected = set(keys)
                    items = [i for i in verified_candidates if i["key"] in selected]
                require(disk["free_bytes"] + sum(i["allocated"] for i in items) >= target,
                        "Fresh solver-admission gap exceeds the fenced verified prefix; retry without retiring originals")
            for item in items:
                guard()
                entry = mesh / item["key"]
                if entry.exists():
                    fast_identity(entry, item)
            if not journal.exists():
                write_json(journal, {"keys": keys, "before": before})
            for item in items:
                key = item["key"]
                src, dst = mesh / key, hold / key
                guard()
                if src.exists():
                    # Pin the directory and original manifest under the live-reader/evictor fence.
                    require(identity(src.stat()) == item["root"] and identity((src / "manifest.json").stat()) ==
                            item["files"]["manifest.json"]["id"], "Selected mesh was touched or replaced")
                    noreplace(src, dst)
                require(dst.exists() and identity(dst.stat())[:2] == item["root"][:2], "Original hold is missing")
            fsync_dir(mesh)
            fsync_dir(hold)
            guard()
            write_json(switched, {"keys": keys})
    if items:
        require(read(switched)["keys"] == keys, "Retirement receipt differs")
        # Only the exact retired, now-private inode is unlinked. No cache path is removed here.
        for item in items:
            dst = hold / item["key"]
            if dst.exists():
                require(identity(dst.stat())[:2] == item["root"][:2], "Wrong retired entry")
                shutil.rmtree(dst)
        fsync_dir(hold)
    else:
        write_json(journal, {"keys": [], "before": before})
    result = {"parkedEntries": len(keys), "sourceAllocatedBytes": sum(q["allocated"] for q in items),
              "beforeAvailableBytes": read(journal)["before"], "afterAvailableBytes": free(root),
              "requiredBytes": target}
    result["netDataVolumeAvailableChange"] = result["afterAvailableBytes"] - result["beforeAvailableBytes"]
    result["meetsRequiredBytes"] = result["afterAvailableBytes"] >= target
    write_json(run / "parked.json", result)
    return result


def restore(run, floor, fence):
    plan = load_prepared(run)
    root = Path(plan["root"])
    mesh = root / NAMESPACE
    if (run / "restored.json").exists():
        return read(run / "restored.json")
    if not (run / "retiring.json").exists():
        return {"restoredEntries": 0}
    keys = set(read(run / "retiring.json")["keys"])
    items = [r for r in plan["entries"] if r["key"] in keys]
    require(len(items) == len(keys) and floor > 0, "Invalid restoration bounds")
    if plan.get("mode") == ADMISSION:
        seals = read(run / "prepared.json")["zips"]
        for item in items:
            verified_admission_zip(run, plan, item, seals[item["key"]])
    hold = hold_for(root, plan)
    missing, conflicts = [], []
    for item in items:
        key = item["key"]
        dest = mesh / key
        if dest.exists() or dest.is_symlink():
            try:
                same_restored(dest, item, preserve_newer_lru=True)
            except (ValueError, OSError, KeyError) as ex:
                conflicts.append({"key": key, "originalManifestSha256": item["files"]["manifest.json"]["sha"],
                                  "reason": str(ex)})
            continue
        stage = hold / ("restore-" + key)
        original = hold / key
        if original.exists():
            same_restored(original, item)
            stage = original
        else:
            if stage.exists():
                shutil.rmtree(stage)  # private incomplete reconstruction; verified ZIP remains
            require(free(root) >= floor + item["allocated"], "Restoration would cross data-volume reserve")
            zip_proof = plan["zipProofs"][key] if plan.get("mode") == ADMISSION else None
            verified_zip(run / (key + ".zip"), item, stage, floor, zip_proof=zip_proof)
            # Reopen the disk files. Their names are about to become visible to ordinary cache readers.
            same_restored(stage, item)
        missing.append((stage, dest))
    if missing:
        with fence({dest.name for _, dest in missing}) as guard:
            for stage, dest in missing:
                guard()
                noreplace(stage, dest)
            fsync_dir(mesh)
            fsync_dir(hold)
            guard()
    result = {"restoredEntries": len(items) - len(conflicts), "conflicts": conflicts, "availableBytes": free(root)}
    write_json(run / ("restore-conflicts.json" if conflicts else "restored.json"), result)
    return result


def docker(*args, stdin=None, timeout=25):
    result = subprocess.run(["docker", *args], input=stdin, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError("Docker operation failed: " + result.stderr[-500:])
    return result.stdout


def engine():
    fmt = '{{json .State}}\n{{json .Mounts}}\n{{.Id}}\n{{.Config.Hostname}}'
    lines = docker("inspect", "--format", fmt, WORKER).splitlines()
    state, mounts = json.loads(lines[0]), json.loads(lines[1])
    consumers = docker("ps", "--filter", "volume=hz-solver2_results", "--format", "{{.Names}}").splitlines()
    known = {"hz-solver2-" + name + "-1" for name in ("worker", "api", "sweeper", "node-api", "media-repair")}
    require(WORKER in consumers and set(consumers) <= known, "Unclassified consumer of the results volume")
    require(state["Running"] and not state["Paused"] and any(
        m["Source"] == str(VOLUME) and m["Destination"] == "/data/airfoilfoam" for m in mounts), "HZ worker role or engine mount changed")
    return {"container": lines[2], "hostname": lines[3], "init": state["Pid"], "started": state["StartedAt"]}


def scope_source():
    if "STREAMED_SCOPE" in globals():
        return STREAMED_SCOPE
    return Path(__file__).with_name("hz_cache_reader_scope.py").read_text()


def worker_call(owner, action, prior=None):
    args = ["exec", "-i", owner["container"], "python", "-B", "-", action]
    if prior:
        args.append(json.dumps(prior))
    raw = docker(*args, stdin=scope_source(), timeout=40)
    return json.loads(raw)


def pidfd(pid):
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    fd = ctypes.CDLL(None, use_errno=True).pidfd_open(pid, 0)
    if fd < 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))
    return fd


def signal_fd(fd, sig):
    if hasattr(signal, "pidfd_send_signal"):
        return signal.pidfd_send_signal(fd, sig)
    if ctypes.CDLL(None, use_errno=True).pidfd_send_signal(fd, int(sig), None, 0) != 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))


def proc(pid):
    raw = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return raw[0], int(raw[19])


def open_cache_readers(keys, processes=None):
    found = set()
    paths = (processes if processes is not None else (p for p in Path("/proc").iterdir() if p.name.isdigit()))
    marker = "/" + str(NAMESPACE) + "/"

    def check(value):
        _, sep, tail = value.partition(marker)
        if sep and tail.split("/", 1)[0] in keys:
            found.add(tail.split("/", 1)[0])

    for p in paths:
        try:
            # Also catch a standalone solver CLI which could hold a cached path between opens.
            args = (p / "cmdline").read_bytes().split(b"\0")
            if any(a == b"airfoilfoam.cli" or a.rsplit(b"/", 1)[-1] == b"airfoilfoam" for a in args[:4]):
                raise ValueError("Standalone solver CLI can bypass worker admission")
            check(os.readlink(p / "cwd"))
            for fd in (p / "fd").iterdir():
                try:
                    check(os.readlink(fd))
                except FileNotFoundError:
                    continue
            with (p / "maps").open(errors="replace") as maps:
                for line in maps:
                    if marker in line:
                        check(line.strip())
        except (FileNotFoundError, ProcessLookupError):
            continue
    return found


def master(owner, inner_pid):
    candidates = Path(f"/proc/{owner['init']}/task/{owner['init']}/children").read_text().split()
    for text in candidates:
        pid = int(text)
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            ids = re.search(r"^NSpid:\s*(.+)$", status, re.M)
            if ids and int(ids[1].split()[-1]) == inner_pid and Path(f"/proc/{pid}/comm").read_text().strip() == "celery":
                return pid
        except FileNotFoundError:
            continue
    raise RuntimeError("Cannot bind the Celery master in its actual PID namespace")


def locked(path):
    @contextlib.contextmanager
    def acquire():
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)
    return acquire()


def recover_readers(run):
    state_file = run / "reader-state.json"
    if not state_file.exists():
        return
    state = read(state_file)
    owner, pid = state["owner"], state["pid"]
    require(engine() == owner, "Original HZ engine changed; reader recovery requires inspection")
    require(proc(pid)[1] == state["start"], "Original Celery process changed")
    prior = state["prior"]
    require(all(re.fullmatch("[a-f0-9]{32}", prior[k]) for k in ("parkingRun", "fenceId")), "Unbound reader epoch")
    epoch = VOLUME / (".hz-cache-parking-" + prior["parkingRun"]) / ("reader-" + prior["fenceId"])
    require(regular_dir(epoch) and epoch.stat().st_uid == os.geteuid(), "Reader epoch is missing")
    write_json(epoch / "revoked.json", {"fence": prior["fenceId"]})
    fd = pidfd(pid)
    try:
        require(master(owner, state["prior"]["masterPid"]) == pid and proc(pid)[1] == state["start"], "Original reader process was replaced")
        if state["mayStop"] and proc(pid)[0] == "T":
            signal_fd(fd, signal.SIGCONT)
    finally:
        os.close(fd)
    worker_call(owner, "restore", state["prior"])
    state_file.unlink()
    fsync_dir(run)


@contextlib.contextmanager
def live_fence(run, keys, admission=None):
    require(not (run / "reader-state.json").exists(), "Recover the previous reader admission first")
    with locked(VOLUME / "cache/.evict.lock"):
        owner = engine()
        if admission is not None:
            require(owner == admission["binding"]["worker"], "Bound HZ worker container generation changed")
        scope = worker_call(owner, "inspect")
        require(not keys.intersection(scope["meshKeys"]), "Active solver can read a selected mesh")
        prior = {k: scope[k] for k in ("node", "queue", "bindings", "masterPid")}
        pid = master(owner, prior["masterPid"])
        state, start = proc(pid)
        require(state not in ("T", "t", "Z"), "Celery master is already stopped")
        plan = load_prepared(run)
        prior.update(parkingRun=plan["run"], fenceId=uuid.uuid4().hex)
        hold = hold_for(VOLUME / "cache", plan)
        epoch = hold / ("reader-" + prior["fenceId"])
        epoch.mkdir(mode=0o700)
        fsync_dir(hold)
        record = {"owner": owner, "prior": prior, "pid": pid, "start": start, "mayStop": False}
        write_json(run / "reader-state.json", record)
        rd, wr = os.pipe()
        parent = pidfd(os.getpid())
        watcher = os.fork()
        if watcher == 0:
            os.setsid()
            os.close(wr)
            try:
                ready = select.select([rd], [], [], 90)[0]
                if ready and os.read(rd, 1) == b"K":
                    os._exit(0)
                if not ready:
                    # No second actor may release the fence while the original can still rename an entry.
                    signal_fd(parent, signal.SIGKILL)
                    select.select([parent], [], [])
                recover_readers(run)
                os._exit(0)
            except BaseException:
                os._exit(1)
        os.close(rd)
        os.close(parent)
        fd = pidfd(pid)
        try:
            fenced = worker_call(owner, "fence", prior)
            require(engine() == owner and not keys.intersection(fenced["meshKeys"]),
                    "Newly admitted solver can read a selected mesh")
            require(not open_cache_readers(keys), "An external process has a selected cache entry open")
            require(master(owner, prior["masterPid"]) == pid and proc(pid)[1] == start and proc(pid)[0] not in ("T", "t", "Z"),
                    "Celery master changed before cutover")
            record["mayStop"] = True
            write_json(run / "reader-state.json", record)
            signal_fd(fd, signal.SIGSTOP)  # the consumer master alone; no pool child or CFD process
            deadline = time.monotonic() + 12
            while proc(pid)[0] != "T":
                require(time.monotonic() < deadline, "Could not fence worker admission")
                time.sleep(0.005)

            def check():
                require(time.monotonic() < deadline and proc(pid) == ("T", start), "Short admission fence expired")

            check()
            if admission is not None:
                dest = Path(admission["binding"]["storage"]["parking"]["path"])
                require(admission_storage(VOLUME / "cache", dest) == admission["binding"]["storage"],
                        "Bound solver-admission filesystem or namespace changed at cutover")
            yield check
        finally:
            try:
                recover_readers(run)
                os.write(wr, b"K")
            finally:
                os.close(wr)
                os.close(fd)
                _, status = os.waitpid(watcher, 0)
                require(os.waitstatus_to_exitcode(status) == 0, "Reader admission recovery is incomplete")


def private_attestation(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    with os.fdopen(fd, "rb") as src:
        s = os.fstat(src.fileno())
        require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and s.st_uid == os.geteuid()
                and stat.S_IMODE(s.st_mode) == 0o600, "Save the independent admission attestation as an owned private 0600 file")
        raw = src.read()
        require(identity(os.fstat(src.fileno())) == identity(s), "Independent attestation changed while reading")
        return raw


def solver_admission_main(args, root, run):
    require(not args.guard, "Solver admission uses its own fresh disk guard, not a PostgreSQL rewrite guard")
    require(not args.all_attested or args.action in ("plan", "prepare"), "--all-attested requires solver-admission plan or prepare")
    refresh = lambda: admission_guard(root, run.parent)
    if args.action == "attest":
        require(not args.attestation, "The independent attest action emits JSON; save it privately before plan or prepare")
        with admission_source_lock(root):
            result = attest_solver_admission(root, run.parent, refresh(), args.margin_bytes, args.parking_reserve_bytes,
                                             args.max_bytes, args.max_entries, args.min_age_days, refresh)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return
    if args.action in ("plan", "prepare"):
        require(args.attestation, "Supply the independently saved --attestation file")
        limits = admission_limits(args.margin_bytes, args.parking_reserve_bytes, args.max_bytes, args.max_entries, args.min_age_days)
        raw = STREAMED_ATTESTATION_BYTES if "STREAMED_ATTESTATION_BYTES" in globals() else private_attestation(args.attestation)
        attested = json.loads(raw)
        digest = hashlib.sha256(raw).hexdigest()
        with admission_source_lock(root):
            guard = refresh()
            if args.action == "prepare" and guard["disk"]["shortfallBytes"] and (run / "plan.json").exists():
                require(regular_dir(run) and run.stat().st_uid == os.geteuid() and stat.S_IMODE(run.stat().st_mode) == 0o700,
                        "Invalid private parking directory")
                plan = read(run / "plan.json")
                require(plan["attestation"] == digest and plan["limits"] == limits, "Different saved solver-admission source or limits")
                same_admission_binding(attested["guard"], guard)
                proofs = {p["inventory"]["key"]: p for p in attested["entries"]}
                require(len(proofs) == len(attested["entries"]) and all(proofs.get(i["key"]) == admission_proof(i) for i in plan["entries"]),
                        "Saved page is not part of the independent attestation")
                require(plan["compression"] == attested["compression"] == admission_compression()
                        and all(plan["zipProofs"].get(i["key"]) == attested["zipProofs"].get(i["key"])
                                for i in plan["entries"]), "Saved compressed page differs from the independent attestation")
                recheck_admission_plan(plan, guard)
                admission_prefix(plan["entries"], guard, plan["margin"])
            else:
                plan = select_solver_admission(root, run.parent, guard, args.margin_bytes, args.parking_reserve_bytes,
                                               args.max_bytes, args.max_entries, args.min_age_days, attested, args.all_attested)
                plan["attestation"] = digest
            fresh = refresh()
            recheck_admission_plan(plan, fresh, originals=False)
            if not fresh["disk"]["shortfallBytes"]:
                # Do not create a run directory or copy a safety page when the guard has cleared.
                empty = dict(plan, entries=[], zipProofs={}, expectedReturn=0, parkingCeiling=0, admissionGuard=fresh,
                             required=admission_target(fresh, plan["margin"]), initialFree=fresh["disk"]["free_bytes"])
                print(json.dumps({**summarize(empty), **admission_noop(fresh), "verifiedEntries": 0}))
                return
            recheck_admission_plan(plan, fresh)
            admission_prefix(plan["entries"], fresh, plan["margin"])
            copied = {}
            if args.action == "prepare":
                def recheck(stage):
                    require(admission_storage(root, run.parent) == plan["admissionGuard"]["binding"]["storage"],
                            "Solver-admission mounts changed during preparation")
                    require(admission_disk(root)["shortfallBytes"] > 0, "Solver admission cleared during preparation; no more safety copies")
                    if stage in ("start", "seal"):
                        current = refresh()
                        recheck_admission_plan(plan, current)
                        require(current["disk"]["shortfallBytes"] > 0, "Solver admission is already clear")
                        admission_prefix(plan["entries"], current, plan["margin"])
                with locked(run.parent / ("." + run.name + ".copy.lock")):
                    copied = prepare(run, plan, recheck)
            print(json.dumps({**summarize(plan), **copied, "currentDisk": fresh["disk"]}))
        return
    require(regular_dir(run) and run.stat().st_uid == os.geteuid() and stat.S_IMODE(run.stat().st_mode) == 0o700,
            "Invalid private parking directory")
    with locked(Path("/tmp/airfoils-pro-deploy.lock")), locked(run.parent / ("." + run.name + ".copy.lock")), locked(run / "operator.lock"):
        if args.action == "recover-readers":
            recover_readers(run)
            return
        plan = load_prepared(run)
        guard = refresh()
        recheck_admission_plan(plan, guard, originals=False)
        fence = lambda keys: live_fence(run, keys, admission=plan["admissionGuard"])
        if args.action == "park":
            result = park(run, fence, guard, refresh_guard=refresh)
        else:
            require(args.restore_reserve_bytes and args.restore_reserve_bytes > 0, "Supply the restoration floor")
            result = restore(run, args.restore_reserve_bytes, fence)
        print(json.dumps(result))
        if result.get("meetsRequiredBytes") is False or result.get("conflicts"):
            sys.exit(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["attest", "plan", "prepare", "park", "restore", "recover-readers"], nargs="?", default="plan")
    parser.add_argument("--solver-admission", action="store_true", help="bounded HZ disk admission recovery, independent of report rewrites")
    parser.add_argument("--all-attested", action="store_true", help="plan or prepare the entire bounded attested safety page; park still selects only the current gap")
    parser.add_argument("--ssh", action="store_true", help="stream the checked source to HZ with the existing SSH identity")
    parser.add_argument("--attestation", type=Path, help="qualified per-entry HZ source-attestation JSON")
    parser.add_argument("--guard", type=Path, help="JSON output from the qualified HZ rewrite dry run")
    parser.add_argument("--run-dir", required=True, type=Path, help="private run under an existing independent filesystem")
    parser.add_argument("--margin-bytes", type=int, default=0, help="additional data-volume margin (explicit for solver admission; 8 GiB recommended, 12 GiB maximum)")
    parser.add_argument("--parking-reserve-bytes", type=int, help="space to preserve on the independent filesystem")
    parser.add_argument("--max-bytes", type=int, help="upper bound on extents selected in this page")
    parser.add_argument("--max-entries", type=int, default=4096)
    parser.add_argument("--min-age-days", type=float, help="minimum original manifest last-use age (rewrite: 14 days; solver admission: 30 days)")
    parser.add_argument("--restore-reserve-bytes", type=int, help="space to preserve on md4 while restoring")
    args = parser.parse_args()
    args.min_age_days = args.min_age_days if args.min_age_days is not None else (30 if args.solver_admission else 14)
    require(args.solver_admission or args.action != "attest", "The independent attest action requires --solver-admission")
    if args.solver_admission:
        require(not args.guard, "Solver admission uses its own fresh disk guard, not a PostgreSQL rewrite guard")
        require(not args.all_attested or args.action in ("plan", "prepare"), "--all-attested requires solver-admission plan or prepare")
        if args.action in ("attest", "plan", "prepare"):
            admission_limits(args.margin_bytes, args.parking_reserve_bytes, args.max_bytes, args.max_entries, args.min_age_days)
    if args.ssh:
        forwarded = [a for a in sys.argv[1:] if a != "--ssh"]
        setup = "import sys\nsys.argv=" + repr(["park-hz-engine-cache.py", *forwarded]) + "\n"
        setup += "STREAMED_SCOPE=" + repr(scope_source()) + "\n"
        if args.guard:
            setup += "STREAMED_GUARD=" + repr(read(args.guard)) + "\n"
        if args.attestation:
            raw = private_attestation(args.attestation) if args.solver_admission else args.attestation.read_bytes()
            setup += "STREAMED_ATTESTATION_BYTES=" + repr(raw) + "\n"
        source = Path(__file__).read_text()
        command = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oConnectTimeout=8",
                   "hz-solver2", "ionice", "-c3", "nice", "-n", "10", "python3", "-B", "-"]
        sys.exit(subprocess.run(command, input=setup + source, text=True).returncode)
    os.umask(0o077)
    root, run = VOLUME / "cache", args.run_dir
    require(run.is_absolute() and regular_dir(run.parent) and not run.is_symlink(), "Invalid parking run parent")
    require(run.parent.stat().st_dev == Path("/var/tmp").stat().st_dev != root.stat().st_dev, "Expected independent HZ root and results mounts")
    if args.solver_admission:
        solver_admission_main(args, root, run)
        return
    if args.action in ("plan", "prepare"):
        require(args.guard and args.attestation and args.max_bytes and args.parking_reserve_bytes, "Supply the rewrite guard, attested source and bounded page/reserve")
        guard = STREAMED_GUARD if "STREAMED_GUARD" in globals() else read(args.guard)
        require(guard["worker"]["disk"]["mount"] == "/var/lib/docker" and root.stat().st_dev == Path("/var/lib/docker").stat().st_dev,
                "Rewrite and actual cache volumes differ")
        raw_attestation = STREAMED_ATTESTATION_BYTES if "STREAMED_ATTESTATION_BYTES" in globals() else args.attestation.read_bytes()
        attestation = json.loads(raw_attestation)
        attested_sha = hashlib.sha256(raw_attestation).hexdigest()
        if args.action == "prepare" and (run / "plan.json").exists():
            plan = read(run / "plan.json")
            require(plan["dbIdentity"] == guard["identity"][:5] and plan["attestation"] == attested_sha,
                    "Different saved source or relation")
            require(len(plan["entries"]) <= args.max_entries and plan["expectedReturn"] <= args.max_bytes
                    and plan["margin"] == args.margin_bytes, "Resumed page exceeds the supplied bounds")
        else:
            owner = None
            if args.action == "prepare" and args.all_attested:
                # The independent copy only reads the source. It has no dependency on solver admission.
                scope = {"meshKeys": [], "tasks": None}
            else:
                owner = engine()
                scope = worker_call(owner, "inspect")
            plan = select_entries(root, run.parent, guard, args.margin_bytes, args.parking_reserve_bytes, args.max_bytes,
                                  args.max_entries, args.min_age_days, set(scope["meshKeys"]), attestation, args.all_attested)
            plan["attestation"] = attested_sha
            plan["dbIdentity"] = guard["identity"][:5]
            plan["activeTaskCount"] = scope["tasks"]
            plan["protectedMeshKeys"] = len(scope["meshKeys"])
            started = time.monotonic()
            for item in plan["entries"]:
                fast_identity(root / NAMESPACE / item["key"], item)
            plan["metadataRecheckSeconds"] = time.monotonic() - started
            if args.action == "plan":
                clock_pid = master(owner, scope["masterPid"])
                fd = pidfd(clock_pid)
                os.close(fd)
                plan["externalOpenMeshes"] = sorted(open_cache_readers({q["key"] for q in plan["entries"]})) if plan["entries"] else []
        copy_result = {}
        if args.action == "prepare":
            with locked(run.parent / ("." + run.name + ".copy.lock")):
                copy_result = prepare(run, plan)
        print(json.dumps({**summarize(plan), **copy_result}))
    else:
        require(regular_dir(run) and run.stat().st_uid == os.geteuid() and stat.S_IMODE(run.stat().st_mode) == 0o700,
                "Invalid private parking directory")
        with locked(Path("/tmp/airfoils-pro-deploy.lock")), locked(run.parent / ("." + run.name + ".copy.lock")), locked(run / "operator.lock"):
            if args.action == "recover-readers":
                recover_readers(run)
                return
            plan = load_prepared(run)
            require(plan.get("mode") != ADMISSION, "Use --solver-admission for this parking run")
            require(plan["root"] == str(root), "This run belongs to another cache")
            fence = lambda keys: live_fence(run, keys)
            if args.action == "park":
                require(args.guard, "Supply the latest matching HZ rewrite guard")
                latest = STREAMED_GUARD if "STREAMED_GUARD" in globals() else read(args.guard)
                result = park(run, fence, latest, lambda: set(worker_call(engine(), "inspect")["meshKeys"]))
            else:
                require(args.restore_reserve_bytes and args.restore_reserve_bytes > 0, "Supply the restoration floor")
                result = restore(run, args.restore_reserve_bytes, fence)
            print(json.dumps(result))
            if result.get("meetsRequiredBytes") is False or result.get("conflicts"):
                sys.exit(2)


if __name__ == "__main__":
    main()
