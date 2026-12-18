"""Private, separately authorized HZ terminal-rank scratch operation; no CLI.

The verified standalone operator owns native installation identity, signed
ordinary custody, failed-point eligibility, terminal SQL ownership, checkpoint
holds, and reference/processor-registration exclusion. It must keep that SQL
fence and the SAME existing engine lock throughout preview/apply (shared for
preview, exclusive for apply). This module never acquires a second lock, calls
an engine, contacts storage, or establishes scientific/registration authority.

``rankScratchPaths`` are conservative relative processor prefixes for the SQL
reference fence; ``workingPathsSha256`` hashes the canonical sorted selected
relative-path list. Small selections also return that exact list. Large lists
stay in the immutable local intent, never a transport frame. Reject ANY
registered processor source overlapping those prefixes before calling apply.

Only ordinary-manifest-claimed top-level fields are eligible. Bundled U/p and
the exact counterpart protect archived times; alternatively ALL claimed fields
of a time must survive as byte-verified global reconstruction, including U/p.
An excluded or unclaimed time without that complete proof remains untouched.
The preserved/unreported solver is never opened or inventoried.

Native readers do not interpret the hz_terminal_rank_scratch.* namespace as
ordinary working-file custody. These receipts cannot register downloads or
replace, amend, or widen any original plan. Linux anonymous-file publication
and directory fsync are required. A torn journal refuses further removal.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import sys

# The standalone parent also uses python -B. Never create installed native
# bytecode while importing its reviewed read-only primitives.
sys.dont_write_bytecode = True

from airfoilfoam import closed_progressive_retention as ordinary
from airfoilfoam import processor_file_inventory as inventory


custody = inventory.custody
_require = ordinary._require
_identity = custody._identity
_FIXED = (0, 1, 5, 6, 7, 8)
_PREFIX = "hz_terminal_rank_scratch"
_INTENT, _DONE, _JOURNAL = (_PREFIX + suffix for suffix in
                           (".intent.json", ".complete.json", ".progress.bin"))
_MARKERS = {_INTENT, _DONE, _JOURNAL}
_PURPOSE = "closed-hz-terminal-rank-scratch-v1"
_ORDINARY = "closed_progressive_sibling_files"
_POST_PREFIX = "hz_post_close_rank_scratch"
_POST_INTENT, _POST_DONE, _POST_JOURNAL = (_POST_PREFIX + suffix for suffix in
                                           (".intent.json", ".complete.json", ".progress.bin"))
_POST_MARKERS = {_POST_INTENT, _POST_DONE, _POST_JOURNAL}
_POST_PURPOSE = "closed-hz-post-close-rank-scratch-v1"
_POST_VERSION = 2
_POST_JOURNAL_TAG = b"HPR2"
_MAX_FILES = 100_000  # unchanged native whole-job inventory bound
_MAX_PLAN = 4 * custody.MAX_MANIFEST_BYTES
_MAX_FRAME = 2 * 1024**2
_FIELDS = frozenset(name for name in custody.FIELDS if "/" not in name)
_RECORD = struct.Struct(">cI32s")
_HEADER = 36
_SMALL_SELECTION = 128


def _canonical(value):
    # Match the existing ordinary plan's serialization (no trailing newline).
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("utf-8")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _path(value):
    _require(type(value) is str and 0 < len(value) <= 1024
             and "\\" not in value and not any(ord(c) < 32 or ord(c) == 127 for c in value),
             "invalid terminal scratch relative path")
    path = ordinary._relative(value)
    _require(not path.is_absolute() and path.as_posix() == value,
             "noncanonical terminal scratch relative path")
    return path


def _json(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            _require(key not in value, "duplicate terminal scratch JSON key")
            value[key] = item
        return value

    def constant(_):
        raise ordinary.JobRetentionRefused("nonfinite terminal scratch JSON")

    value = json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
    _require(type(value) is dict, "terminal scratch record must be an object")
    return value


class _Tree(inventory._Tree):
    """Use native no-follow/inode checks; adopt only our own exact removals."""

    def __init__(self, descriptor):
        super().__init__(descriptor)
        self.hashes = {}

    def bytes(self, relative, limit, *, capture=True):
        with self.file(relative) as (descriptor, info):
            _require(0 <= info.st_size <= limit, "terminal scratch file exceeds bound")
            sha, count, chunks = hashlib.sha256(), 0, []
            while block := os.read(descriptor, min(custody.CHUNK, info.st_size + 1 - count)):
                count += len(block)
                _require(count <= info.st_size, "terminal scratch file grew while reading")
                sha.update(block)
                if capture:
                    chunks.append(block)
            _require(count == info.st_size, "terminal scratch file is truncated")
            row = {"path": relative, "sha256": sha.hexdigest(), "byteSize": count,
                   "identity": list(_identity(info)), "allocatedBytes": info.st_blocks * 512}
        _require(self.hashes.setdefault(relative, row) == row,
                 "terminal scratch file bytes or allocation changed")
        return b"".join(chunks) if capture else None, row

    def record(self, relative, limit):
        raw, _ = self.bytes(relative, limit)
        return _json(raw), raw

    def absent(self, relative):
        path = _path(relative)
        with self.directory(str(path.parent)) as descriptor:
            names = self.listing(str(path.parent))
            if path.name not in names:
                try:
                    os.stat(path.name, dir_fd=descriptor, follow_symlinks=False)
                except FileNotFoundError:
                    return True
                _require(False, "terminal scratch absence raced with another writer")
        return False

    def markers_added(self, added, allowed=_MARKERS):
        """Only our fixed metadata names may change the root listing."""
        before = self.states[""]
        with os.scandir(self.root) as entries:
            actual = sorted(entry.name for entry in entries)
        after = _identity(os.fstat(self.root))
        _require(all(before[i] == after[i] for i in _FIXED)
                 and actual == sorted(set(self.names[""]) | set(added))
                 and set(added) <= allowed, "job changed while publishing scratch metadata")
        self.states[""], self.names[""] = after, actual

    def remove(self, row, before_remove, path_check):
        path = _path(row["path"])
        parent = str(path.parent)
        with self.directory(parent) as descriptor:
            before = self.states[parent]
            with self.file(row["path"]) as (source, info):
                _require(list(_identity(info)) == row["identity"]
                         and info.st_blocks * 512 == row["allocatedBytes"],
                         "terminal scratch leaf changed before removal")
                digest, count = hashlib.sha256(), 0
                while block := os.read(source, min(custody.CHUNK, row["byteSize"] + 1 - count)):
                    count += len(block)
                    _require(count <= row["byteSize"], "terminal scratch leaf grew")
                    digest.update(block)
                _require(count == row["byteSize"] and digest.hexdigest() == row["sha256"],
                         "terminal scratch leaf bytes changed before removal")
            path_check()
            before_remove()
            path_check()
            # POSIX has no compare-inode unlink. The caller's exclusive native
            # lock excludes every cooperating writer for this entire interval.
            info = os.stat(path.name, dir_fd=descriptor, follow_symlinks=False)
            _require(list(_identity(info)) == row["identity"]
                     and info.st_nlink == 1 and stat.S_ISREG(info.st_mode),
                     "terminal scratch leaf substituted before unlink")
            os.unlink(path.name, dir_fd=descriptor)
            os.fsync(descriptor)
            after = _identity(os.fstat(descriptor))
            with os.scandir(descriptor) as entries:
                actual = sorted(entry.name for entry in entries)
            expected = [name for name in self.names[parent] if name != path.name]
            _require(len(expected) + 1 == len(self.names[parent]) and actual == expected
                     and all(before[i] == after[i] for i in _FIXED),
                     "terminal scratch parent changed during removal")
            self.states.pop(row["path"])
            self.hashes.pop(row["path"])
            self.states[parent], self.names[parent] = after, actual


def _read_metadata(descriptor, name, limit):
    tree = _Tree(descriptor)
    try:
        raw, row = tree.bytes(name, limit)
    except FileNotFoundError:
        return None, None
    tree.recheck()
    _require(row["identity"][6] == os.geteuid()
             and stat.S_IMODE(row["identity"][5]) == 0o600,
             "terminal scratch metadata has another owner or unsafe mode")
    return raw, row


def _publish(descriptor, name, raw, path_check, allowed=_MARKERS):
    """Anonymous, no-replace, fsynced publication, matching native custody."""
    _require(name in allowed and 0 < len(raw) <= _MAX_PLAN,
             "invalid terminal scratch publication")
    previous, _ = _read_metadata(descriptor, name, _MAX_PLAN)
    if previous is not None:
        _require(previous == raw, "terminal scratch metadata already has another owner")
        return False
    _require(hasattr(os, "O_TMPFILE"), "anonymous durable scratch publication unavailable")
    output = os.open(".", os.O_TMPFILE | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW,
                     0o600, dir_fd=descriptor)
    try:
        view = memoryview(raw)
        while view:
            count = os.write(output, view[:custody.CHUNK])
            _require(count > 0, "short terminal scratch metadata write")
            view = view[count:]
        os.fsync(output)
        _require(os.fstat(output).st_nlink == 0, "scratch publication inode is aliased")
        path_check()
        os.link(f"/proc/self/fd/{output}", name, dst_dir_fd=descriptor, follow_symlinks=True)
        os.fsync(descriptor)
    finally:
        os.close(output)
    _require(_read_metadata(descriptor, name, _MAX_PLAN)[0] == raw,
             "durable scratch metadata readback differs")
    return True


def _registered(value):
    """Refuse visible registration; the authoritative live SQL fence is external."""
    if type(value) is dict:
        for key, item in value.items():
            _require(not (key in {"closedProcessorFileRead", "processorRegistered"} and item),
                     "processor-registered source is outside terminal scratch authority")
            _registered(item)
    elif type(value) is list:
        for item in value:
            _registered(item)


def _guards(tree, root, lock_identity, ignored_markers=_MARKERS):
    names = tree.listing("")
    _require({".execute.lock", "request.json", "status.json", "runtime.json", "result.json"}
             <= set(names), "missing native terminal job guards")
    # Match the native recovery guard's shallow top-level witnesses, including
    # terminal markers and continuation metadata. Never descend into cases or
    # the excluded next solver while pinning their parent names.
    for name in names:
        if name not in ignored_markers:
            tree.preserve(name)
    tree.witness(".execute.lock")
    _require(list(tree.states[".execute.lock"][:2]) == lock_identity,
             "execution lock differs from the caller's existing native lock")
    if ".publication.lock" in names:
        tree.witness(".publication.lock")
    records = {}
    for name, limit in (("request.json", 2 * 1024**2), ("status.json", 1024**2),
                        ("runtime.json", 1024**2), ("result.json", 128 * 1024**2)):
        records[name], _ = tree.record(name, limit)
        _registered(records[name])
    status, runtime, result = (records[name] for name in
                               ("status.json", "runtime.json", "result.json"))
    state = status.get("state")
    _require(records["request.json"].get("execution_id") == root.name
             and status.get("job_id") == runtime.get("job_id") == result.get("job_id") == root.name
             and state in {"completed", "failed", "cancelled"}
             and result.get("state") == state and status.get("phase") == runtime.get("phase") == state
             and type(runtime.get("process_count")) is int and runtime["process_count"] == 0
             and runtime.get("processes", []) == [] and status.get("active_pids", []) == [],
             "terminal scratch requires the exact stopped native job")
    _require(not any(record.get(key) for record in (status, runtime, result)
                     for key in ("active", "partial", "stale", "is_partial")),
             "native terminal guards report unfinished work")
    return result


def _reported(result, proofs, job):
    expected = {p["directory"] for p in proofs}
    reported, declared = {}, {}
    _require(type(result.get("polars")) is list, "missing complete native polar inventory")
    for polar in result["polars"]:
        _require(type(polar) is dict, "invalid native polar record")
        points, attempts = polar.get("points") or [], polar.get("attempts") or []
        _require(type(points) is list and type(attempts) is list, "invalid complete native point inventory")
        for point in points + attempts:
            _require(type(point) is dict and point.get("converged") is False
                     and point.get("method_key") == "openfoam.urans"
                     and not any(point.get(key) for key in ("mean_images", "video")),
                     "native source is not an exact failed ordinary URANS point")
            artifacts = point.get("evidence_artifacts")
            _require(type(artifacts) is list and artifacts and all(type(a) is dict for a in artifacts),
                     "point has no valid native artifacts")
            manifests = [a for a in artifacts if a.get("kind") == "manifest"]
            _require(len(manifests) == 1 and sum(a.get("kind") == "engine_bundle" for a in artifacts) == 1,
                     "point lacks a unique canonical manifest and bundle")
            case = _path("cases/" + point["case_slug"])
            _require(len(case.parts) == 2, "invalid native case slug")
            manifest = case / _path(manifests[0]["path"])
            directory = str(manifest.parent)
            _require(manifest.name == "evidence_manifest.json" and directory in expected,
                     "unreported or unowned native evidence")
            images = ordinary._images(job, manifest.parent, point.get("images"), True)
            members = set()
            for item in artifacts:
                name = case / _path(item["path"])
                _require(name.is_relative_to(manifest.parent)
                         and type(item.get("kind")) is str and re.fullmatch(r"[a-z][a-z0-9_]*", item["kind"])
                         and type(item.get("sha256")) is str and custody.SHA.fullmatch(item["sha256"])
                         and type(item.get("byte_size")) is int and item["byte_size"] >= 0,
                         "native artifact identity or owner differs")
                members.add((item["kind"], str(name.relative_to(manifest.parent)),
                             item["byte_size"], item["sha256"]))
            _require(len(members) == len(artifacts)
                     and reported.setdefault(directory, members) == members
                     and declared.setdefault(directory, images) == images,
                     "ambiguous native artifact or image owner")
    _require(set(reported) == expected, "signed proof set does not exhaust native points")
    return reported, declared


def _point(tree, root, proof, reported, declared):
    directory = proof["directory"]
    relative = _path(directory)
    raw, manifest_row = tree.bytes(directory + "/evidence_manifest.json", custody.MAX_MANIFEST_BYTES)
    _require(manifest_row["byteSize"] == proof["manifestByteSize"]
             and manifest_row["sha256"] == proof["manifestSha256"],
             "canonical ordinary manifest sidecar changed")
    manifest = _json(raw)
    _require(manifest.get("media") is None or type(manifest["media"]) is dict,
             "invalid ordinary manifest media inventory")
    ack, _ = tree.record(directory + "/brokered_hub_binding.database.json", 65536)
    intent, _ = tree.record(directory + "/brokered_local_reclaim.intent.json", 65536)
    done, _ = tree.record(directory + "/brokered_local_reclaim.json", 65536)
    paths = intent["paths"]
    permitted = {"openfoam": "directory", "time_directories": "directory", "VTK": "directory",
                 "engine_evidence.tar.zst": "file", "engine_evidence.tar.gz": "file",
                 "openfoam_evidence.tar.gz": "file"}
    _require(type(paths) is list and all(type(p) is dict for p in paths),
             "invalid ordinary point reclaim inventory")
    names = [p["name"] for p in paths]
    _require(all(type(record.get("schemaVersion")) is int and record["schemaVersion"] == 1
                 for record in (ack, intent, done))
             and ack["state"] == "hub_progressive_custody"
             and intent["kind"] == "brokered-local-evidence-reclaim-intent"
             and len(set(names)) == len(names) == intent["plannedPathCount"]
             and all(permitted.get(p["name"]) == p["kind"]
                     and type(p["byteSize"]) is int and p["byteSize"] >= 0 for p in paths)
             and sum(p["byteSize"] for p in paths) == intent["plannedBytes"] == done["bytesDeleted"]
             and sorted(names) == done["deletedPaths"],
             "ordinary point reclaim is not complete")
    auth = ack["authorization"]
    receipt = auth["receipt"]
    remote = receipt["remote"]
    _require(auth["jobId"] == root.name and auth["caseSlug"] == relative.parts[1]
             and auth["evidenceBase"] == "/".join(relative.parts[2:])
             and receipt["brokeredUploadId"] == proof["brokeredUploadId"]
             and remote["generation"] == proof["generation"]
             and remote["manifestSha256"] == proof["manifestSha256"]
             and auth["receiptHmac"] == proof["receiptHmac"]
             and intent["authorization"] == auth == done["authorization"]
             and done["state"] == "complete" and done["intentSha256"] == _sha(_canonical(intent))
             and type(remote["storedByteSize"]) is int and remote["storedByteSize"] > 0
             and type(remote["storedSha256"]) is str and custody.SHA.fullmatch(remote["storedSha256"]),
             "ordinary custody differs from the exact signed point")
    # This path admits only instantaneous images. The shared validator
    # keys declarations by field, media kind and role for every method.
    instantaneous = {(field, "image", "instantaneous"): path for field, path in declared.items()}
    case, post, bundled = ordinary._checked_point_manifest(
        root, relative, proof, reported, instantaneous, raw,
        remote["storedByteSize"], remote["storedSha256"])
    _require(len(post.parts) == 3 and custody.CASE.fullmatch(str(post))
             and len(relative.parts) == 4 and relative.parts[2] == post.name[len("transient_"):]
             and relative.name == "evidence", "ordinary native solver owner differs")
    source = receipt.get("source")
    if source is not None:
        _require(source["engineJobId"] == root.name and source["engineCaseSlug"] == case.name,
                 "signed ordinary receipt has another native owner")
    all_members = {}
    _require(type(manifest.get("files")) is list and len(manifest["files"]) <= _MAX_FILES,
             "canonical ordinary member inventory exceeds bound")
    for member in manifest["files"]:
        name = str(_path(member["path"]))
        _require(type(member["byteSize"]) is int and member["byteSize"] >= 0
                 and type(member["sha256"]) is str and custody.SHA.fullmatch(member["sha256"])
                 and name not in all_members, "invalid or ambiguous canonical manifest member")
        all_members[name] = {"byteSize": member["byteSize"], "sha256": member["sha256"]}
    return {"directory": directory, "solver": str(post), "remote": remote,
            "members": all_members, "bundled": {m["path"] for m in bundled}}


def _present(tree, relative):
    """Record the nearest existing parent's listing even for an optional path."""
    parts = _path(relative).parts
    parent = ""
    for index, name in enumerate(parts):
        if name not in tree.listing(parent):
            return False
        if index < len(parts) - 1:
            parent = name if not parent else parent + "/" + name
    return True


def _media(tree, proofs, declared):
    expected = {}
    for proof in proofs:
        directory, images = proof["directory"], declared[proof["directory"]]
        kept = proof["keepMedia"]
        _require(type(kept) is list and len(kept) == len(images)
                 and {row["field"] for row in kept} == set(images),
                 "ordinary retained image fields differ")
        for field, name in images.items():
            _require(name not in expected, "ordinary retained image owners overlap")
            expected[name] = None
        for row in kept:
            _require(row["path"] == images[row["field"]]
                     and type(row["byteSize"]) is int and row["byteSize"] > 0
                     and type(row["sha256"]) is str and custody.SHA.fullmatch(row["sha256"]),
                     "URANS retained image has another owner")
            expected[row["path"]] = (row["byteSize"], row["sha256"])
        cache = directory + "/scaled_media/default_v1_zoom2"
        if _present(tree, cache):
            for version in tree.listing(cache):
                _require(re.fullmatch(r"v[0-9]+", version), "unknown ordinary media cache version")
                for image in tree.listing(cache + "/" + version):
                    _require(image.endswith(".png") and image[:-4] in images,
                             "unknown ordinary media field")
                    expected.setdefault(cache + "/" + version + "/" + image, None)
        _require(len(expected) <= 512, "ordinary media inventory exceeds native bound")
    rows, total = [], 0
    for name, identity in sorted(expected.items()):
        _, row = tree.bytes(name, 128 * 1024**2, capture=False)
        total += row["byteSize"]
        _require(row["byteSize"] > 0 and total <= 128 * 1024**2
                 and (identity is None or identity == (row["byteSize"], row["sha256"])),
                 "ordinary retained image bytes changed")
        rows.append({key: row[key] for key in ("path", "sha256", "byteSize")})
    return rows


def _ordinary_plan(tree, root, proofs, preserve_solver, kept_rows, solvers):
    intent, _ = tree.record(_ORDINARY + ".intent.json", 32 * 1024**2)
    complete, _ = tree.record(_ORDINARY + ".complete.json", 65536)
    preserved = intent.get("preservedSolver")
    rows = intent.get("files")
    _require(set(intent) == {"job_id", "plan", "files", "allocationBaseline", "preservedSolver"}
             and set(complete) == {"job_id", "plan", "files", "bytes", "preservedSolver"}
             and intent["job_id"] == complete["job_id"] == root.name
             and type(preserved) is dict and preserved.get("directory") == preserve_solver
             and complete["preservedSolver"] == preserved and type(rows) is list
             and len(rows) <= _MAX_FILES and type(complete["files"]) is int
             and complete["files"] == len(rows) and type(complete["bytes"]) is int,
             "canonical completed sibling plan differs")
    total, previous = 0, ""
    for row in rows:
        _require(type(row) is list and len(row) == 3, "invalid ordinary sibling plan member")
        name, digest, size = row
        path = _path(name)
        _require(previous < name and ordinary._ordinary_working_copy(name)
                 and not any(part.startswith("processor") for part in path.parts)
                 and "/".join(path.parts[:3]) in solvers
                 and type(digest) is str and custody.SHA.fullmatch(digest)
                 and type(size) is int and size >= 0, "unsafe ordinary sibling plan member")
        _require(tree.absent(name), "completed ordinary sibling working file reappeared")
        total, previous = total + size, name
    digest = _sha(_canonical([proofs, rows, kept_rows, {"preservedSolver": preserved}]))
    _require(intent["plan"] == complete["plan"] == digest and total == complete["bytes"],
             "canonical ordinary sibling plan digest or totals differ")
    return digest


def _post_close_ordinary_plan(tree, root, proofs, kept_rows):
    """Authenticate the already completed ordinary duplicate-file plan."""
    intent, intent_raw = tree.record("closed_progressive_duplicate_files.intent.json", 32 * 1024**2)
    complete, complete_raw = tree.record("closed_progressive_duplicate_files.complete.json", 65536)
    rows = intent.get("files")
    _require(set(intent) == {"job_id", "plan", "files", "allocationBaseline"}
             and set(complete) == {"job_id", "plan", "files", "bytes"}
             and intent["job_id"] == complete["job_id"] == root.name
             and type(intent.get("allocationBaseline")) is dict and type(rows) is list
             and len(rows) <= _MAX_FILES and type(complete["files"]) is int
             and type(complete["bytes"]) is int and complete["bytes"] >= 0,
             "canonical ordinary duplicate-file plan differs")
    total, previous = 0, ""
    for row in rows:
        _require(type(row) is list and len(row) == 3, "invalid ordinary duplicate-file plan member")
        name, digest, size = row
        path = _path(name)
        _require(previous < name and ordinary._ordinary_working_copy(name)
                 and not any(part.startswith("processor") for part in path.parts)
                 and type(digest) is str and custody.SHA.fullmatch(digest)
                 and type(size) is int and size >= 0 and tree.absent(name),
                 "unsafe or remaining ordinary duplicate-file plan member")
        total, previous = total + size, name
    digest = _sha(_canonical([proofs, rows, kept_rows]))
    _require(intent["plan"] == complete["plan"] == digest
             and type(intent["plan"]) is str and custody.SHA.fullmatch(intent["plan"])
             and complete["files"] == len(rows) and total == complete["bytes"],
             "canonical ordinary duplicate-file plan digest or totals differ")
    # The native retention writer publishes pretty JSON. Pin both marker
    # identities through the tree; only their parsed values participate in the
    # ordinary plan digest, exactly as the official retention path does.
    _require(intent_raw and complete_raw, "ordinary duplicate-file markers are empty")
    return digest


def _post_close_no_modes(value):
    """Reject ownership modes that belong to the other retention operations."""
    if type(value) is dict:
        for key, item in value.items():
            _require(key not in {"historicalRaw", "historicalPointSignature", "linkedContinuation",
                                 "preservedSolver"},
                     "post-close rank scratch has an incompatible ownership mode")
            _post_close_no_modes(item)
    elif type(value) is list:
        for item in value:
            _post_close_no_modes(item)


def _post_close_no_unreported_solvers(tree, solvers):
    """A post-close scope may not leave a physical solver outside its proofs."""
    found = set()
    for case in tree.listing("cases"):
        directory = "cases/" + case
        for name in tree.listing(directory):
            if name == "transient" or re.fullmatch(r"transient_a[0-9]+", name):
                found.add(directory + "/" + name)
    _require(found == solvers, "post-close rank scratch found an unreported solver")


def _post_close_no_other_retention_modes(tree):
    names = set(tree.listing(""))
    _require(not any(name.startswith(("closed_progressive_historical_raw_files.",
                                     "closed_progressive_sibling_files.")) for name in names),
             "post-close rank scratch has another retention ownership marker")


def _times(tree, directory, aliases):
    times = {}
    for name in tree.listing(directory):
        try:
            number = Decimal(name)
        except InvalidOperation:
            continue
        if not number.is_finite() or number <= 0:
            continue
        number = custody._time(name)
        _require(aliases.setdefault(number, name) == name, "numeric time alias in terminal scratch")
        times[name] = number
        with tree.directory(directory + "/" + name):
            pass
    return times


def _latest(tree, directory, times):
    _require(times, "terminal rank source has no positive restart time")
    latest = max(times, key=times.get)
    for field in ("U", "p"):
        _, row = tree.bytes(f"{directory}/{latest}/{field}", custody.MAX_CASE_BYTES, capture=False)
        _require(row["byteSize"] > 0, "latest restart U/p is empty")
        tree.witnesses.add(row["path"])
    return latest


def _reconstructed(tree, point, time, fields):
    """Authenticate the entire claimed global field set, not just file existence.

    Bundle exclusions can omit local reconstruction from the archive while its
    original signed manifest still authenticates it. An unclaimed/new time or
    an unknown field never gains ownership by appearing on disk.
    """
    required = set(fields) | {"U", "p"}
    for field in sorted(required):
        member = point["members"].get(f"time_directories/{time}/{field}")
        relative = f"{point['solver']}/{time}/{field}"
        if member is None or not _present(tree, relative):
            return False
        _, row = tree.bytes(relative, custody.MAX_CASE_BYTES, capture=False)
        _require(row["byteSize"] > 0 and (row["byteSize"], row["sha256"])
                 == (member["byteSize"], member["sha256"]),
                 "global reconstruction differs from its authenticated original")
        tree.witnesses.add(relative)
    return True


def _selection(tree, points, original_rows, *, older_than_all_latest=False,
               require_complete_physical=False):
    rows, timelines, prefixes = [], [], []
    original = {row["path"]: row for row in original_rows}
    virtual = {}
    for name in original:
        path = _path(name)
        virtual.setdefault(str(path.parent), set()).add(path.name)
    for point in sorted(points, key=lambda p: p["solver"]):
        solver = point["solver"]
        names = tree.listing(solver)
        ranks = sorted(name for name in names if name.startswith("processor"))
        if not ranks:
            continue
        _require(2 <= len(ranks) <= 16 and set(ranks) == {f"processor{i}" for i in range(len(ranks))},
                 "terminal scratch requires contiguous native ranks between 2 and 16")
        aliases = {}
        combined = _times(tree, solver, aliases)
        global_latest = _latest(tree, solver, combined)
        rank_times, rank_latest = {}, {}
        common = set(combined)
        for rank in ranks:
            directory = solver + "/" + rank
            times = _times(tree, directory, aliases)
            rank_times[rank] = times
            rank_latest[rank] = _latest(tree, directory, times)
            common &= times.keys()
        _require(common, "terminal scratch has no intact common restart time")
        latest_common = max(common, key=combined.get)
        latest_boundary = min(
            [combined[global_latest], *(times[rank_latest[rank]] for rank, times in rank_times.items())]
        ) if older_than_all_latest else combined[latest_common]
        for directory in [solver, *(solver + "/" + rank for rank in ranks)]:
            for field in ("U", "p"):
                _, row = tree.bytes(f"{directory}/{latest_common}/{field}", custody.MAX_CASE_BYTES, capture=False)
                _require(row["byteSize"] > 0, "common restart U/p is empty")
                tree.witnesses.add(row["path"])
        timelines.append({"solver": solver, "global": sorted(combined), "globalLatest": global_latest,
                          "ranks": {rank: sorted(times) for rank, times in rank_times.items()},
                          "rankLatest": rank_latest, "latestCommon": latest_common})
        point_files, point_bytes = 0, 0
        global_proofs = {}
        for rank in ranks:
            prefix = solver + "/" + rank + "/"
            used = False
            for time, number in sorted(rank_times[rank].items()):
                if number >= latest_boundary:
                    continue
                folder = prefix + time
                names = set(tree.listing(folder)) | virtual.get(folder, set())
                # Incomplete and proc-only times remain intact, including U/p.
                if not {"U", "p"} <= names:
                    continue
                claimed = {name for name in names & _FIELDS
                           if f"time_directories/{time}/{name}" in point["members"]}
                declared = {PurePosixPath(name).name for name in point["members"]
                            if PurePosixPath(name).parent == PurePosixPath("time_directories") / time
                            and PurePosixPath(name).name in _FIELDS}
                if require_complete_physical and claimed != declared:
                    continue
                if not {"U", "p"} <= claimed:
                    continue
                bundled = {name for name in claimed if f"time_directories/{time}/{name}" in point["bundled"]}
                if not {"U", "p"} <= bundled or claimed != bundled:
                    if time not in global_proofs:
                        global_fields = {PurePosixPath(name).name for name in point["members"]
                                         if PurePosixPath(name).parent == PurePosixPath("time_directories") / time
                                         and PurePosixPath(name).name in _FIELDS}
                        global_proofs[time] = _reconstructed(tree, point, time, global_fields)
                    if not global_proofs[time]:
                        continue
                # Check U/p even when another field is the only removable leaf.
                for field in sorted(claimed):
                    relative = folder + "/" + field
                    if tree.absent(relative):
                        _require(relative in original, "unexplained terminal scratch absence")
                        row = original[relative]
                    else:
                        _, row = tree.bytes(relative, custody.MAX_CASE_BYTES, capture=False)
                        _require(row["byteSize"] > 0, "decomposed terminal scratch field is empty")
                        if relative in original:
                            _require(row == original[relative], "terminal scratch replay leaf changed")
                    rows.append(row)
                    point_files += 1
                    point_bytes += row["byteSize"]
                    _require(point_files <= custody.MAX_FILES and point_bytes <= custody.MAX_CASE_BYTES,
                             "terminal scratch exceeds unchanged native per-case caps")
                    _require(len(rows) <= _MAX_FILES, "terminal scratch exceeds native whole-job bound")
                    used = True
            if used:
                prefixes.append(prefix)
    return sorted(rows, key=lambda row: row["path"]), timelines, sorted(prefixes)


def _readbacks(proofs, points, readbacks):
    _require(type(readbacks) is list and len(readbacks) == len(proofs),
             "apply requires exhaustive fresh canonical archive readbacks")
    found = {}
    for row in readbacks:
        _require(type(row) is dict and type(row.get("brokeredUploadId")) is str
                 and type(row.get("verifiedAt")) is str
                 and row["brokeredUploadId"] not in found
                 and "historicalPointSignature" not in row,
                 "ambiguous or nonordinary canonical archive readback")
        _registered(row)
        found[row["brokeredUploadId"]] = row
    _require(set(found) == {proof["brokeredUploadId"] for proof in proofs},
             "canonical archive readback set differs")
    by_directory = {point["directory"]: point for point in points}
    now = datetime.now(timezone.utc)
    for proof in proofs:
        row, remote = found[proof["brokeredUploadId"]], by_directory[proof["directory"]]["remote"]
        when = datetime.fromisoformat(row["verifiedAt"].replace("Z", "+00:00"))
        _require(when.tzinfo is not None and -5 <= (now - when).total_seconds() <= 1200
                 and row["generation"] == proof["generation"] == remote["generation"]
                 and row["storedSha256"] == remote["storedSha256"]
                 and type(row["storedByteSize"]) is int and row["storedByteSize"] == remote["storedByteSize"]
                 and row.get("manifestSha256", proof["manifestSha256"]) == proof["manifestSha256"],
                 "fresh canonical archive readback identity differs or expired")


def _snapshot(tree, ignored_markers=_MARKERS):
    value = json.loads(_canonical(tree.snapshot()))
    for path, identity in value["entries"]:
        if not path:
            # Only fixed names for our own metadata may be added at job root.
            # All other root names and the original inode/owner/mode stay pinned.
            identity[2:5] = [0, 0, 0]
    for path, names in value["directories"]:
        if not path:
            names[:] = [name for name in names if name not in ignored_markers]
    return value


def _same_snapshot(actual, expected, missing):
    absent = set(missing)
    parents = {str(PurePosixPath(name).parent) for name in absent}
    original = dict(expected["entries"])
    for path, identity in actual["entries"]:
        if path in parents:
            before = original[path]
            _require(stat.S_ISDIR(before[5]) and all(before[i] == identity[i] for i in _FIXED),
                     "interrupted scratch parent binding changed")
            identity[:] = before
    remaining = {
        "entries": [pair for pair in expected["entries"] if pair[0] not in absent],
        "directories": [[parent, [name for name in names if parent + "/" + name not in absent]]
                        for parent, names in expected["directories"]],
        "preservedWitnesses": expected["preservedWitnesses"],
    }
    _require(_canonical(actual) == _canonical(remaining),
             "scratch guards, latest times, manifest or remaining inventory changed")


def _validate_rows(rows):
    _require(type(rows) is list and len(rows) <= _MAX_FILES, "invalid terminal scratch intent file count")
    previous = ""
    for row in rows:
        _require(type(row) is dict and set(row) == {"path", "sha256", "byteSize", "identity", "allocatedBytes"},
                 "invalid terminal scratch intent row")
        parts = _path(row["path"]).parts
        _require(previous < row["path"] and len(parts) == 6
                 and custody.CASE.fullmatch("/".join(parts[:3]))
                 and re.fullmatch(r"processor(0|[1-9][0-9]*)", parts[3])
                 and parts[5] in _FIELDS and custody._time(parts[4]) > 0
                 and type(row["sha256"]) is str and custody.SHA.fullmatch(row["sha256"])
                 and type(row["byteSize"]) is int and 0 < row["byteSize"] <= custody.MAX_CASE_BYTES
                 and type(row["allocatedBytes"]) is int and row["allocatedBytes"] >= 0
                 and type(row["identity"]) is list and len(row["identity"]) == 9
                 and all(type(n) is int for n in row["identity"])
                 and row["identity"][2] == row["byteSize"]
                 and stat.S_ISREG(row["identity"][5]) and row["identity"][8] == 1,
                 "unsafe terminal scratch intent member")
        previous = row["path"]


class _Journal:
    """An immutable intent plus synced B/A records owns an interrupted unlink."""

    def __init__(self, descriptor, plan, rows, apply, path_check, *, journal_name=_JOURNAL,
                 journal_tag=b"HTS1"):
        _require((journal_name, journal_tag) in ((_JOURNAL, b"HTS1"),
                                                (_POST_JOURNAL, _POST_JOURNAL_TAG)),
                 "invalid terminal scratch journal scope")
        self.root, self.rows, self.apply = descriptor, rows, apply
        self.name = journal_name
        self.done, self.pending, self.descriptor = 0, False, None
        self.created = False
        header = journal_tag + bytes.fromhex(plan)
        maximum = _HEADER + 2 * len(rows) * _RECORD.size
        raw, row = _read_metadata(descriptor, self.name, maximum)
        if raw is None and apply:
            # Keep each format bound to its exact filename. The post-close
            # journal must not inherit the sibling operation's marker set.
            self.created = _publish(descriptor, self.name, header, path_check, {self.name})
            raw, row = _read_metadata(descriptor, self.name, maximum)
        self.chain = hashlib.sha256(header).digest()
        if raw is None:
            return
        _require(raw[:_HEADER] == header and (len(raw) - _HEADER) % _RECORD.size == 0,
                 "terminal scratch journal is torn or belongs to another plan")
        for offset in range(_HEADER, len(raw), _RECORD.size):
            tag, index, chain = _RECORD.unpack(raw[offset:offset + _RECORD.size])
            _require(chain == hashlib.sha256(self.chain + tag + struct.pack(">I", index)).digest(),
                     "terminal scratch journal chain changed")
            self._advance(tag, index)
            self.chain = chain
        flags = os.O_RDWR | os.O_APPEND if apply else os.O_RDONLY
        self.descriptor = os.open(self.name, flags | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
                                  | os.O_NOATIME, dir_fd=descriptor)
        self.identity = tuple(row["identity"])
        try:
            self.check()
        except BaseException:
            self.close()
            raise

    def _advance(self, tag, index):
        _require(index == self.done and self.done < len(self.rows), "terminal scratch journal skipped a leaf")
        if tag == b"B":
            _require(not self.pending, "duplicate terminal scratch write-ahead")
            self.pending = True
        else:
            _require(tag == b"A" and self.pending, "terminal scratch completion lacks write-ahead")
            self.pending = False
            self.done += 1

    def check(self):
        if self.descriptor is None:
            return
        _require(_identity(os.fstat(self.descriptor)) == self.identity
                 == _identity(os.stat(self.name, dir_fd=self.root, follow_symlinks=False)),
                 "terminal scratch journal binding changed")

    def append(self, tag):
        _require(self.apply and self.descriptor is not None, "terminal scratch journal is read-only")
        self.check()
        index = self.done
        chain = hashlib.sha256(self.chain + tag + struct.pack(">I", index)).digest()
        self._advance(tag, index)
        raw = _RECORD.pack(tag, index, chain)
        _require(os.write(self.descriptor, raw) == len(raw), "short terminal scratch journal write")
        os.fsync(self.descriptor)
        self.identity, self.chain = _identity(os.fstat(self.descriptor)), chain
        self.check()

    def missing(self, tree):
        absent = {row["path"] for row in self.rows if tree.absent(row["path"])}
        finished = {row["path"] for row in self.rows[:self.done]}
        allowed = finished | ({self.rows[self.done]["path"]} if self.pending else set())
        _require(finished <= absent <= allowed,
                 "scratch absence is unexplained or a retired leaf reappeared")
        return absent

    def close(self):
        if self.descriptor is not None:
            os.close(self.descriptor)
            self.descriptor = None


def _metadata_unchanged(descriptor, records):
    for name, row in records.items():
        _require(list(_identity(os.stat(name, dir_fd=descriptor, follow_symlinks=False))) == row["identity"],
                 "immutable terminal scratch metadata changed")


def _protected_unchanged(tree, protected, path_check):
    path_check()
    # Hashes were verified in the full preflight. Native inode+ctime witnesses
    # catch in-place edits, replacements, new links and permission changes.
    # Check before EACH unlink; selected files have their own final byte read.
    # Precompute the non-payload names once: scanning the entire selected set
    # on every leaf would turn a 70,000-file job into quadratic Python work.
    for name in protected:
        identity = tree.states[name]
        with tree.directory(str(PurePosixPath(name).parent) if "/" in name else "") as parent:
            _require(_identity(os.stat(PurePosixPath(name).name, dir_fd=parent,
                                       follow_symlinks=False)) == identity,
                     "terminal scratch guard or time inventory changed before removal")


def terminal_rank_scratch(root: Path, proofs: list[dict], preserve_solver: str,
                          expected_plan: str | None = None, *, lock_identity: list[int],
                          readbacks: list[dict] | None = None) -> dict:
    """Preview without writes; apply only the exact signed, fresh-readback plan.

    Caller preconditions are mandatory: verified standalone source/native
    guards, exhaustive signed failed ordinary URANS ownership, a live SQL
    reference/registration fence, and the original engine lock at ``root``.
    No lock or caller assertion here replaces those parent-owned checks.

    ``status``/``state`` is planned or reclaimed. Allocated bytes are selected
    inode blocks, not a claim about filesystem-wide free space. Existing
    intents/receipts are immutable; replay requires the original exact digest
    and fresh matching readbacks, including already-completed replay.
    """
    journal = None
    try:
        _require(isinstance(root, Path), "terminal scratch root must be a Path")
        inventory._absolute(root)
        _require(root.parent.name == "jobs" and inventory.UUID.fullmatch(root.name),
                 "terminal scratch requires an exact native job directory")
        _require(type(lock_identity) is list and len(lock_identity) == 2
                 and all(type(n) is int and n >= 0 for n in lock_identity), "invalid existing engine lock identity")
        _require(expected_plan is None or type(expected_plan) is str and custody.SHA.fullmatch(expected_plan),
                 "apply requires an exact terminal scratch plan digest")
        preserved = _path(preserve_solver)
        match = custody.CASE.fullmatch(str(preserved))
        _require(match and match[1] not in {".", ".."} and len(match[1]) <= 255,
                 "invalid preserved solver")
        _require(type(proofs) is list and 1 <= len(proofs) <= 256, "invalid signed ordinary proof count")
        _require(len(_canonical(proofs)) <= _MAX_FRAME, "signed ordinary proofs exceed frame bound")
        if readbacks is not None:
            _require(type(readbacks) is list and len(readbacks) <= 256
                     and len(_canonical(readbacks)) <= _MAX_FRAME,
                     "canonical archive readbacks exceed frame bound")
            _registered(readbacks)
        directories, uploads = set(), set()
        for proof in proofs:
            _require(type(proof) is dict and "historicalRaw" not in proof
                     and proof.get("regime") == "urans" and "keepMedia" in proof,
                     "terminal scratch requires only ordinary named URANS proofs")
            directory = _path(proof["directory"])
            _require(len(directory.parts) == 4 and directory.parts[:2] == preserved.parts[:2]
                     and re.fullmatch(r"a(0|[1-9][0-9]*)", directory.parts[2]) and directory.name == "evidence"
                     and str(directory) not in directories
                     and type(proof.get("brokeredUploadId")) is str and proof["brokeredUploadId"]
                     and proof["brokeredUploadId"] not in uploads
                     and type(proof.get("generation")) is str and re.fullmatch(r"[1-9][0-9]{0,19}", proof["generation"])
                     and int(proof["generation"]) <= (1 << 64) - 1
                     and type(proof.get("manifestByteSize")) is int
                     and 0 < proof["manifestByteSize"] <= custody.MAX_MANIFEST_BYTES
                     and all(type(proof.get(k)) is str and custody.SHA.fullmatch(proof[k])
                             for k in ("manifestSha256", "catalogSha256", "receiptHmac")),
                     "invalid or ambiguous signed ordinary point identity")
            directories.add(str(directory))
            uploads.add(proof["brokeredUploadId"])
            _registered(proof)
        case = "/".join(preserved.parts[:2])
        _require(directories == {f"{case}/a{i}/evidence" for i in range(len(proofs))}
                 and preserve_solver == f"{case}/transient_a{len(proofs)}",
                 "preserved solver is not the next unreported ordinary sibling")
        with inventory._root(root) as (descriptor, path_check, ancestors):
            intent_raw, intent_row = _read_metadata(descriptor, _INTENT, _MAX_PLAN)
            done_raw, done_row = _read_metadata(descriptor, _DONE, _MAX_FRAME)
            stored = _json(intent_raw) if intent_raw is not None else None
            metadata = {}
            if stored is not None:
                _require(set(stored) == {"plan", "payload"} and intent_raw == _canonical(stored)
                         and stored["plan"] == _sha(_canonical(stored["payload"]))
                         and (expected_plan is None or expected_plan == stored["plan"]),
                         "terminal scratch intent differs from the authorized plan")
                _validate_rows(stored["payload"]["files"])
                metadata[_INTENT] = intent_row
            else:
                _require(done_raw is None and _read_metadata(descriptor, _JOURNAL, _MAX_PLAN)[0] is None,
                         "terminal scratch metadata has no owning intent")
            tree = _Tree(descriptor)
            result = _guards(tree, root, lock_identity)
            reported, declared = _reported(result, proofs, root.name)
            points = [_point(tree, root, proof, reported[proof["directory"]], declared[proof["directory"]])
                      for proof in proofs]
            solvers = {point["solver"] for point in points}
            _require(preserve_solver not in solvers
                     and solvers == {f"{case}/transient_a{i}" for i in range(len(proofs))},
                     "signed solver ownership overlaps or differs from preserved scope")
            kept = _media(tree, proofs, declared)
            ordinary_plan = _ordinary_plan(tree, root, proofs, preserve_solver, kept, solvers)
            if expected_plan is not None:
                _readbacks(proofs, points, readbacks)
            rows, timelines, prefixes = _selection(tree, points, stored["payload"]["files"] if stored else [])
            selected = {row["path"] for row in rows}
            protected = tuple(name for name, identity in tree.states.items()
                              if name and name not in selected
                              and (stat.S_ISREG(identity[5]) or name in tree.names))
            payload = {"version": 1, "purpose": _PURPOSE, "jobRoot": str(root), "ancestors": ancestors,
                       "lockIdentity": lock_identity, "preserveSolver": preserve_solver, "proofs": proofs,
                       "ordinaryPlan": ordinary_plan, "files": rows, "timelines": timelines,
                       "rankScratchPaths": prefixes, "local": _snapshot(tree),
                       "hashes": [{key: row[key] for key in ("path", "byteSize", "sha256")}
                                  for name, row in sorted(tree.hashes.items()) if name not in selected]}
            digest = stored["plan"] if stored is not None else _sha(_canonical(payload))
            tree.recheck()
            path_check()
            if stored is not None:
                _require(_canonical({k: v for k, v in payload.items() if k != "local"})
                         == _canonical({k: v for k, v in stored["payload"].items() if k != "local"}),
                         "terminal scratch sources, bytes, allocation or selection changed")
            if expected_plan is not None:
                _require(expected_plan == digest, "terminal scratch job changed after preview")
            # Inspect recovery ownership read-only as part of WHOLE-job
            # preflight. A missing/torn journal must not first create metadata
            # and then discover an unowned absence.
            journal = _Journal(descriptor, digest, rows, False, path_check)
            missing = journal.missing(tree)
            if stored is not None:
                _same_snapshot(payload["local"], stored["payload"]["local"], missing)
            paths = [row["path"] for row in rows]
            receipt = {"version": 1, "purpose": _PURPOSE, "job_id": root.name, "plan": digest,
                       "files": len(rows), "bytes": sum(row["byteSize"] for row in rows),
                       "plannedAllocatedBytes": sum(row["allocatedBytes"] for row in rows),
                       "workingPathsSha256": _sha(_canonical(paths)), "rankScratchPaths": prefixes}
            _require(len(_canonical(receipt)) <= _MAX_FRAME - 65536,
                     "terminal scratch SQL projection exceeds bounded result frame")
            if done_raw is not None:
                _require(stored is not None and done_raw == _canonical(receipt)
                         and journal.descriptor is not None
                         and journal.done == len(rows) and not journal.pending and missing == selected,
                         "terminal scratch completion or retired files changed")
                metadata[_DONE] = done_row
            _metadata_unchanged(descriptor, metadata)
            if expected_plan is None or done_raw is not None:
                tree.recheck()
                return {**receipt, "status": "planned" if expected_plan is None else "reclaimed",
                        "state": "planned" if expected_plan is None else "reclaimed",
                        "replayed": stored is not None, "remainingFiles": len(rows) - len(missing),
                        **({"workingPaths": paths} if len(paths) <= _SMALL_SELECTION else {})}
            tree.recheck()
            _readbacks(proofs, points, readbacks)
            if stored is None:
                intent_raw = _canonical({"plan": digest, "payload": payload})
                _require(len(intent_raw) <= _MAX_PLAN, "terminal scratch intent exceeds bound")
                if _publish(descriptor, _INTENT, intent_raw, path_check):
                    tree.markers_added({_INTENT})
                metadata[_INTENT] = _read_metadata(descriptor, _INTENT, _MAX_PLAN)[1]
            journal.check()
            journal_state = journal.done, journal.pending, journal.chain
            journal_identity = getattr(journal, "identity", None)
            journal.close()
            journal = _Journal(descriptor, digest, rows, True, path_check)
            if journal.created:
                tree.markers_added({_JOURNAL})
            _require((journal.done, journal.pending, journal.chain) == journal_state
                     and (journal_identity is None or journal.identity == journal_identity)
                     and journal.missing(tree) == missing,
                     "terminal scratch recovery ownership changed after preflight")
            tree.recheck()
            removed_now = 0
            while journal.done < len(rows):
                row = rows[journal.done]
                _metadata_unchanged(descriptor, metadata)
                journal.check()
                _readbacks(proofs, points, readbacks)
                if row["path"] in missing:
                    _protected_unchanged(tree, protected, path_check)
                    _require(journal.pending and tree.absent(row["path"]),
                             "interrupted terminal scratch unlink lost its owner")
                    with tree.directory(str(PurePosixPath(row["path"]).parent)) as parent:
                        os.fsync(parent)
                else:
                    def before_remove():
                        _protected_unchanged(tree, protected, path_check)
                        _metadata_unchanged(descriptor, metadata)
                        _readbacks(proofs, points, readbacks)
                        if not journal.pending:
                            journal.append(b"B")
                        # The durable write-ahead flush is an observable I/O
                        # boundary. Re-prove every protected witness AFTER it,
                        # before returning to the final leaf check and unlink.
                        _protected_unchanged(tree, protected, path_check)
                        _metadata_unchanged(descriptor, metadata)
                        _readbacks(proofs, points, readbacks)
                        journal.check()
                    tree.remove(row, before_remove, path_check)
                    removed_now += row["allocatedBytes"]
                journal.append(b"A")
            tree.recheck()
            _metadata_unchanged(descriptor, metadata)
            journal.check()
            _readbacks(proofs, points, readbacks)
            _require(all(tree.absent(row["path"]) for row in rows), "terminal rank scratch files remain")
            if _publish(descriptor, _DONE, _canonical(receipt), path_check):
                tree.markers_added({_DONE})
            tree.recheck()
            return {**receipt, "status": "reclaimed", "state": "reclaimed", "replayed": stored is not None,
                    "remainingFiles": 0, "unlinkedAllocatedBytesThisRun": removed_now,
                    **({"workingPaths": paths} if len(paths) <= _SMALL_SELECTION else {})}
    except (OSError, KeyError, ValueError, TypeError, RecursionError, OverflowError) as exc:
        raise ordinary.JobRetentionRefused("terminal rank scratch could not be proven: " + str(exc)) from exc
    finally:
        if journal is not None:
            journal.close()


def post_close_rank_scratch(root: Path, proofs: list[dict], *, ordinary_plan: str,
                            expected_plan: str | None = None,
                            readbacks: list[dict] | None = None,
                            lock_identity: list[int]) -> dict:
    """Release only old MPI fields after the ordinary plan is complete.

    The ordinary retention operation owns the completed duplicate-file markers;
    this operation only consumes their authenticated digest and never replaces
    or amends them. There is no preserved solver in this scope. The caller must
    supply the same stopped-job/SQL ownership and engine-lock witnesses as the
    terminal sibling operation.
    """
    journal = None
    try:
        _require(isinstance(root, Path), "post-close scratch root must be a Path")
        inventory._absolute(root)
        _require(root.parent.name == "jobs" and inventory.UUID.fullmatch(root.name),
                 "post-close scratch requires an exact native job directory")
        _require(type(lock_identity) is list and len(lock_identity) == 2
                 and all(type(n) is int and n >= 0 for n in lock_identity),
                 "invalid existing engine lock identity")
        _require(type(ordinary_plan) is str and custody.SHA.fullmatch(ordinary_plan),
                 "post-close scratch requires the exact ordinary plan digest")
        _require(expected_plan is None or type(expected_plan) is str and custody.SHA.fullmatch(expected_plan),
                 "apply requires an exact post-close scratch plan digest")
        _require(type(proofs) is list and 1 <= len(proofs) <= 256,
                 "invalid signed ordinary proof count")
        _require(len(_canonical(proofs)) <= _MAX_FRAME, "signed ordinary proofs exceed frame bound")
        _post_close_no_modes(proofs)
        if readbacks is not None:
            _require(type(readbacks) is list and len(readbacks) <= 256
                     and len(_canonical(readbacks)) <= _MAX_FRAME,
                     "canonical archive readbacks exceed frame bound")
            _post_close_no_modes(readbacks)
            _registered(readbacks)

        directories, uploads, cases = set(), set(), set()
        for proof in proofs:
            _require(type(proof) is dict and proof.get("regime") == "urans"
                     and "keepMedia" in proof and "historicalRaw" not in proof,
                     "post-close scratch requires only ordinary failed URANS proofs")
            directory = _path(proof["directory"])
            _require(len(directory.parts) == 4
                     and re.fullmatch(r"a(0|[1-9][0-9]*)", directory.parts[2])
                     and directory.name == "evidence"
                     and str(directory) not in directories
                     and type(proof.get("brokeredUploadId")) is str and proof["brokeredUploadId"]
                     and proof["brokeredUploadId"] not in uploads
                     and type(proof.get("generation")) is str
                     and re.fullmatch(r"[1-9][0-9]{0,19}", proof["generation"])
                     and int(proof["generation"]) <= (1 << 64) - 1
                     and type(proof.get("manifestByteSize")) is int
                     and 0 < proof["manifestByteSize"] <= custody.MAX_MANIFEST_BYTES
                     and all(type(proof.get(k)) is str and custody.SHA.fullmatch(proof[k])
                             for k in ("manifestSha256", "catalogSha256", "receiptHmac")),
                     "invalid or ambiguous post-close point identity")
            case = "/".join(directory.parts[:2])
            cases.add(case)
            directories.add(str(directory))
            uploads.add(proof["brokeredUploadId"])
            _registered(proof)
        _require(len(cases) == 1, "post-close proofs span multiple cases")
        case = cases.pop()
        _require(directories == {f"{case}/a{i}/evidence" for i in range(len(proofs))},
                 "post-close proofs do not exhaust the failed ordinary URANS family")

        with inventory._root(root) as (descriptor, path_check, ancestors):
            intent_raw, intent_row = _read_metadata(descriptor, _POST_INTENT, _MAX_PLAN)
            done_raw, done_row = _read_metadata(descriptor, _POST_DONE, _MAX_FRAME)
            stored = _json(intent_raw) if intent_raw is not None else None
            metadata = {}
            if stored is not None:
                _require(set(stored) == {"plan", "payload"} and intent_raw == _canonical(stored)
                         and type(stored["payload"]) is dict
                         and set(stored["payload"]) == {"version", "purpose", "jobRoot", "ancestors",
                                                       "lockIdentity", "proofs", "ordinaryPlan", "files",
                                                       "timelines", "rankScratchPaths", "local", "hashes"}
                         and stored["payload"]["version"] == _POST_VERSION
                         and stored["payload"]["purpose"] == _POST_PURPOSE
                         and stored["payload"]["ordinaryPlan"] == ordinary_plan
                         and stored["plan"] == _sha(_canonical(stored["payload"]))
                         and (expected_plan is None or expected_plan == stored["plan"]),
                         "post-close scratch intent differs from the authorized plan")
                _validate_rows(stored["payload"]["files"])
                metadata[_POST_INTENT] = intent_row
            else:
                _require(done_raw is None and _read_metadata(descriptor, _POST_JOURNAL, _MAX_PLAN)[0] is None,
                         "post-close scratch metadata has no owning intent")

            tree = _Tree(descriptor)
            result = _guards(tree, root, lock_identity, _POST_MARKERS)
            _post_close_no_other_retention_modes(tree)
            _post_close_no_modes(result)
            _require(result.get("state") in {"completed", "cancelled"},
                     "post-close scratch requires a completed or cancelled native job")
            reported, declared = _reported(result, proofs, root.name)
            points = [_point(tree, root, proof, reported[proof["directory"]], declared[proof["directory"]])
                      for proof in proofs]
            solvers = {point["solver"] for point in points}
            _require(solvers == {f"{case}/transient_a{i}" for i in range(len(proofs))},
                     "post-close solver ownership differs from the reported ordinary family")
            _post_close_no_unreported_solvers(tree, solvers)
            kept = _media(tree, proofs, declared)
            verified_ordinary_plan = _post_close_ordinary_plan(tree, root, proofs, kept)
            _require(verified_ordinary_plan == ordinary_plan,
                     "completed ordinary plan differs from the authorized digest")
            if expected_plan is not None:
                _readbacks(proofs, points, readbacks)
            rows, timelines, prefixes = _selection(
                tree, points, stored["payload"]["files"] if stored else [],
                older_than_all_latest=True,
                require_complete_physical=True,
            )
            selected = {row["path"] for row in rows}
            protected = tuple(name for name, identity in tree.states.items()
                              if name and name not in selected
                              and (stat.S_ISREG(identity[5]) or name in tree.names))
            payload = {"version": _POST_VERSION, "purpose": _POST_PURPOSE,
                       "jobRoot": str(root), "ancestors": ancestors,
                       "lockIdentity": lock_identity, "proofs": proofs,
                       "ordinaryPlan": ordinary_plan, "files": rows, "timelines": timelines,
                       "rankScratchPaths": prefixes, "local": _snapshot(tree, _POST_MARKERS),
                       "hashes": [{key: row[key] for key in ("path", "byteSize", "sha256")}
                                  for name, row in sorted(tree.hashes.items()) if name not in selected]}
            digest = stored["plan"] if stored is not None else _sha(_canonical(payload))
            tree.recheck()
            path_check()
            if stored is not None:
                _require(_canonical({k: v for k, v in payload.items() if k != "local"})
                         == _canonical({k: v for k, v in stored["payload"].items() if k != "local"}),
                         "post-close scratch sources, bytes, allocation or selection changed")
            if expected_plan is not None:
                _require(expected_plan == digest, "post-close scratch job changed after preview")
            journal = _Journal(descriptor, digest, rows, False, path_check,
                               journal_name=_POST_JOURNAL, journal_tag=_POST_JOURNAL_TAG)
            missing = journal.missing(tree)
            if stored is not None:
                _same_snapshot(payload["local"], stored["payload"]["local"], missing)
            paths = [row["path"] for row in rows]
            receipt = {"version": _POST_VERSION, "purpose": _POST_PURPOSE, "job_id": root.name,
                       "plan": digest, "ordinaryPlanSha256": ordinary_plan,
                       "files": len(rows), "bytes": sum(row["byteSize"] for row in rows),
                       "plannedAllocatedBytes": sum(row["allocatedBytes"] for row in rows),
                       "workingPathsSha256": _sha(_canonical(paths)), "rankScratchPaths": prefixes}
            _require(len(_canonical(receipt)) <= _MAX_FRAME - 65536,
                     "post-close scratch SQL projection exceeds bounded result frame")
            if done_raw is not None:
                _require(stored is not None and done_raw == _canonical(receipt)
                         and journal.descriptor is not None and journal.done == len(rows)
                         and not journal.pending and missing == selected,
                         "post-close scratch completion or retired files changed")
                metadata[_POST_DONE] = done_row
            _metadata_unchanged(descriptor, metadata)
            if expected_plan is None or done_raw is not None:
                tree.recheck()
                return {**receipt, "status": "planned" if expected_plan is None else "reclaimed",
                        "state": "planned" if expected_plan is None else "reclaimed",
                        "replayed": stored is not None, "remainingFiles": len(rows) - len(missing),
                        **({"workingPaths": paths} if len(paths) <= _SMALL_SELECTION else {})}
            tree.recheck()
            _readbacks(proofs, points, readbacks)
            if stored is None:
                intent_raw = _canonical({"plan": digest, "payload": payload})
                _require(len(intent_raw) <= _MAX_PLAN, "post-close scratch intent exceeds bound")
                if _publish(descriptor, _POST_INTENT, intent_raw, path_check, _POST_MARKERS):
                    tree.markers_added({_POST_INTENT}, _POST_MARKERS)
                metadata[_POST_INTENT] = _read_metadata(descriptor, _POST_INTENT, _MAX_PLAN)[1]
            journal.check()
            journal_state = journal.done, journal.pending, journal.chain
            journal_identity = getattr(journal, "identity", None)
            journal.close()
            journal = _Journal(descriptor, digest, rows, True, path_check,
                               journal_name=_POST_JOURNAL, journal_tag=_POST_JOURNAL_TAG)
            if journal.created:
                tree.markers_added({_POST_JOURNAL}, _POST_MARKERS)
            _require((journal.done, journal.pending, journal.chain) == journal_state
                     and (journal_identity is None or journal.identity == journal_identity)
                     and journal.missing(tree) == missing,
                     "post-close scratch recovery ownership changed after preflight")
            tree.recheck()
            removed_now = 0
            while journal.done < len(rows):
                row = rows[journal.done]
                _metadata_unchanged(descriptor, metadata)
                journal.check()
                _readbacks(proofs, points, readbacks)
                if row["path"] in missing:
                    _protected_unchanged(tree, protected, path_check)
                    _require(journal.pending and tree.absent(row["path"]),
                             "interrupted post-close scratch unlink lost its owner")
                    with tree.directory(str(PurePosixPath(row["path"]).parent)) as parent:
                        os.fsync(parent)
                else:
                    def before_remove():
                        _protected_unchanged(tree, protected, path_check)
                        _metadata_unchanged(descriptor, metadata)
                        _readbacks(proofs, points, readbacks)
                        if not journal.pending:
                            journal.append(b"B")
                        _protected_unchanged(tree, protected, path_check)
                        _metadata_unchanged(descriptor, metadata)
                        _readbacks(proofs, points, readbacks)
                        journal.check()
                    tree.remove(row, before_remove, path_check)
                    removed_now += row["allocatedBytes"]
                journal.append(b"A")
            tree.recheck()
            _metadata_unchanged(descriptor, metadata)
            journal.check()
            _readbacks(proofs, points, readbacks)
            _require(all(tree.absent(row["path"]) for row in rows),
                     "post-close rank scratch files remain")
            if _publish(descriptor, _POST_DONE, _canonical(receipt), path_check, _POST_MARKERS):
                tree.markers_added({_POST_DONE}, _POST_MARKERS)
            tree.recheck()
            return {**receipt, "status": "reclaimed", "state": "reclaimed",
                    "replayed": stored is not None, "remainingFiles": 0,
                    "unlinkedAllocatedBytesThisRun": removed_now,
                    **({"workingPaths": paths} if len(paths) <= _SMALL_SELECTION else {})}
    except (OSError, KeyError, ValueError, TypeError, RecursionError, OverflowError) as exc:
        raise ordinary.JobRetentionRefused("post-close rank scratch could not be proven: " + str(exc)) from exc
    finally:
        if journal is not None:
            journal.close()
