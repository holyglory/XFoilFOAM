"""Private sweeper peer for the shared results volume. It has no network or database client."""
from __future__ import annotations

import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import stat
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone

import google_crc32c

from .closed_progressive_retention import reclaim_closed_progressive_files
from .evidence_store import (
    MAX_EVIDENCE_MANIFEST_BYTES, RemoteEvidencePointer, _safe_extraction_capacity,
    extract_verified_evidence_archive, manifest_bundle_member_set_sha256,
)
from .retention import JobRetentionRefused, strip_job_dir


def require(condition, reason):
    if not condition:
        raise JobRetentionRefused(reason)


def regular_json(path, limit):
    require(path.resolve(strict=True) == path, "redirected metadata path")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as source:
        st = os.fstat(source.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_size <= limit, "unsafe or oversized metadata")
        raw = source.read(limit + 1)
    current = path.lstat()
    require(len(raw) == st.st_size and os.path.samestat(st,current) and st.st_ctime_ns == current.st_ctime_ns, "metadata changed during read")
    return raw, json.loads(raw)


def inode(path):
    st = path.lstat()
    return [str(st.st_dev), str(st.st_ino)]


@contextmanager
def named_owner(root, expected, exclusive, allow_create=False):
    require(root.resolve(strict=True) == root and root.is_dir(), "job root changed")
    path = root / ".execute.lock"
    flags = os.O_RDWR | os.O_CREAT if allow_create else os.O_RDONLY
    fd = os.open(path, flags | os.O_NOFOLLOW, 0o600)
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and os.path.samestat(st, path.lstat()), "unsafe worker lock")
        if exclusive:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        scope = {"jobs": inode(root.parent), "job": inode(root), "lock": inode(path)}
        require(expected is None or expected == scope, "shared-volume owner changed")
        yield scope
    finally:
        os.close(fd)


def manifest_path(root, proof):
    name = proof["directory"]
    require(isinstance(name, str) and all(c not in ("", ".", "..") for c in name.split("/")) and "\\" not in name,
            "invalid manifest directory")
    rel = PurePosixPath(name)
    require(not rel.is_absolute() and rel.parts[0] == "cases" and rel.name == "evidence", "manifest escapes job")
    return root / rel / "evidence_manifest.json"


def manifest_identity(root, proof):
    raw, manifest = regular_json(manifest_path(root, proof), MAX_EVIDENCE_MANIFEST_BYTES)
    require(len(raw) == proof["manifestByteSize"] and hashlib.sha256(raw).hexdigest() == proof["manifestSha256"],
            "manifest differs from signed custody")
    return raw, manifest


def restore_archive(root, packet, stream):
    ident = packet["archive"]
    proof = packet["manifest"]
    require(ident["generation"] == proof["generation"] and re.fullmatch(r"[1-9][0-9]{0,19}", ident["generation"]) and
            ident["manifestSha256"] == proof["manifestSha256"] and ident["manifestByteSize"] == proof["manifestByteSize"],
            "signed archive identity differs")
    raw, manifest = manifest_identity(root, proof)
    count, set_sha = manifest_bundle_member_set_sha256(raw)
    require(count == 1 + ident["bundledFileCount"], "bundled member count differs")
    pointer = RemoteEvidencePointer.from_dict({
        "schemaVersion": 1, "format": "tar+zstd", "bucket": ident["bucket"], "objectKey": ident["objectKey"],
        "generation": ident["generation"], "storedSize": ident["storedByteSize"], "storedSha256": ident["storedSha256"],
        "tarSize": ident["tarByteSize"], "tarSha256": ident["tarSha256"], "crc32c": ident["crc32c"],
        "zstdLevel": ident["zstdLevel"], "createdAt": datetime.now(timezone.utc).isoformat(),
    })
    excluded = set(manifest.get("bundleExcludes", []))
    members = [entry for entry in manifest["files"] if entry["path"].split("/", 1)[0] not in excluded]
    sample = min(members, key=lambda m: (m["byteSize"], m["path"]), default=None)
    sample_name = sample["path"] if sample else "evidence_manifest.json"
    sample_size = sample["byteSize"] if sample else len(raw)
    sample_sha = sample["sha256"] if sample else proof["manifestSha256"]
    # Use an anonymous file for the compressed stream. SIGTERM or a container restart closes it.
    with tempfile.TemporaryFile() as archive:
        scratch = Path(tempfile.gettempdir())
        require(pointer.stored_size + sample_size + len(raw) <= _safe_extraction_capacity(scratch / "closed-retention"),
                "insufficient safe restore space")
        size = 0
        digest = hashlib.sha256()
        checksum = google_crc32c.Checksum()
        while chunk := stream.read(1024 * 1024):
            size += len(chunk)
            require(size <= pointer.stored_size, "registered download exceeds signed size")
            digest.update(chunk)
            checksum.update(chunk)
            archive.write(chunk)
        require(size == pointer.stored_size and digest.hexdigest() == pointer.stored_sha256 and
                base64.b64encode(checksum.digest()).decode() == pointer.crc32c, "registered download SHA, CRC or size differs")
        archive.flush()
        with tempfile.TemporaryDirectory(prefix="closed-retention-restore-") as td:
            restored = Path(td) / "members"
            extract_verified_evidence_archive(Path("/proc/self/fd") / str(archive.fileno()), restored,
                compression="zstd", include_prefixes=[sample_name], pointer=pointer, expected_manifest=raw,
                verify_stored_pointer=False)
            file = restored / sample_name
            with file.open("rb") as source:
                require(file.stat().st_size == sample_size and hashlib.file_digest(source, "sha256").hexdigest() == sample_sha,
                        "restored sample differs from the original manifest")
    return {"manifestSha256": proof["manifestSha256"], "memberSetSha256": set_sha, "memberCount": count,
            "sample": {"path": sample_name, "byteSize": sample_size, "sha256": sample_sha}}


def plan_or_apply(root, packet):
    expected = packet.get("plan")
    proofs = packet["manifests"]
    require(isinstance(proofs, list) and 1 <= len(proofs) <= 256 and
            all(not p.get("historicalRaw") for p in proofs), "invalid automatic source inventory")
    require(expected is None or bool(packet.get("owner")), "automatic removal requires its preview owner")
    # For removal the existing canonical function takes the exclusive worker lock itself.
    with named_owner(root, packet.get("owner"), expected is None) as scope:
        if expected is not None:
            reads = packet["readbacks"]
            by_upload = {r["brokeredUploadId"]: r for r in reads}
            require(len(by_upload) == len(proofs) == len(reads), "incomplete automatic member verification")
            for p in proofs:
                raw, _ = manifest_identity(root, p)
                count, sha = manifest_bundle_member_set_sha256(raw)
                restored = by_upload[p["brokeredUploadId"]]["restored"]
                require((restored["manifestSha256"], restored["memberSetSha256"], restored["memberCount"]) ==
                        (p["manifestSha256"], sha, count), "fresh verified member set changed")
        result = reclaim_closed_progressive_files(root, proofs, expected, packet.get("readbacks"),
            lock_identity=list(map(int, scope["lock"])), include_working_paths=True)
        require(root.resolve(strict=True) == root and inode(root) == scope["job"] and inode(root / ".execute.lock") == scope["lock"],
                "worker filesystem owner changed during retention")
        return {**result, "nativeOwner": scope}


def discard_progressive_root(root, packet):
    """Delete only a terminal remote-progressive root after its DB receipt exists.

    The progressive reclaim operation already removed every scientific file and
    verified the cloud custody. This second operation removes the remaining
    report/status/ledger files and empty directories under the same worker lock.
    It is intentionally separate so a database rollback can leave the root for
    a later retry instead of losing the only local receipt before the first DB
    commit.
    """
    expected = packet.get("plan")
    owner = packet.get("owner")
    require(isinstance(expected, str) and re.fullmatch(r"[a-f0-9]{64}", expected),
            "invalid completed progressive plan")
    require(isinstance(owner, dict), "progressive root removal has no owner proof")
    done_name = "closed_progressive_duplicate_files.complete.json"
    intent_name = "closed_progressive_duplicate_files.intent.json"
    allowed_root_files = {
        "request.json", "status.json", "runtime.json", ".execute.lock",
        ".publication.lock", ".execution-owner.json", "cancelled",
        ".execution-not-started.json", "result.json",
        "closed_progressive_duplicate_files.complete.json",
        "closed_progressive_duplicate_files.intent.json",
    }
    allowed_evidence_files = {
        "evidence_manifest.json", "brokered_hub_binding.database.json",
        "brokered_local_reclaim.intent.json", "brokered_local_reclaim.json",
    }
    with named_owner(root, owner, True) as scope:
        _raw_request, request = regular_json(root / "request.json", 8 * 1024**2)
        require(request.get("execution_id") == root.name,
                "progressive root request belongs to a different job")
        _raw_status, status = regular_json(root / "status.json", 2 * 1024**2)
        require(status.get("job_id") == root.name and
                status.get("state") in {"completed", "failed", "cancelled"} and
                status.get("phase") in {"completed", "failed", "cancelled"} and
                status.get("active_pids", []) == [] and
                status.get("active_solver") is None and
                status.get("cpu_tokens_held", 0) == 0,
                "progressive root still reports active solver work")
        done = root / done_name
        _raw_done, receipt = regular_json(done, 65536)
        require(receipt.get("job_id") == root.name and receipt.get("plan") == expected and
                receipt.get("state") in (None, "reclaimed", "complete") and
                isinstance(receipt.get("files"), int) and receipt["files"] >= 0 and
                isinstance(receipt.get("bytes"), int) and receipt["bytes"] >= 0,
                "completed progressive receipt differs from the committed plan")
        intent = root / intent_name
        require(intent.is_file(), "completed progressive intent is missing")
        _raw_intent, planned = regular_json(intent, 32 * 1024**2)
        require(planned.get("job_id") == root.name and planned.get("plan") == expected,
                "progressive intent differs from the committed plan")

        files = []
        directories = []
        for parent, dirs, names in os.walk(root, topdown=True, followlinks=False):
            folder = Path(parent)
            relative = folder.relative_to(root)
            for name in list(dirs):
                path = folder / name
                st = path.lstat()
                require(stat.S_ISDIR(st.st_mode) and not path.is_symlink(),
                        "progressive root contains a linked or special directory")
                directories.append(path)
            for name in names:
                path = folder / name
                st = path.lstat()
                require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and path.resolve() == path,
                        "progressive root contains an unsafe file")
                if relative == Path("."):
                    require(name in allowed_root_files, "unaccounted terminal root file remains")
                    if name in {".execute.lock", ".publication.lock"}:
                        require(st.st_size == 0, "terminal root lock contains data")
                else:
                    parts = relative.parts
                    require(len(parts) >= 1 and parts[0] == "cases" and
                            name in allowed_evidence_files and "evidence" in parts,
                            "unaccounted progressive case file remains")
                files.append(path)

        require(done in files and intent in files, "progressive completion ledger is incomplete")
        before = {path: path.lstat() for path in files}
        for path, st in before.items():
            current = path.lstat()
            require(os.path.samestat(st, current) and st.st_ctime_ns == current.st_ctime_ns,
                    "progressive root changed before removal")
        for path in sorted(files, key=lambda p: p.name == ".execute.lock"):
            path.unlink()
        for path in sorted(directories, key=lambda p: len(p.parts), reverse=True):
            path.rmdir()
        root.rmdir()
        return {"state": "removed", "files": len(files),
                "allocatedBytes": sum(st.st_blocks * 512 for st in before.values())}


def direct_request(root):
    _, request = regular_json(root / "request.json", 2 * 1024 * 1024)
    require(isinstance(request, dict) and request.get("execution_id") is None and
            not any(k in request for k in ("remoteProgressiveExecution", "progressiveExecution", "executionContract")),
            "native request has a stable progressive execution owner")
    # Presence of these ledgers establishes progressive/forensic provenance even
    # if an old or incomplete request does not contain the execution marker.
    require(not any(p.name.startswith(("closed_progressive_", "historical_raw_")) for p in root.iterdir()),
            "native job has closed progressive custody records")
    cases = root / "cases"
    if cases.exists():
        require(cases.resolve(strict=True) == cases and cases.is_dir(), "unsafe case directory")
        require("execution_id" in request, "scientific files have no positive direct-request provenance")
        def walk_error(error):
            raise error
        for parent, dirs, names in os.walk(cases, followlinks=False, onerror=walk_error):
            folder = Path(parent)
            if any("quarantine" in n.lower() or "forensic" in n.lower() or "cache" in n.lower()
                   for n in (*dirs,*names)):
                raise JobRetentionRefused("unknown cache or forensic source remains")
            for name in dirs:
                link = folder / name
                if not link.is_symlink():
                    continue
                destination = link.resolve(strict=True)
                mesh = name == "polyMesh" and folder.name == "constant" and destination.is_relative_to(root / "meshes")
                processor_uniform = (name == "uniform" and re.fullmatch(r"processor[0-9]+", folder.parent.name) and
                    os.readlink(link) == f"../../{folder.name}/uniform" and destination == folder.parent.parent / folder.name / "uniform")
                require(destination.is_dir() and (mesh or processor_uniform), "unknown linked case directory")
            require(not any((folder / name).is_symlink() for name in names), "unknown linked case file")
            if folder.name == "evidence" or "evidence_manifest.json" in names:
                require("historical_raw_custody.database.json" not in names, "historical gateway owns this evidence")
                binding = folder / "brokered_hub_binding.database.json"
                if binding.exists():
                    _, ack = regular_json(binding, 65536)
                    require(ack.get("state") != "hub_progressive_custody" and
                            ack.get("authorization",{}).get("receipt",{}).get("kind") != "hub-progressive-evidence-custody",
                            "native point has a registered progressive owner")
    return request


def disposable(root, cutoff):
    # Only exact metadata files of a genuinely empty terminal directory are disposable.
    # Never recursively delete a directory on this normal path.
    previous_mtime = root.stat().st_mtime
    if cutoff is not None:
        require(previous_mtime <= cutoff, "orphan was recently written")
    if not any(root.iterdir()):
        root.rmdir()  # Atomic and refuses if any new file appeared.
        return {"state":"removed","files":0,"allocatedBytes":0}
    allowed = {"request.json","status.json",".execute.lock",".publication.lock","cancelled",".execution-not-started.json"}
    require(all(p.name in allowed for p in root.iterdir()), "directory contains local scientific files or unowned state")
    direct_request(root)
    with named_owner(root, None, True, allow_create=True):
        request = direct_request(root)
        if cutoff is not None and request:
            _, never_started = regular_json(root / ".execution-not-started.json", 4096)
            require(never_started == {"version":1,"job_id":root.name}, "unregistered request has no exact never-started marker")
        _, status = regular_json(root / "status.json", 1024 * 1024)
        require(status.get("job_id") == root.name and status.get("state") in {"failed","cancelled","completed"}
                and status.get("completed_cases", 0) == 0, "job has a live execution or completed scientific cases")
        require(not any(status.get(k) for k in ("forces", "polars", "results", "evidence_artifacts", "frame_track",
                        "force_history", "steady_history", "solver_budget_progress")), "status contains solver evidence")
        # A nonempty lockfile or unfamiliar status field can itself contain local-only diagnostics.
        safe_status = {"job_id","state","phase","total_cases","completed_cases","message","task_id","queued_at","started_at",
                       "updated_at","phase_started_at","last_progress_at","active_solver","active_case_slug","active_aoa_deg",
                       "active_pids","cpu_tokens_waiting","cpu_tokens_held","scheduling","requested_engine","engine",
                       "execution_pool","requested_execution_pool","solver_budget_progress","solver_budget_error",
                       "mesh_recovery_version","failure_disposition","continuation_failure_kind"}
        require(not (set(status)-safe_status) and not any(status.get(k) for k in
                ("active_pids","cpu_tokens_held","failure_disposition","continuation_failure_kind","solver_budget_error")),
                "unknown status evidence or active physical work remains")
        files = {}
        for path in root.iterdir():
            st = path.lstat()
            require(path.name in allowed and stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and path.resolve() == path,
                    "directory contains local results, scientific files, or unowned state")
            if path.name in {".execute.lock", ".publication.lock"}:
                require(st.st_size == 0, "nonempty lock metadata may contain evidence")
            if path.name == "cancelled":
                require(st.st_size <= 1024, "unexpected cancellation record")
            files[path] = st
        require(all(os.path.samestat(st,path.lstat()) and st.st_ctime_ns==path.lstat().st_ctime_ns for path,st in files.items()),
                "disposable file set changed")
        require(set(root.iterdir()) == set(files), "disposable directory contents changed")
        # Keep the locked inode until all other identified metadata is gone.
        for path in sorted(files, key=lambda p: p.name == ".execute.lock"):
            current = path.lstat()
            require(os.path.samestat(current, files[path]) and current.st_ctime_ns == files[path].st_ctime_ns,
                    "disposable metadata changed before removal")
            path.unlink()
        root.rmdir()
        return {"state":"removed","files":len(files),"allocatedBytes":sum(st.st_blocks * 512 for st in files.values())}


def main():
    def interrupted(_signum, _frame):
        raise SystemExit(143)
    signal.signal(signal.SIGTERM, interrupted)  # unwind scratch-file contexts on a normal service stop
    stream = sys.stdin.buffer
    try:
        line = stream.readline(8 * 1024**2 + 1)
        require(line.endswith(b"\n") and len(line) <= 8 * 1024**2, "invalid retention packet")
        packet = json.loads(line)
        jobs = Path(sys.argv[1]) / "jobs"
        require(jobs.is_absolute() and jobs.resolve(strict=True) == jobs and jobs.is_dir(), "results volume is unavailable")
        job = packet["job"]
        require(isinstance(job, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,159}", job), "invalid job path")
        root = jobs / job
        if not root.exists() and not root.is_symlink():
            print(json.dumps({"absent":True}));return
        require(root.resolve(strict=True) == root and root.is_dir(), "unsafe native job directory")
        action = packet["action"]
        if action == "restore":
            with named_owner(root, packet["owner"], False):
                result = restore_archive(root, packet, stream)
        elif action == "legacy-rans-inventory":
            from .legacy_closed_rans import inventory
            from .worker_retirement import _lock
            with named_owner(root, packet.get("owner"), True) as scope, _lock(root / ".publication.lock"):
                result = {**inventory(root, packet["manifests"]), "nativeOwner": scope}
        elif action == "progressive":
            result = plan_or_apply(root, packet)
        elif action == "progressive-discard":
            result = discard_progressive_root(root, packet)
        elif action == "discard":
            result = disposable(root, packet.get("cutoff"))
        elif action == "legacy":
            require(type(packet.get("keepCaseState")) is bool, "invalid legacy strip mode")
            # The caller's DB ownership check and the native request check are
            # independent. The native check and existing strip share the worker lock.
            with named_owner(root, None, False) as scope:
                def still_direct(directory):
                    require(inode(directory) == scope["job"] and inode(directory / ".execute.lock") == scope["lock"],
                            "legacy source or worker lock changed")
                    direct_request(directory)
                result = strip_job_dir(root, packet["keepCaseState"], source_guard=still_direct).to_dict()
        else:
            raise JobRetentionRefused("unknown normal retention action")
        print(json.dumps({"result":result}, separators=(",",":")))
    except (OSError, KeyError, ValueError, TypeError, RuntimeError) as exc:
        # No SQL, tokens, upstream body or credentials go through this peer.
        print(json.dumps({"refused":str(exc)[:350]}))


if __name__ == "__main__":
    main()
