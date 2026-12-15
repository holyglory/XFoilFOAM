#!/usr/bin/env python3
"""Stage one operator-verified closed HZ transient case, without changing its job.

The caller pins the registered DB receipt and native --preview, rechecks both
before/after this call, and holds the shared deployment lock. This entry point
does not establish registration or scientific eligibility. Run the reviewed
HEAD source with python -B; there is no installed-helper or config fallback.
"""
from __future__ import annotations

import sys

# Native imports must not write bytecode into the installed solver tree.
sys.dont_write_bytecode = True

import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat

import hz_processor_times as processor


JOBS_ROOT = Path("/data/airfoilfoam/jobs")
STAGING_ROOT = Path("/var/tmp/xfoilfoam-closed-hz-processor-stage")
INTENT = "closed_progressive_duplicate_files.intent.json"
COMPLETE = "closed_progressive_duplicate_files.complete.json"
MARKERS = {INTENT: 32 * 1024**2, COMPLETE: 65536,
           "status.json": 1024**2, "request.json": 2 * 1024**2}
TERMINAL = {"completed", "failed", "cancelled"}
NONCE = re.compile(r"[0-9a-f]{32}")
UNFINISHED = re.compile(r"(?:^|[._-])(?:active|partial|stale)(?:[._-]|$)|\.(?:tmp|part)$")
MESSAGES = {
    "arguments": "supply one exact source, four marker hashes and a fresh 32-hex nonce",
    "source": "check the fixed job path and unchanged plain directory identities",
    "locks": "check both existing job locks; retry only after their owner has finished",
    "markers": "re-prove the unchanged terminal job and pin its exact marker bytes",
    "closed-plan": "recheck the completed ordinary plan and its exact transient case",
    "staging": "use an existing owned 0700 staging root and a new unused nonce",
    "copy-verify": "check the native partition, latest-time witnesses and disk headroom",
    "interrupted": "retain partial staging and re-prove the source before using a new nonce",
}


class StageRefused(ValueError):
    def __init__(self, category):
        self.category = category
        super().__init__(f"Processor staging refused [{category}]: {MESSAGES[category]}.")


def _require(ok, category):
    if not ok:
        raise StageRefused(category)


def _directory_key(info):
    return info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid


def _pin_directory(stack, path, checks):
    """Keep every ancestor open; recheck names against those exact directories."""
    _require(path.is_absolute() and ".." not in path.parts, "source")
    parent = os.open("/", processor._DIR_FLAGS)
    stack.callback(os.close, parent)
    for index, name in enumerate(path.parts[1:], 1):
        flags = processor._DIR_FLAGS | (os.O_NOATIME if index == len(path.parts) - 1 else 0)
        child = os.open(name, flags, dir_fd=parent)
        stack.callback(os.close, child)
        info = os.fstat(child)
        checks.append((parent, name, child, _directory_key(info)))
        parent = child
    return parent


def _directories_unchanged(checks):
    for parent, name, descriptor, identity in checks:
        _require(_directory_key(os.fstat(descriptor)) == identity
                 == _directory_key(os.stat(name, dir_fd=parent, follow_symlinks=False)), "source")


def _read(root_fd, name, limit):
    with processor._open_under(root_fd, name) as descriptor:
        info = processor._regular(descriptor)
        _require(info.st_dev == os.fstat(root_fd).st_dev and 0 < info.st_size <= limit, "markers")
        chunks, size = [], 0
        while chunk := os.read(descriptor, min(processor.CHUNK, limit + 1 - size)):
            chunks.append(chunk)
            size += len(chunk)
            _require(size <= limit, "markers")
        identity = processor._identity(info)
        _require(size == info.st_size and processor._identity(os.fstat(descriptor)) == identity,
                 "markers")
    _require(processor._file_identity(root_fd, name) == identity, "markers")
    return b"".join(chunks), identity


def _json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            _require(key not in result, "markers")
            result[key] = value
        return result

    def constant(_):
        raise StageRefused("markers")

    result = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant)
    _require(type(result) is dict, "markers")
    return result


def _snapshot(root_fd, source, expected):
    records, snapshot = {}, {}
    limits = {**MARKERS, "runtime.json": 1024**2}
    try:
        os.stat("result.json", dir_fd=root_fd, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        limits["result.json"] = 128 * 1024**2
    for name, limit in limits.items():
        raw, identity = _read(root_fd, name, limit)
        digest = hashlib.sha256(raw).hexdigest()
        _require(name not in expected or digest == expected[name], "markers")
        records[name], snapshot[name] = _json(raw), (identity, digest)
    status, runtime = records["status.json"], records["runtime.json"]
    state = status.get("state")
    _require(records["request.json"].get("execution_id") == source["engineJobId"]
             and status.get("job_id") == runtime.get("job_id") == source["engineJobId"]
             and state in TERMINAL and status.get("phase") == runtime.get("phase") == state
             and type(runtime.get("process_count")) is int and runtime["process_count"] == 0
             and runtime.get("processes", []) == [] and status.get("active_pids", []) == [], "markers")
    # CPU token counts, cancellation files and continuation metadata can be
    # historical. They do not prove an active writer; the caller checks custody.
    for record in (status, runtime, records.get("result.json", {})):
        _require(not any(record.get(key) for key in ("active", "partial", "stale", "is_partial")), "markers")
    if "result.json" in records:
        result = records["result.json"]
        _require(result.get("job_id") == source["engineJobId"] and result.get("state") == state, "markers")
    return records, snapshot


def _closed_plan(records, source):
    intent, complete = records[INTENT], records[COMPLETE]
    _require(set(intent) == {"job_id", "plan", "files", "allocationBaseline"}
             and set(complete) == {"job_id", "plan", "files", "bytes"}
             and intent["job_id"] == complete["job_id"] == source["engineJobId"]
             and intent["plan"] == complete["plan"] == source["planSha256"]
             and type(intent["files"]) is list and intent["files"]
             and type(complete["files"]) is int and complete["files"] == len(intent["files"])
             and type(complete["bytes"]) is int and complete["bytes"] >= 0, "closed-plan")
    total, previous, owns_case = 0, "", False
    for row in intent["files"]:
        _require(type(row) is list and len(row) == 3, "closed-plan")
        name, digest, size = row
        _require(type(name) is str and previous < name and "\\" not in name
                 and all(part not in {"", ".", ".."} for part in name.split("/"))
                 and not any(ord(c) < 32 or ord(c) == 127 for c in name)
                 and name.startswith("cases/") and len(name.split("/")) >= 4
                 and not any(part.startswith("processor") for part in name.split("/"))
                 and type(digest) is str and processor.SHA.fullmatch(digest)
                 and type(size) is int and size >= 0, "closed-plan")
        previous, total = name, total + size
        owns_case |= name.startswith(source["casePath"] + "/")
    _require(owns_case and total == complete["bytes"], "closed-plan")


def _no_unfinished_markers(root_fd, case):
    # Case slugs are opaque. Do not interpret sibling names under cases/ as
    # writer markers merely because a legitimate slug contains "partial".
    for relative in ("", str(Path(case).parent), case):
        with processor._open_under(root_fd, relative, directory=True) as descriptor:
            count = 0
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    count += 1
                    _require(count <= 100_000 and not UNFINISHED.search(entry.name), "markers")


def stage(source: dict, staging: Path, expected_markers: dict) -> dict:
    """Copy/verify only; expected_markers maps the four MARKERS names to SHA-256.

    Staging is exactly STAGING_ROOT/<32 lowercase hex nonce>, never reused.
    Failure retains all source and any partial staging. The returned scope is
    hashed over canonical UTF-8 JSON (sorted, compact, trailing LF) for the hub.
    The external receipt/preview checks remain the caller's responsibility.
    """
    category = "arguments"
    try:
        provenance = processor._source(source)
        _require(type(expected_markers) is dict and expected_markers.keys() == MARKERS.keys()
                 and all(type(value) is str and processor.SHA.fullmatch(value)
                         for value in expected_markers.values()), category)
        expected = dict(expected_markers)
        staging = Path(staging)
        _require(staging.parent == STAGING_ROOT and NONCE.fullmatch(staging.name), category)
        job = JOBS_ROOT / provenance["engineJobId"]
        with ExitStack() as stack:
            checks = []
            category = "source"
            root_fd = _pin_directory(stack, job, checks)
            root_identity = processor._identity(os.fstat(root_fd))
            category = "locks"
            locks = []
            # run_polar holds execution before JobStore's publication lock.
            # Nonblocking acquisition never waits with only one lock held.
            for name in (".execute.lock", ".publication.lock"):
                descriptor = stack.enter_context(processor._open_under(root_fd, name))
                info = processor._regular(descriptor)
                _require(info.st_dev == os.fstat(root_fd).st_dev, "locks")
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locks.append((name, descriptor, processor._identity(info)))

            def unchanged():
                _directories_unchanged(checks)
                _require(processor._identity(os.fstat(root_fd)) == root_identity
                         and processor._source(source) == provenance and expected_markers == expected, "source")
                for name, descriptor, identity in locks:
                    _require(processor._identity(os.fstat(descriptor)) == identity
                             == processor._file_identity(root_fd, name), "locks")

            unchanged()
            category = "markers"
            records, before = _snapshot(root_fd, provenance, expected)
            _no_unfinished_markers(root_fd, provenance["casePath"])
            category = "closed-plan"
            _closed_plan(records, provenance)
            category = "staging"
            staging_fd = _pin_directory(stack, STAGING_ROOT, checks)
            info = os.fstat(staging_fd)
            _require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700, category)
            unchanged()
            os.mkdir(staging.name, mode=0o700, dir_fd=staging_fd)
            nonce_fd = _pin_directory(stack, staging, checks)
            info = os.fstat(nonce_fd)
            _require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700, category)
            unchanged()
            category = "copy-verify"
            prepared = processor.prepare(job, provenance, staging)
            category = "markers"
            after_records, after = _snapshot(root_fd, provenance, expected)
            _require(after == before, category)
            _no_unfinished_markers(root_fd, provenance["casePath"])
            _closed_plan(after_records, provenance)
            unchanged()
            os.fsync(staging_fd)
            scope = {"schemaVersion": 1, "purpose": processor.PURPOSE, "source": provenance,
                     "latestTime": prepared["latestTime"], "rankCount": prepared["rankCount"],
                     "archive": {key: prepared["archive"][key] for key in
                                 ("sha256", "byteSize", "tarSha256", "tarByteSize")},
                     "manifest": {key: prepared["manifest"][key] for key in
                                  ("sha256", "byteSize", "closedMemberCount", "closedMemberSetSha256")}}
            raw = processor._canonical(scope)
            return {"scope": scope, "scopeSha256": hashlib.sha256(raw).hexdigest(),
                    "scopeByteSize": len(raw), "staging": str(staging), **prepared,
                    "authorizesCleanup": False, "authorizesRegistration": False}
    except StageRefused:
        raise
    except Exception:
        raise StageRefused(category) from None


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's default includes untrusted argument values.
        raise StageRefused("arguments")


def main(argv=None):
    parser = _Parser(description=__doc__, allow_abbrev=False)
    fields = {"instanceId": "instance-id", "solverId": "solver-id", "engineJobId": "engine-job-id",
              "planSha256": "plan-sha256", "readbackSha256": "readback-sha256",
              "scientificSha256": "scientific-sha256", "casePath": "case-path"}
    for option in (*fields.values(), "nonce", "intent-sha256", "complete-sha256", "status-sha256", "request-sha256"):
        parser.add_argument("--" + option, required=True)
    try:
        args = vars(parser.parse_args(argv))
        source = {key: args[value.replace("-", "_")] for key, value in fields.items()}
        markers = {INTENT: args["intent_sha256"], COMPLETE: args["complete_sha256"],
                   "status.json": args["status_sha256"], "request.json": args["request_sha256"]}
        _require(NONCE.fullmatch(args["nonce"]), "arguments")
        result = stage(source, STAGING_ROOT / args["nonce"], markers)
    except StageRefused as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(str(StageRefused("interrupted")), file=sys.stderr)
        return 1
    print(processor._canonical(result).decode("utf-8"), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
