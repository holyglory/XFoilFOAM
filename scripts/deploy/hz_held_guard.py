"""Locked worker boundary for one acknowledged held-HZ duplicate release.

No CLI, credentials, database or cloud client. The caller must implement real
frozen-intent/restore acknowledgement in authorize(summary), and both original
and independent restored reader routes in probe(phase, witness). Only literal
True authorizes either check. Callbacks run synchronously under both native
locks. A marker is a reader binding, never evidence of scientific acceptance.

The immutable helper's plan pins the job directory's metadata. Creating the
marker necessarily changes that metadata: retain the original digest in the
marker, and delegate an otherwise byte-identical plan with just that known
directory identity updated. Never reconstruct or resume a partial unlink set.
"""
from __future__ import annotations

from contextlib import ExitStack
from copy import deepcopy
import fcntl
import hashlib
import hmac
import importlib.util
import json
import os
from pathlib import Path
import stat


_spec = importlib.util.spec_from_file_location(
    "_hz_held_guard_unpacked", Path(__file__).with_name("hz_held_unpacked.py")
)
held = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(held)
MARKER = ".held-unpacked-read-v1.json"
_LOCKS = (".execute.lock", ".publication.lock")


class HeldGuardRefused(ValueError):
    """The exact cancelled job, authority or reader proof is unavailable."""


def _require(ok, message):
    if not ok:
        raise HeldGuardRefused(message)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("utf-8")


def _callback(callback, *args, label):
    # Do not echo provider exceptions, input payloads, signatures or the token.
    frozen = deepcopy(args)
    try:
        answer = callback(*args)
    except Exception:
        raise HeldGuardRefused(label + " callback failed") from None
    _require(answer is True, label + " refused")
    _require(args == frozen, label + " changed its request")


class _Guard:
    def __init__(self, stack, job_root, scope):
        self.stack, self.checks, self.locks = stack, [], []
        parent = os.open("/", held._DIR_FLAGS)
        stack.callback(os.close, parent)
        for index, name in enumerate(job_root.parts[1:], 1):
            key = held._identity if index == len(job_root.parts) - 1 else held._anchor
            parent = self._pin(parent, name, directory=True, key=key)
        self.root = parent
        self.root_check = len(self.checks) - 1
        self.device = os.fstat(parent).st_dev
        for name in _LOCKS:
            descriptor = self._pin(parent, name)
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise HeldGuardRefused("native job lock is busy") from None
            self.locks.append(descriptor)
        records = {}
        for name, limit in (("status.json", 1024**2), ("result.json", 128 * 1024**2),
                            ("runtime.json", 1024**2)):
            descriptor = self._pin(parent, name)
            size = os.fstat(descriptor).st_size
            _require(0 < size <= limit, "closed-job record exceeds bounds")
            _, raw = held._digest_fd(descriptor, size, collect=True)
            try:
                value = json.loads(raw, object_pairs_hook=held._contract._unique_pairs,
                                   parse_constant=lambda _: _require(False, "nonfinite job record"))
            except (ValueError, UnicodeError, RecursionError):
                raise HeldGuardRefused("invalid closed-job record") from None
            _require(type(value) is dict and value.get("job_id") == job_root.name,
                     "closed-job identity differs")
            records[name] = value
        for name in ("status.json", "result.json"):
            _require(records[name].get("state") == "cancelled"
                     and records[name].get("active_pids", []) == [],
                     "job is not cancelled without active pids")
        runtime = records["runtime.json"]
        _require(runtime.get("phase") == "cancelled"
                 and type(runtime.get("process_count")) is int and runtime["process_count"] == 0
                 and runtime.get("processes", []) == [], "runtime is not cancelled and empty")
        for name in scope["source"]["evidencePath"].split("/"):
            parent = self._pin(parent, name, directory=True)
        self.evidence = parent
        for name, pins in ((held.ARCHIVE, scope["archive"]), (held.MANIFEST, scope["manifest"])):
            descriptor = self._pin(parent, name)
            _require(os.fstat(descriptor).st_size == pins["byteSize"], "pair size differs")
            if name == held.MANIFEST:
                digest, self.manifest = held._digest_fd(descriptor, pins["byteSize"], collect=True)
                _require(digest == pins["sha256"], "manifest digest differs")
        self.check()

    def _pin(self, parent, name, *, directory=False, key=held._identity):
        before = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if directory:
            _require(stat.S_ISDIR(before.st_mode), "redirected job directory")
        else:
            _require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                     "linked or special job file")
        if hasattr(self, "device"):
            _require(before.st_dev == self.device, "job crosses a device boundary")
        descriptor = os.open(name, held._DIR_FLAGS if directory else held._FILE_FLAGS, dir_fd=parent)
        self.stack.callback(os.close, descriptor)
        _require(key(before) == key(os.fstat(descriptor)), "job entry changed while opening")
        self.checks.append((parent, name, descriptor, key, key(before)))
        return descriptor

    def check(self):
        for parent, name, descriptor, key, before in self.checks:
            _require(before == key(os.fstat(descriptor))
                     == key(os.stat(name, dir_fd=parent, follow_symlinks=False)), "pinned job entry changed")
        for descriptor in self.locks:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise HeldGuardRefused("native job lock changed") from None

    def marker_exists(self):
        try:
            os.stat(MARKER, dir_fd=self.root, follow_symlinks=False)
            return True
        except FileNotFoundError:
            return False

    def _root_created_marker(self):
        parent, name, descriptor, key, before = self.checks[self.root_check]
        after = held._identity(os.fstat(descriptor))
        _require(before[:6] == after[:6]
                 and after == held._identity(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                 "job directory identity changed during marker creation")
        self.checks[self.root_check] = (parent, name, descriptor, key, after)
        self.check()
        return list(after)

    def install_marker(self, raw):
        self.check()
        descriptor = os.open(MARKER, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
                             | os.O_CLOEXEC, 0o400, dir_fd=self.root)
        self.stack.callback(os.close, descriptor)
        # Retain this descriptor even on a failed write; cleanup may remove
        # only this invocation's inode, never a pre-existing/replaced marker.
        self.created_marker = descriptor
        offset = 0
        while offset < len(raw):
            written = os.write(descriptor, raw[offset:])
            _require(written > 0, "marker write failed")
            offset += written
        os.fchmod(descriptor, 0o400)
        os.fsync(descriptor)
        os.fsync(self.root)
        identity = self._root_created_marker()
        self.read_marker(raw)
        return identity

    def read_marker(self, raw):
        descriptor = self._pin(self.root, MARKER)
        _require(os.fstat(descriptor).st_size == len(raw), "reader marker differs")
        _, actual = held._digest_fd(descriptor, len(raw), collect=True)
        _require(hmac.compare_digest(actual, raw), "reader marker differs")
        self.check()

    def remove_new_marker(self):
        descriptor = getattr(self, "created_marker", None)
        if descriptor is None:
            return
        for parent, name, fd, key, before in self.checks:
            if parent == self.root and name in _LOCKS:
                _require(before == key(os.fstat(fd))
                         == key(os.stat(name, dir_fd=parent, follow_symlinks=False)), "cleanup lock changed")
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Path custody and both original locks still apply during containment.
        for parent, name, fd, key, before in self.checks[:self.root_check + 1]:
            current = os.stat(name, dir_fd=parent, follow_symlinks=False)
            expected = before[:6] if fd == self.root else before
            actual = held._identity(current)[:6] if fd == self.root else key(current)
            _require(expected == actual, "marker cleanup path changed")
        info = os.stat(MARKER, dir_fd=self.root, follow_symlinks=False)
        _require(info.st_nlink == 1 and held._identity(info) == held._identity(os.fstat(descriptor)),
                 "new reader marker was replaced")
        os.unlink(MARKER, dir_fd=self.root)
        os.fsync(self.root)


def _marker(scope, scope_sha256, plan_sha256, control_token):
    _require(type(control_token) is str and bool(control_token), "explicit control token required")
    try:
        key = control_token.encode("utf-8")
    except UnicodeError:
        raise HeldGuardRefused("invalid control token type or encoding") from None
    archive, manifest = scope["archive"], scope["manifest"]
    fields = {
        "schemaVersion": 1, "jobId": scope["source"]["engineJobId"],
        "evidencePath": scope["source"]["evidencePath"], "scopeSha256": scope_sha256,
        "planSha256": plan_sha256, "archiveSha256": archive["sha256"],
        "archiveBytes": archive["byteSize"], "tarSha256": archive["tarSha256"],
        "tarBytes": archive["tarByteSize"], "manifestSha256": manifest["sha256"],
        "manifestBytes": manifest["byteSize"],
    }
    fields["signature"] = hmac.new(key, b"held-raw-v1\n" + _json(fields), hashlib.sha256).hexdigest()
    return _json(fields) + b"\n"


def _witness(guard, scope):
    members, _ = held._members(guard.manifest)
    witnesses = []
    for root in sorted(held._ROOTS):
        try:
            info = os.stat(root, dir_fd=guard.evidence, follow_symlinks=False)
        except FileNotFoundError:
            _require(not any(path.startswith(root + "/") for path in members), "declared witness root is missing")
            continue
        _require(stat.S_ISDIR(info.st_mode) and info.st_dev == guard.device, "unsafe witness root")
        candidates = [(size, path, sha) for path, (size, sha) in members.items()
                      if path.startswith(root + "/") and size > 0]
        _require(bool(candidates), "witness root has no positive declared member")
        size, path, digest = min(candidates)
        witnesses.append({"path": scope["source"]["evidencePath"] + "/" + path,
                          "byteSize": size, "sha256": digest})
    return sorted(witnesses, key=lambda row: row["path"])


def _summary(plan, digest):
    files = plan["files"]
    _require(held._plan_digest(plan) == digest, "native plan digest differs")
    return {"planSha256": digest, "removedBytes": 0,
            "duplicateBytes": sum(row["byteSize"] for row in files), "duplicateCount": len(files),
            "scopeSha256": plan["scopeSha256"], "state": "planned"}


def _empty_check(stack, job_root, scope, manifest):
    """Keep the verified empty tree pinned across untrusted caller callbacks."""
    tree = held._Tree(stack, job_root, scope)
    _, allowed = held._members(manifest)
    files, directories = held._inventory(tree, {}, allowed)
    return lambda: held._recheck(tree, {}, directories, files)


def _plan_check(stack, job_root, scope, plan):
    """Recheck the complete native plan without accepting a new baseline."""
    tree = held._Tree(stack, job_root, scope)
    _require([{"name": name, "identity": list(before)}
              for _, name, _, _, before in tree.checks] == plan["pinnedEntries"],
             "native pinned entries changed")
    members = {row["path"]: (row["byteSize"], row["sha256"]) for row in plan["files"]}
    files = {row["path"]: tuple(row["identity"]) for row in plan["files"]}
    directories = {row["path"]: tuple(row["identity"]) for row in plan["directories"]}

    def check():
        held._recheck(tree, members, directories, files)

    check()
    return check


class _Captured(Exception):
    pass


def run_guard(
    job_root: Path, scope_bytes: bytes, *, scope_sha256, expected_instance_id,
    expected_solver_id, expected_engine_job_id, mode, expected_plan=None,
    control_token=None, authorize=None, probe=None,
) -> dict:
    """Proof is read-only. Apply/verify require the original native plan digest.

    Both callbacks receive private copies of the summary/witness list and must
    return exactly True. A completed retry verifies the exact existing marker
    and the wholly absent duplicate set. Partial sets always refuse.
    """
    _require(type(mode) is str and mode in {"proof", "apply", "verify"}, "unsupported guard mode")
    _require(type(scope_bytes) is bytes, "scope requires exact bytes")
    scope = held._contract.validate_scope(scope_bytes, scope_sha256, expected_instance_id,
                                         expected_solver_id, expected_engine_job_id)
    job_root = Path(job_root)
    _require(job_root.is_absolute() and job_root.anchor == "/" and ".." not in job_root.parts
             and job_root.name == expected_engine_job_id, "expected one absolute engine job root")
    if mode == "proof":
        _require(all(value is None for value in (expected_plan, control_token, authorize, probe)),
                 "ambiguous proof mode")
        marker = None
    else:
        held._contract._digest(expected_plan)
        _require(callable(authorize) and callable(probe), "explicit caller callbacks required")
        marker = _marker(scope, scope_sha256, expected_plan, control_token)
    arguments = dict(scope_sha256=scope_sha256, expected_instance_id=expected_instance_id,
                     expected_solver_id=expected_solver_id, expected_engine_job_id=expected_engine_job_id)
    with ExitStack() as stack:
        guard = _Guard(stack, job_root, scope)
        exists = guard.marker_exists()
        _require(mode != "proof" or not exists, "proof requires no reader marker")
        witnesses = _witness(guard, scope)
        if mode == "proof":
            result = held.held_unpacked(job_root, scope_bytes, **arguments)
            guard.check()
            _require(not guard.marker_exists(), "reader marker appeared during proof")
            return {**result, "witness": witnesses}
        if mode == "verify" or exists:
            _require(exists, "verification requires the exact reader marker")
            guard.read_marker(marker)
            result = held.held_unpacked(job_root, scope_bytes, verify_only=True, **arguments)
            _require(result["state"] == "verified" and result["duplicateCount"] == 0
                     and result["duplicateBytes"] == result["removedBytes"] == 0, "incomplete verification")
            check_empty = _empty_check(stack, job_root, scope, guard.manifest)
            summary = {**result, "originalPlanSha256": expected_plan, "witness": witnesses}
            _callback(authorize, deepcopy(summary), label="authorization")
            guard.check()
            _callback(probe, "after", deepcopy(witnesses), label="reader proof")
            guard.check()
            check_empty()
            return summary

        original, summary, unlink_allowed = None, None, False

        def capture(plan):
            nonlocal original, summary
            original = deepcopy(plan)
            summary = {**_summary(original, expected_plan), "witness": witnesses}
            guard.check()
            check_original = _plan_check(stack, job_root, scope, original)
            _callback(authorize, deepcopy(summary), label="authorization")
            check_original()
            guard.check()
            # Interrupt before the immutable helper can authorize any unlink.
            raise _Captured

        try:
            held.held_unpacked(job_root, scope_bytes, expected_plan=expected_plan,
                               authorize=capture, **arguments)
        except _Captured:
            pass
        _require(original is not None, "native plan was not captured")
        try:
            identity = guard.install_marker(marker)
            prepared = deepcopy(original)
            root_entry = prepared["pinnedEntries"][len(job_root.parts) - 1]
            _require(root_entry["name"] == job_root.name, "native root plan differs")
            root_entry["identity"] = identity
            prepared_digest = held._plan_digest(prepared)
            native_summary = {key: value for key, value in summary.items() if key != "witness"}
            prepared_summary = {**native_summary, "planSha256": prepared_digest}

            def permit(plan):
                nonlocal unlink_allowed
                _require(plan == prepared and _summary(plan, prepared_digest) == prepared_summary,
                         "native plan or lengths changed")
                guard.check()
                check_prepared = _plan_check(stack, job_root, scope, prepared)
                _callback(probe, "before", deepcopy(witnesses), label="reader proof")
                # The reader callback can change duplicate files/directories,
                # which guard.check() alone does not pin. Keep such refusals
                # before unlink authorization so the new marker is removed.
                check_prepared()
                guard.check()
                unlink_allowed = True
                return True

            result = held.held_unpacked(job_root, scope_bytes, expected_plan=prepared_digest,
                                       authorize=permit, **arguments)
            _require(result == {**prepared_summary, "state": "removed",
                                "removedBytes": summary["duplicateBytes"]}, "native release lengths differ")
            check_empty = _empty_check(stack, job_root, scope, guard.manifest)
            guard.check()
            _callback(probe, "after", deepcopy(witnesses), label="reader proof")
            guard.check()
            check_empty()
            return {**result, "planSha256": expected_plan, "witness": witnesses}
        except BaseException:
            # Once native authorization returns, conservatively retain the
            # marker unless the entire original inode set is still unchanged.
            untouched = not unlink_allowed
            if not untouched:
                try:
                    with ExitStack() as inspection:
                        tree = held._Tree(inspection, job_root, scope)
                        members, directories = held._members(guard.manifest)
                        files, actual_dirs = held._inventory(tree, members, directories)
                        untouched = (files == {row["path"]: tuple(row["identity"]) for row in original["files"]}
                                     and actual_dirs == {row["path"]: tuple(row["identity"])
                                                         for row in original["directories"]})
                except Exception:
                    untouched = False
            if untouched:
                try:
                    guard.remove_new_marker()
                except Exception:
                    pass  # A replaced/linked marker must never be removed.
            raise
