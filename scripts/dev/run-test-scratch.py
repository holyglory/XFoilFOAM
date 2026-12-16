#!/usr/bin/env python3
"""Run one governed test command with owned, short-lived fixture scratch."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile


GIB = 1024**3
TMPFS_ROOT = Path("/tmp")


def has_archive_reserve(path: Path) -> bool:
    # Match evidence_store's 4 GiB / 10% reserve, with another GiB for these
    # small archive fixtures. The real restore guard remains authoritative.
    usage = shutil.disk_usage(path)
    return usage.free >= max(4 * GIB, int(usage.total * 0.10)) + GIB


def has_default_acl(path: Path) -> bool:
    # New fixture directories inherit this ACL even when mkdtemp sets 0700.
    # Retention must keep rejecting unrepresentable metadata in real evidence.
    return "system.posix_acl_default" in os.listxattr(path)


def local_tmpfs() -> Path:
    # An explicit, separate local tmpfs only: never tempfile's implicit search
    # through /var/tmp, the working directory, or another unapproved volume.
    root = TMPFS_ROOT
    if root.resolve(strict=True) != root or not root.is_dir():
        raise RuntimeError("test fallback must be the real /tmp directory")
    mounts = Path("/proc/self/mountinfo").read_text().splitlines()
    kinds = []
    for line in mounts:
        mount, separator, filesystem = line.partition(" - ")
        fields, kind = mount.split(), filesystem.split()
        if separator and len(fields) >= 5 and fields[4] == str(root) and kind:
            kinds.append(kind[0])
    if not kinds or kinds[-1] != "tmpfs":
        raise RuntimeError("test fallback requires /tmp mounted as local tmpfs")
    return root


def scratch_parent(environment: dict[str, str], *, tmpfs_fallback: bool) -> Path:
    configured = environment.get("TMPDIR", "")
    if not configured or not Path(configured).is_absolute():
        raise RuntimeError("an explicit absolute Coordinator TMPDIR is required")
    parent = Path(configured).resolve(strict=True)
    if not parent.is_dir() or not os.access(parent, os.W_OK | os.X_OK):
        raise RuntimeError("configured test scratch is not a writable directory")
    if has_archive_reserve(parent) and not has_default_acl(parent):
        return parent
    if not tmpfs_fallback:
        raise RuntimeError("configured test scratch lacks archive reserve or has a default ACL; fallback was not authorized")
    parent = local_tmpfs()
    if not os.access(parent, os.W_OK | os.X_OK) or not has_archive_reserve(parent):
        raise RuntimeError("local tmpfs test scratch lacks access or archive reserve")
    if has_default_acl(parent):
        raise RuntimeError("local tmpfs test scratch has a default ACL")
    return parent


def run(command: list[str], *, tmpfs_fallback: bool = False) -> int:
    environment = os.environ.copy()
    # Evidence and diagnostics are inherited unchanged, outside owned scratch.
    if not environment.get("DEVCOORDINATOR_RUN_ID") or not environment.get("DEVCOORDINATOR_DIAGNOSTICS_DIR"):
        raise RuntimeError("test scratch requires the declared Coordinator graph")
    parent = scratch_parent(environment, tmpfs_fallback=tmpfs_fallback)
    scratch = Path(tempfile.mkdtemp(prefix=f"xfoilfoam-test-{os.getpid()}-", dir=parent))
    owned = scratch.lstat()
    status = 2
    try:
        if not stat.S_ISDIR(owned.st_mode) or owned.st_uid != os.geteuid() or stat.S_IMODE(owned.st_mode) != 0o700:
            raise RuntimeError("test scratch must be a private owned directory")
        # Recheck the selected filesystem after creation, including concurrent
        # consumption. No alternate search or retry after an access refusal.
        if not has_archive_reserve(scratch):
            raise RuntimeError("test scratch lost its archive reserve before launch")
        if has_default_acl(scratch):
            raise RuntimeError("test scratch inherited a default ACL before launch")
        environment["TMPDIR"] = str(scratch)
        environment["PYTEST_DEBUG_TEMPROOT"] = str(scratch)
        # Node tmpdir() and Python child probes inherit the same TMPDIR.
        # Do not capture or transform the test command's output or arguments.
        with subprocess.Popen(command, env=environment) as process:
            previous = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
            try:
                for sig in previous:
                    signal.signal(sig, lambda number, _frame: process.send_signal(number))
                status = process.wait()
            finally:
                for sig, handler in previous.items():
                    signal.signal(sig, handler)
    finally:
        try:
            current = scratch.lstat()
            if (current.st_dev, current.st_ino, current.st_uid) != (owned.st_dev, owned.st_ino, os.geteuid()):
                raise RuntimeError("refusing cleanup of replaced or unowned test scratch")
            shutil.rmtree(scratch)
        except (OSError, RuntimeError) as exc:
            # Keep child failures intact; successful tests with failed cleanup
            # are a harness failure rather than a passing registered check.
            print(f"Test scratch cleanup failed: {exc}", file=sys.stderr)
            if status == 0:
                status = 2
    return status


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tmpfs-fallback", action="store_true", help="permit checked local /tmp tmpfs for this command only")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a test command is required")
    try:
        status = run(command, tmpfs_fallback=args.tmpfs_fallback)
    except (OSError, RuntimeError) as exc:
        parser.exit(2, f"Test scratch unavailable: {exc}\n")
    if status < 0:
        # Preserve signal termination as well as ordinary pytest/Vitest codes,
        # after the finally block has removed only this invocation's fixtures.
        number = -status
        if number not in (signal.SIGKILL, signal.SIGSTOP):
            signal.signal(number, signal.SIG_DFL)
        os.kill(os.getpid(), number)
    return status


if __name__ == "__main__":
    sys.exit(main())
