"""Exec the owned Node child with a kernel-enforced Linux parent-death fence."""

import ctypes
import os
import signal
import sys


def main() -> None:
    if sys.platform != "linux" or len(sys.argv) < 4:
        os._exit(125)
    try:
        parent = int(sys.argv[1])
        if parent <= 1 or os.getppid() != parent:
            os._exit(125)
        # Same unprivileged fence as the existing OpenFOAM native-rank shim.
        # SIGKILL also terminates a child blocked in synchronous JS/JSON work.
        if ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
            os._exit(125)
        if os.getppid() != parent:
            os._exit(125)
        os.execv(sys.argv[2], [sys.argv[2], *sys.argv[3:]])
    except (OSError, ValueError):
        os._exit(125)


if __name__ == "__main__":
    main()
