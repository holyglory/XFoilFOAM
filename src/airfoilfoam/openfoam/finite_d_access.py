"""Bounded access witness for the one serial command in a fresh D case.

OpenFOAM can inspect field headers without consuming the lists. The mandatory
patch includes follow those lists. Both must be opened and read in the same
invocation as their parent fields. No observer ever opens the data streams.
"""
from __future__ import annotations

from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import struct
import sys

from .finite_d_flux import require

FILES = ("system/fvSolution", "0/U", "0/p", "0/T", "0/phi", "0/flux105/U.patches", "0/flux105/phi.patches")
_OPEN, _ACCESS, _CLOSE = 0x20, 0x01, 0x10
# Also watch modify, attrib, close-write, delete-self and move-self. None
# is an admissible read. An overflow or ignored watch also invalidates proof.
_MASK = _OPEN | _ACCESS | _CLOSE | 0x02 | 0x04 | 0x08 | 0x400 | 0x800
_EVENT = struct.Struct("iIII")
_MAX_EVENTS = 256


def observer_available() -> bool:
    if sys.platform != "linux":
        return False
    libc = ctypes.CDLL(None, use_errno=True)
    if not hasattr(libc, "inotify_add_watch"):
        return False
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    if fd < 0:
        return False
    os.close(fd)
    return True


def complete(events) -> bool:
    states = dict.fromkeys(FILES, 0)
    seen = set()
    for name, event in events:
        if name not in states:
            return False
        if event == _OPEN:
            if name.startswith("0/flux105/"):
                field = "0/" + Path(name).stem
                if states[field] != 2 and field not in seen:
                    return False
            states[name] = 1
        elif event == _ACCESS and states[name] in (1, 2):
            states[name] = 2
        elif event == _CLOSE and states[name] in (1, 2):
            if states[name] == 2:
                seen.add(name)
            states[name] = 0
        else:
            return False
    return len(seen) == len(FILES) and not any(states.values())


@contextmanager
def observe(case: Path):
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    require(fd >= 0, "native access observer")
    events, watches = [], {}
    try:
        for name in FILES:
            path = case / name
            require(path.resolve(strict=True) == path.absolute() and path.is_file()
                    and path.stat().st_nlink == 1, "read identity")
            wd = libc.inotify_add_watch(fd, os.fsencode(path), _MASK | 0x02000000)  # IN_DONT_FOLLOW
            require(wd >= 0 and wd not in watches, "inotify watch")
            watches[wd] = name
        yield events
        # The child has exited. Drain at most 4 KiB plus one overflow event.
        while True:
            try:
                raw = os.read(fd, _EVENT.size * (_MAX_EVENTS + 1))
            except BlockingIOError:
                break
            require(raw and len(raw) % _EVENT.size == 0, "inotify stream")
            for wd, event, cookie, length in _EVENT.iter_unpack(raw):
                require(wd in watches and not length and not cookie and len(events) < _MAX_EVENTS,
                        "unexpected or excessive file events")
                events.append((watches[wd], event))
    finally:
        os.close(fd)
