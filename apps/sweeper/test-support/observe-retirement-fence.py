"""Pause the real native peer so another DB connection can test its lock scope."""
from contextlib import contextmanager
from pathlib import Path
import sys
import time

sys.path.insert(0, sys.argv[-2])
from airfoilfoam import worker_retirement as retirement

volume = Path(sys.argv[-1])
original = retirement._detach_gate


def observe(phase):
    (volume / phase).touch()
    deadline = time.monotonic() + 15
    while not (volume / (phase + ".continue")).exists():
        if time.monotonic() > deadline:
            raise RuntimeError("missing lock observation")
        time.sleep(0.01)


@contextmanager
def watch(plan):
    observe("verified")
    with original(plan) as confirm:
        observe("detaching")
        yield confirm
    observe("unlinking")


sys.argv = [sys.argv[0], str(volume)]
retirement._detach_gate = watch
retirement.main()
