"""Recognize an actual OpenCFD 2606 pressure intervention on a cold FAST gas launch.

The v1 rho tail and v1/v2 gas selectors reject limiting over their entire history.
This prefix check can only shorten a failed solve. A miss, malformed output
or a different log format leaves the ordinary combined hold proof in charge.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import math
import re


_NUMBER = r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[Ee][+-]?[0-9]+)?"
_SOLVE = re.compile(
    rf"GAMG: +Solving for p, Initial residual = ({_NUMBER}), Final residual = ({_NUMBER}), No Iterations [0-9]+"
)
_LIMIT = re.compile(rf"pressureControl: p (min|max) ({_NUMBER})")
_HEADER = ("Exec   : rhoSimpleFoam", "pressureControl", "pMax 202650", "pMin 10132.5")


@dataclass(frozen=True)
class PressureEvent:
    step: int
    line: str

    def diagnostic(self) -> str:
        digest = hashlib.sha256(self.line.encode()).hexdigest()
        return f"rhoSimpleFoam startup step {self.step}, {self.line.strip()} Pa, line_sha256={digest}"


class FirstPressureSteps:
    """Single-reader, constant space, bounded to the original three steps."""

    def __init__(self):
        self.closed = False
        self.stopped: PressureEvent | None = None
        self._remaining = 4096
        self._header = 0
        self._running = False
        self._step = self._solves = 0

    def read(self, line: str) -> PressureEvent | None:
        if self.closed or not self._remaining or len(line) >= 2048 or not line.endswith("\n"):
            self.closed = True
            return None
        self._remaining -= 1
        text = line.strip()
        if not self._running:
            if text == "Starting time loop":
                self._running = self._header == len(_HEADER)
                self.closed = not self._running
            elif text.startswith(("Exec ", "pressureControl", "pMax ", "pMin ")):
                if self._header == len(_HEADER) or text != _HEADER[self._header]:
                    self.closed = True
                else:
                    self._header += 1
            elif text.startswith(("Time =", "End", "FOAM FATAL")):
                self.closed = True
        elif text.startswith("Time "):
            if self._step == 3 or text != f"Time = {self._step + 1}":
                self.closed = True
            else:
                self._step += 1
                self._solves = 0
        elif text.startswith(("Exec ", "Starting time loop", "End", "FOAM FATAL", "SIMPLE solution converged")):
            self.closed = True
        elif text.startswith("GAMG:"):
            match = _SOLVE.fullmatch(text)
            if not self._step or self._solves == 2 or not match or not all(
                math.isfinite(float(value)) for value in match.groups()
            ):
                self.closed = True
            else:
                self._solves += 1
        elif text.startswith("pressureControl"):
            self.closed = True
            match = _LIMIT.fullmatch(text)
            if match and self._step and self._solves == 2:
                side, value = match[1], float(match[2])
                if math.isfinite(value) and (value < 10132.5 if side == "min" else value > 202650):
                    return PressureEvent(self._step, line)
        return None
