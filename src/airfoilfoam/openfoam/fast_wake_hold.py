"""Additional positive proof for the opt-in single-angle compact-wake pilot."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict
import hashlib
import json
import math
from pathlib import Path
import re

from ..models import FailureDisposition, FastWakeHoldGuard
from ..postprocess.forces import (
    RANS_HOLD_CERTIFICATE_VERSION, RANS_HOLD_REQUIRED_SAMPLES, analyze_rans_hold,
)
from .rans_hold import HOLD_MARKER


_NUMBER = r"([-+.\deE]+)"
_RESIDUAL = re.compile(
    rf"\w+: +Solving for (Ux|Uy|p|k|omega), Initial residual = {_NUMBER}, "
    rf"Final residual = {_NUMBER}, No Iterations \d+"
)
_CONTINUITY = re.compile(
    rf"time step continuity errors : sum local = {_NUMBER}, global = {_NUMBER}, cumulative = {_NUMBER}"
)
_CLOCK = re.compile(rf"ExecutionTime = {_NUMBER} s +ClockTime = {_NUMBER} s")
_PRESSURE = re.compile(
    r"pressureControl\s*:|limitPressure|(?:limiting|bounding|clipping) (?:pressure|p)\b|(?:pressure|\bp) (?:clipp|limit)",
    re.I,
)
_EQUATIONS = ["Ux", "Uy", "p", "p", "p", "continuity", "omega", "k", "clock"]
_HEADER = b"# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)".split()
_MAX_ITERATIONS = 1500


class _Unproven(Exception):
    """Unreliable evidence cannot establish a numerical failure."""


def _require(condition, code):
    if not condition:
        raise _Unproven(code)


def _step(lines: str) -> set[str]:
    """Require one complete native 2606 SIMPLE step, including both pressure correctors."""
    seen = []
    limited = set()
    for raw in lines.splitlines():
        line = raw.strip()
        if not line:
            continue
        if match := re.match(r"bounding\s+(k|omega)\b", line):
            limited.add(match[1])
            continue
        if _PRESSURE.search(line):
            limited.add("p")
            continue
        if match := _RESIDUAL.fullmatch(line):
            name, *numbers = match.groups()
        elif match := _CONTINUITY.fullmatch(line):
            name, numbers = "continuity", match.groups()
        elif match := _CLOCK.fullmatch(line):
            name, numbers = "clock", match.groups()
        else:
            raise _Unproven("unrecognized_log_line")
        # Only the global and cumulative continuity errors can be signed.
        values = [float(x) for x in numbers]
        _require(all(map(math.isfinite, values))
                 and min(values[:1] if name == "continuity" else values) >= 0, "invalid_step")
        seen.append(name)
    _require(seen == _EQUATIONS, "incomplete_step")
    return limited


def _window(stdout, spec, end):
    """Match the first native stop and only the exact, bounded continuation chain."""
    parts = re.split(rf"(?m)^{HOLD_MARKER} ([^\n]*)\n", stdout)
    max_continuations = (_MAX_ITERATIONS - 1) // RANS_HOLD_REQUIRED_SAMPLES
    _require(len(parts) // 2 == stdout.count(HOLD_MARKER) <= max_continuations, "hold_chain")
    _require(stdout.count("SIMPLE solution converged in ") == 1, "native_convergence")
    origins = []
    counts = Counter()
    last = 0
    for index in range(0, len(parts), 2):
        segment = parts[index].rstrip()
        origin = last
        origins.append(origin)
        if index:
            expected = {"version": 1, "kind": "bounded-rans-hold", "start_iteration": origin,
                        "requested_end_iteration": origin + RANS_HOLD_REQUIRED_SAMPLES, "maximum_iteration": _MAX_ITERATIONS,
                        "aoa_deg": spec.aoa_deg, "speed": spec.speed, "chord": spec.chord}
            _require(parts[index - 1] == json.dumps(expected, allow_nan=False), "hold_scope")
        _require(segment.endswith("\nEnd") and segment.count("\nEnd") == 1, "truncated_log")
        steps = re.split(r"(?m)^Time = (\d+)\n", segment[:-4])
        _require(re.findall(r"(?m)^Exec[ \t]*:[ \t]*(\S+)", steps[0]) == ["simpleFoam"]
                 and steps[0].splitlines().count("Starting time loop") == 1, "solver_header")
        _require(len(steps) >= 3 and len(steps) // 2 == segment.count("\nTime = "),
                 "timeline")
        for i in range(1, len(steps), 2):
            last += 1
            _require(int(steps[i]) == last <= end, "timeline")
            body = steps[i + 1]
            if not index and i == len(steps) - 2:
                marker = f"SIMPLE solution converged in {last} iterations"
                if not body.rstrip().endswith("\n" + marker):
                    raise _Unproven("native_convergence")
                body = body.rstrip()[:-len(marker)]
            if last > end - RANS_HOLD_REQUIRED_SAMPLES:
                counts.update(_step(body))
        if index:
            _require(last == origin + RANS_HOLD_REQUIRED_SAMPLES, "continuation_length")
    _require(last == end, "timeline")
    return origins, counts


def _prove(directory: Path, outcome, stdout, coefficient):
    cert = outcome.rans_hold_certificate
    _require(cert.reducer_version == RANS_HOLD_CERTIFICATE_VERSION and cert.certified
             and cert.required_sample_count == cert.sample_count == RANS_HOLD_REQUIRED_SAMPLES
             and cert.start_iteration == cert.end_iteration - RANS_HOLD_REQUIRED_SAMPLES + 1
             and cert.end_iteration == outcome.iterations <= _MAX_ITERATIONS, "window")
    _require(stdout and outcome.method_key == "openfoam.rans" and outcome.fidelity == "rans"
             and not outcome.unsteady and not outcome.error and outcome.failure_disposition == FailureDisposition.none,
             "solver_evidence")
    origins, counts = _window(stdout, outcome.spec, cert.end_iteration)
    # These are the per-member identities from the just-built evidence archive.
    # The loose archive copy may already have been reclaimed after GCS readback.
    def member(relative, data, role):
        path = f"a0/evidence/openfoam/{relative}"
        found = [a for a in outcome.evidence_artifacts if a.path == path]
        digest = hashlib.sha256(data).hexdigest()
        _require(len(found) == 1 and found[0].role == role and found[0].byte_size == len(data)
                 and found[0].sha256 == digest, "archive_binding")
        return digest

    log = directory / "log.a0"
    _require(log.resolve(strict=True) == log.absolute() and log.is_file()
             and log.read_bytes() == stdout.encode(), "log_source")
    log_sha = member(f"logs/{directory.name}/log.a0", stdout.encode(), "log")
    base = directory / "postProcessing/forceCoeffs1"
    expected = [base / str(origin) / "coefficient.dat" for origin in origins]
    candidates = {p for p in base.glob("*/*.dat") if p.name.startswith(("coefficient", "forceCoeffs"))}
    _require(coefficient == expected[-1] and candidates == set(expected), "history_scope")
    for path, origin, stop in zip(expected, origins, [*origins[1:], cert.end_iteration]):
        _require(path.resolve(strict=True) == path.absolute() and path.is_file(), "history_source")
        data = path.read_bytes()
        coefficient_sha = member(path.relative_to(directory), data, "force_coefficients")
        lines = [line.split() for line in data.splitlines() if line.strip()]
        _require([row for row in lines if b"Cl" in row and b"Cd" in row] == [_HEADER], "history_header")
        rows = [row for row in lines if not row[0].startswith(b"#")]
        _require(len(rows) == stop - origin and all(
            len(row) == 13 and float(row[0]) == i and all(math.isfinite(float(v)) for v in row)
            for i, row in enumerate(rows, origin + 1)
        ), "history_timeline")
    raw = analyze_rans_hold(coefficient)
    _require(coefficient.read_bytes() == data and raw and raw.certified
             and raw.start_iteration == cert.start_iteration and raw.end_iteration == cert.end_iteration
             and raw.relative_tolerance == cert.relative_tolerance and raw.absolute_floor == cert.absolute_floor
             and all(asdict(getattr(raw, ch)) == getattr(cert, ch).model_dump()
                     and getattr(cert, ch).mean == getattr(outcome, ch) for ch in ("cl", "cd", "cm")),
             "certificate_mismatch")
    if counts:
        return None, f"limited k={counts['k']} omega={counts['omega']} pressure={counts['p']}"
    if outcome.cd <= 0:
        return None, "nonpositive_drag"
    return FastWakeHoldGuard(
        version=1, start_iteration=cert.start_iteration, end_iteration=cert.end_iteration, sample_count=cert.sample_count,
        k_bound_iterations=0, omega_bound_iterations=0, pressure_limited_iterations=0,
        log_sha256=log_sha, coefficient_sha256=coefficient_sha,
    ), None


def guard_fast_wake_hold(directory: Path, outcome, stdout: str | None, coefficient: Path | None) -> None:
    """Screen the admitted single simpleFoam march after archiving, before publication.

    The checked combined stdout and the latest raw coefficient path must match
    the archive. Mutate the outcome in place so every consumer sees one verdict.
    """
    disposition = FailureDisposition.hard_solver
    if outcome.first_order_fallback:
        reason = "first_order_fallback"
    elif not outcome.converged or not outcome.rans_hold_certificate:
        reason = "uncertified"
    else:
        try:
            proof, reason = _prove(directory, outcome, stdout, coefficient)
            if proof:
                outcome.fast_wake_hold_guard = proof
                return
        except _Unproven as exc:
            reason = str(exc)
            disposition = FailureDisposition.infrastructure
        except (OSError, ValueError, OverflowError):
            reason = "unreadable_evidence"
            disposition = FailureDisposition.infrastructure
    outcome.converged = False
    outcome.rans_hold_certificate = None
    outcome.fast_wake_hold_guard = None
    if outcome.failure_disposition == FailureDisposition.none:
        outcome.failure_disposition = disposition
    outcome.quality_warnings.append(f"FAST wake hold guard v1 rejected: {reason}")
