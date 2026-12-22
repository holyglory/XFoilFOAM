"""Positive proof for the separately admitted, single-angle FAST rho tail."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict
import hashlib
import json
import math
from pathlib import Path
import re
import signal
from typing import NoReturn

from ..material_warning import MATERIAL_DOMAIN_WARNING
from ..models import (
    FailureDisposition, FastGasSelectorHoldGuard, FastGasSelectorHoldGuardV2,
    FastRhoTailHoldGuard, FastRhoTailHoldGuardV2,
)
from .fast_gas_fields import final_mach
from .fast_rho_pressure import FirstPressureSteps, PressureEvent
from .runner import HardSolverError, InfrastructureError, MaterialDomainError, RunResult
from ..postprocess.forces import (
    RANS_HOLD_CERTIFICATE_VERSION, RANS_HOLD_REQUIRED_SAMPLES, analyze_rans_hold,
)
from .fast_wake_hold import _CLOCK, _CONTINUITY, _HEADER, _NUMBER, _PRESSURE, _Unproven, _require
from .rans_hold import HOLD_MARKER


_CAP = 2300
_SIZE = RANS_HOLD_REQUIRED_SAMPLES
_RESIDUAL = re.compile(
    rf"(DILUPBiCGStab|GAMG): +Solving for (Ux|Uy|e|p|k|omega), Initial residual = {_NUMBER}, "
    rf"Final residual = {_NUMBER}, No Iterations \d+"
)
_ORDER = ["Ux", "Uy", "e", "p", "p", "continuity", "omega", "k", "clock"]


def _step(body: str) -> set[str]:
    """One native serial rhoSimpleFoam step with one non-orthogonal corrector."""
    seen, bounded = [], set()
    for raw in body.splitlines():
        line = raw.strip()
        if not line:
            continue
        if match := re.match(r"bounding\s+(k|omega)\b", line):
            bounded.add(match[1])
            continue
        if match := _RESIDUAL.fullmatch(line):
            solver, field, *numbers = match.groups()
            _require((solver == "GAMG") == (field == "p"), "linear_solver")
        elif match := _CONTINUITY.fullmatch(line):
            field, numbers = "continuity", match.groups()
        elif match := _CLOCK.fullmatch(line):
            field, numbers = "clock", match.groups()
        else:
            raise _Unproven("unrecognized_log_line")
        values = [float(x) for x in numbers]
        _require(all(map(math.isfinite, values))
                 and min(values[:1] if field == "continuity" else values) >= 0, "invalid_step")
        seen.append(field)
    _require(seen == _ORDER, "incomplete_step")
    return bounded


def _header(text: str) -> None:
    # The unpunctuated setup heading and the two configured limits are
    # informational. A runtime "pressureControl: p min/max ..." is a rejection.
    _require(re.findall(r"(?m)^Exec[ \t]*:[ \t]*(\S+)", text) == ["rhoSimpleFoam"]
             and text.splitlines().count("Starting time loop") == 1
             and text.splitlines().count("Selecting RAS turbulence model kOmegaSST") == 1, "solver_header")
    for name, value in (("thermo", "janaf"), ("equationOfState", "perfectGas"),
                        ("energy", "sensibleInternalEnergy")):
        _require(re.findall(rf"(?m)^\s*{name}\s+(\w+);", text) == [value], "thermo_header")
    limits = re.findall(rf"(?m)^pressureControl\n\s+pMax\s+{_NUMBER}\n\s+pMin\s+{_NUMBER}$", text)
    _require(len(limits) == 1 and 0 < float(limits[0][1]) < float(limits[0][0]) < math.inf,
             "pressure_header")


def _member(directory, outcome, source, archived, role):
    """Compare native bytes to the archive's member record, even after local upload."""
    path = directory / source
    _require(path.resolve(strict=True) == path.absolute() and path.is_file(), "unsafe_member")
    data = path.read_bytes()
    found = [a for a in outcome.evidence_artifacts if a.path == f"a0/evidence/{archived}"]
    _require(len(found) == 1 and found[0].role == role and found[0].byte_size == len(data)
             and found[0].sha256 == hashlib.sha256(data).hexdigest(), "archive_binding")
    return data


def _startup(directory, outcome) -> bool:
    name = "pressure-initialization.json"
    raw = _member(directory, outcome, name, f"openfoam/logs/{directory.name}/{name}", "quality_evidence")
    entry = json.loads(raw)
    _require(isinstance(entry, dict) and entry["version"] == 3
             and entry["kind"] == "velocity-only-potential-initialization"
             and entry["startup_mode"] == "potential" and entry["aerodynamic_evidence"] is False
             and type(entry["returncode"]) is int and entry["returncode"] == 0
             and entry["error"] is None, "initialization")
    attempt = entry["attempt_directory"]
    _require(re.fullmatch(r"attempt-[0-9a-f]{32}", attempt)
             and list((directory / "pressure_initialization").iterdir()) == [
                 directory / "pressure_initialization" / attempt
             ], "initialization_scope")
    source = f"pressure_initialization/{attempt}"
    archived = f"openfoam/pressure_initialization/{directory.name}/{attempt}"
    _require(_member(directory, outcome, f"{source}/{name}", f"{archived}/{name}",
                     "quality_evidence") == raw, "initialization_binding")
    if entry["applied"] is not True or entry["fallback_reason"] is not None:
        return False
    for filename, key in (("U.applied", "velocity_sha256"), ("U.potential", "proposed_velocity_sha256")):
        data = _member(directory, outcome, f"{source}/{filename}", f"{archived}/{filename}", "dictionary")
        _require(hashlib.sha256(data).hexdigest() == entry[key], "initialization_velocity")
    _require(0 <= entry["maximum_proposed_velocity"] < entry["maximum_adiabatic_velocity"] < math.inf,
             "initialization_energy")
    return True


class _MissingSimpleConvergence(_Unproven):
    """Absence alone proves neither convergence nor a numerical failure."""


def _steps(directory, outcome, stdout, end):
    # Consume exactly the separator added by complete_rans_hold, preserving
    # every byte of the original stdout of each continued invocation.
    parts = re.split(rf"\n{HOLD_MARKER} ([^\n]*)\n", stdout)
    _require(len(parts) // 2 == stdout.count(HOLD_MARKER) <= (_CAP - 1) // _SIZE, "hold_chain")
    markers = stdout.count("SIMPLE solution converged in ")
    if not markers:
        raise _MissingSimpleConvergence("native_convergence")
    _require(markers == 1, "native_convergence")
    holds = {}
    for path in directory.glob("log.ransHold.*"):
        identifier = path.name.removeprefix("log.ransHold.")
        _require(re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", identifier), "hold_id")
        request = f"system/ransHold/{identifier}/request.json"
        marker = _member(directory, outcome, request, f"openfoam/{request}", "dictionary")
        _require(marker not in holds, "duplicate_hold")
        holds[marker] = _member(directory, outcome, path.name,
                                f"openfoam/logs/{directory.name}/{path.name}", "log")
    _require(len(holds) == len(parts) // 2 == len(list((directory / "system/ransHold").glob("*"))),
             "hold_inventory")
    origins, counts = [], Counter()
    current = 0
    for j in range(0, len(parts), 2):
        origin = current
        origins.append(origin)
        if j:
            spec = outcome.spec
            expected = {"version": 1, "kind": "bounded-rans-hold", "start_iteration": origin,
                        "requested_end_iteration": origin + _SIZE, "maximum_iteration": _CAP,
                        "aoa_deg": spec.aoa_deg, "speed": spec.speed, "chord": spec.chord}
            _require(parts[j-1] == json.dumps(expected, allow_nan=False)
                     and holds.pop((parts[j-1] + "\n").encode(), None) == parts[j].encode(), "hold_scope")
        segment = parts[j].rstrip()
        _require(segment.endswith("\nEnd") and segment.count("\nEnd") == 1, "truncated_log")
        steps = re.split(r"(?m)^Time = (\d+)\n", segment[:-4])
        _require(len(steps) >= 3 and len(steps) // 2 == segment.count("\nTime = "), "timeline")
        _header(steps[0])
        for i in range(1, len(steps), 2):
            current += 1
            _require(int(steps[i]) == current <= end, "timeline")
            body = steps[i+1]
            if not j and i == len(steps)-2:
                marker = f"\nSIMPLE solution converged in {current} iterations"
                _require(body.rstrip().endswith(marker), "native_convergence")
                body = body.rstrip()[:-len(marker)]
            bounded = _step(body)
            if current > end - _SIZE:
                counts.update(bounded)
        if j:
            _require(current == origin + _SIZE, "continuation_length")
    _require(current == end, "timeline")
    return origins, counts


def _forces(directory, outcome, coefficient, origins, cert):
    base = directory / "postProcessing/forceCoeffs1"
    expected = [base / str(origin) / "coefficient.dat" for origin in origins]
    candidates = {p for p in base.glob("*/*.dat") if p.name.startswith(("coefficient", "forceCoeffs"))}
    _require(coefficient == expected[-1] and candidates == set(expected), "history_scope")
    for path, origin, stop in zip(expected, origins, [*origins[1:], cert.end_iteration]):
        relative = path.relative_to(directory)
        data = _member(directory, outcome, relative, f"openfoam/{relative}", "force_coefficients")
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
    return hashlib.sha256(data).hexdigest()


def _final_y_plus(directory, outcome, end):
    files = list((directory / "postProcessing/yPlus").glob("*/yPlus.dat"))
    _require(len(files) == 1 and 0 <= float(files[0].parent.name) <= end, "y_plus_scope")
    relative = files[0].relative_to(directory)
    data = _member(directory, outcome, relative, f"openfoam/{relative}", "y_plus")
    rows = [line.split() for line in data.splitlines() if line.strip() and not line.lstrip().startswith(b"#")]
    _require(all(0 <= float(row[0]) <= end for row in rows), "y_plus_time")
    (airfoil,) = [row for row in rows if row[1] == b"airfoil" and float(row[0]) == end]
    minimum, maximum, average = map(float, airfoil[2:])
    _require(0 <= minimum <= average <= maximum < math.inf and average > 0, "y_plus_range")


def _prove(directory, outcome, stdout, coefficient):
    return prove_rho_hold(directory, outcome, stdout, coefficient, _startup)


def prove_rho_hold(directory, outcome, stdout, coefficient, verify_startup):
    """The registered recipe must prove its own cold start before it can earn this hold."""
    cert = outcome.rans_hold_certificate
    _require(cert.reducer_version == RANS_HOLD_CERTIFICATE_VERSION and cert.certified
             and cert.required_sample_count == cert.sample_count == _SIZE
             and cert.start_iteration == cert.end_iteration - _SIZE + 1
             and cert.end_iteration == outcome.iterations <= _CAP, "window")
    _require(stdout and outcome.method_key == "openfoam.rans" and outcome.fidelity == "rans"
             and not outcome.unsteady and not outcome.error and outcome.failure_disposition == FailureDisposition.none
             and outcome.fast_wake_hold_guard is None, "solver_evidence")
    log = _member(directory, outcome, "log.a0", f"openfoam/logs/{directory.name}/log.a0", "log")
    _require(log == stdout.encode(), "solver_log")
    if _PRESSURE.search(stdout):
        return None, "pressure_limited"
    if not verify_startup(directory, outcome):
        return None, "initialization_fallback"
    origins, counts = _steps(directory, outcome, stdout, cert.end_iteration)
    digest = _forces(directory, outcome, coefficient, origins, cert)
    if counts:
        return None, f"limited k={counts['k']} omega={counts['omega']}"
    if outcome.cd <= 0:
        return None, "nonpositive_drag"
    _final_y_plus(directory, outcome, cert.end_iteration)
    return FastRhoTailHoldGuard(
        version=1, start_iteration=cert.start_iteration, end_iteration=cert.end_iteration, sample_count=_SIZE,
        k_bound_iterations=0, omega_bound_iterations=0, pressure_limited_iterations=0,
        log_sha256=hashlib.sha256(log).hexdigest(), coefficient_sha256=digest,
    ), None


def compact_hold_proof(directory, outcome, proof, mesh_pin, peak):
    """Bind the final cell calculation to the exact validated members of this attempt."""
    from ..fast_rho_tail_admission import rho_tail_stamp
    from .fast_gas_fields import _member as archived

    stamp = json.loads(archived(directory, outcome, "constant/numericalExecution.json",
                                "openfoam/constant/numericalExecution.json", "dictionary"))
    _require(stamp.get("fast_rho_tail") == rho_tail_stamp(2) and "fast_gas_selector" not in stamp
             and stamp["solver_family"] == "rhoSimpleFoam" and stamp["physical_time_history"] is False
             and stamp["compressible_startup"] == "potential"
             and stamp["compressible_farfield_boundary"] == "static_freestream", "compact_stamp")
    _require(outcome.spec.speed == 90, "compact_grid")
    return FastRhoTailHoldGuardV2(
        **dict(proof.model_dump(), version=2), mesh_manifest_sha256=mesh_pin,
        max_local_mach=peak, sonic_cells=0, **compact_members(directory, outcome, proof),
    )


def compact_members(directory, outcome, proof):
    from ..capabilities import FAST_RHO_COMPACT_CACHE, FAST_RHO_COMPACT_MESHER
    from ..meshing.fast_wake import verify_rho_compact_boundary
    from .fast_gas_fields import _member as archived

    manifest = json.loads(archived(directory, outcome, "mesh-evidence/manifest.json",
                                   "openfoam/mesh_evidence/manifest.json", "mesh_evidence"))
    _require(manifest["actualMesh"]["mesher"] == {"name": FAST_RHO_COMPACT_MESHER,
                                                  "cacheVersion": FAST_RHO_COMPACT_CACHE}
             and manifest["actualMesh"]["params"]["target_y_plus"] == 40
             and len(manifest["attempts"]) == 1 and manifest["source"]["cacheHit"] is False, "compact_grid")
    verify_rho_compact_boundary(directory, outcome.n_cells)
    for record in manifest["artifacts"].values():
        if record:
            path = record["path"]
            data = archived(directory, outcome, "mesh-evidence/" + path,
                            "openfoam/mesh_evidence/" + path, "mesh_evidence")
            _require(hashlib.sha256(data).hexdigest() == record["sha256"], "compact_mesh_member")
    export = f"VTK/{directory.name}_{proof.end_iteration}/internal.vtu"
    _require([a.path for a in outcome.evidence_artifacts if a.kind == "vtk_window"
              and a.path.endswith("/internal.vtu")] == ["a0/evidence/" + export]
             and archived(directory, outcome, export, export, "vtk_window"), "compact_export")
    # final_mach already authenticated every byte, role, count and dimension.
    hashes = {}
    for field in ("U", "T", "p"):
        path = f"a0/evidence/time_directories/{proof.end_iteration}/{field}"
        member, = [a for a in outcome.evidence_artifacts if a.path == path]
        hashes[f"final_{field.lower()}_sha256"] = member.sha256
    return hashes


def guard_fast_rho_tail_hold(directory: Path, outcome, stdout: str | None, coefficient: Path | None,
                             *, version: int = 1) -> None:
    """Gate the admitted cold rho march after archive and before either callback."""
    _guard(directory, outcome, stdout, coefficient, selector=False, tail_version=version)


def guard_fast_gas_selector_hold(directory: Path, outcome, stdout: str | None, coefficient: Path | None) -> None:
    """Use exactly the same numerical proof, plus the cold selector archive."""
    _guard(directory, outcome, stdout, coefficient, selector=True)


def _material_failure(directory, stdout):
    return (MATERIAL_DOMAIN_WARNING.search(stdout or "") or "out of temperature range" in (stdout or "")
            or (directory / "material-domain-diagnostic.json").exists())


def reject_startup_pressure(directory: Path, outcome, result: RunResult, event: PressureEvent, *, selector: bool) -> NoReturn:
    """Recheck the witnessed event against the archived primary, never a hold restart."""
    from .fast_gas_selector import verify_gas_selection, verify_rho_tail_projection

    if _material_failure(directory, result.stdout):
        raise MaterialDomainError("FAST gas material domain failure during startup")
    try:
        _require(result.command == "rhoSimpleFoam" and not result.timed_out
                 and result.returncode in (-signal.SIGTERM, -signal.SIGKILL)
                 and not outcome.first_order_fallback, "startup_stop")
        log = _member(directory, outcome, "log.a0", f"openfoam/logs/{directory.name}/log.a0", "log")
        _require(log == result.stdout.encode() and _PRESSURE.search(event.line), "startup_log")
        replay = FirstPressureSteps()
        observed = None
        for line in result.stdout.splitlines(keepends=True):
            observed = replay.read(line)
            if replay.closed:
                break
        _require(observed == event and _startup(directory, outcome), "startup_event")
        if selector:
            verify_gas_selection(directory, outcome)
        else:
            verify_rho_tail_projection(directory, outcome)
    except (_Unproven, OSError, ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
        raise InfrastructureError("Unverified FAST gas startup pressure evidence") from exc
    _warn_rejection(outcome, selector, "pressure_limited")
    raise HardSolverError(f"pressure_limited at {event.diagnostic()}, exit={result.returncode}")


def _guard(directory, outcome, stdout, coefficient, *, selector: bool, tail_version=1):
    disposition = FailureDisposition.hard_solver
    if _material_failure(directory, stdout):
        disposition = FailureDisposition.material_domain
        reason = "material_domain"
    elif outcome.first_order_fallback:
        reason = "first_order_fallback"
    elif not outcome.converged or not outcome.rans_hold_certificate:
        reason = "uncertified"
    else:
        try:
            proof, reason = _prove(directory, outcome, stdout, coefficient)
            if proof:
                if selector:
                    from .fast_gas_selector import verify_gas_selection

                    _require(outcome.fast_rho_tail_hold_guard is None, "competing_pilot")
                    selected, digest = verify_gas_selection(directory, outcome)
                    selection = outcome.gas_selection
                    fields = dict(proof.model_dump(), selected=selected, selection_sha256=digest)
                    if selection.request.solver.fast_gas_selector_version == 2:
                        fields.update(version=2, trigger=selection.trigger,
                                      stock_decision_sha256=selection.starts[0]["decision_sha256"],
                                      selected_gate_sha256=selection.starts[-1]["decision_sha256"])
                        proof = FastGasSelectorHoldGuardV2(**fields)
                    else:
                        proof = FastGasSelectorHoldGuard(**fields)
                    gas = selection.request.fluid.gas
                    mesh_pin = selection.starts[-1]["mesh"]["manifest_sha256"]
                else:
                    from .fast_gas_selector import verify_rho_tail_projection

                    _require(outcome.fast_gas_selector_hold_guard is None and outcome.gas_selection is None,
                             "competing_pilot")
                    verify_rho_tail_projection(directory, outcome)
                    _require(outcome.rho_tail_projection.version == tail_version, "tail_version")
                    gas = outcome.rho_tail_projection.context.gas
                    mesh_pin = outcome.rho_tail_projection.mesh_manifest_sha256
                peak, sonic = final_mach(directory, outcome, proof.end_iteration, gas, mesh_pin,
                                         compact=tail_version == 2)
                if sonic:
                    reason = f"final_local_mach maximum={peak:.12g} sonic_cells={sonic}"
                else:
                    if selector:
                        outcome.fast_gas_selector_hold_guard = proof
                    elif tail_version == 2:
                        outcome.fast_rho_tail_hold_guard = compact_hold_proof(directory, outcome, proof, mesh_pin, peak)
                    else:
                        outcome.fast_rho_tail_hold_guard = proof
                    return
        except MaterialDomainError:
            reason = "final_temperature_outside_material_domain"
            disposition = FailureDisposition.material_domain
        except InfrastructureError:
            reason = "unverified_startup"
            disposition = FailureDisposition.infrastructure
        except _Unproven as exc:
            reason = str(exc)
            disposition = FailureDisposition.infrastructure
        except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError):
            reason = "unreadable_evidence"
            disposition = FailureDisposition.infrastructure
    outcome.converged = False
    outcome.rans_hold_certificate = None
    outcome.fast_rho_tail_hold_guard = None
    if selector:
        outcome.fast_gas_selector_hold_guard = None
    if outcome.failure_disposition == FailureDisposition.none:
        outcome.failure_disposition = disposition
    _warn_rejection(outcome, selector, reason)


def _warn_rejection(outcome, selector: bool, reason: str) -> None:
    pilot = "gas selector" if selector else "rho tail"
    version = (outcome.gas_selection.request.solver.fast_gas_selector_version if selector and outcome.gas_selection
               else getattr(outcome.rho_tail_projection, "version", 1))
    outcome.quality_warnings.append(f"FAST {pilot} guard v{version} rejected: {reason}")
