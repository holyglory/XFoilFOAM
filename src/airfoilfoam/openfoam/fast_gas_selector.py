"""One cold stock projection and at most one sharp-edge gas replacement.

Both starts use the same physical-case BudgetedRunner. The selected case is
the only CFD trajectory. Bind the original projection and mesh to its archive
without adding another result, job, grant, or recoverable field seed.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
from pathlib import Path
import re

from .. import physics
from ..cache import EngineCache
from ..fast_gas_selector_admission import (
    ENTHALPY_REFUSAL, FAST_GAS_SELECTOR_RECIPE, FAST_GAS_SELECTOR_RECIPE_V2, SEGMENTED, STOCK,
    gas_selector_stamp, validate_fast_gas_selector_request,
)
from ..meshing.base import get_mesher
from ..models import CaseSpec, PolarRequest
from . import potential_initialization as native
from .budget import BudgetedRunner
from .dialects import dialect_for_runner
from .execution import CompressibleExecution
from .rans_hold import root_entry
from .runner import InfrastructureError, RunResult

_SELECTION = "openfoam/fast_gas_selector/selection.json"
_INIT = "potentialFoam -initialiseUBCs -pName pXfoilfoamInitial"
_STOCK_PASS = "stock-subsonic-v1.json"
_STOCK_REFUSAL = "stock-sonic-refusal-v1.json"
_V2_STOCK_PASS = "stock-subsonic-v2.json"
_V2_SONIC = "stock-sonic-refusal-v2.json"
_V2_ENTHALPY = "stock-enthalpy-refusal-v2.json"
_V2_SEGMENTED_PASS = "segmented-subsonic-v2.json"
_TAIL_PASS = "rho-tail-subsonic-v1.json"
_TAIL_REFUSAL = "rho-tail-sonic-refusal-v1.json"


def _require(ok, reason):
    if not ok:
        raise InfrastructureError("FAST gas selector refused " + reason)


def _encode(data):
    return (json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _read(path):
    _require(path.resolve(strict=True) == path.absolute() and path.is_file(), "unsafe proof member")
    return path.read_bytes()


def _projection_gate(context, freestream_squared, peak_squared):
    """For the pinned air model h(T) and a²(T) increase over this interval.
    The fastest cell has the lowest implied T and the largest Mach. This is
    an admissibility check only. Never clip U or change either p or T.
    """
    _require(0 <= freestream_squared < math.inf and 0 <= peak_squared < math.inf, "projection velocity")
    gas = context.gas
    total = native._specific_enthalpy(context, context.state.temperature_k) + freestream_squared / 2
    target = total - peak_squared / 2
    lo, hi = gas.nasa7.minimum_temperature_k, gas.nasa7.maximum_temperature_k
    _require(native._specific_enthalpy(context, lo) < target <= native._specific_enthalpy(context, hi),
             "projection enthalpy domain")
    temperature = native._temperature_from_enthalpy(context, target)
    sound_squared = gas.gamma_at(temperature) * gas.gas_constant * temperature
    _require(lo < temperature <= hi and 0 < sound_squared < math.inf, "projection temperature")
    mach = math.sqrt(peak_squared / sound_squared)
    _require(math.isfinite(mach), "projection local Mach")
    return dict(total_enthalpy_j_kg=total, implied_temperature_k=temperature,
                local_sound_speed_m_s=math.sqrt(sound_squared), maximum_local_mach=mach,
                subsonic=mach < 1 and not math.isclose(mach, 1, rel_tol=1e-12))


def _gate_receipt(projection, gate):
    return _encode(dict(version=1, guard="conserved_total_enthalpy_subsonic_v1",
                        projection=projection, gate=gate))


def _projection(case, context, spec, cells, result):
    _require(type(result) is RunResult and result.command == _INIT and result.ok and not result.timed_out
             and result.stdout.strip(), "potential command")
    return _projection_evidence(case, context, spec, cells, result.stdout.encode())


def _projection_evidence(case, context, spec, cells, log):
    raw = _read(case / "pressure-initialization.json")
    info = json.loads(raw)
    scope = info["attempt_directory"]
    folder = case / native.PRESSURE_INITIALIZATION_DIR
    attempt = folder / scope
    _require(info["version"] == 3 and info["kind"] == "velocity-only-potential-initialization"
             and info["startup_mode"] == "potential" and info["aerodynamic_evidence"] is False
             and info["thermodynamic_seed"] is None and info["error"] is None
             and type(info["returncode"]) is int and info["returncode"] == 0
             and re.fullmatch(r"attempt-[0-9a-f]{32}", scope) and list(folder.iterdir()) == [attempt]
             and _read(attempt / "pressure-initialization.json") == raw
             and _read(attempt / "log.potentialFoam") == log, "startup receipt")
    protected = ("0/p", "0/T", "constant/thermophysicalProperties")
    _require(info["protected_sha256"] == {p: _sha(_read(attempt / "original" / p)) for p in protected}
             == {p: _sha(_read(case / p)) for p in protected}, "thermodynamic inputs")
    original, proposed, applied = (_read(attempt / f"U.{suffix}") for suffix in ("freestream", "potential", "applied"))
    vector = physics.freestream_vector(spec.speed, spec.aoa_deg)
    _, (free,) = native.velocity_internal_vectors(original, require_uniform=True)
    kind, velocities = native.velocity_internal_vectors(proposed)
    _require(free == (vector.ux, vector.uy, vector.uz) and kind == "nonuniform" and len(velocities) == cells
             and _sha(proposed) == info["proposed_velocity_sha256"]
             and _sha(applied) == info["velocity_sha256"] and _read(case / "0/U") == applied,
             "velocity evidence")
    free2 = sum(v * v for v in free)
    peak2 = max(sum(v * v for v in u) for u in velocities)
    limit2 = native.adiabatic_velocity_limit_squared(context, free2)
    accepted = peak2 < limit2
    expected = original
    if accepted:
        text, before = native.velocity_internal_entry(original)
        _, after = native.velocity_internal_entry(proposed)
        expected = (text[:before.start()] + after[0] + text[before.end():]).encode()
    _require(info["maximum_proposed_velocity"] == math.sqrt(peak2)
             and info["maximum_adiabatic_velocity"] == math.sqrt(limit2)
             and info["applied"] is accepted and info["fallback_reason"] == (None if accepted else ENTHALPY_REFUSAL)
             and expected == applied, "enthalpy decision")
    return dict(receipt_sha256=_sha(raw), attempt_directory=scope, applied=accepted,
                fallback_reason=info["fallback_reason"], maximum_proposed_velocity=math.sqrt(peak2),
                maximum_adiabatic_velocity=math.sqrt(limit2), freestream_sha256=_sha(original),
                proposed_velocity_sha256=_sha(proposed), velocity_sha256=_sha(applied),
                potential_log_sha256=_sha(log)), free2, peak2


@dataclass(frozen=True)
class RhoTailProjection:
    context: CompressibleExecution
    scope: str
    digest: str
    mesh_manifest_sha256: str
    version: int = 1


def check_compact_start(case, mesh, airfoil, resolved, outcome, fluid, solver, runner):
    """Rebuild the expected input from the stock wall resolution before potentialFoam."""
    from ..fast_rho_tail_admission import require_rho_tail_solver, rho_tail_stamp

    require_rho_tail_solver(solver)
    spec = outcome.spec
    _require(solver.fast_rho_tail_version == 2 and spec.speed == 90 and airfoil.has_finite_trailing_edge
             and isinstance(runner, BudgetedRunner) and runner.limit(spec) == 900
             and runner.consumed(spec) == 0, "compact scope")
    pin = checked_compact_grid(case, mesh, airfoil, resolved, outcome, fluid)
    stamp = json.loads(_read(case / "constant/numericalExecution.json"))
    _require(stamp.get("fast_rho_tail") == rho_tail_stamp(2) and "fast_gas_selector" not in stamp
             and float(root_entry(_read(case / "system/controlDict").decode(), "endTime")) == 2300,
             "compact controls")
    return pin


def checked_compact_grid(case, mesh, airfoil, resolved, outcome, fluid):
    """Common direct, fresh compact grid proof. The caller owns solver and startup authorization."""
    from .. import pipeline as p
    from ..capabilities import FAST_RHO_COMPACT_MESHER
    from ..models import MeshParams

    spec = outcome.spec
    stock = MeshParams(n_surface=84, n_radial=52, n_wake=40, target_y_plus=40)
    expected = p.resolve_mesh_params(stock, spec, fluid).model_copy(update={"mesher": FAST_RHO_COMPACT_MESHER})
    _require(resolved == expected, "compact wall resolution")
    grid = _mesh(mesh, case, resolved, spec, expected, outcome.engine)
    mesher = get_mesher(FAST_RHO_COMPACT_MESHER)
    key = EngineCache.mesh_key(airfoil, spec.chord, expected, mesher=mesher)
    manifest = json.loads(_read(case / "mesh-evidence/manifest.json"))
    log = _read(case / "mesh-evidence/logs/log.checkMesh")
    _require(re.findall(rb"(?m)^\s*cells:\s*(\d+)\s*$", log) == [str(outcome.n_cells).encode()]
             and re.search(rb"Boundary openness [^\n]+ OK\.", log)
             and re.search(rb"Max cell openness = [^\n]+ OK\.", log)
             and b"Cell volumes OK." in log and b"Face pyramids OK." in log, "compact cell verification")
    _require(grid["direct"] and outcome.n_cells == grid["n_cells"]
             and mesh.name == "recipe-" + key and manifest["source"]["meshCacheKey"] == key
             and manifest["qaVerdict"]["failedChecks"] == 0
             and _read(case / "mesh-evidence/system/blockMeshDict") ==
             mesher.build_dict(airfoil, expected, spec.chord).encode(), "compact mesh")
    return grid["manifest_sha256"]


def prepare_rho_tail_projection(directory, runner, outcome, result, *, compact_pin=None) -> RhoTailProjection:
    """Finite-edge FAST has one cold projection and no alternative mesh."""
    spec = outcome.spec
    if (not isinstance(runner, BudgetedRunner) or runner.limit(spec) != 900
            or not 0 < runner.consumed(spec) < 900 or runner.flow_execution.family != "rhoSimpleFoam"):
        raise InfrastructureError("FAST rho tail refused startup ownership")
    context = runner.flow_execution
    projection, free2, peak2 = _projection(directory, context, spec, outcome.n_cells, result)
    if not projection["applied"]:
        raise InfrastructureError("FAST rho tail refused initialization fallback")
    gate = _projection_gate(context, free2, peak2)
    scope = projection["attempt_directory"]
    receipt = _gate_receipt(projection, gate)
    name = _TAIL_PASS if gate["subsonic"] else _TAIL_REFUSAL
    with (directory / native.PRESSURE_INITIALIZATION_DIR / scope / name).open("xb") as stream:
        stream.write(receipt)
    if gate["subsonic"] is not True:
        raise InfrastructureError("FAST rho tail refused startup local Mach")
    # Like the selector's selected start, pin this job's mesh before CFD.
    try:
        manifest = _read(directory / "mesh-evidence/manifest.json")
    except OSError as exc:
        raise InfrastructureError("Missing FAST rho tail mesh evidence") from exc
    _require(compact_pin is None or _sha(manifest) == compact_pin, "changed compact mesh")
    return RhoTailProjection(context, scope, _sha(receipt), _sha(manifest), 2 if compact_pin else 1)


def verify_rho_tail_projection(directory, outcome):
    """Require the original, successful pre-CFD decision and replay its bytes."""
    from .fast_rho_tail_hold import _member

    proof = outcome.rho_tail_projection
    if not isinstance(proof, RhoTailProjection) or not re.fullmatch(r"attempt-[0-9a-f]{32}", proof.scope):
        raise InfrastructureError("Missing FAST rho tail startup proof")
    source = f"pressure_initialization/{proof.scope}"
    archived = f"openfoam/pressure_initialization/{directory.name}/{proof.scope}"

    def member(name, role):
        return _member(directory, outcome, f"{source}/{name}", f"{archived}/{name}", role)

    # _startup already checks the receipt and U.potential / U.applied.
    for name in ("U.freestream", "original/0/T", "original/0/p", "original/constant/thermophysicalProperties"):
        member(name, "dictionary")
    projection, free2, peak2 = _projection_evidence(
        directory, proof.context, outcome.spec, outcome.n_cells, member("log.potentialFoam", "log"))
    gate = _projection_gate(proof.context, free2, peak2)
    receipt = member(_TAIL_PASS, "quality_evidence")
    if (projection["attempt_directory"] != proof.scope or not projection["applied"] or gate["subsonic"] is not True
            or proof.digest != _sha(receipt) or receipt != _gate_receipt(projection, gate)):
        raise InfrastructureError("Changed FAST rho tail startup proof")


def _mesh(mesh, case, resolved, spec, requested, engine):
    from .. import pipeline as p

    _require(p.shared_mesh_qa_verified(mesh) and p.shared_mesh_evidence_verified(mesh)
             and p.shared_mesh_evidence_verified(case), "unverified mesh")
    raw = _read(mesh / "mesh-evidence/manifest.json")
    manifest = json.loads(raw)
    actual, attempts = manifest["actualMesh"], manifest["attempts"]
    mesher = get_mesher(resolved.mesher)
    identity = p.resolved_mesh_identity(mesh, resolved, mesher, spec.chord)
    attached = case / "constant/polyMesh"
    if attached.is_symlink():
        _require(attached.resolve(strict=True) == (mesh / "constant/polyMesh").absolute(), "mesh attachment")
    else:
        _require(p.resolved_mesh_identity(case, resolved, mesher, spec.chord) == identity, "copied mesh")
    _require(manifest["status"] == "verified" and manifest["source"]["cacheHit"] is False
             and manifest["engine"] == engine.model_dump(mode="json")
             and manifest["resolvedMeshIdentity"] == identity and actual["chordM"] == spec.chord
             and actual["params"] == resolved.model_dump(mode="json")
             and actual["mesher"] == {"name": mesher.name, "cacheVersion": mesher.cache_version}
             and _read(case / "mesh-evidence/manifest.json") == raw and actual["nCells"] > 0
             and attempts[-1]["disposition"] == "accepted" and attempts[-1]["qaVerified"] is True,
             "mesh provenance")
    log = _read(mesh / "log.checkMesh")
    qa = p._parse_check_mesh_output(log.decode())
    marker = json.loads(_read(mesh / p.SHARED_MESH_QA_MARKER))
    _require(_sha(log) == manifest["artifacts"]["checkMeshLog"]["sha256"]
             and marker == manifest["qaVerdict"] and marker["failedChecks"] == qa.failed_checks
             and marker["maxNonOrthogonalityDeg"] == qa.max_non_ortho_deg
             and marker["aspectRatioOnlyFailure"] == qa.aspect_ratio_only_failure
             and marker["maxAspectRatio"] == qa.max_aspect_ratio and marker["highAspectCells"] == qa.high_aspect_cells
             and not qa.negative_volume and qa.max_non_ortho_deg is not None and qa.max_non_ortho_deg >= 0
             and len(p._CHECKMESH_NON_ORTHO_RE.findall(log.decode())) == 1
             and ((qa.failed_checks == 0 and re.search(rb"(?m)^\s*Mesh OK\.\s*$", log))
                  or (qa.failed_checks == 1 and qa.aspect_ratio_only_failure
                      and qa.max_aspect_ratio and qa.high_aspect_cells)), "checkMesh")
    count = re.search(rb"(?m)^\s*cells:\s*(\d+)\s*$", log)
    _require(not count or int(count[1]) == actual["nCells"], "cell count")
    for member in ("points", "faces", "owner", "neighbour", "boundary"):
        _require(any((mesh / "constant/polyMesh" / name).is_file()
                     for name in (member, member + ".gz")), "incomplete polyMesh")
    return dict(mesher=mesher.name, n_cells=actual["nCells"], recipe_sha256=identity["recipeSha256"],
                content_sha256=identity["contentSha256"], manifest_sha256=_sha(raw),
                direct=resolved == requested and len(attempts) == 1 and attempts[0]["attemptNumber"] == 1)


@dataclass
class GasSelection:
    request: PolarRequest
    starts: list[dict] = field(default_factory=list)
    selected: str | None = None
    replacement_built: bool = False
    trigger: str | None = None
    startup_seconds: float = 0.0
    # Private in-memory sources for a second replay of both cold starts.
    # These paths never enter the evidence or identify another job.
    sources: list[tuple[Path, Path]] = field(default_factory=list)
    sealed_selection: bytes | None = None
    # Archive-relative name -> (original path, role, size, hash). Only the
    # refused stock case needs a separate prefix. The selected case uses the
    # normal evidence writer and paths checked by the existing rho guard.
    members: dict[str, tuple[Path, str, int, str]] = field(default_factory=dict)

    def document(self):
        spec, = self.request.cases()
        version = self.request.solver.fast_gas_selector_version
        return _encode(dict(version=version, recipe_id=FAST_GAS_SELECTOR_RECIPE_V2 if version == 2 else FAST_GAS_SELECTOR_RECIPE,
                            **({"trigger": self.trigger} if version == 2 else {}),
                            execution_id=str(self.request.execution_id),
                            request_sha256=_sha(self.request.model_dump_json().encode()),
                            chord=spec.chord, speed=spec.speed, aoa_deg=spec.aoa_deg,
                            selected=self.selected, starts=self.starts))

    def capture(self, case, mesh, *, rejected):
        from .. import pipeline as p

        base = "openfoam/fast_gas_selector/stock" if rejected else "openfoam"
        scope = "" if rejected else f"/{case.name}"
        fingerprints = {}

        def add(source, relative, role):
            raw = _read(source)
            name = f"{base}/{relative}"
            _require(name not in self.members, "duplicate startup member")
            digest = _sha(raw)
            self.members[name] = (source, role, len(raw), digest)
            fingerprints[relative] = (role, len(raw), digest)

        def tree(source, prefix, classify):
            _require(source.is_dir() and not source.is_symlink(), "startup directory")
            for path in source.rglob("*"):
                _require(not path.is_symlink(), "indirect startup member")
                if not path.is_dir():
                    rel = path.relative_to(source)
                    add(path, f"{prefix}/{rel}", classify(rel))

        tree(case / native.PRESSURE_INITIALIZATION_DIR, "pressure_initialization" + scope,
             p._initialization_evidence_role)
        tree(case / "mesh-evidence", "mesh_evidence", lambda _: "mesh_evidence")
        tree(mesh / "constant/polyMesh", "constant/polyMesh", lambda _: "mesh")
        add(case / "pressure-initialization.json",
            ("pressure-initialization.json" if rejected else f"logs/{case.name}/pressure-initialization.json"),
            "quality_evidence")
        add(case / "constant/numericalExecution.json", "constant/numericalExecution.json", "dictionary")
        if rejected:
            tree(case / "0", "0", lambda _: "dictionary")
            tree(case / "system", "system", lambda _: "dictionary")
            for path in (case / "constant").iterdir():
                if path.name not in ("polyMesh", "numericalExecution.json"):
                    add(path, f"constant/{path.name}", "dictionary")
        self.starts[-1]["members_sha256"] = _sha(_encode(fingerprints))
        if self.request.solver.fast_gas_selector_version == 2:
            self.sources.append((case, mesh))

    def stage(self, evidence_dir: Path, entries: list):
        from .. import pipeline as p

        for name, (source, role, size, digest) in self.members.items():
            if not name.startswith("openfoam/fast_gas_selector/stock/"):
                continue
            raw = _read(source)
            _require(len(raw) == size and _sha(raw) == digest, "changed stock evidence")
            target = evidence_dir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as stream:
                stream.write(raw)
            entries.append(p._file_entry(evidence_dir, target, role))
        path = evidence_dir / _SELECTION
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(self.document())
        entries.append(p._file_entry(evidence_dir, path, "quality_evidence"))


def _setup_digest(case, freestream_sha256):
    """The two independent grids may change only the mesh and projected U."""
    files = ("0/p", "0/T", "0/k", "0/omega", "0/nut", "0/alphat",
             "constant/thermophysicalProperties", "constant/turbulenceProperties",
             "constant/aerodynamicReference.json", "system/controlDict", "system/fvSchemes", "system/fvSolution")
    return _sha(_encode({"U.freestream": freestream_sha256, **{name: _sha(_read(case / name)) for name in files}}))


def _decision_v2(projection, gate, *, replacement):
    """Keep the original thermodynamic refusal distinct from an applied, sonic field."""
    if not projection["applied"]:
        _require(not replacement and projection["fallback_reason"] == ENTHALPY_REFUSAL and gate is None,
                 "non-direct or second refusal")
        name, decision = _V2_ENTHALPY, "enthalpy"
    elif gate["subsonic"] is True:
        name = _V2_SEGMENTED_PASS if replacement else _V2_STOCK_PASS
        decision = "none"
    else:
        # A value marginally below 1 rejected by the conservative v1
        # near-sonic guard cannot establish a measured sonic trigger.
        _require(not replacement and 1 <= gate["maximum_local_mach"] < math.inf,
                 "replacement local Mach" if replacement else "stock local Mach")
        name, decision = _V2_SONIC, "stock_sonic"
    return name, decision, _encode(dict(version=2, guard="conserved_total_enthalpy_subsonic_v1",
                                        decision=decision, projection=projection, gate=gate))


def verify_gas_start_v2(selection: GasSelection, index: int, engine, *, cold: bool) -> None:
    """Reconstruct decisions from native files before CFD and before issuing a hold."""
    from .. import pipeline as p

    request = selection.request
    spec, = request.cases()
    context = CompressibleExecution(request.solver.flow_solver_family, request.fluid.gas,
                                    request.flow_state, request.solver.turbulent_prandtl)
    record = selection.starts[index]
    case, mesh = selection.sources[index]
    replacement = index == 1
    rejected = not replacement and selection.trigger != "none"
    if cold or rejected:
        _require(all(path.name in {"0", "system", "constant", "mesh-evidence", "pressure_initialization",
                                   "pressure-initialization.json"} for path in case.iterdir()), "prior physical work")
    resolved = p.resolve_mesh_params(request.mesh, spec, request.fluid)
    if replacement:
        resolved = resolved.model_copy(update={"mesher": SEGMENTED})
    grid = _mesh(mesh, case, resolved, spec, resolved, engine)
    _require(grid["direct"] and _encode(grid) == _encode(record["mesh"])
             and grid["mesher"] == (SEGMENTED if replacement else STOCK), "changed direct grid")
    scope = record["projection"]["attempt_directory"]
    _require(re.fullmatch(r"attempt-[0-9a-f]{32}", scope), "startup attempt")
    attempt = case / native.PRESSURE_INITIALIZATION_DIR / scope
    log = _read(attempt / "log.potentialFoam")
    projection, free2, peak2 = _projection_evidence(case, context, spec, grid["n_cells"], log)
    _require(log.strip() and _encode(projection) == _encode(record["projection"])
             and _setup_digest(case, projection["freestream_sha256"]) == record["setup_sha256"]
             == selection.starts[0]["setup_sha256"], "changed startup inputs")
    gate = _projection_gate(context, free2, peak2) if projection["applied"] else None
    name, decision, receipt = _decision_v2(projection, gate, replacement=replacement)
    _require(_encode(gate) == _encode(record["replacement_gate" if replacement else "stock_gate"])
             and (replacement or decision == selection.trigger)
             and {path.name for path in attempt.glob("*.json")} == {"pressure-initialization.json", name}
             and _read(attempt / name) == receipt and _sha(receipt) == record["decision_sha256"],
             "changed startup decision")
    prefix = "openfoam/fast_gas_selector/stock" if rejected else "openfoam"
    scope_path = "" if rejected else f"/{case.name}"
    member = f"{prefix}/pressure_initialization{scope_path}/{scope}/{name}"
    _require(selection.members.get(member) == (attempt / name, "quality_evidence", len(receipt), _sha(receipt)),
             "missing startup decision")
    if replacement:
        first = selection.starts[0]
        _require(first["projection"]["attempt_directory"] != scope
                 and all(first["mesh"][k] != grid[k] for k in ("recipe_sha256", "content_sha256")),
                 "reused startup")


def _start(selection, case, mesh, resolved, spec, airfoil, runner, outcome, cancel_check, *, replacement):
    from .. import pipeline as p

    request = selection.request
    version = request.solver.fast_gas_selector_version
    p._check_cancel(cancel_check)
    _require(not case.is_symlink() and not any(case.iterdir()), "nonempty cold case")
    dialect = dialect_for_runner(runner)
    patches = get_mesher(resolved.mesher).patches(resolved)
    p._case_builder(runner, airfoil, patches, resolved, spec, request.fluid, request.roughness,
                    request.solver, n_proc=1, dialect=dialect).write(case)
    p._link_mesh(case, mesh, runner)
    purge = runner.application(case, "foamDictionary -entry purgeWrite -set 3 system/controlDict")
    _require(purge.ok and not purge.timed_out, "purgeWrite")
    control = _read(case / "system/controlDict").decode()
    stamp = json.loads(_read(case / "constant/numericalExecution.json"))
    _require(float(root_entry(control, "endTime")) == 2300 and stamp.get("fast_gas_selector") == gas_selector_stamp(version)
             and "fast_rho_tail" not in stamp, "generated controls")
    requested = p.resolve_mesh_params(request.mesh, spec, request.fluid)
    if replacement:
        requested = requested.model_copy(update={"mesher": SEGMENTED})
    grid = _mesh(mesh, case, resolved, spec, requested, outcome.engine)
    _require(grid["direct"] and outcome.n_cells == grid["n_cells"], "indirect or mismatched mesh")
    if replacement:
        first = selection.starts[0]["mesh"]
        _require(grid["direct"] and first["direct"] and grid["mesher"] == SEGMENTED
                 and grid["recipe_sha256"] != first["recipe_sha256"]
                 and grid["content_sha256"] != first["content_sha256"], "replacement identity")
    p._check_cancel(cancel_check)
    before = runner.consumed(spec)
    _require(0 <= before < 900, "remaining allocation")
    if version == 2:
        _require(before == selection.startup_seconds, "startup budget changed")
        setup = _setup_digest(case, _sha(_read(case / "0/U")))
        if replacement:
            _require(setup == selection.starts[0]["setup_sha256"], "replacement setup")
    result = p._potential_initialization(case, runner, patches, dialect, request.solver)
    p._checked_initialization_result(case, result, stage="potentialFoam")
    projection, free2, peak2 = _projection(case, runner.flow_execution, spec, grid["n_cells"], result)
    active = runner.consumed(spec)
    record = dict(mesh=grid, projection=projection, active_seconds=active - before)
    selection.starts.append(record)
    _require(before < active < 900, "startup budget")
    p._check_cancel(cancel_check)
    if version == 2:
        selection.startup_seconds = active
        record["setup_sha256"] = setup
        gate = _projection_gate(runner.flow_execution, free2, peak2) if projection["applied"] else None
        record["replacement_gate" if replacement else "stock_gate"] = gate
        name, decision, receipt = _decision_v2(projection, gate, replacement=replacement)
        attempt = case / native.PRESSURE_INITIALIZATION_DIR / projection["attempt_directory"]
        with (attempt / name).open("xb") as stream:
            stream.write(receipt)
        record["decision_sha256"] = _sha(receipt)
        if not replacement:
            selection.trigger = decision
            if decision != "none":
                return False
    elif not projection["applied"]:
        _require(not replacement and grid["direct"] and grid["mesher"] == STOCK
                 and projection["fallback_reason"] == ENTHALPY_REFUSAL, "non-direct or second refusal")
        return False
    else:
        gate = _projection_gate(runner.flow_execution, free2, peak2)
        if replacement:
            record["replacement_gate"] = gate
        else:
            # V1 preserves the applied projection and refuses a sonic start.
            attempt = case / native.PRESSURE_INITIALIZATION_DIR / projection["attempt_directory"]
            name = _STOCK_PASS if gate["subsonic"] else _STOCK_REFUSAL
            with (attempt / name).open("xb") as stream:
                stream.write(_gate_receipt(projection, gate))
        _require(gate["subsonic"] is True, "replacement local Mach" if replacement else "stock local Mach")
    selection.capture(case, mesh, rejected=False)
    if version == 2:
        for index in range(len(selection.starts)):
            verify_gas_start_v2(selection, index, outcome.engine, cold=True)
    selection.selected = "segmented" if replacement else "stock"
    if version == 2:
        selection.sealed_selection = selection.document()
    return True


def prepare_gas_startup(case, mesh, resolved, airfoil, request, runner, outcome, cancel_check):
    """Run inside the existing serial CPU lease and active-case budget."""
    from .. import pipeline as p

    spec = outcome.spec
    _require(isinstance(runner, BudgetedRunner) and runner.limit(spec) == 900 and runner.consumed(spec) == 0
             and runner.flow_execution.family == "rhoSimpleFoam" and runner.flow_execution.gas == request.fluid.gas
             and runner.flow_execution.state == request.flow_state
             and validate_fast_gas_selector_request(request, airfoil)
             and (spec.chord, spec.speed, spec.aoa_deg) == (request.chord_lengths[0], request.speeds[0], request.aoa.angles[0]),
             "cold owner")
    selection = outcome.gas_selection = GasSelection(request)
    if _start(selection, case, mesh, resolved, spec, airfoil, runner, outcome, cancel_check, replacement=False):
        return mesh, resolved

    # No physical solver has run. The native initializer has exited, written
    # its complete receipt and retained the exact applied U. Preserve the entire case
    # and build a different recipe alongside the original mesh, without cache.
    rejected = mesh / "selector-startup"
    _require(not rejected.exists() and not rejected.is_symlink(), "prior stock case")
    case.rename(rejected)
    case.mkdir()
    selection.capture(rejected, mesh, rejected=True)
    if request.solver.fast_gas_selector_version == 2:
        verify_gas_start_v2(selection, 0, outcome.engine, cold=True)
    alternative = resolved.model_copy(update={"mesher": SEGMENTED})
    mesher = get_mesher(SEGMENTED)
    key = EngineCache.mesh_key(airfoil, spec.chord, alternative, mesher=mesher)
    directory = mesh.parent / f"recipe-{key}"
    _require(not directory.exists() and not directory.is_symlink(), "prior replacement mesh")
    qa_spec = CaseSpec(chord=spec.chord, speed=spec.speed, aoa_deg=0)

    def validate(path, params):
        passed = p.validate_shared_mesh(path, airfoil, params, qa_spec, request.fluid, request.roughness,
                                        request.solver, runner, 1, outcome.quality_warnings)
        _require(passed, "replacement checkMesh")
        return True

    p._check_cancel(cancel_check)
    generated = p.prepare_mesh(directory, airfoil, alternative, spec.chord, mesher, runner,
                               cancel_check=cancel_check, validate=validate)
    selection.replacement_built = True
    outcome.n_cells = generated.n_cells
    _start(selection, case, directory, alternative, spec, airfoil, runner, outcome, cancel_check, replacement=True)
    return directory, alternative


def verify_gas_selection(directory: Path, outcome) -> tuple[str, str]:
    """Bind the pre-solve inputs to exact members even after remote-only upload."""
    from .. import pipeline as p

    proof = outcome.gas_selection
    _require(isinstance(proof, GasSelection) and proof.selected in ("stock", "segmented")
             and proof.replacement_built == (proof.selected == "segmented")
             and proof.members and len(proof.starts) == (2 if proof.replacement_built else 1)
             and proof.starts[0]["mesh"]["direct"] and proof.starts[0]["mesh"]["mesher"] == STOCK,
             "selection scope")
    chosen = proof.starts[-1]
    _require(chosen["projection"]["applied"] is True and chosen["projection"]["fallback_reason"] is None
             and chosen["mesh"]["n_cells"] == outcome.n_cells, "selected projection")
    # Replay the actual velocity vectors against the pinned request before
    # issuing a positive hold. A plausible scalar in a receipt is insufficient.
    request = proof.request
    spec, = request.cases()
    context = CompressibleExecution(request.solver.flow_solver_family, request.fluid.gas,
                                    request.flow_state, request.solver.turbulent_prandtl)
    scope = chosen["projection"]["attempt_directory"]
    _require(re.fullmatch(r"attempt-[0-9a-f]{32}", scope), "selected attempt")
    attempt = directory / native.PRESSURE_INITIALIZATION_DIR / scope
    projection, free2, peak2 = _projection_evidence(
        directory, context, spec, outcome.n_cells, _read(attempt / "log.potentialFoam"))
    gate = _projection_gate(context, free2, peak2)
    _require(_encode(projection) == _encode(chosen["projection"]) and gate["subsonic"] is True,
             "selected local Mach")
    if request.solver.fast_gas_selector_version == 2:
        _require(proof.sealed_selection == proof.document() and len(proof.sources) == len(proof.starts)
                 and proof.sources[-1][0] == directory and (proof.trigger != "none") == proof.replacement_built,
                 "changed v2 selection")
        for index in range(len(proof.starts)):
            verify_gas_start_v2(proof, index, outcome.engine, cold=False)
    elif proof.selected == "segmented":
        first = proof.starts[0]
        _require(first["mesh"]["direct"] and first["mesh"]["mesher"] == STOCK
                 and first["projection"]["applied"] is False
                 and first["projection"]["fallback_reason"] == ENTHALPY_REFUSAL
                 and chosen["mesh"]["direct"] and chosen["mesh"]["mesher"] == SEGMENTED
                 and _encode(chosen.get("replacement_gate")) == _encode(gate), "selection policy")
    else:
        # The versioned receipt is included in members_sha256, the selection
        # digest and the archive. An old stock selection has no such proof.
        member = f"openfoam/pressure_initialization/{directory.name}/{scope}/{_STOCK_PASS}"
        receipt = _gate_receipt(projection, gate)
        _require(proof.members.get(member) == (attempt / _STOCK_PASS, "quality_evidence", len(receipt), _sha(receipt)),
                 "stock projection receipt")
    bundles = [a for a in outcome.evidence_artifacts if a.kind == "engine_bundle"]
    _require(len(bundles) == 1 and bundles[0].metadata.get("evidenceBase") == "a0/evidence", "archive scope")
    removed = bundles[0].metadata.get("rawLocalEvidenceDisposition") == "removed"
    expected = dict(proof.members)
    raw = proof.document()
    expected[_SELECTION] = (None, "quality_evidence", len(raw), _sha(raw))
    seen = set()
    for artifact in outcome.evidence_artifacts:
        name = artifact.path.removeprefix("a0/evidence/")
        if name not in expected:
            _require(not name.startswith("openfoam/fast_gas_selector/"), "unknown selector member")
            continue
        path, role, size, digest = expected[name]
        _require(artifact.path == "a0/evidence/" + name and name not in seen
                 and artifact.kind == p._artifact_kind_for_role(role) and artifact.role == role
                 and artifact.byte_size == size and artifact.sha256 == digest, "archive binding")
        if path is not None:
            _require(_sha(_read(path)) == digest, "changed startup member")
        # A verified remote-only handoff may have removed the unpacked
        # copies. Source and manifest fingerprints remain mandatory above.
        local = directory / artifact.path
        if not removed or local.exists() or local.is_symlink():
            _require(_sha(_read(local)) == digest, "changed archived startup member")
        seen.add(name)
    _require(seen == expected.keys(), "missing selector member")
    return proof.selected, _sha(raw)
