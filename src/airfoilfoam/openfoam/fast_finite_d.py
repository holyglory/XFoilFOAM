"""One authorized, cold finite-edge method D trajectory and its archived proof."""
from __future__ import annotations

from contextlib import nullcontext
import json
import math
import os
from pathlib import Path
import re
from typing import NoReturn

from ..fast_finite_d_admission import finite_d_stamp, validate_finite_d_request
from ..material_domain import check_material_domain
from ..models import FastFiniteDHoldGuard
from . import fast_gas_fields, fast_rho_tail_hold as hold, finite_d_access, finite_d_flux as flux
from .budget import BudgetedRunner
from .fast_gas_selector import checked_compact_grid
from .finite_d_fields import Grid
from .finite_d_flux import read, require, sha
from .rans_hold import HOLD_MARKER, hold_dictionaries, latest_iteration, root_entry
from .runner import HardSolverError, InfrastructureError, LocalRunner, MaterialDomainError


_PREFIX = "openfoam/fast_finite_d"
# Independent byte pins common to both matched studies at zero incidence.
# Only numericalExecution acquires a new recipe-specific provenance record.
_PINS = {
    "0/T": "5d423d08bfbcbbb3a41df56f82121747feeb3a56337a69624b0c7eadf1bcabb4",
    "0/alphat": "8ee668dad8bb7fc68f87353a06d52b39498c265f200f4049066df2a558f7dd88",
    "0/k": "017f2b4fd891920697d97637287e97cb4535c4060044bc58f24864d86dc1e5ae",
    "0/nut": "573034f74252789a60f52398c1d7916cd878928417ce6036d6b7710b397bf6f6",
    "0/omega": "65536430610a861a9d2335119542e6389e684b30d0be00c9fdbb0b9e106bbfa5",
    "0/p": "24edecbb534674d9808997dc5b9f7df9ab4266a5d9243ae4d331d2ddbbffa8bf",
    "constant/aerodynamicReference.json": "7c9ea4f34affe690175ea38f97ae0a2e5a3ba614f10944f8bf3d053fb3e2816f",
    "constant/thermophysicalProperties": "9b9014d3014e0447ac9da38e76c4dce2fef9bc7ce505c722f8b93f7d842ac017",
    "constant/turbulenceProperties": "715e0eeca9b86f0a29f14fd80c71ace3acd9b18558d004f8b995c6adb29d319d",
    "freestream_U": "1ddd5c7126a7dbe1db5bb83b3fd82c71d7e5413ef27e06d2295757070eb3e53f",
    "system/fvSchemes": "167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c",
    "system/fvSolution": "e15dc83c4da1e7321e83c66d9b71ace6741ce6a7229293a8e403418c8b729163",
}
_CONTROLS = {
    0.05: "7295da8e78333071dcc72704d7d166734158bc0d0b19e4a1c03c8370717e17ac",
    0.1: "881d06304be71c60600119ebe96ffd2ad2a4a9c1ed7a25df6b5a45bd80858456",
    0.5: "a24eeab06db1b546ce9f2bf8f8afd6ee0d29a0f14a99692a82ea948d55f700e1",
    1: "84f9b18f2b1c6a2ed44597f620121875118e9427ecdd25bbf79d5f726ca335cd",
}


def _encode(data) -> bytes:
    return (json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def _initial_control(case, chord, generated):
    # The 2606 utility normally reformats the file. Accept only the reviewed
    # bytes or the verbatim generated control with that one root value changed.
    control = read(case / "system/controlDict")
    settings = {
        "startFrom": "startTime", "startTime": "0", "stopAt": "endTime", "endTime": "2300",
        "deltaT": "1", "writeControl": "timeStep", "writeInterval": "2300", "purgeWrite": "3",
    }
    require(root_entry(generated.decode(), "purgeWrite") == "0"
            and all(root_entry(control.decode(), key) == value for key, value in settings.items())
            and (sha(control) == _CONTROLS[chord]
                 or control == root_entry(generated.decode(), "purgeWrite", 3).encode()),
            "control dictionary")
    return control


def _times(case):
    times = set()
    for entry in case.iterdir():
        if re.fullmatch(r"[0-9eE+.\-]+", entry.name):
            require(entry.is_dir() and not entry.is_symlink() and re.fullmatch("0|[1-9][0-9]{0,3}", entry.name)
                    and int(entry.name) <= 2300, "time directory")
            times.add(int(entry.name))
    require(0 in times and len(times) <= 1 + 12, "retained time inventory")
    return times


def _fields(case, step):
    source = case / str(step)
    require(not any(os.path.lexists(source / (key + ".gz")) for key in ("U", "p", "T")), "ambiguous fields")
    return {key: read(source / key) for key in ("U", "p", "T")}


class FiniteDRunner(BudgetedRunner):
    """Keep the original single budget and measure only its physical commands."""

    trajectory = None

    def __init__(self, inner, request, store):
        require(isinstance(inner, LocalRunner) and request.resources.case_solver_budget_seconds == 900,
                "registered serial worker")
        super().__init__(inner, request.resources.case_solver_budget_seconds)
        job = str(request.execution_id)
        self.root = store.job_dir(job)
        self.registration = store.submission_dir(job)
        self.signature = sha(request.model_dump_json().encode())
        self.request = request.model_copy(deep=True)
        self.original = request.model_dump_json(indent=2).encode()
        self.check_owner()

    def check_owner(self):
        dispatch = self.registration / ".submission-dispatching.json"
        require(dispatch.is_file() and not os.path.lexists(self.registration / ".submission-cancelled.json")
                and not os.path.lexists(self.root / "cancelled"), "missing dispatch or cancelled execution")
        receipt = json.loads(read(dispatch))
        require(self.root.name == str(self.request.execution_id)
                and sha(self.request.model_dump_json().encode()) == self.signature
                and read(self.root / "request.json") == self.original
                and type(receipt["version"]) is int and receipt["version"] == 1
                and receipt["state"] == "dispatching" and receipt["job_id"] == self.root.name
                and receipt["request_sha256"] == self.signature, "registered execution")

    def solver(self, case_dir, app, n_proc, timeout=7200, restart=False, monitor=None):
        run = self.trajectory
        require(run is not None and run.case == case_dir and app == "rhoSimpleFoam" and n_proc == 1
                and monitor is None and restart is bool(run.calls) and len(run.calls) < 12,
                "unowned command or second cold start")
        self.check_owner()
        before = self.consumed(run.spec)
        require(len(self.snapshot()) == 1 and self.limit(run.spec) == 900 and 0 <= before < 900
                and before == (run.calls[-1]["after"] if restart else 0), "physical clock")
        control, solution = run.check_launch(restart)
        record = dict(restart=restart, before=before, solution_sha256=sha(solution), control_sha256=sha(control))
        run.calls.append(record)
        with nullcontext() if restart else finite_d_access.observe(case_dir) as events:
            result = super().solver(case_dir, app, n_proc, timeout, restart, monitor)
        record.update(after=self.consumed(run.spec), exit=result.returncode, timed_out=result.timed_out,
                      stdout_sha256=sha(result.stdout.encode()))
        if not restart:
            run.events = events
            (case_dir / "log.a0").write_bytes(result.stdout.encode())
            self.check_stopped_command(case_dir, result)
        # Hold segments are checked by complete_rans_hold immediately after
        # it records the command output, before any subsequent invocation.
        return result

    def check_stopped_command(self, case_dir, result):
        run = self.trajectory
        record = run.calls[-1]
        if not result.ok or result.timed_out:
            return
        check_material_domain(case_dir, result)
        require(record["before"] < record["after"] < 900 and result.command == "rhoSimpleFoam"
                and record["stdout_sha256"] == sha(result.stdout.encode())
                and record["control_sha256"] == sha(read(case_dir / "system/controlDict"))
                and record["solution_sha256"] == sha(read(case_dir / "system/fvSolution")), "command or clock drift")
        if not record["restart"]:
            require(finite_d_access.complete(run.events)
                    and re.search(r"(?m)^Starting time loop\n[\s\S]*?^Time = 1\n", result.stdout),
                    "unproven primary field reads")
        if re.search(r"out of temperature range", result.stdout, re.I):
            raise MaterialDomainError("FAST finite D temperature intervention")
        if hold._PRESSURE.search(result.stdout) or re.search(r"pressureControl\s*:", result.stdout, re.I):
            raise HardSolverError("FAST finite D pressure intervention")
        run.snapshot()


class FiniteDRun:
    """One local owner from the first mesh link to the immutable attempt archive."""

    @classmethod
    def prepare(cls, runner, case, mesh, airfoil, resolved, outcome, solver, generated_control):
        require(isinstance(runner, FiniteDRunner) and runner.trajectory is None
                and runner.inner.fast_rho_startup_case is None and case.parent == runner.root / "cases"
                and mesh.parents[1] == runner.root / "meshes" and _times(case) == {0}, "cold case")
        source, spec = runner.request, outcome.spec
        require(validate_finite_d_request(source, airfoil) and source.solver == solver
                and spec.chord == source.chord_lengths[0] and spec.speed == 166 and spec.aoa_deg == 0
                and runner.consumed(spec) == 0 and runner.limit(spec) == 900, "registered scope")
        runner.check_owner()
        pin = checked_compact_grid(case, mesh, airfoil, resolved, outcome, source.fluid)
        poly = {key: read(mesh / "constant/polyMesh" / key) for key in flux.GRID}
        grid = Grid(poly, spec.chord)
        require(len(grid.centres) == outcome.n_cells, "mesh cell inventory")
        control = _initial_control(case, spec.chord, generated_control)
        run = cls(case, spec, grid, runner, pin, control)
        run.initialize(poly)
        runner.trajectory = run
        return run

    def __init__(self, case, spec, grid, runner, pin, control):
        self.case, self.spec, self.grid = case, spec, grid
        self.context, self.pin = runner.flow_execution, pin
        self.control = control
        self.solution = read(case / "system/fvSolution")
        self.free = read(case / "0/U")
        self.stamp = read(case / "constant/numericalExecution.json")
        self.calls, self.events, self.snapshots = [], [], {}
        self.record = {
            "recipe": finite_d_stamp(), "execution_id": runner.root.name, "request_sha256": runner.signature,
            "mesh_manifest_sha256": pin, "control_sha256": sha(control), "numerical_sha256": sha(self.stamp),
            "inputs": _PINS, "calls": self.calls, "fields": self.snapshots,
        }

    def initialize(self, poly):
        stamp = json.loads(self.stamp)
        require(stamp.get("fast_finite_d") == finite_d_stamp() and "fast_rho_tail" not in stamp
                and "fast_gas_selector" not in stamp and stamp["solver_family"] == "rhoSimpleFoam"
                and stamp["physical_time_history"] is False and stamp["time_coordinate"] == "steady_iterations"
                and stamp["compressible_startup"] == "uniform_freestream"
                and stamp["compressible_farfield_boundary"] == "static_freestream", "recipe stamp")
        self.check_inputs(self.solution)
        _, (self.inlet,) = flux.native.velocity_internal_vectors(self.free, require_uniform=True)
        require(self.inlet == (166., 0., 0.), "inlet direction")
        self.record["poly"] = {name: sha(raw) for name, raw in poly.items()}
        self.record["uniform"] = self.grid.evaluate(_fields(self.case, 0), 0, self.context.gas, self.inlet)
        imposed, report = flux.generate(self.grid, self.spec.chord, self.context, self.free)
        self.record["startup"] = report
        self.pins = flux.publish(self.case, self.free, imposed)
        self.record["startup_files"] = self.pins
        self.snapshot()

    def check_inputs(self, solution):
        require(not any(os.path.lexists(self.case / name) for name in (
            "pressure_initialization", "pressure-initialization.json", "log.potentialFoam",
        )), "alternative initialization")
        for name, expected in _PINS.items():
            raw = self.free if name == "freestream_U" else self.solution if name == "system/fvSolution" else read(self.case / name)
            require(sha(raw) == expected, "changed " + name)
        require(read(self.case / "constant/numericalExecution.json") == self.stamp
                and read(self.case / "system/fvSolution") == solution
                and sha(read(self.case / "mesh-evidence/manifest.json")) == self.pin, "case drift")

    def check_launch(self, restart):
        control, solution = self.control, self.solution
        if restart:
            current = latest_iteration(self.case)
            require(current and current + 200 <= 2300 and current in self.snapshots, "hold endpoint")
            control, solution = (v.encode() for v in hold_dictionaries(
                control.decode(), solution.decode(), current + 200, 200))
        else:
            require(_times(self.case) == {0}, "non-cold start")
        self.check_inputs(solution)
        self.check_grid()
        require(read(self.case / "system/controlDict") == control, "unbounded launch")
        self.snapshot()
        return control, solution

    def check_grid(self):
        mesh = (self.case / "constant/polyMesh").resolve(strict=True)
        poly = {key: read(mesh / key) for key in flux.GRID}
        require({name: sha(raw) for name, raw in poly.items()} == self.record["poly"], "changed grid")
        return poly

    def snapshot(self):
        expanded = flux.readback(self.case, self.pins)
        require({name: sha(raw) for name, raw in expanded.items()} == self.record["startup"]["expanded_sha256"],
                "changed initial fields")
        for step in sorted(_times(self.case)):
            raw = _fields(self.case, step)
            if step == 0:
                raw["U"] = expanded["U"]
            if step in self.snapshots:
                require(self.snapshots[step]["sha256"] == {k: sha(v) for k, v in raw.items()}, "stored time drift")
            else:
                self.snapshots[step] = self.grid.evaluate(raw, step, self.context.gas, self.inlet)

    def document(self):
        return _encode(dict(self.record, field_access=self.events))

    def members(self):
        yield "startup.json", "quality_evidence", self.document()
        yield "U.freestream", "dictionary", self.free
        for name in (*self.pins, "T", "p", "k", "omega", "nut", "alphat"):
            raw = read(self.case / "0" / name)
            expected = self.pins[name] if name in self.pins else _PINS["0/" + name]
            require(sha(raw) == expected, "initialization drift")
            yield "0/" + name, "dictionary", raw

    def stage(self, evidence_dir, entries):
        from ..pipeline import _file_entry

        for name, role, data in self.members():
            path = evidence_dir / _PREFIX / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(data)
            entries.append(_file_entry(evidence_dir, path, role))

    def verify_startup(self, case, outcome):
        require(case == self.case and self.spec == outcome.spec and outcome.finite_d_run is self
                and finite_d_access.complete(self.events) and self.calls, "startup identity")
        self.check_inputs(self.solution)
        require(read(case / "system/controlDict") == self.control, "unrestored control")
        self.snapshot()
        require(latest_iteration(case) == outcome.iterations == max(self.snapshots), "field endpoint")
        for name in ("constant/numericalExecution.json", "system/controlDict", *(
                key for key in _PINS if key.startswith(("system/", "constant/")))):
            fast_gas_fields._member(case, outcome, name, "openfoam/" + name, "dictionary")
        # The common hold verifier binds each request marker to its exact
        # log. Also bind the actual launch dictionaries to that same marker.
        def member(folder, name):
            path = f"system/ransHold/{folder.name}/{name}"
            return fast_gas_fields._member(case, outcome, path, "openfoam/" + path, "dictionary")

        continuations = {}
        for folder in (case / "system/ransHold").glob("*"):
            require(len(continuations) < 11, "excess hold dictionaries")
            end = json.loads(member(folder, "request.json"))["requested_end_iteration"]
            require(end not in continuations, "duplicate hold endpoint")
            control, solution = member(folder, "controlDict"), member(folder, "fvSolution")
            require(int(root_entry(control.decode(), "endTime")) == end, "hold dictionary endpoint")
            continuations[end] = sha(control), sha(solution)
        require([continuations[key] for key in sorted(continuations)] ==
                [(cmd["control_sha256"], cmd["solution_sha256"]) for cmd in self.calls[1:]], "hold dictionaries")
        # Reconstruct the mass flux from the exact mesh again. Never trust a
        # hash of an initial field without also proving how it was obtained.
        poly = self.check_grid()
        expected, report = flux.generate(Grid(poly, self.spec.chord), self.spec.chord, self.context, self.free)
        require(report == self.record["startup"] and expected == flux.readback(case, self.pins), "startup replay")
        base = "a0/evidence/" + _PREFIX + "/"
        actual = [a for a in outcome.evidence_artifacts if a.path.startswith(base)]
        bundle, = [a for a in outcome.evidence_artifacts if a.kind == "engine_bundle"]
        members = list(self.members())
        require(len(members) == len(actual), "startup inventory")
        for name, role, data in members:
            item, = [a for a in actual if a.path == base + name]
            kind = "field_data" if role == "quality_evidence" else role
            require(item.kind == kind and item.role == role and item.byte_size == len(data)
                    and item.sha256 == sha(data), "startup archive")
            copy = case / item.path
            if bundle.metadata.get("rawLocalEvidenceDisposition") != "removed" or os.path.lexists(copy):
                require(read(copy) == data, "retained startup copy")
        return True

    def verify_clock(self, runner, stdout):
        runner.check_owner()
        require(self is runner.trajectory and runner.limit(self.spec) == 900
                and 0 < runner.consumed(self.spec) < 900 and self.calls, "budget ownership")
        commands = re.split(rf"\n{HOLD_MARKER} [^\n]+\n", stdout)
        prior = 0
        for i, (body, command) in enumerate(zip(commands, self.calls, strict=True)):
            require(command["exit"] == 0 and not command["timed_out"] and command["restart"] is bool(i)
                    and command["stdout_sha256"] == sha(body.encode())
                    and command["before"] == prior < command["after"] < 900, "physical history")
            prior = command["after"]
        require(prior == runner.consumed(self.spec), "unmatched billable time")


def _verify_cap_archive(directory, outcome):
    """Bind the rejected attempt's entire inventory to the locally sealed generation."""
    from ..evidence_store import EvidenceStoreError, verify_local_archive_manifest_members

    base = "a0/evidence/"
    manifest, = [a for a in outcome.evidence_artifacts if a.kind == "manifest"]
    bundle, = [a for a in outcome.evidence_artifacts if a.kind == "engine_bundle"]
    require(manifest.path == base + "evidence_manifest.json" and bundle.path == base + "engine_evidence.tar.zst",
            "cap archive scope")
    raw = read(directory / manifest.path)
    path = directory / bundle.path
    require(sha(raw) == manifest.sha256 and len(raw) == manifest.byte_size
            and path.resolve(strict=True) == path.absolute() and path.is_file()
            and path.stat().st_nlink == 1 and path.stat().st_size == bundle.byte_size, "cap archive identity")
    files = json.loads(raw)["files"]
    members = {(base + f["path"], f["role"], f["byteSize"], f["sha256"]) for f in files}
    require(len(members) == len(files) == len(outcome.evidence_artifacts) - 2
            and members == {(a.path, a.role, a.byte_size, a.sha256) for a in outcome.evidence_artifacts
                            if a.kind not in ("manifest", "engine_bundle")}, "cap archive inventory")
    try:
        record, count = verify_local_archive_manifest_members(path, expected_manifest=raw)
    except EvidenceStoreError as exc:
        raise InfrastructureError("Unverified FAST finite D cap archive") from exc
    require(record.stored_sha256 == bundle.sha256 and record.stored_size == bundle.byte_size
            and count == len(files), "cap archive contents")


def _reject_primary_cap(directory, outcome, stdout, coefficient, run, runner) -> NoReturn:
    """A stable force window can reach this guard without a native SIMPLE stop.

    The common verifier has already authenticated the clock, cold start, log
    and window. Only an uninterrupted primary can prove this negative result.
    Never construct a positive guard from a trajectory missing its marker.
    """
    cap = finite_d_stamp()["maximum_iterations"]
    cert = outcome.rans_hold_certificate
    require(outcome.iterations == cap and len(run.calls) == 1 and set(run.snapshots) == {0, cap}
            and HOLD_MARKER not in stdout and not any(directory.glob("log.ransHold.*"))
            and not os.path.lexists(directory / "system/ransHold"), "ambiguous SIMPLE stop")
    log = stdout.rstrip()
    require(log.endswith("\nEnd") and log.count("\nEnd") == 1, "incomplete cap log")
    steps = re.split(r"(?m)^Time = (\d+)\n", log[:-4])
    require(len(steps) == 2 * cap + 1 and log.count("\nTime = ") == cap, "incomplete cap timeline")
    header = steps[0]
    hold._header(header)
    require(re.findall(r"(?im)^.*\b(?:SIMPLE|converg\w*)\b.*$", header) == ["SIMPLE: convergence criteria"]
            and re.findall(r"(?m)^ +field (\w+)\s+tolerance (\S+)$", header) ==
            [(name, "0.0001") for name in ("p", "U", "e", "k", "omega")], "cap convergence criteria")
    for step in range(1, cap + 1):
        require(steps[2 * step - 1] == str(step), "cap timeline")
        bounded = hold._step(steps[2 * step])
        require(not bounded or step < cert.start_iteration, "limited final cap window")
    hold._forces(directory, outcome, coefficient, [0], cert)
    require(outcome.cd > 0, "cap drag")
    hold._final_y_plus(directory, outcome, cap)
    _compact_fields(directory, outcome, cert, run)
    _verify_cap_archive(directory, outcome)
    runner.check_owner()
    raise HardSolverError(f"FAST finite D reached the {cap}-iteration cap without native SIMPLE convergence")


def _compact_fields(directory, outcome, window, run):
    end = window.end_iteration
    peak, sonic = fast_gas_fields.final_mach(directory, outcome, end, run.context.gas, run.pin, compact=True)
    require(not sonic and math.isclose(peak, run.snapshots[end]["cells"]["max_mach"], rel_tol=1e-14),
            "independent Mach replay")
    return dict(max_local_mach=peak, sonic_cells=0, **hold.compact_members(directory, outcome, window))


def guard_finite_d_hold(directory, outcome, stdout, coefficient, runner):
    """Emit the distinct positive proof only after archived, post-hold replay."""
    run = outcome.finite_d_run
    require(isinstance(runner, FiniteDRunner) and isinstance(run, FiniteDRun)
            and outcome.fast_rho_tail_hold_guard is None and outcome.rho_tail_projection is None
            and outcome.fast_gas_selector_hold_guard is None and outcome.gas_selection is None
            and outcome.fast_wake_hold_guard is None and not outcome.first_order_fallback, "competing recipe")
    if hold._material_failure(directory, stdout):
        raise MaterialDomainError("FAST finite D material domain violation")
    if not outcome.converged or not outcome.rans_hold_certificate:
        raise HardSolverError("FAST finite D has no certified hold")
    try:
        run.verify_clock(runner, stdout)
        try:
            proof, reason = hold.prove_rho_hold(directory, outcome, stdout, coefficient, run.verify_startup)
        except hold._MissingSimpleConvergence:
            _reject_primary_cap(directory, outcome, stdout, coefficient, run, runner)
        if proof is None:
            raise HardSolverError("FAST finite D refused " + reason)
        outcome.fast_finite_d_hold_guard = FastFiniteDHoldGuard(
            **proof.model_dump(), startup_sha256=sha(run.document()), mesh_manifest_sha256=run.pin,
            **_compact_fields(directory, outcome, proof, run),
        )
    except (hold._Unproven, OSError, ValueError, TypeError, KeyError, IndexError, ArithmeticError) as exc:
        raise InfrastructureError("Unverified FAST finite D hold evidence") from exc
