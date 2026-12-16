"""Private native startup diagnostic; run only through test.goe324-precalc.

This interrupts real solves after startup proof, never publishes a polar, and
never substitutes the private safety deadline for scientific acceptance.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time


CHANGE = "2654c6ef3256e7bfb83b15d785b6bdaebe701ef2"
NAME = "goe324-precalc-private"
ROOT = Path(".codex-artifacts") / NAME
DRIVER = Path("scripts/dev/verify-goe324-precalc.py")
COMPOSE = Path("compose.goe324-precalc-private.yml")
PRIVATE_FILES = (DRIVER, COMPOSE, Path(".devcoordinator.toml"))
AIRFOIL_NAME = "GOE 324 (HANSA-BRANDENBURG)"
REQUEST_ANGLES = [float(angle) for angle in range(-5, 3)]
EXPECTED_ENGINE = {"family": "openfoam", "distribution": "opencfd", "version": "2606",
                   "numerics_revision": "2", "adapter_contract_version": 1}
ANGLES = [-5.0, -4.0]
RANKS = 4
PRIVATE_CASE_SECONDS = 900
EXPECTED_STARTUP = {"uid": 1000, "gid": 1003,
                    "python": "/opt/airfoilfoam-venv/bin/python",
                    "python_prefix": "/opt/airfoilfoam-venv", "umask": "0002",
                    "mpi_plm": "isolated"}
PINS = {
    "request.json": (6599, "a4dabb45d55acb3907b49c3d4b1cc8f7eacdb90384a9d938fea2576f64febb33"),
    "mesh/constant/polyMesh/boundary": (1454, "144548944da733fd16011771f46a56a84277817c96ec6b62175b4c7901ee4517"),
    "mesh/constant/polyMesh/faces": (3252405, "5fd0ae0e3efc94f65bff8a44f166c4241753ff7be4fb58373ef4b790e7de8cd8"),
    "mesh/constant/polyMesh/neighbour": (346577, "aac8e64a551ee49dedc8d63bb59e7168d2396c678953cabf5c51bc06a74c37d2"),
    "mesh/constant/polyMesh/owner": (698296, "a40220cabe4dc42a57933e6337072c40ec91b1a2bef8134ed90f42e617d3dc6d"),
    "mesh/constant/polyMesh/points": (3336668, "37aaeb4a62dccd82db535bcdd0fb7cf99e8790303ba980acbbd4bdc006306274"),
    "mesh/constant/polyMesh/sets/highAspectRatioCells": (3558, "2953a429e4248fdee1df0f1526ded64a91563efaca2439654db0984d4331acc3"),
}


def record(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise RuntimeError(f"Unavailable regular input/artifact: {path}")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"bytes": path.stat().st_size, "sha256": digest}


def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n")
    temp.replace(path)


def read(path):
    return json.loads(Path(path).read_text())


def sources(root):
    """The production provenance manifest, including all candidate adapter files."""
    root = Path(root)
    paths = [root / "pyproject.toml"]
    paths += [p for p in (root / "src").rglob("*") if p.is_file()
              and not {"__pycache__", ".serena"}.intersection(p.parts)
              and not any(part.endswith(".egg-info") for part in p.parts)
              and p.suffix not in {".pyc", ".pyo"}]
    digest = hashlib.sha256()
    manifest = {}
    for path in sorted(paths, key=lambda p: p.relative_to(root).as_posix()):
        name = path.relative_to(root).as_posix()
        manifest[name] = record(path)
        digest.update(name.encode() + b"\0" + path.read_bytes() + b"\0")
    return {"sha256": digest.hexdigest(), "files": manifest}


def pinned_inputs(root):
    root = Path(root).resolve()
    actual = {}
    for name, (size, sha) in PINS.items():
        path = root / name
        if not path.resolve().is_relative_to(root):
            raise RuntimeError(f"Input escaped its fixture: {name}")
        actual[name] = record(path)
        if actual[name] != {"bytes": size, "sha256": sha}:
            raise RuntimeError(f"Pinned input differs: {name}")
    return actual


def mesh_identity(case):
    return {name: record(Path(case) / name.removeprefix("mesh/"))
            for name in PINS if name.startswith("mesh/")}


def coordinator(operation, params, *, absent=False, timeout=90):
    result = subprocess.run(
        ["devcoordinator2", "--client", "codex", "call", operation, "--params", json.dumps(params)],
        capture_output=True, text=True, timeout=timeout,
    )
    response = json.loads(result.stdout)
    if not response.get("ok"):
        error = response.get("error", {})
        if absent and error.get("code") == "deployment_not_found":
            return None
        raise RuntimeError(f"Coordinator {operation}: {error.get('code')}: {error.get('message')}")
    if result.returncode:
        raise RuntimeError(f"Coordinator {operation} exited {result.returncode}")
    return response["data"]


def host_owner():
    for key in ("DEVCOORDINATOR_RUN_ID", "DEVCOORDINATOR_CHECK_NAME", "DEVCOORDINATOR_DIAGNOSTIC_FD"):
        if not os.environ.get(key):
            raise RuntimeError("Unavailable outside an admitted Coordinator check")
    os.fstat(int(os.environ["DEVCOORDINATOR_DIAGNOSTIC_FD"]))
    return {"run_id": os.environ["DEVCOORDINATOR_RUN_ID"], "path": str(Path.cwd().resolve())}


def owned(current, *, source_check=True):
    root = Path(current["path"]) / ROOT
    owner = read(root / "input/owner.json")
    if owner["check_owner"] != current:
        raise RuntimeError("Private fixture belongs to another run or checkout")
    if source_check:
        if sources(Path.cwd()) != read(root / "input/source.json"):
            raise RuntimeError("Candidate application source changed after capture")
        if {str(p): record(p) for p in PRIVATE_FILES} != owner["private_files"]:
            raise RuntimeError("Private driver, Compose file, or graph changed after capture")
        if record(root / "input/driver.py") != owner["private_files"][str(DRIVER)]:
            raise RuntimeError("Captured private driver differs")
        if sources(root / "input/app")["sha256"] != owner["application_source_sha256"]:
            raise RuntimeError("Captured application source differs")
        pinned_inputs(root / "input")
    return root, owner


def prepare(current):
    supplied = os.environ.get("GOE324_PRECALC_INPUT")
    if not supplied:
        raise RuntimeError("Unavailable: GOE324_PRECALC_INPUT must name the governed read-only fixture")
    inputs = pinned_inputs(supplied)  # No fallback geometry, request, or mesh.
    subprocess.run(["git", "merge-base", "--is-ancestor", CHANGE, "HEAD"], check=True)
    root = Path(current["path"]) / ROOT
    if root.exists() or root.is_symlink():
        raise RuntimeError("Preserve previous evidence: private fixture already exists")
    ref = {"path": current["path"], "name": NAME}
    if coordinator("deployment.status", ref, absent=True) is not None:
        raise RuntimeError("Private deployment already exists; no runtime was adopted")
    source = sources(Path.cwd())
    owner = {"check_owner": current, "change": CHANGE,
             "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
             "application_source_sha256": source["sha256"],
             "private_files": {str(p): record(p) for p in PRIVATE_FILES}}
    root.mkdir(parents=True, mode=0o700)
    for name in ("input", "output", "receipt"):
        (root / name).mkdir()
    write(root / "input/owner.json", owner)
    for name in PINS:
        target = root / "input" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(Path(supplied) / name, target)
    for name in source["files"]:
        target = root / "input/app" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(name, target)
    driver = root / "input/driver.py"
    shutil.copyfile(DRIVER, driver)
    write(root / "input/source.json", source)
    if sources(Path.cwd()) != source or sources(root / "input/app") != source:
        raise RuntimeError("Source changed while capturing the integrated candidate")
    if record(driver) != owner["private_files"][str(DRIVER)] or pinned_inputs(root / "input") != inputs:
        raise RuntimeError("Private input copy differs")
    owned(current)
    write(root / "receipt/inputs.json", {"owner": owner, "pins": inputs})
    print(json.dumps({"prepared": True, "source_sha256": source["sha256"]}), flush=True)


def fresh_proof(case, start, pipeline, output, *, settled=False):
    """Only live transient files count; retained SIMPLE output is never searched."""
    # Use the integrated filename/generation selector, without its display
    # reader's non-finite filtering or restart-row repair.
    coefficients = pipeline._coeff_files(case)
    if not coefficients:
        return None
    segments = []
    for path in (case / "postProcessing/forceCoeffs1").iterdir():
        try:
            value = float(path.name)
        except ValueError:
            continue
        if math.isfinite(value):
            segments.append(path)
    if {path.parent for path in coefficients} != set(segments):
        return None  # An ambiguous or incomplete segment cannot borrow an older pass.
    rows = []
    header = None
    for coefficient in coefficients:
        if not re.fullmatch(r"coefficient(?:_[0-9]+)?\.dat", coefficient.name):
            raise RuntimeError("Wrong force filename family for the pinned OpenCFD runtime")
        if float(coefficient.parent.name) < start:
            raise RuntimeError("SIMPLE history contaminated the live transient force path")
        segment_rows = []
        segment_header = None
        with coefficient.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n"):
                    if settled:
                        raise RuntimeError("Interrupted transient retained a partial force row")
                    continue  # OpenFOAM may still be writing this row.
                text = line.decode("ascii").strip()
                if text.startswith("#"):
                    columns = text.lstrip("#").split()
                    if columns and columns[0] == "Time":
                        if segment_header is not None and columns != segment_header:
                            raise RuntimeError("Native force column identity changed")
                        segment_header = columns
                    continue
                if not text:
                    continue
                if (segment_header is None or not {"Time", "Cl", "Cd"}.issubset(segment_header)
                        or not {"Cm", "CmPitch"}.intersection(segment_header)):
                    raise RuntimeError("Native force column identity is missing")
                values = [float(value) for value in text.split()]
                if len(values) != len(segment_header) or not all(map(math.isfinite, values)):
                    raise RuntimeError("Malformed or non-finite real transient force row")
                if values[0] < float(coefficient.parent.name):
                    raise RuntimeError("Transient force row predates its segment")
                if segment_rows and values[0] <= segment_rows[-1][0]:
                    raise RuntimeError("Transient force time did not advance strictly")
                segment_rows.append(values)
        if not segment_rows:
            return None
        if header is not None and header != segment_header:
            raise RuntimeError("Native force columns differ between transient segments")
        header = segment_header
        for values in segment_rows:
            if rows and values[0] == rows[-1][0] and values == rows[-1]:
                continue  # The same exact seam row is one observation, never two.
            if rows and values[0] <= rows[-1][0]:
                raise RuntimeError("Conflicting or overlapping transient force segments")
            rows.append(values)
    advancing = [row for row in rows if float(row[0]) > start]
    if len(advancing) < 3:
        return None
    latest_times = []
    for rank in range(RANKS):
        processor = case / f"processor{rank}"
        if processor.is_symlink() or not processor.is_dir():
            return None
        entries = {p.name for p in processor.iterdir()
                   if p.is_dir() and re.fullmatch(r"[0-9.eE+-]+", p.name)
                   and math.isfinite(float(p.name)) and float(p.name) > start}
        if not entries:
            return None
        latest_times.append(max(entries, key=float))
    if len(set(latest_times)) != 1:
        return None
    latest = latest_times[0]
    fields = {}
    for rank in range(RANKS):
        for name, width in (("U", 3), ("p", 1)):
            directory = case / f"processor{rank}" / latest
            candidates = [directory / suffix for suffix in (name, name + ".gz")
                          if (directory / suffix).exists() or (directory / suffix).is_symlink()]
            if directory.is_symlink() or len(candidates) != 1 or candidates[0].is_symlink():
                return None
            path = candidates[0]
            if not pipeline._complete_march_field(path, name):
                return None
            with (gzip.open(path, "rt") if path.suffix == ".gz" else path.open()) as stream:
                content = stream.read()
            content = re.sub(r"/\*.*?\*/|//[^\n]*", "", content, flags=re.DOTALL)
            field = re.search(r"\binternalField\s+(uniform|nonuniform)\s+(.*?);", content, re.DOTALL)
            if field is None:
                return None
            payload = field[2]
            count = 1
            if field[1] == "nonuniform":
                values = re.fullmatch(r"List<(scalar|vector)>\s+(\d+)\s*\((.*)\)\s*", payload, re.DOTALL)
                if values is None:
                    return None
                count, payload = int(values[2]), values[3]
            numbers = [float(v) for v in payload.replace("(", " ").replace(")", " ").split()]
            if count <= 0 or len(numbers) != count * width or not all(map(math.isfinite, numbers)):
                raise RuntimeError(f"Invalid finite native field: {path}")
            fields[str(path.relative_to(output))] = {**record(path), "internal_values": len(numbers)}
    return {"start_time": start, "first_force_time": float(advancing[0][0]),
            "last_force_time": float(advancing[-1][0]), "force_rows": len(advancing),
            "field_time": float(latest), "fields": fields,
            "forces": {str(p.relative_to(output)): record(p) for p in coefficients}}


def native():
    output = Path("/output")
    owner = read("/input/owner.json")
    report = {"owner": owner, "startup_proven": False, "solver_completed": False,
              "scientifically_eligible": False, "application_writes": False,
              "private_case_safety_seconds": PRIVATE_CASE_SECONDS, "ranks": RANKS,
              "commands": [], "cases": {}, "phases": []}
    started = time.monotonic()
    try:
        if not all(os.environ.get(k) for k in ("DC2_DEPLOYMENT", "DC2_COMPONENT", "DC2_GENERATION")):
            raise RuntimeError("Unavailable outside the governed finite native fixture")
        report["runtime"] = {k: os.environ[k] for k in ("DC2_DEPLOYMENT", "DC2_COMPONENT", "DC2_GENERATION")}
        report["native_startup"] = {"uid": os.geteuid(), "gid": os.getegid(),
            "python": sys.executable, "python_prefix": sys.prefix,
            "umask": next(line.split()[1] for line in Path("/proc/self/status").read_text().splitlines()
                          if line.startswith("Umask:")),
            "mpi_plm": os.environ.get("OMPI_MCA_plm")}
        if report["native_startup"] != EXPECTED_STARTUP:
            raise RuntimeError("Private non-root Python, MPI launcher, or output umask differs")
        if record(__file__) != owner["private_files"][str(DRIVER)]:
            raise RuntimeError("Mounted private driver differs")
        source = read("/input/source.json")
        if sources("/input/app") != source or source["sha256"] != owner["application_source_sha256"]:
            raise RuntimeError("Mounted candidate source differs")
        pinned_inputs("/input")
        from airfoilfoam import pipeline
        from airfoilfoam.airfoil import load_airfoil
        from airfoilfoam.config import Settings
        from airfoilfoam.meshing.base import get_mesher
        from airfoilfoam.models import CaseSpec, PolarRequest
        from airfoilfoam.openfoam.budget import BudgetedRunner
        from airfoilfoam.openfoam.execution import configure_flow_execution, is_compressible
        from airfoilfoam.openfoam import runner as runner_module
        from airfoilfoam.openfoam.runner import LocalRunner
        from airfoilfoam.provenance import application_source_sha256

        if (not Path(pipeline.__file__).resolve().is_relative_to(Path("/input/app/src"))
                or application_source_sha256(Path("/input/app")) != source["sha256"]
                or os.environ.get("WM_PROJECT_VERSION") != "v2606"):
            raise RuntimeError("Wrong imported source or OpenCFD runtime version")
        binaries = {}
        for name in ("simpleFoam", "pimpleFoam", "potentialFoam", "checkMesh", "decomposePar", "reconstructPar", "mpirun"):
            path = Path(shutil.which(name) or "/unavailable").resolve()
            if name != "mpirun" and not path.is_relative_to(Path(os.environ["WM_PROJECT_DIR"]).resolve()):
                raise RuntimeError(f"Wrong native binary location: {name}")
            binaries[name] = {"path": str(path), **record(path)}
        report["native_binaries"] = binaries
        report["native_capacity"] = {"affinity": sorted(os.sched_getaffinity(0)),
            "cpu_max": Path("/sys/fs/cgroup/cpu.max").read_text().strip()
            if Path("/sys/fs/cgroup/cpu.max").exists() else None}
        capacity = report["native_capacity"]
        quota = capacity["cpu_max"].split() if capacity["cpu_max"] else []
        if (len(capacity["affinity"]) < RANKS or len(quota) != 2 or quota[0] == "max"
                or int(quota[1]) <= 0 or int(quota[0]) != RANKS * int(quota[1])):
            raise RuntimeError("Native MPI exposure or four-CPU cgroup cap differs")
        request = PolarRequest.model_validate_json(Path("/input/request.json").read_bytes())
        original = request.model_dump(mode="json")
        solver = request.solver
        resources = request.resources
        allocations = resources.case_solver_allocations
        if (request.airfoil.name != AIRFOIL_NAME
                or request.chord_lengths != [1.0] or request.speeds != [90.0]
                or request.aoa.expand() != REQUEST_ANGLES
                or request.expected_engine is None
                or request.expected_engine.model_dump(mode="json") != EXPECTED_ENGINE
                or request.urans_mesh != request.mesh or request.urans_precalc_mesh != request.mesh
                or not solver.force_transient or solver.urans_fidelity.value != "precalc"
                or solver.n_iterations != 3000 or solver.urans_initialization_iterations is not None
                or solver.rans_failure_policy.value != "continue"
                or solver.flow_solver_family != "pimpleFoam"
                or resources.solver_processes != RANKS or resources.cpu_budget != RANKS
                or allocations is None or len(allocations) != len(REQUEST_ANGLES)
                or {(entry.chord, entry.speed, entry.aoa_deg) for entry in allocations}
                   != {(1.0, 90.0, angle) for angle in REQUEST_ANGLES}
                or request.continue_from is not None):
            raise RuntimeError("Pinned request does not match the authorized default GOE324 preliminary replay")
        settings = Settings(_env_file=None, data_dir=output / "data", cache_dir=output / "cache",
                            cpu_token_state_path=output / "cpu-tokens.json", worker_cpu_budget=RANKS,
                            solver_processes=RANKS, case_concurrency=1, openfoam_runner="local",
                            openfoam_bashrc="/usr/lib/openfoam/openfoam2606/etc/bashrc",
                            engine_family=EXPECTED_ENGINE["family"],
                            engine_distribution=EXPECTED_ENGINE["distribution"],
                            engine_version=EXPECTED_ENGINE["version"],
                            engine_numerics_revision=EXPECTED_ENGINE["numerics_revision"],
                            engine_adapter_contract_version=EXPECTED_ENGINE["adapter_contract_version"],
                            evidence_bucket=None, evidence_remote_only=False,
                            engine_source_revision=owner["head"], engine_application_source_sha256=source["sha256"])
        if settings.engine_identity() != request.expected_engine:
            raise RuntimeError("Configured native engine identity differs from the original request")
        mesh = output / "shared-mesh"
        shutil.copytree("/input/mesh", mesh)
        expected_mesh = mesh_identity(mesh)
        polar = output / "polar"
        case_started = {}

        class DiagnosticStop(RuntimeError):
            """Private interruption, never a successful solver RunResult."""

        class ObservedRunner(LocalRunner):
            external_paths_visible = False  # Every case gets private original mesh bytes.

            def run(self, case_dir, command, timeout=7200, monitor=None):
                case = Path(case_dir).resolve()
                if not case.is_relative_to(output):
                    raise DiagnosticStop("Command escaped private output")
                physical = re.search(r"\b(simpleFoam|pimpleFoam)\b", command)
                phase = physical[1] if physical else command.split()[0]
                if re.search(r"\b(blockMesh|gmsh|snappyHexMesh|rho\w*Foam)\b", command):
                    raise DiagnosticStop("Remeshing or alternate physical solver refused")
                if physical and (case.parent != polar or case.name not in ("transient_a0", "transient_a1")):
                    raise DiagnosticStop("Unused outer SIMPLE or unexpected physical case refused")
                index = int(case.name[-1]) if case.parent == polar and case.name in ("transient_a0", "transient_a1") else None
                elapsed = time.monotonic() - case_started[index] if index in case_started else 0.0
                remaining = PRIVATE_CASE_SECONDS - elapsed if index is not None else 120.0
                if remaining <= 0:
                    raise DiagnosticStop("Private per-case diagnostic safety deadline reached")
                entry = {"case": str(case.relative_to(output)), "angle": ANGLES[index] if index is not None else None,
                         "phase": phase, "command": command, "production_timeout_seconds": timeout,
                         "private_timeout_seconds": min(float(timeout), remaining), "launched_at": time.time()}
                destination = output / "commands" / f"{len(report['commands']):03d}"
                destination.mkdir(parents=True)
                report["commands"].append(entry)
                for name in ("controlDict", "fvSchemes", "fvSolution", "decomposeParDict"):
                    path = case / "system" / name
                    if path.is_file():
                        shutil.copyfile(path, destination / name)
                if physical:
                    if mesh_identity(case) != expected_mesh or not re.search(r"-np\s+4\s+" + phase + r"\s+-parallel", command):
                        raise DiagnosticStop("Original mesh or four-rank physical command differs")
                    if phase == "simpleFoam" and not re.search(
                        rf"\bendTime\s+{min(3000, pipeline.TRANSIENT_INIT_ITERS)}\s*;",
                        (case / "system/controlDict").read_text(),
                    ):
                        raise DiagnosticStop("Production inner initializer iteration count differs")
                transient = phase == "pimpleFoam"
                start = pipeline._latest_time(case) if transient else None
                if transient and ((case / "postProcessing").exists() or (case / "postProcessing").is_symlink()):
                    raise DiagnosticStop("SIMPLE history contaminated the live transient force path")
                if transient:
                    phases = [row["phase"] for row in report["commands"] if row["angle"] == ANGLES[index]]
                    if phases.count("simpleFoam") != 1 or phases.count("potentialFoam") != 1:
                        raise DiagnosticStop("Each angle must retain its production potential/SIMPLE initializer")
                    entry["transient_start_time"] = start
                    entry["launch_fields"] = {str(p.relative_to(output)): record(p)
                        for rank in range(RANKS)
                        for p in (case / f"processor{rank}" / pipeline._latest_time_dir(case).name).iterdir()
                        if p.is_file() and p.name in ("U", "p", "U.gz", "p.gz")}
                condemnation = case / pipeline.DIVERGENCE_MARKER_FILENAME
                before_condemnation = record(condemnation) if condemnation.exists() else None
                proof = None
                stopped = []
                observation_error = []

                def stop_owned_group():
                    # LocalRunner registered this exact child session. No PID/name-wide kill.
                    with runner_module._ACTIVE_PROCESS_GROUPS_LOCK:
                        groups = list(runner_module._ACTIVE_PROCESS_GROUPS)
                    if len(groups) != 1:
                        raise RuntimeError("Cannot identify exactly one owned native command session")
                    pgid = groups[0]
                    proc = Path("/proc") / str(pgid)
                    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
                    if int(stat[1]) != os.getpid() or int(stat[2]) != pgid or (proc / "cwd").resolve() != case:
                        raise RuntimeError("Native process group ownership changed")
                    os.killpg(pgid, signal.SIGTERM)
                    stopped.append(pgid)

                def observe():
                    nonlocal proof
                    if stopped:
                        return
                    try:
                        if monitor is not None:
                            monitor()  # Preserve production monitors and their strict gates.
                        processes = []
                        for proc in Path("/proc").iterdir():
                            if not proc.name.isdecimal():
                                continue
                            try:
                                if (proc / "comm").read_text().strip() == "pimpleFoam" and (proc / "cwd").resolve() == case:
                                    processes.append(int(proc.name))
                            except (OSError, PermissionError):
                                continue
                        candidate = fresh_proof(case, start, pipeline, output)
                        if candidate is not None and len(processes) == RANKS:
                            proof = {**candidate, "observed_native_rank_pids": sorted(processes)}
                            stop_owned_group()
                        write(output / "progress.json", {"angle": ANGLES[index], "phase": phase,
                              "case_elapsed_seconds": time.monotonic() - case_started[index],
                              "native_ranks": len(processes), "startup_proof_observed": proof is not None})
                    except Exception as error:
                        observation_error.append(f"{type(error).__name__}: {error}")
                        if not stopped:
                            stop_owned_group()

                stamp = time.monotonic()
                try:
                    result = super().run(case, command, timeout=entry["private_timeout_seconds"],
                                         monitor=observe if transient else monitor)
                    (destination / "stdout.log").write_text(result.stdout)
                    entry.update(returncode=result.returncode, timed_out=result.timed_out,
                                 controlled_interrupt_groups=stopped, observation_errors=observation_error)
                    if transient:
                        fatal = bool(re.search(r"FOAM FATAL|Floating point exception|SIGFPE|MPI_ABORT", result.stdout, re.IGNORECASE))
                        version = bool(re.search(r"(?:OPENFOAM=|Version:\s*)v?2606\b", result.stdout))
                        after_condemnation = record(condemnation) if condemnation.exists() else None
                        entry["new_divergence_condemnation"] = after_condemnation != before_condemnation
                        valid = (proof is not None and not observation_error and not result.timed_out and not fatal
                                 and not entry["new_divergence_condemnation"] and version
                                 and (result.returncode == 0 or (stopped and result.returncode in (-15, 143))))
                        final_proof = fresh_proof(case, start, pipeline, output, settled=True) if proof else None
                        if valid and final_proof:
                            reason = "Startup proven; private interrupt, no completed CFD result"
                        elif result.timed_out:
                            reason = "Safety timeout before startup proof; see actual command timeout and stdout"
                        elif fatal or entry["new_divergence_condemnation"]:
                            reason = "Genuine transient solver failure or production divergence rejection"
                        elif observation_error:
                            reason = "Startup proof observation failed: " + "; ".join(observation_error)
                        else:
                            reason = f"Startup unproven: native exit {result.returncode}, version verified={version}, fresh proof={bool(final_proof)}"
                        report["cases"][str(ANGLES[index])] = {"startup_proven": bool(valid and final_proof),
                            "proof": {**final_proof, "observed_native_rank_pids": proof["observed_native_rank_pids"]} if final_proof else None,
                            "fatal_solver_output": fatal, "native_version_observed": version,
                            "stop": "private_diagnostic_interrupt" if stopped else "native_exit",
                            "reason": reason,
                            "case_wall_seconds": time.monotonic() - case_started[index]}
                        raise DiagnosticStop(reason)
                    if result.timed_out and entry["private_timeout_seconds"] < float(timeout):
                        raise DiagnosticStop("Private per-case diagnostic safety deadline reached")
                    return result
                except Exception as error:
                    entry["exception"] = f"{type(error).__name__}: {error}"
                    raise
                finally:
                    entry["wall_seconds"] = time.monotonic() - stamp
                    write(destination / "command.json", entry)
                    write(output / "report.json", report)

        inner = ObservedRunner(settings)
        configure_flow_execution(inner, request)
        dialect = pipeline.dialect_for_runner(inner)
        if is_compressible(inner) or (dialect.steady_solver_command, dialect.transient_solver_command) != ("simpleFoam", "pimpleFoam"):
            raise RuntimeError("Replay must use incompressible production SIMPLE initialization and PIMPLE")
        runner = BudgetedRunner(inner, case_allocations=allocations)
        report["request_sha256"] = PINS["request.json"][1]
        report["diagnostic_scope"] = {"original_angles": request.aoa.expand(), "angles": ANGLES,
                                      "render_images": False, "case_concurrency": 1}
        airfoil = load_airfoil(request.airfoil.name, request.airfoil.coordinates, request.airfoil.points, request.airfoil.format)
        spec = pipeline._spec_with_airfoil_geometry(CaseSpec(chord=1.0, speed=90.0, aoa_deg=-5.0), airfoil)
        resolved = pipeline.resolve_mesh_params(request.mesh, spec, request.fluid)
        report["original_request"] = original
        report["resolved_mesh"] = resolved.model_dump(mode="json")
        warnings = []
        qa_started = time.monotonic()
        if not pipeline.validate_shared_mesh(mesh, airfoil, resolved, spec, request.fluid, request.roughness, solver, inner, RANKS, warnings):
            raise RuntimeError("Original production shared-mesh QA gate did not pass; no remeshing is permitted")
        report["mesh_qa_seconds"] = time.monotonic() - qa_started
        cells = re.search(r"(?m)^\s*cells:\s*(\d+)", (mesh / "log.checkMesh").read_text())
        if cells is None or mesh_identity(mesh) != expected_mesh:
            raise RuntimeError("Original checked mesh identity or cell-count proof missing")

        def phase_progress(phase, aoa, *details):
            index = ANGLES.index(float(aoa))
            case_started.setdefault(index, time.monotonic())
            report["phases"].append({"phase": str(phase), "angle": aoa, "details": list(map(str, details)),
                                     "elapsed_seconds": time.monotonic() - started})
            print(json.dumps(report["phases"][-1]), flush=True)

        result = pipeline.solve_polar_marched(
            polar, mesh, airfoil, 1.0, 90.0, request.fluid, request.roughness, resolved,
            solver, get_mesher(resolved.mesher), runner, ANGLES, n_cells=int(cells[1]), n_proc=RANKS,
            render_images=False, rans_max_iterations=settings.rans_max_iterations,
            phase_progress=phase_progress, cache=None, mesh_quality_warnings=warnings,
        )
        report["attempts"] = [{"angle": a.outcome.spec.aoa_deg, "error": a.outcome.error,
                               "failure_disposition": str(a.outcome.failure_disposition),
                               "converged": a.outcome.converged, "quality_warnings": a.outcome.quality_warnings}
                              for a in result.attempts]
        for index, angle in enumerate(ANGLES):
            case = report["cases"].setdefault(str(angle), {"startup_proven": False, "proof": None})
            case["diagnosis"] = next((a["error"] for a in report["attempts"] if a["angle"] == angle), "Angle not attempted")
            if index in case_started:
                case["case_wall_seconds"] = case_started.get(index + 1, time.monotonic()) - case_started[index]
            case["phase_seconds"] = {phase: sum(c["wall_seconds"] for c in report["commands"]
                if c["angle"] == angle and c["phase"] == phase and "wall_seconds" in c)
                for phase in {c["phase"] for c in report["commands"] if c["angle"] == angle}}
        report["solver_budget"] = runner.snapshot()
        report["source_verified_after_execution"] = sources("/input/app") == source
        report["request_unchanged"] = request.model_dump(mode="json") == original
        report["mesh_unchanged"] = mesh_identity(mesh) == expected_mesh
        report["no_outer_state"] = (not pipeline._numeric_time_names(polar)
            and not (polar / "postProcessing").exists() and not (polar / "postProcessing").is_symlink()
            and not any(re.fullmatch(r"processors?\d+(?:_\d+-\d+)?", path.name) for path in polar.iterdir()))
        pinned_inputs("/input")
        report["startup_proven"] = bool(
            len(result.attempts) == len(result.points) == len(ANGLES) and not result.promoted_to_urans
            and [item.outcome.spec.aoa_deg for item in result.attempts] == ANGLES
            and all(not item.outcome.converged and item.outcome.error is not None
                    and all(getattr(item.outcome, key) is None for key in ("cl", "cd", "cm"))
                    for item in result.attempts)
            and all(report["cases"].get(str(a), {}).get("startup_proven") for a in ANGLES)
            and report["source_verified_after_execution"] and report["request_unchanged"]
            and report["mesh_unchanged"] and report["no_outer_state"]
        )
        if not report["startup_proven"]:
            report["diagnosis"] = {angle: case.get("reason", case.get("diagnosis"))
                                   for angle, case in report["cases"].items() if not case["startup_proven"]}
    except Exception as error:
        report["diagnosis"] = f"{type(error).__name__}: {error}"
    finally:
        report["elapsed_seconds"] = time.monotonic() - started
        write(output / "report.json", report)
        print(json.dumps({"startup_proven": report["startup_proven"], "diagnosis": report.get("diagnosis"),
                          "elapsed_seconds": report["elapsed_seconds"]}), flush=True)
    return 0 if report["startup_proven"] else 2


def apply(current):
    root, owner = owned(current)
    ref = {"path": current["path"], "name": NAME}
    preflight = coordinator("deployment.preflight", ref)
    write(root / "receipt/preflight.json", preflight)
    if not preflight["ready"] or preflight["blockers"]:
        raise RuntimeError("Private finite native fixture is unavailable; see preflight receipt")
    write(root / "apply-intent.json", owner)
    # Coordinator permits a 1800-second cold build before 2040-second finite readiness.
    state = coordinator("deployment.apply", ref, timeout=3900)
    write(root / "receipt/deployment.json", state)
    if state["state"] != "completed":
        raise RuntimeError("Native startup proof failed; retain case data and command logs")
    owned(current)


def verify(current):
    root, owner = owned(current)
    report = read(root / "output/report.json")
    if report["owner"] != owner or not report["startup_proven"] or report.get("diagnosis"):
        raise RuntimeError("Both original-mesh four-rank transient startups were not proven")
    if report["native_startup"] != EXPECTED_STARTUP:
        raise RuntimeError("Retained non-root dependency startup proof differs")
    for index, angle in enumerate(ANGLES):
        case = report["cases"][str(angle)]
        proof = case["proof"]
        if (not case["startup_proven"] or proof["force_rows"] < 3
                or not all(math.isfinite(proof[key]) for key in
                           ("start_time", "first_force_time", "last_force_time", "field_time"))
                or not proof["last_force_time"] > proof["first_force_time"] > proof["start_time"]
                or not proof["field_time"] > proof["start_time"]
                or len(set(proof["observed_native_rank_pids"])) != RANKS
                or len(proof["observed_native_rank_pids"]) != RANKS
                or not proof["forces"] or len(proof["fields"]) != 2 * RANKS):
            raise RuntimeError("Missing fresh finite force/field proof for an original angle")
        case_root = Path("polar") / f"transient_a{index}"
        field_coverage = set()
        for relative, expected in proof["fields"].items():
            path = Path(relative)
            if (len(path.parts) != 5 or path.parents[2] != case_root
                    or float(path.parent.name) != proof["field_time"]
                    or path.name not in ("U", "p", "U.gz", "p.gz")
                    or expected["internal_values"] <= 0):
                raise RuntimeError("Retained field proof belongs to an unexpected case or time")
            field_coverage.add((path.parts[-3], path.name.removesuffix(".gz")))
        if field_coverage != {(f"processor{rank}", field) for rank in range(RANKS) for field in ("U", "p")}:
            raise RuntimeError("Retained fields do not cover every native rank")
        for relative in proof["forces"]:
            path = Path(relative)
            if (path.parent.parent != case_root / "postProcessing/forceCoeffs1"
                    or not math.isfinite(float(path.parent.name)) or float(path.parent.name) < proof["start_time"]
                    or not re.fullmatch(r"coefficient(?:_[0-9]+)?\.dat", path.name)):
                raise RuntimeError("Retained force proof belongs to an unexpected case or segment")
        for relative, expected in {**proof["forces"], **proof["fields"]}.items():
            path = root / "output" / relative
            if not path.resolve().is_relative_to((root / "output").resolve()) or record(path) != {k: expected[k] for k in ("bytes", "sha256")}:
                raise RuntimeError("Retained native proof bytes differ")
    if report["solver_completed"] or report["scientifically_eligible"] or report["application_writes"]:
        raise RuntimeError("Startup diagnostic cannot claim a solved or published polar")
    write(root / "receipt/verification.json", {"report": record(root / "output/report.json"),
          "startup_proven": True, "scientifically_eligible": False, "no_application_publication": True})
    print('{"startup_proven":true,"scientifically_eligible":false}', flush=True)


def cleanup(current):
    root = Path(current["path"]) / ROOT
    if not (root / "apply-intent.json").exists():
        print('{"cleanup":"no_runtime_requested"}', flush=True)
        return
    root, owner = owned(current, source_check=False)
    if read(root / "apply-intent.json") != owner:
        raise RuntimeError("Private apply ownership differs")
    state = coordinator("deployment.status", {"path": current["path"], "name": NAME}, absent=True)
    if state is None:
        write(root / "receipt/cleanup.json", {"verified_absent": True})
        return
    if (state["name"] != NAME or state["public"] or state.get("route_port") or state["source"] != "worktree"
            or state["observed_only"] or len(state["components"]) != 1
            or state["components"][0]["name"] != "native" or not state["components"][0]["owned"]):
        raise RuntimeError("Refuse cleanup of an unowned or unexpected runtime")
    report_path = root / "output/report.json"
    runtime = read(report_path).get("runtime") if report_path.exists() else None
    if runtime and (runtime["DC2_DEPLOYMENT"] != state["deployment_id"]
                    or runtime["DC2_COMPONENT"] != "native"
                    or (state["current_generation"] is not None
                        and int(runtime["DC2_GENERATION"]) != state["current_generation"])):
        raise RuntimeError("Native receipt and private deployment generation differ")
    exact = {"deployment_id": state["deployment_id"]}
    write(root / "receipt/runtime-status.json", state)
    try:
        write(root / "receipt/build-logs.json", coordinator("deployment.logs",
              {**exact, "component": "build", "tail_lines": 100}, timeout=15))
    except Exception as error:
        write(root / "receipt/build-log-observation-error.json", {"error": str(error)})
    try:
        write(root / "receipt/runtime-logs.json", coordinator("deployment.logs", {**exact, "component": "native", "tail_lines": 100}))
    except Exception as error:
        write(root / "receipt/log-observation-error.json", {"error": str(error)})
    coordinator("deployment.stop", exact)
    removed = coordinator("deployment.remove", {**exact, "delete_data": True})
    if not removed["removed"] or coordinator("deployment.status", exact, absent=True) is not None:
        raise RuntimeError("Owned finite runtime cleanup was not verified")
    write(root / "receipt/cleanup.json", {"verified_absent": True, "removed": removed, "evidence_retained": True})
    print(json.dumps({"cleanup": "verified_absent", **exact}), flush=True)


def collect(current):
    """Retain diagnostic bytes even when native execution/verification failed."""
    root, _ = owned(current, source_check=False)
    if not any((root / "output").iterdir()):
        write(root / "output/unavailable.json", {"startup_proven": False, "native_execution_evidence": "unavailable"})
    write(root / "receipt/retention.json", {"run_id": current["run_id"],
          "startup_verified": (root / "receipt/verification.json").exists(),
          "cleanup_receipt": read(root / "receipt/cleanup.json") if (root / "receipt/cleanup.json").exists() else None})
    print('{"diagnostic_evidence_collected":true,"no_startup_success_claim":true}', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "apply", "verify", "cleanup", "collect", "native"))
    action = parser.parse_args().action
    if action == "native":
        return native()
    current = host_owner()
    {"prepare": prepare, "apply": apply, "verify": verify, "cleanup": cleanup, "collect": collect}[action](current)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(json.dumps({"unavailable_or_failed": f"{type(error).__name__}: {error}"}), flush=True)
        raise SystemExit(2)
