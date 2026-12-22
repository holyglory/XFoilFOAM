"""Execute OpenFOAM commands, either inside a fresh Docker container or locally.

Inside the worker image (which is built FROM the OpenFOAM image) use ``LocalRunner``.
On a host that only has the OpenFOAM *image* (e.g. CI / tests) use ``DockerRunner``.
"""
from __future__ import annotations

import os
import signal
import shlex
import subprocess
import threading
import time
import uuid
import weakref
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Callable, Mapping

from ..config import Settings, get_settings
from ..material_warning import MATERIAL_DOMAIN_WARNING
from ._native_rank import NativeMpiCapture
from .fast_rho_pressure import FirstPressureSteps, PressureEvent


class OpenFOAMError(RuntimeError):
    pass


class HardSolverError(OpenFOAMError):
    """Numerical/aerodynamic solver failure backed by solver evidence."""


class DeterministicMeshError(OpenFOAMError):
    """A repeatable mesh construction or mesh-quality failure."""


class MaterialDomainError(OpenFOAMError):
    """The numerical trajectory evaluated outside its declared material model."""


class InfrastructureError(OpenFOAMError):
    """Execution environment failure, not aerodynamic solver evidence."""


class EngineIdentityMismatch(InfrastructureError):
    """A routed job reached a worker with a different logical engine identity."""


class CommandTimeoutError(InfrastructureError):
    """An OpenFOAM command exhausted its wall-clock execution budget."""


class CommandLaunchError(InfrastructureError):
    """Shell/container could not launch the requested OpenFOAM command."""


class InsufficientMpiSlotsError(InfrastructureError):
    """The requested MPI rank count exceeds the worker's declared capacity."""

    def __init__(self, *, requested: int, available: int):
        self.requested = int(requested)
        self.available = int(available)
        super().__init__(
            f"MPI requested {self.requested} process slots but the worker exposes {self.available}"
        )


@dataclass
class RunResult:
    command: str
    returncode: int
    stdout: str
    #: True when the command was killed by the wall-clock timeout (returncode is
    #: forced to 124). Callers distinguish "solver crashed" from "solver ran out
    #: of budget" — a timed-out transient may still have gradable partial output.
    timed_out: bool = False

    @property
    def ok(self) -> bool:
        return self.returncode == 0

    def check(self) -> "RunResult":
        if not self.ok:
            tail = "\n".join(self.stdout.splitlines()[-40:])
            if self.timed_out:
                raise CommandTimeoutError(
                    f"Command timed out ({self.returncode}): {self.command}\n{tail}"
                )
            # POSIX shell 126/127 and Docker 125 are launch/runtime plumbing
            # failures, not solver numerics.  The exit code is structured
            # process evidence; no user-facing log text is parsed.
            if self.returncode in {125, 126, 127}:
                raise CommandLaunchError(
                    f"Command could not be launched ({self.returncode}): {self.command}\n{tail}"
                )
            raise OpenFOAMError(f"Command failed ({self.returncode}): {self.command}\n{tail}")
        return self


# Deliberately outside RunResult's public/serialized fields. A copied result,
# stdout, or user-supplied attribute cannot replay an observation on another run.
_RANK_SIGFPE: dict[int, tuple[weakref.ReferenceType[RunResult], str, int]] = {}
_RANK_SIGFPE_LOCK = threading.Lock()


def solver_rank_sigfpe(result: RunResult) -> bool:
    """Whether this exact native MPI launch reaped a solver rank as SIGFPE.

    This says nothing about scientific acceptance. Direct serial negative
    return codes retain their existing meaning in the solver's callers.
    """
    with _RANK_SIGFPE_LOCK:
        proof = _RANK_SIGFPE.get(id(result))
        return bool(
            proof is not None and proof[0]() is result
            and result.command == proof[1] and result.returncode == proof[2]
            and not result.timed_out
        )


def _retain_rank_sigfpe(result: RunResult) -> None:
    key = id(result)

    def discard(reference: weakref.ReferenceType[RunResult]) -> None:
        with _RANK_SIGFPE_LOCK:
            current = _RANK_SIGFPE.get(key)
            if current is not None and current[0] is reference:
                _RANK_SIGFPE.pop(key, None)

    with _RANK_SIGFPE_LOCK:
        _RANK_SIGFPE[key] = (weakref.ref(result, discard), result.command, result.returncode)


_ACTIVE_PROCESS_GROUPS: set[int] = set()
_ACTIVE_PROCESS_GROUPS_LOCK = threading.Lock()
_SIGNAL_HANDLERS_INSTALLED = False


def _terminate_process_group(pgid: int, sig: int = signal.SIGTERM) -> None:
    try:
        os.killpg(pgid, sig)
    except ProcessLookupError:
        return


def _kill_active_process_groups() -> None:
    with _ACTIVE_PROCESS_GROUPS_LOCK:
        pgids = list(_ACTIVE_PROCESS_GROUPS)
    for pgid in pgids:
        _terminate_process_group(pgid, signal.SIGTERM)
    for pgid in pgids:
        try:
            os.waitpid(-pgid, os.WNOHANG)
        except ChildProcessError:
            pass
        except OSError:
            pass


def install_subprocess_signal_handlers() -> None:
    """Ensure Celery task termination also stops child OpenFOAM processes.

    Celery revokes the task process, but OpenFOAM solvers are separate children
    and can otherwise keep burning CPU after the job disappears from the queue.
    """
    global _SIGNAL_HANDLERS_INSTALLED
    if _SIGNAL_HANDLERS_INSTALLED:
        return
    if threading.current_thread() is not threading.main_thread():
        return

    def handle(signum, _frame):
        _kill_active_process_groups()
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)
    _SIGNAL_HANDLERS_INSTALLED = True


RunMonitor = Callable[[], None]


def _run_subprocess(
    args: list[str],
    *,
    cwd: Path,
    timeout: int,
    command: str,
    monitor: RunMonitor | None = None,
    monitor_interval: float = 10.0,
    abort_on_material_domain: bool = False,
    _native_capture: NativeMpiCapture | None = None,
    _fast_rho_startup: FirstPressureSteps | None = None,
) -> RunResult:
    proc = subprocess.Popen(
        args,
        cwd=str(cwd),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    pgid = os.getpgid(proc.pid)
    with _ACTIVE_PROCESS_GROUPS_LOCK:
        _ACTIVE_PROCESS_GROUPS.add(pgid)
    try:
        if _native_capture is not None:
            _native_capture.start(proc.pid)
        if monitor is None and not abort_on_material_domain:
            try:
                stdout, _ = proc.communicate(timeout=timeout)
                return RunResult(command=command, returncode=proc.returncode, stdout=stdout or "")
            except subprocess.TimeoutExpired:
                if _native_capture is not None:
                    _native_capture.invalidate()
                _terminate_process_group(pgid, signal.SIGTERM)
                try:
                    stdout, _ = proc.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    _terminate_process_group(pgid, signal.SIGKILL)
                    stdout, _ = proc.communicate()
                msg = f"\nCommand timed out after {timeout}s"
                return RunResult(command=command, returncode=124, stdout=(stdout or "") + msg, timed_out=True)

        chunks: list[str] = []
        abort_requested = threading.Event()
        pressure = (_fast_rho_startup if abort_on_material_domain
                    and command == "rhoSimpleFoam" and monitor is None and _native_capture is None else None)
        event = None
        drained = False

        def read_stdout() -> None:
            nonlocal event, drained
            recent_output = ""
            if proc.stdout is None:
                return
            for line in proc.stdout:
                chunks.append(line)
                if abort_on_material_domain and not abort_requested.is_set():
                    recent_output = (recent_output + line)[-2048:]
                    if MATERIAL_DOMAIN_WARNING.search(recent_output):
                        abort_requested.set()
                    elif pressure is not None and not pressure.closed:
                        event = pressure.read(line)
                        if event is not None:
                            abort_requested.set()
            drained = True

        reader = threading.Thread(target=read_stdout, name="openfoam-stdout-reader", daemon=True)
        reader.start()
        started = time.monotonic()
        next_monitor = started
        timed_out = False
        while proc.poll() is None:
            now = time.monotonic()
            if abort_requested.is_set() and (event is None or now - started < timeout):
                if _native_capture is not None:
                    _native_capture.invalidate()
                sent = signal.SIGTERM
                _terminate_process_group(pgid, signal.SIGTERM)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    sent = signal.SIGKILL
                    _terminate_process_group(pgid, signal.SIGKILL)
                    proc.wait()
                if event is not None and sent == signal.SIGTERM:
                    # The leader may have exited before a helper which ignored TERM.
                    _terminate_process_group(pgid, signal.SIGKILL)
                reader.join(timeout=2)
                # Never infer a pressure stop from text or an external exit alone.
                if pressure is not None and drained and proc.returncode == -sent:
                    pressure.stopped = event
                return RunResult(command=command, returncode=proc.returncode or 1, stdout="".join(chunks))
            if now - started >= timeout:
                timed_out = True
                break
            if monitor is not None and now >= next_monitor:
                try:
                    monitor()
                except Exception as exc:  # noqa: BLE001 - monitoring must not crash solver process
                    chunks.append(f"\n[monitor error] {type(exc).__name__}: {exc}\n")
                next_monitor = now + max(0.5, monitor_interval)
            abort_requested.wait(0.1)
        if timed_out:
            if _native_capture is not None:
                _native_capture.invalidate()
            _terminate_process_group(pgid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                _terminate_process_group(pgid, signal.SIGKILL)
                proc.wait()
            reader.join(timeout=2)
            msg = f"\nCommand timed out after {timeout}s"
            return RunResult(command=command, returncode=124, stdout="".join(chunks) + msg, timed_out=True)
        reader.join(timeout=2)
        if _native_capture is not None and (abort_requested.is_set() or reader.is_alive()):
            _native_capture.invalidate()
        return RunResult(command=command, returncode=proc.returncode or 0, stdout="".join(chunks))
    finally:
        try:
            if proc.poll() is None:
                if _native_capture is not None:
                    _native_capture.invalidate()
                _terminate_process_group(pgid, signal.SIGTERM)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    _terminate_process_group(pgid, signal.SIGKILL)
                    proc.wait()
        finally:
            with _ACTIVE_PROCESS_GROUPS_LOCK:
                _ACTIVE_PROCESS_GROUPS.discard(pgid)


class Runner:
    """Base class. Subclasses run a shell command with the OpenFOAM environment loaded."""

    #: True if the solver sees the host filesystem (so a mesh can be shared by an
    #: absolute symlink); False when each command runs in a container that mounts
    #: only the case directory (then a shared mesh must be copied in).
    external_paths_visible: bool = True

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def run(
        self,
        case_dir: Path,
        command: str,
        timeout: int = 7200,
        monitor: RunMonitor | None = None,
    ) -> RunResult:  # pragma: no cover
        raise NotImplementedError

    # -- high level helpers ------------------------------------------------- #
    def application(
        self,
        case_dir: Path,
        app: str,
        args: str = "",
        timeout: int = 7200,
        monitor: RunMonitor | None = None,
        environment: Mapping[str, str] | None = None,
    ) -> RunResult:
        command = f"{app} {args}".strip()
        if environment:
            assignments = " ".join(
                f"{shlex.quote(str(key))}={shlex.quote(str(value))}"
                for key, value in environment.items()
            )
            command = f"env {assignments} {command}"
        return self.run(case_dir, command, timeout=timeout, monitor=monitor)

    def solver(
        self,
        case_dir: Path,
        app: str,
        n_proc: int,
        timeout: int = 7200,
        restart: bool = False,
        monitor: RunMonitor | None = None,
    ) -> RunResult:
        """Run a solver serially or in parallel (decomposePar + mpirun + reconstructPar).

        ``restart=True`` decomposes the latest time (to continue a run, e.g. a transient
        solve started from a converged steady field) instead of the initial 0/ fields.
        """
        if n_proc <= 1:
            return self.run(case_dir, app, timeout=timeout, monitor=monitor)
        settings = getattr(self, "settings", None)
        if settings is not None:
            available = int(settings.resolved_worker_cpu_budget())
            if n_proc > available:
                raise InsufficientMpiSlotsError(requested=n_proc, available=available)
        decompose = "decomposePar -latestTime -force" if restart else "decomposePar -force"
        return self._parallel_solver(
            case_dir, app, n_proc, timeout=timeout, monitor=monitor,
            preparation=decompose, reconstruct=True,
        )

    def _parallel_solver(
        self, case_dir: Path, app: str, n_proc: int, timeout: int = 7200,
        monitor: RunMonitor | None = None, *, preparation: str | None = None,
        reconstruct: bool = False,
    ) -> RunResult:
        command = self._parallel_command(app, n_proc, preparation, reconstruct)
        return self.run(case_dir, command, timeout=timeout, monitor=monitor)

    @staticmethod
    def _parallel_command(app: str, n_proc: int, preparation: str | None, reconstruct: bool) -> str:
        steps = (
            # Resource planning counts the logical CPUs exposed by the worker
            # cgroup (the same units reported by os.cpu_count/nproc). OpenMPI
            # defaults its local slot count to physical cores, so an 8-vCPU
            # SMT worker otherwise refuses `-np 8` despite having exactly
            # eight schedulable hardware threads. Use those real threads as
            # slots; do not use --oversubscribe, which could launch more solver
            # ranks than the worker's bounded CPU budget.
            f"mpirun --allow-run-as-root --bind-to none --use-hwthread-cpus -np {n_proc} {app} -parallel"
        )
        if preparation:
            steps = f"{preparation} && {steps}"
        if reconstruct:
            steps += " && reconstructPar -latestTime"
        return steps


class NativeRunner(Runner):
    """Recheck the actual attachment, including continued and warm cases."""

    def checked_solver(self, case_dir: Path):
        """Prepare this case before the solver-only clock starts."""
        from ..meshing.wall import verify_airfoil_wall

        verify_airfoil_wall(case_dir)
        return partial(super().solver, case_dir)

    def solver(self, case_dir, app, n_proc, timeout=7200, restart=False, monitor=None):
        return self.checked_solver(case_dir)(app, n_proc, timeout, restart, monitor)

    def application(self, case_dir, app, args="", timeout=7200, monitor=None, environment=None):
        # Budgeted MPI decomposes separately before starting the solver clock.
        # The startup utilities also read the mesh before the physical solve.
        if Path(app.split(maxsplit=1)[0]).name in ("decomposePar", "potentialFoam", "xfoilfoamAcousticStartup"):
            from ..meshing.wall import verify_airfoil_wall

            verify_airfoil_wall(case_dir)
        return super().application(case_dir, app, args, timeout, monitor, environment)


class LocalRunner(NativeRunner):
    # Each job owns a fresh runner. Only a validated singleton can arm one
    # directory, and potentialFoam, yPlus and hold restarts never consume it.
    fast_rho_startup_case: Path | None = None
    _pressure_stop: tuple[Path, RunResult, str, int, PressureEvent] | None = None

    def take_pressure_stop(self, directory: Path, result: RunResult) -> PressureEvent | None:
        # A copied RunResult, log replay or later exit cannot claim this stop.
        proof, self._pressure_stop = self._pressure_stop, None
        if (proof and directory == proof[0] and result is proof[1] and result.stdout == proof[2]
                and result.returncode == proof[3] and result.command == "rhoSimpleFoam" and not result.timed_out):
            return proof[4]
        return None

    def _parallel_solver(
        self, case_dir: Path, app: str, n_proc: int, timeout: int = 7200,
        monitor: RunMonitor | None = None, *, preparation: str | None = None,
        reconstruct: bool = False,
    ) -> RunResult:
        command = self._parallel_command(app, n_proc, preparation, reconstruct)
        if not NativeMpiCapture.supports(app):
            return self.run(case_dir, command, timeout=timeout, monitor=monitor)
        try:
            capture = NativeMpiCapture(case_dir, app, n_proc)
        except OSError:
            # Missing local observation facilities must never fabricate signal
            # evidence or prevent an otherwise executable solver request.
            return self.run(case_dir, command, timeout=timeout, monitor=monitor)
        with capture:
            native = capture.command
            if preparation:
                native = f"{preparation} && {native}"
            if reconstruct:
                native += " && reconstructPar -latestTime"
            full = f"source {shlex.quote(self.settings.openfoam_bashrc)} >/dev/null 2>&1; {native}"
            result = _run_subprocess(
                ["bash", "-lc", full], cwd=case_dir, timeout=timeout,
                command=command, monitor=monitor,
                abort_on_material_domain=getattr(self, "flow_execution", None) is not None,
                _native_capture=capture,
            )
            if not result.timed_out and capture.observed_sigfpe(result.returncode):
                _retain_rank_sigfpe(result)
            return result

    def run(
        self,
        case_dir: Path,
        command: str,
        timeout: int = 7200,
        monitor: RunMonitor | None = None,
    ) -> RunResult:
        bashrc = self.settings.openfoam_bashrc
        full = f"source {shlex.quote(bashrc)} >/dev/null 2>&1; {command}"
        startup = None
        if command == "rhoSimpleFoam" and self.fast_rho_startup_case == case_dir:
            self.fast_rho_startup_case = None
            startup = FirstPressureSteps()
        result = _run_subprocess(
            ["bash", "-lc", full],
            cwd=str(case_dir),
            timeout=timeout,
            command=command,
            monitor=monitor,
            abort_on_material_domain=getattr(self, "flow_execution", None) is not None,
            _fast_rho_startup=startup,
        )
        if startup is not None and startup.stopped is not None:
            self._pressure_stop = (case_dir, result, result.stdout, result.returncode, startup.stopped)
        return result


class DockerRunner(NativeRunner):
    # Each command runs in a fresh container that mounts only the case dir, so an
    # external symlink to a shared mesh would be a dangling link inside it.
    external_paths_visible = False

    def run(
        self,
        case_dir: Path,
        command: str,
        timeout: int = 7200,
        monitor: RunMonitor | None = None,
    ) -> RunResult:
        bashrc = self.settings.openfoam_bashrc
        inner = f"source {shlex.quote(bashrc)} >/dev/null 2>&1; cd /case && {command}"
        uid, gid = os.getuid(), os.getgid()
        container_name = f"airfoilfoam-command-{uuid.uuid4().hex}"
        docker_cmd = [
            self.settings.docker_binary,
            "create",
            "--name",
            container_name,
            "--label",
            f"org.airfoilfoam.command-owner={container_name}",
            "--label",
            "com.docker.compose.project=",
            "--label",
            "com.docker.compose.service=",
            "--label",
            "com.docker.compose.oneoff=true",
            "--user",
            f"{uid}:{gid}",
            "-e",
            "HOME=/tmp",
            "-v",
            f"{Path(case_dir).resolve()}:/case",
            "-w",
            "/case",
            self.settings.openfoam_image,
            "bash",
            "-lc",
            inner,
        ]
        try:
            _run_subprocess(
                docker_cmd, cwd=case_dir, timeout=min(60, timeout), command="allocate OpenFOAM command container",
            ).check()
            return _run_subprocess(
                [self.settings.docker_binary, "start", "--attach", container_name],
                cwd=case_dir, timeout=timeout, command=command, monitor=monitor,
                abort_on_material_domain=getattr(self, "flow_execution", None) is not None,
            )
        finally:
            self._remove_command_container(container_name)

    def _remove_command_container(self, container_name: str) -> None:
        try:
            removed = subprocess.run(
                [self.settings.docker_binary, "rm", "--force", container_name],
                capture_output=True, text=True, timeout=30,
            )
            if removed.returncode == 0:
                return
            remaining = subprocess.run(
                [self.settings.docker_binary, "container", "ls", "--all", "--quiet",
                 "--filter", f"name=^/{container_name}$"],
                capture_output=True, text=True, timeout=30,
            )
            if remaining.returncode == 0 and not remaining.stdout.strip():
                return
            inspected = subprocess.run(
                [self.settings.docker_binary, "container", "inspect", container_name],
                capture_output=True, text=True, timeout=30,
            )
            inspection_error = " ".join(
                value.strip()
                for value in (
                    getattr(inspected, "stderr", ""),
                    getattr(inspected, "stdout", ""),
                )
                if value and value.strip()
            )
            if inspected.returncode != 0 and any(
                marker in inspection_error.lower()
                for marker in ("no such object", "no such container", "not found")
            ):
                return
            details = " ".join(
                value.strip()
                for value in (
                    getattr(removed, "stderr", ""),
                    getattr(remaining, "stderr", ""),
                    inspection_error,
                )
                if value and value.strip()
            )
            suffix = f": {details}" if details else ""
            raise InfrastructureError(
                f"Cannot confirm removal of owned OpenFOAM container {container_name}{suffix}"
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise InfrastructureError(f"Cannot confirm removal of owned OpenFOAM container {container_name}: {type(exc).__name__}") from exc


def get_runner(settings: Settings | None = None) -> Runner:
    settings = settings or get_settings()
    if settings.openfoam_runner == "local":
        return LocalRunner(settings)
    return DockerRunner(settings)
