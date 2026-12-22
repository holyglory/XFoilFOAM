import copy
from dataclasses import fields, replace
import os
from pathlib import Path
import shlex
import signal
import socket
import sys
import tempfile
import textwrap
from types import SimpleNamespace

import pytest

from airfoilfoam.config import Settings
from airfoilfoam.openfoam.runner import (
    CommandLaunchError,
    CommandTimeoutError,
    InsufficientMpiSlotsError,
    RunResult,
    Runner,
    DockerRunner,
    InfrastructureError,
    LocalRunner,
    solver_rank_sigfpe,
)


class RecordingRunner(Runner):
    def __init__(self) -> None:
        self.commands: list[tuple[Path, str, int, object]] = []

    def run(self, case_dir, command, timeout=7200, monitor=None):
        self.commands.append((Path(case_dir), command, timeout, monitor))
        return RunResult(command=command, returncode=0, stdout="")


@pytest.mark.parametrize("failure", [None, "timeout", "interrupt", "allocation"])
def test_docker_command_always_removes_its_exact_owned_container(monkeypatch, tmp_path, failure):
    from airfoilfoam.openfoam import runner as module

    operations = []

    def launch(args, **kwargs):
        operations.append(args)
        if args[1] == "create":
            if failure == "allocation":
                return RunResult(kwargs["command"], 125, "isolated allocation failure")
            return RunResult(kwargs["command"], 0, "isolated container identity")
        if failure == "interrupt":
            raise KeyboardInterrupt()
        return RunResult(kwargs["command"], 124 if failure == "timeout" else 0, "solver trace", failure == "timeout")

    def cleanup(args, **kwargs):
        operations.append(args)
        return SimpleNamespace(returncode=0, stdout="")

    monkeypatch.setattr(module, "_run_subprocess", launch)
    monkeypatch.setattr(module.subprocess, "run", cleanup)
    runner = DockerRunner(Settings())
    if failure == "interrupt":
        with pytest.raises(KeyboardInterrupt):
            runner.run(tmp_path, "rhoCentralFoam", timeout=10)
    elif failure == "allocation":
        with pytest.raises(CommandLaunchError):
            runner.run(tmp_path, "rhoCentralFoam", timeout=10)
    else:
        result = runner.run(tmp_path, "rhoCentralFoam", timeout=10)
        assert result.timed_out == (failure == "timeout")
    name = operations[0][operations[0].index("--name") + 1]
    assert name.startswith("airfoilfoam-command-")
    assert operations[-1] == ["docker", "rm", "--force", name]
    assert len(operations) == (2 if failure == "allocation" else 3)
    if failure != "allocation":
        assert operations[1] == ["docker", "start", "--attach", name]
    assert operations[0].count("com.docker.compose.project=") == 1
    assert operations[0].count("com.docker.compose.service=") == 1
    assert operations[0].count("com.docker.compose.oneoff=true") == 1


@pytest.mark.parametrize("remaining_code,remaining_ids", [(0, "still-running"), (1, "")])
def test_docker_cleanup_cannot_claim_a_stopped_solver_without_confirmation(monkeypatch, remaining_code, remaining_ids):
    from airfoilfoam.openfoam import runner as module

    def cleanup(args, **kwargs):
        return SimpleNamespace(returncode=1 if args[1] == "rm" else remaining_code, stdout=remaining_ids)

    monkeypatch.setattr(module.subprocess, "run", cleanup)
    with pytest.raises(InfrastructureError, match="Cannot confirm removal"):
        DockerRunner(Settings())._remove_command_container("airfoilfoam-command-test-owned")


def test_docker_cleanup_allows_confirmed_absence_after_allocation_failure(monkeypatch):
    from airfoilfoam.openfoam import runner as module

    monkeypatch.setattr(module.subprocess, "run", lambda args, **kwargs: SimpleNamespace(returncode=1 if args[1] == "rm" else 0, stdout=""))
    DockerRunner(Settings())._remove_command_container("airfoilfoam-command-test-owned")


def test_docker_cleanup_accepts_inspect_proof_after_listing_failure(monkeypatch):
    from airfoilfoam.openfoam import runner as module

    def cleanup(args, **kwargs):
        if args[1] == "rm":
            return SimpleNamespace(returncode=1, stdout="", stderr="container disappeared")
        if args[2] == "ls":
            return SimpleNamespace(returncode=1, stdout="", stderr="temporary listing failure")
        return SimpleNamespace(returncode=1, stdout="", stderr="Error: no such container")

    monkeypatch.setattr(module.subprocess, "run", cleanup)
    DockerRunner(Settings())._remove_command_container("airfoilfoam-command-test-owned")


def test_parallel_solver_uses_bounded_logical_cpu_slots(tmp_path):
    runner = RecordingRunner()

    result = runner.solver(tmp_path, "pimpleFoam", n_proc=8, timeout=321)

    assert result.ok
    assert runner.commands == [
        (
            tmp_path,
            "decomposePar -force && "
            "mpirun --allow-run-as-root --bind-to none --use-hwthread-cpus -np 8 "
            "pimpleFoam -parallel && reconstructPar -latestTime",
            321,
            None,
        )
    ]
    assert "--oversubscribe" not in runner.commands[0][1]


def test_parallel_restart_decomposes_latest_time(tmp_path):
    runner = RecordingRunner()

    runner.solver(tmp_path, "simpleFoam", n_proc=2, restart=True)

    assert runner.commands[0][1].startswith("decomposePar -latestTime -force && ")
    assert "--use-hwthread-cpus -np 2 simpleFoam -parallel" in runner.commands[0][1]


def test_serial_solver_does_not_invoke_mpi_or_decomposition(tmp_path):
    runner = RecordingRunner()

    runner.solver(tmp_path, "simpleFoam", n_proc=1, timeout=42, restart=True)

    assert runner.commands == [(tmp_path, "simpleFoam", 42, None)]


def test_application_prefixes_scoped_environment_assignments(tmp_path):
    runner = RecordingRunner()

    runner.application(tmp_path, "cartesian2DMesh", environment={"OMP_NUM_THREADS": "8"})

    assert runner.commands == [(tmp_path, "env OMP_NUM_THREADS=8 cartesian2DMesh", 7200, None)]


def test_parallel_solver_rejects_rank_count_above_declared_worker_capacity(tmp_path):
    runner = RecordingRunner()
    runner.settings = Settings(worker_cpu_budget=4)

    with pytest.raises(InsufficientMpiSlotsError) as err:
        runner.solver(tmp_path, "simpleFoam", n_proc=8)

    assert err.value.requested == 8
    assert err.value.available == 4
    assert runner.commands == []


def test_run_result_timeout_flag_raises_typed_infrastructure_error():
    result = RunResult(
        command="mpirun -np 8 simpleFoam -parallel",
        returncode=124,
        stdout="solver process exceeded the command budget",
        timed_out=True,
    )

    with pytest.raises(CommandTimeoutError):
        result.check()


@pytest.mark.parametrize("returncode", [125, 126, 127])
def test_standard_launch_exit_codes_raise_typed_infrastructure_error(returncode):
    result = RunResult(
        command="blockMesh",
        returncode=returncode,
        stdout="runtime could not invoke requested command",
    )

    with pytest.raises(CommandLaunchError):
        result.check()


@pytest.fixture
def native_rank_runner(tmp_path, monkeypatch):
    """Real OS waits/signals on inert helpers, never MPI/OpenFOAM executables.

    The private child-only bashrc supplies the fixture bin directory; no host
    environment, installed solver, service or persistent case is changed.
    """
    if sys.platform != "linux" or not hasattr(socket, "SO_PEERCRED"):
        pytest.skip("Native rank peer authentication requires Linux /proc")
    binary = tmp_path / "bin"
    binary.mkdir()
    # Exercise both socket supervisors under the long scratch paths used by
    # the governed executor, including cancellation and checkpoint forwarding.
    temporary_root = tmp_path / ("native-temporary-" + "x" * 80)
    temporary_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temporary_root))

    def script(name, body):
        path = binary / name
        path.write_text(f"#!{Path(sys.executable).resolve()}\n" + textwrap.dedent(body))
        path.chmod(0o700)

    script("mpirun", """
        import os, signal, socket, subprocess, sys
        from pathlib import Path
        root = Path.cwd()
        (root / "launcher.pid").write_text(str(os.getpid()))
        (root / "launch-supervisor.pid").write_text(str(os.getppid()))
        mode = (root / "launcher-mode").read_text() if (root / "launcher-mode").exists() else "normal"
        index = sys.argv.index("-np")
        count = int(sys.argv[index + 1])
        command = sys.argv[index + 2:]
        print("MPI diagnostic: rank 1 terminated with signal 8; Floating point exception", flush=True)
        if mode == "bare136":
            sys.exit(136)
        if mode == "spoof-peer":
            # Copy the exact endpoint and launch identity from the shim argv.
            # The kernel still identifies this peer as the launcher, not a rank shim.
            with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
                peer.settimeout(1)
                rank_index = command.index("rank")
                peer.connect(command[rank_index + 1])
                (root / "spoof-peer-connected").touch()
                stage = "send"
                try:
                    hello = b'{"launch":"' + command[rank_index + 2].encode() + b'","rank":1}'
                    assert peer.send(hello) == len(hello)
                    stage = "receive"
                    assert peer.recv(4096) == b"", "Spoof peer received an authorization response"
                    rejection = "receive:eof"
                except (BrokenPipeError, ConnectionResetError) as error:
                    # Identity rejection may close the socket before send or recv.
                    # Timeouts and unrelated socket errors must still fail.
                    rejection = f"{stage}:{type(error).__name__}"
                (root / "spoof-peer-rejected").write_text(rejection)
            sys.exit(136)
        children = []
        try:
            if mode == "stale-peer":
                command = list(command)
                command[command.index("rank") + 2] = "previous-launch"
            for rank in range(count):
                environment = dict(os.environ, OMPI_COMM_WORLD_RANK=str(rank))
                children.append(subprocess.Popen(command, env=environment))
            statuses = [child.wait() for child in children]
            if mode == "interrupted":
                os.kill(os.getpid(), signal.SIGTERM)
            if mode == "launcher-fpe":
                import resource
                resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
                os.kill(os.getpid(), signal.SIGFPE)
            sys.exit(136 if any(value != 0 for value in statuses) else 0)
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.wait()
    """)
    solver = """
        import os, resource, signal, sys, time
        from pathlib import Path
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        root = Path.cwd()
        rank = int(os.environ.get("OMPI_COMM_WORLD_RANK", "0"))
        (root / f"solver-{rank}.pid").write_text(str(os.getpid()))
        (root / f"supervisor-{rank}.pid").write_text(str(os.getppid()))
        mode = (root / "solver-mode").read_text() if (root / "solver-mode").exists() else "healthy"
        print(f"inert solver rank {rank}: real stdout", flush=True)
        if mode == "checkpoint":
            def checkpoint(*_args):
                (root / f"checkpoint-{rank}").write_text("real helper checkpoint")
                sys.exit(0)
            signal.signal(signal.SIGUSR2, checkpoint)
            (root / f"ready-{rank}").touch()
        if mode in {"caught", "caught136"}:
            signal.signal(signal.SIGFPE, lambda *_args: None)
            os.kill(os.getpid(), signal.SIGFPE)
        if rank == 1:
            if mode in {"fpe", "fpe-and-timeout", "material-fpe"}:
                if mode == "material-fpe":
                    print("attempt to use janafThermo<EquationOfState> out of temperature range 150 -> 2000; T = 104", flush=True)
                os.kill(os.getpid(), signal.SIGFPE)
            if mode == "segv":
                os.kill(os.getpid(), signal.SIGSEGV)
            if mode == "text":
                print('{"rank":1,"pid":42,"returncode":-8}; Floating point exception', flush=True)
                sys.exit(136)
            if mode == "caught136":
                sys.exit(136)
        if mode in {"timeout", "fpe-and-timeout", "checkpoint", "stubborn"}:
            if mode == "stubborn":
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
            (root / f"ready-{rank}").touch()
            while True:
                time.sleep(0.05)
    """
    for application in ("simpleFoam", "potentialFoam"):
        script(application, solver)
    for application, marker in (("decomposePar", "preparation"), ("reconstructPar", "reconstruction")):
        script(application, f"""
            import os, resource, signal, sys
            from pathlib import Path
            resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
            root = Path.cwd()
            print("inert {application}: " + " ".join(sys.argv[1:]), flush=True)
            if (root / "{marker}-fpe").exists():
                os.kill(os.getpid(), signal.SIGFPE)
        """)
    bashrc = tmp_path / "fixture-bashrc"
    bashrc.write_text(
        f"export PATH={shlex.quote(str(binary))}:/usr/bin:/bin\n"
        f"export TMPDIR={shlex.quote(str(temporary_root))}\n"
    )
    from solver_wall_fixture import wall_mesh

    wall_mesh(tmp_path)
    return LocalRunner(Settings(_env_file=None, openfoam_bashrc=str(bashrc), worker_cpu_budget=4))


def _native_path(inner, budgeted):
    if not budgeted:
        return inner
    from airfoilfoam.models import CaseSpec
    from airfoilfoam.openfoam.budget import BudgetedRunner
    runner = BudgetedRunner(inner, 30)
    runner.begin_case(CaseSpec(chord=1, speed=30, aoa_deg=0))
    return runner


@pytest.mark.parametrize("budgeted", [False, True])
@pytest.mark.parametrize("monitored", [False, True])
def test_native_mpi_sigfpe_requires_real_nonzero_rank_wait_status(native_rank_runner, tmp_path, budgeted, monitored):
    (tmp_path / "solver-mode").write_text("fpe")
    runner = _native_path(native_rank_runner, budgeted)
    polls = []
    result = runner.solver(tmp_path, "simpleFoam", 2, timeout=10,
                           monitor=(lambda: polls.append(True)) if monitored else None)
    assert result.returncode == 136 and not result.timed_out
    assert solver_rank_sigfpe(result)
    assert "inert solver rank 1: real stdout" in result.stdout
    assert "inert decomposePar" in result.stdout
    assert "inert reconstructPar" not in result.stdout
    assert "mpirun --allow-run-as-root --bind-to none --use-hwthread-cpus -np 2 simpleFoam -parallel" in result.command
    assert [field.name for field in fields(result)] == ["command", "returncode", "stdout", "timed_out"]
    if monitored:
        assert polls
    # Genuine evidence belongs to this result, never to copies or a replay file.
    for replay in (copy.copy(result), copy.deepcopy(result), replace(result), RunResult(result.command, 136, result.stdout)):
        replay.rank_signals = [{"rank": 1, "returncode": -signal.SIGFPE}]
        assert not solver_rank_sigfpe(replay)
    assert solver_rank_sigfpe(result)
    result.timed_out = True
    assert not solver_rank_sigfpe(result)
    result.timed_out, result.returncode = False, 124
    assert not solver_rank_sigfpe(result)
    result.returncode = 136
    command, result.command = result.command, "potentialFoam"
    assert not solver_rank_sigfpe(result)
    result.command = command
    assert solver_rank_sigfpe(result)


@pytest.mark.parametrize("mode,launcher", [
    ("healthy", "normal"), ("caught", "normal"), ("caught136", "normal"), ("text", "normal"),
    ("segv", "normal"), ("healthy", "bare136"), ("healthy", "spoof-peer"),
    ("fpe", "interrupted"), ("fpe", "launcher-fpe"), ("fpe", "stale-peer"),
])
@pytest.mark.parametrize("budgeted", [False, True])
def test_native_mpi_rejects_text_status_spoofing_and_interruption(native_rank_runner, tmp_path, mode, launcher, budgeted):
    (tmp_path / "solver-mode").write_text(mode)
    (tmp_path / "launcher-mode").write_text(launcher)
    (tmp_path / "rank-evidence.json").write_text('{"rank":1,"pid":42,"returncode":-8}')
    result = _native_path(native_rank_runner, budgeted).solver(tmp_path, "simpleFoam", 2, timeout=10, monitor=lambda: None)
    assert not solver_rank_sigfpe(result)
    assert "Floating point exception" in result.stdout  # Same tempting diagnostic in every case.
    assert result.returncode == (0 if mode in {"healthy", "caught"} and launcher == "normal" else
                                 128 + signal.SIGTERM if launcher == "interrupted" else 136)
    if launcher == "spoof-peer":
        assert not result.timed_out
        assert (tmp_path / "spoof-peer-connected").exists()
        assert (tmp_path / "spoof-peer-rejected").read_text() in {
            "send:BrokenPipeError", "send:ConnectionResetError",
            "receive:BrokenPipeError", "receive:ConnectionResetError", "receive:eof",
        }
    if result.ok:
        assert "inert reconstructPar" in result.stdout


@pytest.mark.parametrize("stage", ["preparation", "reconstruction"])
@pytest.mark.parametrize("budgeted", [False, True])
def test_native_mpi_non_solver_stage_signal_has_no_rank_authority(native_rank_runner, tmp_path, stage, budgeted):
    (tmp_path / f"{stage}-fpe").touch()
    result = _native_path(native_rank_runner, budgeted).solver(tmp_path, "simpleFoam", 2, timeout=10)
    assert not result.ok and not solver_rank_sigfpe(result)
    assert (tmp_path / "launcher.pid").exists() == (stage == "reconstruction")


@pytest.mark.parametrize("budgeted", [False, True])
def test_native_mpi_explicit_non_solver_application_is_not_rank_evidence(native_rank_runner, tmp_path, budgeted):
    (tmp_path / "solver-mode").write_text("fpe")
    result = _native_path(native_rank_runner, budgeted).solver(tmp_path, "potentialFoam", 2, timeout=10)
    assert result.returncode == 136
    assert not solver_rank_sigfpe(result)


@pytest.mark.parametrize("monitored", [False, True])
@pytest.mark.parametrize("budgeted", [False, True])
def test_native_mpi_timeout_overrides_recorded_rank_fpe_and_reaps_children(native_rank_runner, tmp_path, monitored, budgeted):
    (tmp_path / "solver-mode").write_text("fpe-and-timeout")
    result = _native_path(native_rank_runner, budgeted).solver(
        tmp_path, "simpleFoam", 2, timeout=2, monitor=(lambda: None) if monitored else None,
    )
    assert result.returncode == 124 and result.timed_out
    assert not solver_rank_sigfpe(result)
    assert "inert solver rank 1: real stdout" in result.stdout
    for pid_file in tmp_path.glob("*.pid"):
        pid = int(pid_file.read_text())
        status = Path(f"/proc/{pid}/stat")
        assert not status.exists() or status.read_text().rsplit(")", 1)[1].split()[0] == "Z"


def test_native_mpi_material_abort_prevents_rank_authority(native_rank_runner, tmp_path):
    (tmp_path / "solver-mode").write_text("material-fpe")
    native_rank_runner.flow_execution = object()
    result = native_rank_runner.solver(tmp_path, "simpleFoam", 2, timeout=10)
    assert "out of temperature range" in result.stdout
    assert not solver_rank_sigfpe(result)


def test_native_mpi_next_launch_cannot_replay_previous_rank_proof(native_rank_runner, tmp_path):
    (tmp_path / "solver-mode").write_text("fpe")
    previous = native_rank_runner.solver(tmp_path, "simpleFoam", 2, timeout=10)
    assert solver_rank_sigfpe(previous)
    (tmp_path / "solver-mode").write_text("healthy")
    current = native_rank_runner.solver(tmp_path, "simpleFoam", 2, timeout=10)
    assert current.ok and previous.command == current.command
    current.stdout += previous.stdout
    assert not solver_rank_sigfpe(current)
    assert solver_rank_sigfpe(previous)


def test_native_mpi_cancelled_monitor_reaps_actual_rank_processes(native_rank_runner, tmp_path, monkeypatch):
    from functools import partial
    from airfoilfoam.openfoam import runner as module
    monkeypatch.setattr(module, "_run_subprocess", partial(module._run_subprocess, monitor_interval=0.1))
    (tmp_path / "solver-mode").write_text("stubborn")

    def cancel():
        if all((tmp_path / f"ready-{rank}").exists() for rank in range(2)):
            raise KeyboardInterrupt("bounded cancellation fixture")

    with pytest.raises(KeyboardInterrupt, match="bounded cancellation fixture"):
        native_rank_runner.solver(tmp_path, "simpleFoam", 2, timeout=10, monitor=cancel)
    assert len(list(tmp_path.glob("solver-*.pid"))) == 2
    for pid_file in tmp_path.glob("*.pid"):
        status = Path(f"/proc/{int(pid_file.read_text())}/stat")
        assert not status.exists() or status.read_text().rsplit(")", 1)[1].split()[0] == "Z"


@pytest.mark.parametrize("change,returncode", [
    ({"launch": "previous-launch"}, 136), ({"launcher_pid": 0}, 136),
    ({"launcher_returncode": -signal.SIGFPE}, 136), ({"interrupted": True}, 136),
    ({"interrupted": 0}, 136), ({"signals": []}, 136), ({"signals": None}, 136),
    ({"signals": [{"rank": True, "pid": 42, "returncode": -signal.SIGFPE}]}, 136),
    ({"signals": [{"rank": 2, "pid": 42, "returncode": -signal.SIGFPE}]}, 136),
    ({"signals": [{"rank": 1, "pid": 0, "returncode": -signal.SIGFPE}]}, 136),
    ({"signals": [{"rank": 1, "pid": 42, "returncode": 136}]}, 136),
    ({"signals": [{"rank": 1, "pid": 42, "returncode": -signal.SIGSEGV}]}, 136),
    ({"signals": [{"rank": 1, "pid": 42}]}, 136),
    ({"signals": [{"rank": 1, "pid": 42, "returncode": -signal.SIGFPE}] * 2}, 136),
    ({"extra": "unrecognized protocol"}, 136),
    ({"launcher_returncode": 0}, 0), ({"launcher_returncode": 124}, 124),
    ({"launcher_returncode": 125}, 125), ({"launcher_returncode": 126}, 126),
    ({"launcher_returncode": 127}, 127), ({"launcher_returncode": 143}, 143),
])
def test_native_rank_transport_rejects_missing_malformed_stale_or_interrupted_records(change, returncode):
    # Isolated decoding complements the real-process acceptance tests: trusted
    # shims cannot be made to emit corrupt protocol fields through solver stdout.
    from airfoilfoam.openfoam._native_rank import NativeMpiCapture
    capture = object.__new__(NativeMpiCapture)
    capture.launch, capture.ranks = "this-launch", 2
    capture._identity, capture._invalid = (123, "pinned-peer"), False
    valid = {"launch": "this-launch", "launcher_pid": 41, "launcher_returncode": 136,
             "interrupted": False, "signals": [{"rank": 1, "pid": 42, "returncode": -signal.SIGFPE}]}
    capture._report = valid
    assert capture.observed_sigfpe(136)
    capture._report = {**valid, **change}
    assert not capture.observed_sigfpe(returncode)
    # Even a complete-looking packet attached by a caller has no public authority.
    forged = RunResult("simpleFoam", returncode, "same diagnostic")
    forged.rank_evidence = valid
    assert not solver_rank_sigfpe(forged)


def test_native_mpi_checkpoint_usr2_reaches_actual_solver_without_killing_shim(native_rank_runner, tmp_path, monkeypatch):
    from functools import partial
    from airfoilfoam.openfoam import runner as module
    monkeypatch.setattr(module, "_run_subprocess", partial(module._run_subprocess, monitor_interval=0.1))
    (tmp_path / "solver-mode").write_text("checkpoint")
    signalled = set()

    def checkpoint():
        for pid_file in tmp_path.glob("solver-*.pid"):
            if not (tmp_path / pid_file.stem.replace("solver-", "ready-")).exists():
                continue
            pid = int(pid_file.read_text())
            if pid not in signalled:
                # Address the wrapper: it must forward exactly once to its
                # solver's separate group, without consuming the checkpoint.
                fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                os.kill(int(fields[1]), signal.SIGUSR2)
                signalled.add(pid)

    result = native_rank_runner.solver(tmp_path, "simpleFoam", 2, timeout=10, monitor=checkpoint)
    assert result.ok and not result.timed_out and not solver_rank_sigfpe(result)
    assert len(signalled) == 2
    assert (tmp_path / "checkpoint-0").read_text() == "real helper checkpoint"
    assert (tmp_path / "checkpoint-1").read_text() == "real helper checkpoint"


@pytest.mark.parametrize("returncode,timed_out", [(-signal.SIGFPE, False), (136, False), (124, True), (0, False)])
def test_rank_api_does_not_change_direct_serial_result_semantics(returncode, timed_out):
    result = RunResult("simpleFoam", returncode, "Floating point exception", timed_out)
    assert not solver_rank_sigfpe(result)
    assert result.returncode == returncode and result.timed_out is timed_out
