"""Private Linux-local MPI wait-status transport; also the stdlib rank shim.

Run directly with the worker's Python in isolated mode: importing the package
in a rank would import scientific libraries and inherit their startup cost.
No stdout, persisted file, environment claim, or exit-136 inference is evidence.
The worker authenticates its direct launch shim with Unix peer credentials;
that shim authenticates rank shims descended from its own MPI launcher. Only a
rank shim's direct wait on the requested solver can report a negative signal.
"""
from __future__ import annotations

import ctypes
import json
import os
from pathlib import Path
import selectors
import shlex
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid


_SCRIPT = str(Path(__file__).resolve())
_PYTHON = os.path.realpath(sys.executable)
_SOLVERS = {"simpleFoam", "pimpleFoam", "rhoSimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"}
_MPI_PARENTS = {"mpirun", "mpiexec", "orterun", "orted", "prterun", "prted"}
_MAX_PACKET = 65536
_STOP_SIGNALS = tuple(getattr(signal, name) for name in ("SIGTERM", "SIGINT", "SIGHUP") if hasattr(signal, name))


def _socket_directory(prefix: str) -> tempfile.TemporaryDirectory:
    """Keep private socket names within Linux's 107-byte pathname limit.

    Governed scratch roots and virtualenv checkouts can be much longer. Only
    this disposable transport uses the short fallback; solver files and other
    temporary work retain their configured location and ownership.
    """
    directory = tempfile.TemporaryDirectory(prefix=prefix)
    if len(os.fsencode(os.path.join(directory.name, "launch"))) > 107:
        directory.cleanup()
        directory = tempfile.TemporaryDirectory(prefix=prefix, dir="/tmp")
    return directory


def _send(connection: socket.socket, payload: dict) -> None:
    packet = json.dumps(payload, separators=(",", ":")).encode()
    if len(packet) > _MAX_PACKET:
        raise ValueError("Oversize native rank record")
    connection.sendall(packet)


def _receive(connection: socket.socket) -> dict:
    packet = connection.recv(_MAX_PACKET + 1)
    if not packet or len(packet) > _MAX_PACKET:
        raise ValueError("Missing or oversize native rank record")
    payload = json.loads(packet)
    if not isinstance(payload, dict):
        raise ValueError("Malformed native rank record")
    return payload


def _process(pid: int) -> tuple[int, str]:
    # comm can contain spaces/parentheses; starttime pins identities across PID reuse.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[1]), fields[19]


def _peer(connection: socket.socket, arguments: list[str], case: str) -> tuple[int, str]:
    pid, uid, _gid = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if uid != os.getuid():
        raise ValueError("Unexpected native rank user")
    root = Path(f"/proc/{pid}")
    actual = (root / "cmdline").read_bytes().split(b"\0")[:-1]
    if actual != [os.fsencode(value) for value in arguments]:
        raise ValueError("Unexpected native rank invocation")
    if not os.path.samefile(root / "exe", _PYTHON) or str((root / "cwd").resolve()) != case:
        raise ValueError("Unexpected native rank executable or case")
    return pid, _process(pid)[1]


def _mpi_parent(pid: int, launcher_pid: int) -> bool:
    parent = _process(pid)[0]
    for _ in range(8):
        if parent == launcher_pid:
            return True
        if parent <= 1 or Path(f"/proc/{parent}/exe").resolve().name not in _MPI_PARENTS:
            return False
        parent = _process(parent)[0]
    return False


def _signal_peer(identity: tuple[int, str], sig: int) -> None:
    try:
        if _process(identity[0])[1] == identity[1]:
            os.kill(identity[0], sig)
    except (OSError, ValueError, IndexError):
        pass


def _die_with_parent() -> None:
    """No privileged operation: kill the direct child if its supervisor dies.

    Used only in these single-threaded shim processes, never as a worker-thread
    preexec hook. Process groups provide graceful shutdown; this closes the
    SIGKILL race between an MPI parent disappearing and a shim forwarding TERM.
    """
    parent = os.getppid()
    if parent <= 1 or ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        os._exit(125)
    if os.getppid() != parent:
        os._exit(125)


def _stop_child(child: subprocess.Popen) -> None:
    if child.poll() is not None:
        return
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        child.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()


class NativeMpiCapture:
    """One disposable authenticated connection, bound to one worker Popen."""

    @staticmethod
    def supports(app: str) -> bool:
        if any(character in app for character in ";&|<>$`\n"):
            return False
        try:
            arguments = shlex.split(app)
        except ValueError:
            return False
        return bool(
            sys.platform == "linux" and hasattr(socket, "SO_PEERCRED")
            and arguments and Path(arguments[0]).name in _SOLVERS
            and not any(value == "-case" or value.startswith("-case=") for value in arguments)
        )

    def __init__(self, case: Path, app: str, ranks: int):
        self.case = str(Path(case).resolve())
        self.ranks = ranks
        self.launch = uuid.uuid4().hex
        self._directory = _socket_directory("airfoilfoam-ranks-")
        self._endpoint = str(Path(self._directory.name) / "launch")
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            self._listener.bind(self._endpoint)
            self._listener.listen(1)
            self._listener.settimeout(0.1)
        except BaseException:
            self._listener.close()
            self._directory.cleanup()
            raise
        self._arguments = [_PYTHON, "-I", "-S", _SCRIPT, "launch", self._endpoint, self.launch,
                           self.case, str(ranks), *shlex.split(app)]
        self.command = shlex.join(self._arguments)
        self._stop = threading.Event()
        self._invalid = False
        self._report: dict | None = None
        self._thread: threading.Thread | None = None
        self._identity: tuple[int, str] | None = None

    def __enter__(self) -> NativeMpiCapture:
        return self

    def __exit__(self, *_exc) -> None:
        # A shell can exit before a foreground shim during group cancellation.
        # Keep ownership until that shim has finished its bounded child cleanup.
        if self._identity is not None:
            _signal_peer(self._identity, signal.SIGTERM)
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                try:
                    if _process(self._identity[0])[1] != self._identity[1]:
                        break
                    state = Path(f"/proc/{self._identity[0]}/stat").read_text().rsplit(")", 1)[1].split()[0]
                    if state == "Z":
                        break
                except (OSError, ValueError, IndexError):
                    break
                time.sleep(0.02)
            _signal_peer(self._identity, signal.SIGKILL)
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1)
        self._listener.close()
        self._directory.cleanup()

    def invalidate(self) -> None:
        self._invalid = True

    def start(self, root_pid: int) -> None:
        def collect() -> None:
            while not self._stop.is_set():
                try:
                    connection, _ = self._listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                with connection:
                    try:
                        connection.settimeout(0.1)
                        pid, birth = _peer(connection, self._arguments, self.case)
                        if pid != root_pid and _process(pid)[0] != root_pid:
                            raise ValueError("Unrelated native MPI launch")
                        if _receive(connection) != {"launch": self.launch}:
                            raise ValueError("Stale native MPI launch")
                        self._identity = (pid, birth)
                        _send(connection, {"go": True})
                        while not self._stop.is_set():
                            try:
                                self._report = _receive(connection)
                                _send(connection, {"received": True})
                                return
                            except socket.timeout:
                                continue
                    except (OSError, ValueError, IndexError):
                        continue

        self._thread = threading.Thread(target=collect, name="openfoam-rank-status", daemon=True)
        self._thread.start()

    def observed_sigfpe(self, returncode: int) -> bool:
        report = self._report
        if (self._invalid or self._identity is None or not isinstance(report, dict)
                or not report or type(returncode) is not int or returncode <= 0):
            return False
        if returncode in {124, 125, 126, 127} or (returncode >= 128 and returncode != 128 + signal.SIGFPE):
            return False
        if set(report) != {"launch", "launcher_pid", "launcher_returncode", "interrupted", "signals"}:
            return False
        if (report["launch"] != self.launch or type(report["launcher_pid"]) is not int
                or report["launcher_pid"] <= 0 or report["interrupted"] is not False
                or type(report["launcher_returncode"]) is not int
                or report["launcher_returncode"] != returncode):
            return False
        proofs = report["signals"]
        if not isinstance(proofs, list) or not 1 <= len(proofs) <= self.ranks:
            return False
        ranks: set[int] = set()
        pids: set[int] = set()
        for proof in proofs:
            if (not isinstance(proof, dict) or set(proof) != {"rank", "pid", "returncode"}
                    or type(proof["rank"]) is not int or not 0 <= proof["rank"] < self.ranks
                    or type(proof["pid"]) is not int or proof["pid"] <= 0
                    or type(proof["returncode"]) is not int or proof["returncode"] != -signal.SIGFPE
                    or proof["rank"] in ranks or proof["pid"] in pids):
                return False
            ranks.add(proof["rank"])
            pids.add(proof["pid"])
        return True


def _rank(endpoint: str, launch: str, case: str, ranks: int, arguments: list[str]) -> int:
    _die_with_parent()
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    connection.settimeout(2)
    reporting = False
    child: subprocess.Popen | None = None
    interrupted = False
    stop_signal: int | None = None

    def kill_child(_sig, _frame) -> None:
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def forward(sig, _frame) -> None:
        nonlocal interrupted, stop_signal
        interrupted = True
        if sig != signal.SIGUSR2:
            if stop_signal is None:
                signal.alarm(4)
            stop_signal = sig
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, sig)
            except ProcessLookupError:
                pass

    for sig in (*_STOP_SIGNALS, signal.SIGUSR2):
        signal.signal(sig, forward)
    signal.signal(signal.SIGALRM, kill_child)
    try:
        try:
            rank = int(os.environ["OMPI_COMM_WORLD_RANK"])
            if not 0 <= rank < ranks:
                raise ValueError("Invalid MPI rank")
            connection.connect(endpoint)
            _send(connection, {"launch": launch, "rank": rank})
            reporting = _receive(connection) == {"go": True}
        except (OSError, ValueError, KeyError):
            rank = -1
        executable = shutil.which(arguments[0])
        if executable is None:
            print(f"Cannot launch solver: {arguments[0]}", file=sys.stderr, flush=True)
            return 127
        if stop_signal is not None:
            return 128 + stop_signal
        # No shell: a log line, shell status, or a child of a different stage
        # cannot become the process whose wait status is used here.
        child = subprocess.Popen([executable, *arguments[1:], "-parallel"], cwd=case,
                                 start_new_session=True, close_fds=True, preexec_fn=_die_with_parent)
        if reporting:
            try:
                _send(connection, {"pid": child.pid, "solver": os.path.realpath(executable), "case": case})
                # Do not reap yet: even an instantly signalled solver remains
                # an inspectable child (possibly a zombie) until the peer binds it.
                reporting = _receive(connection) == {"started": True}
            except (OSError, ValueError):
                reporting = False
        # A blocking direct waitpid via Popen.wait: idle supervisors do not
        # poll once per rank. TERM's alarm bounds a solver that ignores it.
        returncode = child.wait()
        signal.alarm(0)
        if reporting:
            try:
                _send(connection, {"returncode": returncode, "interrupted": interrupted})
                _receive(connection)
            except (OSError, ValueError):
                pass
        return returncode if returncode >= 0 else 128 - returncode
    finally:
        signal.alarm(0)
        if child is not None:
            _stop_child(child)
        connection.close()


def _launch(endpoint: str, launch: str, case: str, ranks: int, arguments: list[str]) -> int:
    upstream = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    upstream.settimeout(2)
    reporting = False
    launcher: subprocess.Popen | None = None
    peers: dict[socket.socket, dict] = {}
    interrupted = False
    stopped_at: float | None = None

    def forward(sig, _frame) -> None:
        nonlocal interrupted, stopped_at
        interrupted = True
        if sig != signal.SIGUSR2:
            stopped_at = stopped_at or time.monotonic()
            if launcher is not None and launcher.poll() is None:
                try:
                    os.killpg(launcher.pid, sig)
                except ProcessLookupError:
                    pass
        for peer in list(peers.values()):
            _signal_peer(peer["identity"], sig)

    for sig in (*_STOP_SIGNALS, signal.SIGUSR2):
        signal.signal(sig, forward)
    try:
        try:
            upstream.connect(endpoint)
            _send(upstream, {"launch": launch})
            reporting = _receive(upstream) == {"go": True}
        except (OSError, ValueError):
            pass
        with _socket_directory("airfoilfoam-peers-") as directory, \
                socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener, \
                selectors.DefaultSelector() as selector:
            rank_endpoint = str(Path(directory) / "ranks")
            listener.bind(rank_endpoint)
            listener.listen()
            listener.setblocking(False)
            rank_command = [_PYTHON, "-I", "-S", _SCRIPT, "rank", rank_endpoint, launch, case, str(ranks), *arguments]
            command = ["mpirun", "--allow-run-as-root", "--bind-to", "none", "--use-hwthread-cpus",
                       "-np", str(ranks), *rank_command]
            launcher = subprocess.Popen(command, cwd=case, start_new_session=True,
                                        close_fds=True, preexec_fn=_die_with_parent)
            selector.register(listener, selectors.EVENT_READ)
            claimed: set[int] = set()
            proofs: list[dict] = []
            while launcher.poll() is None:
                if stopped_at is not None and time.monotonic() - stopped_at >= 5:
                    try:
                        os.killpg(launcher.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    launcher.wait()
                    break
                for key, _ in selector.select(timeout=0.05):
                    if key.fileobj is listener:
                        connection, _ = listener.accept()
                        try:
                            connection.settimeout(0.2)
                            identity = _peer(connection, rank_command, case)
                            if not _mpi_parent(identity[0], launcher.pid):
                                raise ValueError("Unrelated native MPI peer")
                            hello = _receive(connection)
                            rank = hello.get("rank")
                            if (set(hello) != {"launch", "rank"} or hello["launch"] != launch
                                    or type(rank) is not int or not 0 <= rank < ranks or rank in claimed):
                                raise ValueError("Stale, duplicate or invalid rank")
                            claimed.add(rank)
                            peers[connection] = {"identity": identity, "rank": rank, "child": None}
                            selector.register(connection, selectors.EVENT_READ)
                            _send(connection, {"go": True})
                        except (OSError, ValueError, IndexError):
                            if connection in peers:
                                selector.unregister(connection)
                                del peers[connection]
                            connection.close()
                        continue
                    connection = key.fileobj
                    peer = peers[connection]
                    try:
                        record = _receive(connection)
                        if peer["child"] is None:
                            pid = record.get("pid")
                            executable = shutil.which(arguments[0])
                            if (set(record) != {"pid", "solver", "case"} or type(pid) is not int
                                    or pid <= 0 or record["case"] != case or executable is None
                                    or record["solver"] != os.path.realpath(executable)
                                    or _process(pid)[0] != peer["identity"][0]):
                                raise ValueError("Unrelated solver child")
                            peer["child"] = pid
                            _send(connection, {"started": True})
                            continue
                        if (set(record) != {"returncode", "interrupted"}
                                or type(record["returncode"]) is not int
                                or type(record["interrupted"]) is not bool):
                            raise ValueError("Malformed rank wait status")
                        if record["returncode"] == -signal.SIGFPE and not record["interrupted"]:
                            proofs.append({"rank": peer["rank"], "pid": peer["child"],
                                           "returncode": record["returncode"]})
                        _send(connection, {"received": True})
                    except (OSError, ValueError, IndexError):
                        pass
                    selector.unregister(connection)
                    connection.close()
                    del peers[connection]
            returncode = launcher.wait()
            if reporting:
                try:
                    _send(upstream, {"launch": launch, "launcher_pid": launcher.pid,
                                     "launcher_returncode": returncode, "interrupted": interrupted,
                                     "signals": proofs})
                    _receive(upstream)
                except (OSError, ValueError):
                    pass
            return returncode if returncode >= 0 else 128 - returncode
    finally:
        for connection, peer in peers.items():
            _signal_peer(peer["identity"], signal.SIGTERM)
            connection.close()
        if launcher is not None:
            _stop_child(launcher)
        upstream.close()


if __name__ == "__main__":
    mode, endpoint, launch, case, ranks, *arguments = sys.argv[1:]
    try:
        implementation = _launch if mode == "launch" else _rank
        sys.exit(implementation(endpoint, launch, case, int(ranks), arguments))
    except FileNotFoundError as exc:
        print(f"Native MPI command unavailable: {exc}", file=sys.stderr, flush=True)
        sys.exit(127)
    except PermissionError as exc:
        print(f"Native MPI command not executable: {exc}", file=sys.stderr, flush=True)
        sys.exit(126)
    except OSError as exc:
        print(f"Native MPI execution failed: {exc}", file=sys.stderr, flush=True)
        sys.exit(125)
