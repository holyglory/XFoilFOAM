from pathlib import Path
import sys

import pytest

from airfoilfoam.material_domain import material_domain_failure
from airfoilfoam.openfoam.fast_rho_pressure import FirstPressureSteps
from airfoilfoam.openfoam.runner import MaterialDomainError, _run_subprocess


@pytest.mark.parametrize("monitor", [None, lambda: None])
@pytest.mark.parametrize("separator", [" ", "\n    "])
def test_compressible_warning_stops_real_process_before_later_work(tmp_path, monitor, separator):
    warning = f"attempt to use janafThermo<EquationOfState>{separator}out of temperature range 100 -> 2000; T = 55"
    program = f"import time,pathlib; print({warning!r}, flush=True); time.sleep(3); pathlib.Path('continued').write_text('invalid work')"
    result = _run_subprocess(
        [sys.executable, "-c", program], cwd=tmp_path, timeout=8,
        command="isolated material-warning process fixture", monitor=monitor,
        abort_on_material_domain=True,
    )
    assert result.returncode != 0
    assert not result.timed_out
    assert warning in result.stdout
    assert not (tmp_path / "continued").exists()
    assert isinstance(material_domain_failure(tmp_path, result), MaterialDomainError)


@pytest.mark.parametrize("scoped,output", [
    (False, "attempt to use janafThermo<EquationOfState> out of temperature range"),
    (True, "Configured janafThermo<EquationOfState> temperature range 100 -> 2000"),
])
def test_unscoped_or_descriptive_output_does_not_abort(tmp_path, scoped, output):
    program = f"import pathlib; print({output!r}, flush=True); pathlib.Path('continued').write_text('expected work')"
    result = _run_subprocess(
        [sys.executable, "-c", program], cwd=tmp_path, timeout=8,
        command="isolated harmless-output fixture", abort_on_material_domain=scoped,
    )
    assert result.returncode == 0
    assert not result.timed_out
    assert (tmp_path / "continued").read_text() == "expected work"


def test_temperature_abort_remains_distinct_from_wall_timeout(tmp_path):
    result = _run_subprocess(
        [sys.executable, "-c", "import time; print('ordinary run', flush=True); time.sleep(3)"],
        cwd=tmp_path, timeout=0.1, command="isolated timed process fixture",
        abort_on_material_domain=True,
    )
    assert result.timed_out and result.returncode == 124
    assert material_domain_failure(tmp_path, result) is None


_HEADER = "Exec   : rhoSimpleFoam\npressureControl\n    pMax 202650\n    pMin 10132.5\nStarting time loop\n"
_SOLVE = "GAMG:  Solving for p, Initial residual = 1e-06, Final residual = 1e-08, No Iterations 1\n"
_FIRST = _HEADER + "Time = 1\n" + _SOLVE * 2
_MIN = "pressureControl: p min -2431.8135\n"


@pytest.mark.parametrize("trace", [
    _FIRST, _FIRST + "bounding k, min: -2\n", _FIRST + "configured p min -21000\n",
    _FIRST + _MIN.rstrip(), _FIRST + _MIN.replace("\n", " trailing\n"),
    _FIRST + "pressureControl: p max 202650\n", _FIRST + "pressureControl: p min 10132.5\n",
    _FIRST + "pressureControl: p max 9e999\n", _FIRST + "pressureControl: p min nan\n",
    _FIRST + "pressureControl: p min 202651\n", _FIRST + "pressureControl: p max 13\n",
    _FIRST.replace("rhoSimpleFoam", "rhoPimpleFoam") + _MIN,
    _FIRST.replace("pMin 10132.5", "pMin 10000") + _MIN,
    _FIRST.replace("pressureControl", "pressureControl\npressureControl") + _MIN,
    _FIRST.replace("Time = 1", "Time = 2") + _MIN,
    _FIRST.replace("1e-08", "inf") + _MIN,
    _HEADER + "Time = 1\n" + _SOLVE + _MIN, _FIRST + _SOLVE + _MIN,
    _FIRST + "End\n" + _FIRST + _MIN,
    _FIRST + "Time = 3\n" + _SOLVE * 2 + _MIN,
    _FIRST + "".join(f"Time = {n}\n" + _SOLVE * 2 for n in (2, 3, 4)) + _MIN,
    "x"*2048 + "\n" + _FIRST + _MIN, "\n"*4096 + _FIRST + _MIN,
])
def test_fast_gas_prefix_never_stops_for_an_unproven_intervention(trace):
    screen = FirstPressureSteps()
    assert not any(screen.read(line) for line in trace.splitlines(keepends=True))


def test_pressure_stop_needs_the_exact_cold_launch_and_confirmed_signal(tmp_path):
    import shlex
    import signal
    from dataclasses import replace

    from airfoilfoam.config import Settings
    from airfoilfoam.openfoam.runner import LocalRunner

    # A descendant that ignores TERM would keep the stdout pipe open. The
    # observed process group must be gone even when the leader exits first.
    program = """
import os, signal, sys, time
if sys.argv[2] == 'child':
    if os.fork() == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        print(sys.argv[1], end='', flush=True)
        time.sleep(4)
        print('continued')
        os._exit(1)
    time.sleep(4)
else:
    if sys.argv[2] == 'external':
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(7))
    print(sys.argv[1], end='', flush=True)
    if sys.argv[2] == 'external':
        time.sleep(4)
    else:
        time.sleep(.05)
        print('continued')
"""
    bashrc = tmp_path / "fixture-bashrc"
    from solver_wall_fixture import wall_mesh

    wall_mesh(tmp_path)
    runner = LocalRunner(Settings(_env_file=None, openfoam_bashrc=str(bashrc)))
    runner.flow_execution = object()

    def invoke(mode):
        command = shlex.join([sys.executable, "-c", program, _FIRST + _MIN, mode])
        bashrc.write_text(f"rhoSimpleFoam() {{ exec {command}; }}\n")
        return runner.solver(tmp_path, "rhoSimpleFoam", 1, timeout=8)

    assert invoke("ordinary").stdout.endswith("continued\n")
    runner.fast_rho_startup_case = tmp_path
    observed = invoke("child")
    assert observed.returncode == -signal.SIGTERM and observed.stdout == _FIRST + _MIN
    assert runner.take_pressure_stop(tmp_path, replace(observed)) is None
    assert runner.take_pressure_stop(tmp_path, observed) is None
    assert invoke("hold").stdout.endswith("continued\n")
    runner.fast_rho_startup_case = tmp_path
    external = invoke("external")
    assert external.returncode == 7 and runner.take_pressure_stop(tmp_path, external) is None


_CORPUS = Path(".codex-artifacts/fast-rho-startup")


@pytest.mark.skipif(not _CORPUS.is_dir(), reason="requires the private authenticated cold-launch prefixes")
def test_archived_first_launch_pressure_events_and_controls():
    """Replay raw prefixes through step three, with no later hold headers.

    The .40 paired comparison is a parser reference only. The independently
    archived v1 selector controls include repeats and historical stock cases
    without today's required projection receipt. Neither corpus grants credit.
    """
    from collections import Counter
    import gzip
    import hashlib
    import json

    from airfoilfoam.airfoil import load_airfoil
    from airfoilfoam.fast_gas_selector_admission import validate_fast_gas_selector_request
    from airfoilfoam.models import PolarRequest

    counts = Counter()
    steps = Counter()
    eligible = {}
    seen = set()
    # Data only. Paired command hashes and event lines come from the frozen
    # 48103ef5 archive reader. The other panel binds two v1 selector builds.
    for name, pin in (
        ("pressure", "727d5f4b72902aa9478ad4aabaffa932f7ab01664cceef79105861a623922eb1"),
        ("controls", "facc55d203cb7e87e2d9d333b580846f9309f6aa010e1dafe57051823247f68d"),
    ):
        data = (_CORPUS / f"{name}.jsonl.gz").read_bytes()
        assert hashlib.sha256(data).hexdigest() == pin
        for raw in gzip.decompress(data).splitlines():
            row = json.loads(raw)
            arm, kind = row["arm"], row["kind"]
            counts[arm, kind] += 1
            assert row["first_sha256"] not in seen
            seen.add(row["first_sha256"])
            screen = FirstPressureSteps()
            event = None
            for line in row["prefix"].splitlines(keepends=True):
                event = screen.read(line)
                if screen.closed:
                    break
            if kind == "pressure_stop":
                assert event is not None
                assert event.step == row["event"]["iteration"]
                assert hashlib.sha256(event.line.encode()).hexdigest() == row["event"]["line_sha256"]
                steps[arm, event.step] += 1
            else:
                assert event is None and row["event"] is None
                if kind != "other_failure":
                    assert screen._running and screen._step == 3 and not screen.closed
            if kind == "segmented":
                request = PolarRequest.model_validate_json(row["request"])
                assert hashlib.sha256(request.model_dump_json().encode()).hexdigest() == row["request_sha256"]
                foil = request.airfoil
                assert validate_fast_gas_selector_request(
                    request, load_airfoil(foil.name, foil.coordinates, foil.points, foil.format)
                )
                assert eligible.setdefault(row["source"], row["hold"]) == row["hold"]
    for arm in ("D", "P"):
        assert [steps[arm, i] for i in (1, 2, 3)] == [79, 30, 9]
        assert counts[arm, "preserved"] == 80 and counts[arm, "other_failure"] == 42
    assert counts["pilot92", "segmented"] == counts["pilot94", "segmented"] == len(eligible) == 17
    assert counts["pilot92", "missing-stock-pass"] == 6 and len(seen) == 520
