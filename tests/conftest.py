"""Shared test fixtures. Sets up an isolated data dir before importing the app."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile

# A governed run must exercise this candidate even when its launcher inherits
# another checkout's PYTHONPATH or uses a shared virtualenv's editable install.
# Refuse a preloaded foreign package instead of silently testing mixed sources.
_SOURCE = Path(__file__).resolve().parents[1] / "src"
_loaded = sys.modules.get("airfoilfoam")
_loaded_file = getattr(_loaded, "__file__", None)
if _loaded is not None and (
    _loaded_file is None
    or Path(_loaded_file).resolve() != _SOURCE / "airfoilfoam" / "__init__.py"
):
    raise RuntimeError(f"airfoilfoam was loaded outside the test candidate: {_loaded_file}")
sys.path.insert(0, str(_SOURCE))

# Must be set before airfoilfoam.config.get_settings() is first called.
_TMP = tempfile.mkdtemp(prefix="airfoilfoam-tests-")
os.environ.setdefault("AIRFOILFOAM_DATA_DIR", _TMP)
# Eager Celery never connects to the broker, but the URL must be a valid scheme.
os.environ.setdefault("AIRFOILFOAM_REDIS_URL", "redis://localhost:6379/0")

import numpy as np  # noqa: E402
import pytest  # noqa: E402


@pytest.fixture
def archive_directory():
    """Opt in to the governed archive filesystem without changing process-wide temp paths."""
    from contextlib import contextmanager
    import importlib.util
    import shutil
    import stat

    if "DEVCOORDINATOR_RUN_ID" not in os.environ:
        return None
    assert os.environ["DEVCOORDINATOR_RUN_ID"] and os.environ.get("DEVCOORDINATOR_DIAGNOSTICS_DIR")
    driver = Path(__file__).resolve().parents[1] / "scripts/dev/run-test-scratch.py"
    spec = importlib.util.spec_from_file_location("archive_test_scratch", driver)
    assert spec and spec.loader
    scratch = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(scratch)
    parent = scratch.scratch_parent(os.environ, tmpfs_fallback=True)

    @contextmanager
    def private_directory(*, prefix):
        path = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
        owned = path.lstat()
        try:
            assert stat.S_ISDIR(owned.st_mode) and owned.st_uid == os.geteuid()
            assert stat.S_IMODE(owned.st_mode) == 0o700
            assert scratch.has_archive_reserve(path) and not scratch.has_default_acl(path)
            yield str(path)
        finally:
            current = path.lstat()
            if (current.st_dev, current.st_ino, current.st_uid) != (owned.st_dev, owned.st_ino, os.geteuid()):
                raise RuntimeError("Refusing cleanup of replaced or unowned archive scratch")
            shutil.rmtree(path)
            assert not path.exists()

    return private_directory


@pytest.fixture
def archive_tmp_path(archive_directory, request):
    """Keep the original case, hard links and nested archive restores on one filesystem."""
    if archive_directory is None:
        yield request.getfixturevalue("tmp_path")
        return
    with archive_directory(prefix="xfoilfoam-archive-test-") as directory:
        yield Path(directory)


@pytest.fixture
def strip_archive_scratch(archive_directory, monkeypatch):
    """Retention authenticates a manifest in its own temporary directory."""
    if archive_directory is None:
        return
    from types import SimpleNamespace
    from airfoilfoam import retention

    monkeypatch.setattr(retention, "tempfile", SimpleNamespace(TemporaryDirectory=archive_directory))


def naca4(code: str = "0012", n: int = 120, closed_trailing_edge: bool = False) -> np.ndarray:
    """Generate NACA 4-digit coordinates in Selig order (TE -> top -> LE -> bottom -> TE)."""
    m = int(code[0]) / 100
    p = int(code[1]) / 10
    t = int(code[2:]) / 100
    beta = np.linspace(0, np.pi, n + 1)
    x = 0.5 * (1 - np.cos(beta))
    final_coefficient = 0.1036 if closed_trailing_edge else 0.1015
    yt = 5 * t * (0.2969 * np.sqrt(x) - 0.1260 * x - 0.3516 * x**2 + 0.2843 * x**3 - final_coefficient * x**4)
    if m == 0:
        yc = np.zeros_like(x)
        dyc = np.zeros_like(x)
    else:
        yc = np.where(x < p, m / p**2 * (2 * p * x - x**2),
                      m / (1 - p) ** 2 * ((1 - 2 * p) + 2 * p * x - x**2))
        dyc = np.where(x < p, 2 * m / p**2 * (p - x), 2 * m / (1 - p) ** 2 * (p - x))
    th = np.arctan(dyc)
    xu, yu = x - yt * np.sin(th), yc + yt * np.cos(th)
    xl, yl = x + yt * np.sin(th), yc - yt * np.cos(th)
    xs = np.concatenate([xu[::-1], xl[1:]])
    ys = np.concatenate([yu[::-1], yl[1:]])
    return np.column_stack([xs, ys])


@pytest.fixture
def naca0012_selig_text() -> str:
    coords = naca4("0012", 100)
    lines = ["NACA 0012"]
    lines += [f"{x:.6f} {y:.6f}" for x, y in coords]
    return "\n".join(lines)


@pytest.fixture
def naca2412_points() -> list[tuple[float, float]]:
    return [tuple(p) for p in naca4("2412", 80)]


@pytest.fixture
def sharp_naca0012_selig_text() -> str:
    coordinates = naca4("0012", 100, closed_trailing_edge=True)
    return "\n".join(["NACA 0012 closed-TE test fixture", *(f"{point[0]:.6f} {point[1]:.6f}" for point in coordinates)])


@pytest.fixture
def lednicer_text() -> str:
    """A small Lednicer-format file: header counts, upper LE->TE, blank, lower LE->TE."""
    return """My Airfoil
       3.       3.

       0.000000  0.000000
       0.500000  0.060000
       1.000000  0.000000

       0.000000  0.000000
       0.500000 -0.060000
       1.000000  0.000000
"""
