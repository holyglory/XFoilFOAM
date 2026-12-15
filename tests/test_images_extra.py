"""Unit tests for the new render helpers (vorticity + mp4 encoding). No OpenFOAM."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.tri as mtri  # noqa: E402
import meshio  # noqa: E402
import numpy as np  # noqa: E402
import pytest  # noqa: E402

from airfoilfoam.models import ImageField  # noqa: E402
from airfoilfoam.postprocess.images import (  # noqa: E402
    NonFiniteContourDataError,
    _Field2D,
    _require_finite_contour_values,
    _robust_frame_track_scale,
    compute_field_extents,
    compute_vorticity,
    render_contours,
    write_animation_mp4,
)


def test_compute_vorticity_solid_body_rotation():
    # u = -y, v = x  →  omega_z = dv/dx - du/dy = 1 - (-1) = 2 everywhere.
    xs = np.linspace(-1.0, 1.0, 25)
    gx, gy = np.meshgrid(xs, xs)
    x = gx.ravel()
    y = gy.ravel()
    triang = mtri.Triangulation(x, y)
    wz = compute_vorticity(triang, -y, x)
    assert abs(float(np.median(wz)) - 2.0) < 1e-3
    assert float(np.percentile(np.abs(wz - 2.0), 90)) < 0.05


def test_robust_frame_track_scale_excludes_unsigned_outlier():
    frames = [np.linspace(0.0, 10.0, 1000), np.r_[np.linspace(0.0, 10.0, 999), 5000.0]]

    vmin, vmax = _robust_frame_track_scale(ImageField.velocity_magnitude, frames)

    assert vmin == pytest.approx(0.2, abs=0.2)
    assert 9.0 < vmax < 20.0


def test_robust_frame_track_scale_is_symmetric_for_signed_vorticity():
    frames = [
        np.r_[np.linspace(-8.0, 6.0, 1000), 3000.0],
        np.linspace(-4.0, 7.0, 1000),
    ]

    vmin, vmax = _robust_frame_track_scale(ImageField.vorticity, frames)

    assert vmin == pytest.approx(-vmax)
    assert 7.0 < vmax < 20.0


def test_write_animation_mp4(tmp_path):
    from matplotlib.animation import FFMpegWriter

    if not FFMpegWriter.isAvailable():
        pytest.skip("ffmpeg not available on PATH")

    def draw(ax, i):
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.add_patch(plt.Circle((i / 10.0, 0.5), 0.1, color="teal"))

    out = write_animation_mp4(tmp_path / "anim.mp4", draw, n_frames=10, fps=10)
    assert out is not None
    assert out.exists()
    assert out.stat().st_size > 1000
    # mp4 container signature: an 'ftyp' box appears in the first bytes.
    assert b"ftyp" in out.read_bytes()[:64]


def _write_minimal_vtu(case_dir):
    vtk_dir = case_dir / "VTK" / "0"
    vtk_dir.mkdir(parents=True)
    xs = np.linspace(-2.0, 3.0, 8)
    ys = np.linspace(-2.0, 2.0, 7)
    gx, gy = np.meshgrid(xs, ys)
    x = gx.ravel()
    y = gy.ravel()
    z = np.zeros_like(x)
    triang = mtri.Triangulation(x, y)
    speed = np.where((x >= -1) & (x <= 2) & (y >= -1) & (y <= 1), 3.0 + x, 99.0)
    mesh = meshio.Mesh(
        points=np.column_stack([x, y, z]),
        cells=[("triangle", triang.triangles)],
        point_data={
            "U": np.column_stack([speed, np.zeros_like(speed), np.zeros_like(speed)]),
            "p": speed,
            "k": speed,
            "nut": speed,
        },
    )
    meshio.write(vtk_dir / "internal.vtu", mesh)


def test_compute_field_extents_uses_render_window(tmp_path):
    _write_minimal_vtu(tmp_path)
    airfoil = np.asarray([[0.0, 0.02], [1.0, 0.0], [0.0, -0.02], [0.0, 0.02]])

    extents = compute_field_extents(
        tmp_path,
        airfoil,
        1.0,
        [ImageField.velocity_magnitude],
        zoom_chords=1.0,
    )

    assert extents["velocity_magnitude"]["max"] < 6.0
    assert extents["velocity_magnitude"]["finite_count"] > 0


def test_render_contours_uses_supplied_field_scale(tmp_path, monkeypatch):
    _write_minimal_vtu(tmp_path)
    airfoil = np.asarray([[0.0, 0.02], [1.0, 0.0], [0.0, -0.02], [0.0, 0.02]])
    calls = []
    original = plt.Axes.tricontourf

    def wrapped(self, *args, **kwargs):
        calls.append(kwargs)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(plt.Axes, "tricontourf", wrapped)
    render_contours(
        tmp_path,
        tmp_path / "images",
        airfoil,
        1.0,
        [ImageField.velocity_magnitude],
        field_scales={ImageField.velocity_magnitude: (0.0, 42.0)},
    )

    assert any(call.get("vmin") == 0.0 and call.get("vmax") == 42.0 for call in calls)


@pytest.mark.parametrize("bad_value", [np.nan, np.inf, -np.inf])
def test_rejected_rans_contours_skip_only_actual_nonfinite_field(tmp_path, bad_value):
    _write_minimal_vtu(tmp_path)
    vtu = tmp_path / "VTK/0/internal.vtu"
    mesh = meshio.read(vtu)
    mesh.point_data["p"][0] = bad_value
    meshio.write(vtu, mesh)
    original = vtu.read_bytes()
    errors = {}

    images = render_contours(
        tmp_path, tmp_path / "images",
        np.asarray([[0, 0.02], [1, 0], [0, -0.02], [0, 0.02]]), 1.0,
        list(ImageField), freestream_speed=10.0,
        nonfinite_errors=errors,
    )

    assert set(images) == {field.value for field in ImageField} - {"pressure", "pressure_coefficient"}
    assert set(errors) == {"pressure", "pressure_coefficient"}
    assert all(isinstance(error, NonFiniteContourDataError) for error in errors.values())
    assert all((tmp_path / "images" / filename).stat().st_size > 0 for filename in images.values())
    assert not (tmp_path / "images/pressure.png").exists()
    assert not (tmp_path / "images/pressure_coefficient.png").exists()
    assert vtu.read_bytes() == original


@pytest.mark.parametrize("overflow", [False, True])
def test_rejected_rans_vorticity_never_fills_invalid_data_with_zero(tmp_path, overflow):
    _write_minimal_vtu(tmp_path)
    vtu = tmp_path / "VTK/0/internal.vtu"
    mesh = meshio.read(vtu)
    mesh.point_data["U"][:, 0] = 1.7e308 if overflow else np.nan
    meshio.write(vtu, mesh)
    original = vtu.read_bytes()
    errors = {}

    with np.errstate(over="ignore", invalid="ignore"):
        images = render_contours(
            tmp_path, tmp_path / "images",
            np.asarray([[0, 0.02], [1, 0], [0, -0.02], [0, 0.02]]), 1.0,
            [ImageField.vorticity, ImageField.velocity_magnitude, ImageField.pressure, ImageField.velocity_y],
            nonfinite_errors=errors,
        )

    assert set(images) == {"pressure", "velocity_y"}
    assert set(errors) == {"vorticity", "velocity_magnitude"}
    assert all(isinstance(error, NonFiniteContourDataError) for error in errors.values())
    assert vtu.read_bytes() == original


def test_contour_preflight_checks_only_unmasked_triangle_members():
    # Explicit topology isolates the mask/orphan precision boundary from the
    # Delaunay mesher. An off-screen unmasked triangle is still consumed by
    # tricontourf before axes clipping, and must therefore also be finite.
    x = np.asarray([0, 1, 0, 10, 11, 10, 20], dtype=float)
    y = np.asarray([0, 0, 1, 0, 0, 1, 0], dtype=float)
    triang = mtri.Triangulation(x, y, triangles=[[0, 1, 2], [3, 4, 5]], mask=[False, True])
    field = _Field2D(x=x, y=y, triang=triang)
    values = np.asarray([1, 2, 3, np.nan, np.inf, -np.inf, np.nan])
    original_mask = triang.mask.copy()
    original_values = values.copy()
    _require_finite_contour_values(field, values, ImageField.pressure)
    np.testing.assert_array_equal(values, original_values)
    np.testing.assert_array_equal(triang.mask, original_mask)

    triang.set_mask([False, False])
    with pytest.raises(NonFiniteContourDataError):
        _require_finite_contour_values(field, values, ImageField.pressure)
    triang.set_mask(original_mask)
    values[1] = np.nan
    with pytest.raises(NonFiniteContourDataError):
        _require_finite_contour_values(field, values, ImageField.pressure)


def test_ad_hoc_contours_keep_nonfinite_render_failure(tmp_path):
    _write_minimal_vtu(tmp_path)
    vtu = tmp_path / "VTK/0/internal.vtu"
    mesh = meshio.read(vtu)
    mesh.point_data["p"][0] = np.nan
    meshio.write(vtu, mesh)
    try:
        with pytest.raises(ValueError):
            render_contours(
                tmp_path, tmp_path / "images",
                np.asarray([[0, 0.02], [1, 0], [0, -0.02], [0, 0.02]]), 1.0,
                [ImageField.pressure],
            )
    finally:
        plt.close("all")


def test_contour_preflight_does_not_swallow_renderer_exception_text(tmp_path, monkeypatch):
    _write_minimal_vtu(tmp_path)
    errors = {}

    def broken_renderer(*_args, **_kwargs):
        raise ValueError("z array must not contain non-finite values within the triangulation")

    monkeypatch.setattr(plt.Axes, "tricontourf", broken_renderer)
    try:
        with pytest.raises(ValueError, match="z array"):
            render_contours(
                tmp_path, tmp_path / "images",
                np.asarray([[0, 0.02], [1, 0], [0, -0.02], [0, 0.02]]), 1.0,
                [ImageField.pressure], nonfinite_errors=errors,
            )
        assert errors == {}
    finally:
        plt.close("all")
