import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import stat

import numpy as np
import pytest

from airfoilfoam.postprocess.diagnostic_times import (
    DiagnosticConversionError, _export_time, _field, _frames, _Patch,
)
from airfoilfoam.postprocess.forces import (
    force_is_steady,
    parse_force_coefficients,
    parse_y_plus,
    time_averaged_coefficients,
)
from airfoilfoam.postprocess.residuals import parse_convergence

COEFF = """# Force and moment coefficients
# CofR : (0.25 0 0)
# Time\tCd\tCd(f)\tCd(r)\tCl\tCl(f)\tCl(r)\tCmPitch\tCmRoll\tCmYaw\tCs\tCs(f)\tCs(r)
1\t0.1\t0.05\t0.05\t0.4\t0.2\t0.2\t0.01\t0\t0\t0\t0\t0
2\t0.012\t0.006\t0.006\t0.50\t0.25\t0.25\t0.02\t0\t0\t0\t0\t0
3\t0.014\t0.007\t0.007\t0.52\t0.26\t0.26\t0.03\t0\t0\t0\t0\t0
"""


def test_parse_force_coefficients_named_columns(tmp_path: Path):
    p = tmp_path / "coefficient.dat"
    p.write_text(COEFF)
    fc = parse_force_coefficients(p, average_last=2)
    # average of rows 2 and 3
    assert fc.cd == pytest.approx((0.012 + 0.014) / 2)
    assert fc.cl == pytest.approx((0.50 + 0.52) / 2)
    assert fc.cm == pytest.approx((0.02 + 0.03) / 2)
    assert fc.cl_cd == pytest.approx(fc.cl / fc.cd)


def test_parse_force_coefficients_last_only(tmp_path: Path):
    p = tmp_path / "coefficient.dat"
    p.write_text(COEFF)
    fc = parse_force_coefficients(p, average_last=1)
    assert fc.cl == pytest.approx(0.52)
    assert fc.cd == pytest.approx(0.014)


def _coeff_file(tmp_path, cl_series, cd=0.01):
    p = tmp_path / "coefficient.dat"
    head = "# Time\tCd\tCd(f)\tCd(r)\tCl\tCl(f)\tCl(r)\tCmPitch\tCmRoll\tCmYaw\n"
    rows = "".join(
        f"{i}\t{cd}\t0\t0\t{cl}\t0\t0\t0\t0\t0\n" for i, cl in enumerate(cl_series, 1)
    )
    p.write_text("# Force coefficients\n" + head + rows)
    return p


def test_force_is_steady_true(tmp_path: Path):
    p = _coeff_file(tmp_path, [0.5] * 300)
    assert force_is_steady(p, window=200) is True


def test_force_is_steady_false_when_drifting(tmp_path: Path):
    series = [0.001 * i for i in range(300)]  # steadily climbing
    p = _coeff_file(tmp_path, series)
    assert force_is_steady(p, window=200) is False


def test_force_is_steady_false_when_too_few_rows(tmp_path: Path):
    p = _coeff_file(tmp_path, [0.5] * 50)
    assert force_is_steady(p, window=200) is False


def test_time_averaged_coefficients(tmp_path: Path):
    # an oscillating signal: discard the first 40%, average a clean sine-ish tail
    import math
    p = tmp_path / "coefficient.dat"
    head = "# Time\tCd\tCd(f)\tCd(r)\tCl\tCl(f)\tCl(r)\tCmPitch\tCmRoll\tCmYaw\n"
    rows = []
    for i in range(100):
        cl = 0.8 + 0.1 * math.sin(i)        # mean 0.8, fluctuating
        cd = 0.15 + 0.02 * math.cos(i)      # mean 0.15
        rows.append(f"{i}\t{cd}\t0\t0\t{cl}\t0\t0\t0.05\t0\t0\n")
    p.write_text("# coeffs\n" + head + "".join(rows))
    avg = time_averaged_coefficients(p, discard_fraction=0.4)
    assert avg.cl == pytest.approx(0.8, abs=0.03)
    assert avg.cd == pytest.approx(0.15, abs=0.01)
    assert avg.cl_std > 0.03          # captures the fluctuation
    assert avg.samples == 60          # last 60% of 100 rows
    assert avg.cl_cd == pytest.approx(avg.cl / avg.cd)


def test_parse_y_plus(tmp_path: Path):
    p = tmp_path / "yPlus.dat"
    p.write_text("# y+\n# Time\tpatch\tmin\tmax\taverage\n420\tairfoil\t1.5\t26.8\t9.58\n")
    avg, ymax = parse_y_plus(p)
    assert avg == pytest.approx(9.58)
    assert ymax == pytest.approx(26.8)


def test_parse_convergence_converged():
    log = """Time = 1
smoothSolver:  Solving for Ux, Initial residual = 0.5, Final residual = 1e-7, No Iterations 1
Time = 420
smoothSolver:  Solving for Ux, Initial residual = 9e-6, Final residual = 1e-9, No Iterations 1
GAMG:  Solving for p, Initial residual = 8e-6, Final residual = 1e-8, No Iterations 2
SIMPLE solution converged in 420 iterations
"""
    info = parse_convergence(log)
    assert info.converged is True
    assert info.iterations == 420
    assert info.final_residual == pytest.approx(9e-6)


def test_parse_convergence_not_converged():
    log = "Time = 1\nTime = 2\nsmoothSolver:  Solving for Ux, Initial residual = 0.3, Final residual = 1e-3, No Iterations 5\n"
    info = parse_convergence(log)
    assert info.converged is False
    assert info.iterations == 2


def _diagnostic_field_bytes(
    boundary, *, name="p", class_name="volScalarField",
    dimensions="1 -1 -2 0 0 0 0", internal="uniform 1", patch_name="sample",
):
    # Synthetic ASCII parser fixture only; no private archive bytes or native execution.
    return f"""FoamFile
{{ version 2.0; format ascii; class {class_name}; location "1"; object {name}; }}
dimensions [{dimensions}];
internalField {internal};
boundaryField
{{
    {patch_name} {{ {boundary} }}
    emptyPatch {{ type empty; }}
}}
""".encode("ascii")


@pytest.mark.parametrize(
    "name,class_name,dimensions,internal,patch_kind,boundary",
    [
        ("U", "volVectorField", "0 1 -1 0 0 0 0", "uniform (1 0 0)", "patch",
         "type freestreamVelocity; freestreamValue uniform (1 0 0); value uniform (1 0 0);"),
        ("U", "volVectorField", "0 1 -1 0 0 0 0", "uniform (1 0 0)", "wall",
         "type noSlip;"),
        ("p", "volScalarField", "1 -1 -2 0 0 0 0", "uniform 1", "patch",
         "type freestreamPressure; rho rho; freestreamValue uniform 1; value uniform 1;"),
        ("p", "volScalarField", "1 -1 -2 0 0 0 0", "uniform 1", "patch",
         "type zeroGradient;"),
        ("T", "volScalarField", "0 0 0 1 0 0 0", "uniform 300", "patch",
         "type /* static data */ fixedValue /* delimiter */; value nonuniform List<scalar> 2 (300 301);"),
        ("rho", "volScalarField", "1 -3 0 0 0 0 0", "uniform 1", "patch",
         "type calculated; value uniform 1;"),
        ("k", "volScalarField", "0 2 -2 0 0 0 0", "uniform 1", "patch",
         "type inletOutlet; phi phi; inletValue uniform 1; value nonuniform List<scalar> 2 (1 2);"),
        ("k", "volScalarField", "0 2 -2 0 0 0 0", "uniform 1", "wall",
         "type kqRWallFunction; value uniform 1;"),
        ("omega", "volScalarField", "0 0 -1 0 0 0 0", "uniform 1", "wall",
         "type omegaWallFunction; blending binomial; n 2; beta1 0.075; value uniform 1;"),
        ("nut", "volScalarField", "0 2 -1 0 0 0 0", "uniform 1", "wall",
         "type nutUSpaldingWallFunction; kappa 0.41; E 9.8; maxIter 10; tolerance 0.01; value uniform 1;"),
        ("alphat", "volScalarField", "1 -1 -1 0 0 0 0", "uniform 1", "wall",
         "type compressible::alphatWallFunction; Prt 0.85; value uniform 1;"),
        ("yPlus", "volScalarField", "0 0 0 0 0 0 0", "nonuniform List<scalar> 2 (1 2)", "wall",
         "type calculated; value uniform 1;"),
    ],
)
def test_diagnostic_saved_fields_consume_boundary_type_semicolons(
    name, class_name, dimensions, internal, patch_kind, boundary,
):
    # Cover all twelve boundary types observed in the AG09 metadata, including
    # the empty patch, without involving acceptance/classification or a solver.
    data = _diagnostic_field_bytes(
        boundary, name=name, class_name=class_name, dimensions=dimensions, internal=internal,
    )
    patches = (_Patch("sample", patch_kind, 2), _Patch("emptyPatch", "empty", 0))
    assert _field(data, name, "1", 2, patches) == tuple(map(int, dimensions.split()))


@pytest.mark.parametrize(
    "boundary,error",
    [
        ("type fixedValue value uniform 1;", "Unexpected or missing OpenFOAM value"),
        ("type fixedValue", "Unexpected or missing OpenFOAM value"),
        ("type fixedValue;; value uniform 1;", "Unsafe OpenFOAM identifier"),
        ('type "fixed.*"; value uniform 1;', "Unsafe OpenFOAM identifier"),
        ("type codedFixedValue; value uniform 1;", "Dynamic or unsupported field boundary type"),
        ('type fixedValue; #include "other"', "directive"),
        ("type fixedValue; value $internalField;", "expansion"),
        ("type fixedValue; value #codeStream {};", "directive"),
        ('type fixedValue; code "arbitrary";', "Unsupported boundary dictionary entry"),
        ('type fixedValue; libs ("plugin.so");', "Unsupported boundary dictionary entry"),
        ("type fixedValue; arbitrary 1;", "Unsupported boundary dictionary entry"),
        ("type fixedValue; type fixedValue;", "Repeated boundary field entry"),
        ("type fixedValue; value uniform nan;", "Missing numeric field value"),
        ("type fixedValue; value nonuniform List<scalar> 1 (1);", "Saved field value count"),
    ],
)
def test_diagnostic_saved_boundary_delimiters_preserve_data_only_rejections(boundary, error):
    data = _diagnostic_field_bytes(boundary)
    patches = (_Patch("sample", "patch", 2), _Patch("emptyPatch", "empty", 0))
    with pytest.raises(DiagnosticConversionError, match=error):
        _field(data, "p", "1", 2, patches)


@pytest.mark.parametrize("patch_name", ['"sample.*"', "unrecorded", "$sample", '#include "other"'])
def test_diagnostic_saved_fields_reject_pattern_or_unknown_patch_names(patch_name):
    data = _diagnostic_field_bytes("type fixedValue; value uniform 1;", patch_name=patch_name)
    patches = (_Patch("sample", "patch", 2), _Patch("emptyPatch", "empty", 0))
    with pytest.raises(DiagnosticConversionError):
        _field(data, "p", "1", 2, patches)


def _diagnostic_native_output(tmp_path, rows, *, scalar_components=False):
    # Synthetic tiny mesh, never solver evidence. Only the native header/array
    # layouts and time spellings mirror the recorded output. Full native proof
    # belongs to the existing governed diagnostic-times journey.
    case = tmp_path / "converted"
    vtk = case / "VTK"
    vtk.mkdir(parents=True)
    series = {"file-series-version": "1.0", "files": []}
    fields_by_time = {}
    for index, (time_name, displayed, stored) in enumerate(rows):
        fields = ("U", "p", "T", "rho", "k", "omega", "epsilon", "nut", "nuTilda", "alphat", "vorticity")
        if index:
            fields += ("yPlus",)
        fields_by_time[time_name] = fields
        directory = vtk / f"converted_{index}"
        directory.mkdir()

        def arrays(count):
            return "".join(
                f"<DataArray type='Float32' Name='{name}' format='ascii'"
                + (" NumberOfComponents='3'" if name in {"U", "vorticity"}
                   else " NumberOfComponents='1'" if scalar_components else "")
                + ">" + " ".join([
                    f"{position + 1} {index + 2} {-position - 1}" if name in {"U", "vorticity"}
                    else str((index + 1) * (position + 1))
                ] * count)
                + "</DataArray>" for position, name in enumerate(fields)
            )

        (directory / "internal.vtu").write_text(f"""<?xml version='1.0'?>
<!-- case='converted' region='region0' time='{time_name}' index='{index}' -->
<VTKFile type='UnstructuredGrid' version='0.1' byte_order='LittleEndian' header_type='UInt64'>
<UnstructuredGrid>
<FieldData><DataArray type='Float32' Name='TimeValue' NumberOfTuples='1' format='ascii'>{displayed}</DataArray></FieldData>
<Piece NumberOfPoints='3' NumberOfCells='1'>
<Points><DataArray type='Float32' NumberOfComponents='3' format='ascii'>0 0 0 1 0 0 0 1 0</DataArray></Points>
<Cells>
<DataArray type='Int32' Name='connectivity' format='ascii'>0 1 2</DataArray>
<DataArray type='Int32' Name='offsets' format='ascii'>3</DataArray>
<DataArray type='UInt8' Name='types' format='ascii'>5</DataArray>
</Cells>
<CellData>{arrays(1)}</CellData><PointData>{arrays(3)}</PointData>
</Piece></UnstructuredGrid></VTKFile>
""", encoding="ascii")
        name = f"converted_{index}.vtm"
        (vtk / name).write_text(f"""<?xml version='1.0'?>
<!-- time='{displayed}' -->
<VTKFile type='vtkMultiBlockDataSet' version='1.0' byte_order='LittleEndian' header_type='UInt64'>
<vtkMultiBlockDataSet><DataSet name='internal' file='converted_{index}/internal.vtu' /></vtkMultiBlockDataSet>
<FieldData><DataArray type='Float32' Name='TimeValue' NumberOfTuples='1' format='ascii'>{stored}</DataArray></FieldData>
</VTKFile>
""", encoding="ascii")
        series["files"].append({"name": name, "time": float(time_name)})
    (vtk / "converted.vtm.series").write_text(json.dumps(series), encoding="ascii")
    return case, fields_by_time, series


_NATIVE_DIAGNOSTIC_TIMES = (
    ("0.0160643059331", "0.0160643", "0.01606430672109127"),
    ("0.0240962958187", "0.0240963", "0.024096295237541199"),
)


@pytest.fixture
def diagnostic_verifier():
    # Load definitions only; never invoke main/native or access private evidence.
    path = Path(__file__).resolve().parents[1] / "scripts/dev/verify-diagnostic-times.py"
    spec = importlib.util.spec_from_file_location("diagnostic_times_verifier_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _diagnostic_frame_metadata(case, frames):
    return [{"path": frame.vtu_path.relative_to(case).as_posix(), "sourceTime": frame.source_time,
             "actualTime": frame.actual_time, "byteSize": frame.byte_size, "sha256": frame.sha256,
             "fields": list(frame.fields)} for frame in frames]


@pytest.mark.parametrize("rows", [
    _NATIVE_DIAGNOSTIC_TIMES,
    # Both times have the same Float32/printed value. Keep both exact frames.
    (_NATIVE_DIAGNOSTIC_TIMES[1], ("0.0240962958188", "0.0240963", "0.024096295237541199")),
])
@pytest.mark.parametrize("scalar_components", [False, True])
def test_diagnostic_native_frames_keep_exact_times_and_real_field_shapes(tmp_path, rows, scalar_components):
    import meshio

    from airfoilfoam.postprocess.diagnostic_media import _mesh as media_mesh

    case, fields_by_time, series = _diagnostic_native_output(tmp_path, rows, scalar_components=scalar_components)
    times = tuple(fields_by_time)
    frames = _frames(case, times, fields_by_time)
    assert tuple(frame.source_time for frame in frames) == times
    assert tuple(frame.actual_time for frame in frames) == tuple(map(float, times))
    assert len({frame.actual_time for frame in frames}) == len(times)
    for index, frame in enumerate(frames):
        assert frame.fields == fields_by_time[frame.source_time]
        raw = frame.vtu_path.read_bytes()
        assert frame.byte_size == len(raw)
        assert frame.sha256 == hashlib.sha256(raw).hexdigest()
        # Both call the real meshio VTU reader, without mocking its path/buffer
        # handling. No renderer or native process is started here.
        assert _export_time(frame.vtu_path, case / "VTK", [series]) == frame.actual_time
        mesh = media_mesh(frame)
        assert isinstance(mesh, meshio.Mesh)
        assert mesh.points.shape == (3, 3)
        assert len(mesh.cells) == 1
        np.testing.assert_array_equal(mesh.cells[0].data, [[0, 1, 2]])
        assert set(mesh.point_data) == set(mesh.cell_data) == set(frame.fields)
        for position, name in enumerate(frame.fields):
            expected = ([position + 1, index + 2, -position - 1] if name in {"U", "vorticity"}
                        else (index + 1) * (position + 1))
            np.testing.assert_array_equal(mesh.point_data[name], np.tile(expected, (3, 1))
                                          if isinstance(expected, list) else np.full(3, expected))
            np.testing.assert_array_equal(np.asarray(mesh.cell_data[name][0]).reshape(1, -1),
                                          np.asarray(expected).reshape(1, -1))
    assert "yPlus" not in frames[0].fields and "yPlus" in frames[1].fields


def test_diagnostic_independent_verifier_reads_the_native_fixture_directly(tmp_path, diagnostic_verifier):
    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES, scalar_components=True)
    frames = _frames(case, tuple(fields), fields)
    proof = diagnostic_verifier.xml_proof(case, _diagnostic_frame_metadata(case, frames), fields, times=tuple(fields))
    assert [row["source_time"] for row in proof["frames"]] == list(fields)
    for frame, row in zip(frames, proof["frames"]):
        raw, pin = diagnostic_verifier.native_input(frame.vtu_path)
        assert raw == frame.vtu_path.read_bytes()
        assert pin == {"bytes": frame.byte_size, "sha256": frame.sha256}
        assert row["fields"] == list(frame.fields) and (row["points"], row["cells"]) == (3, 1)
        assert {evidence["source"] for evidence in row["exact_time_evidence"]} == {"header", "series"}
        assert row["xml_times"] == [frame.actual_time, frame.actual_time]
        assert proof["files"][row["path"]] == pin


@pytest.mark.parametrize("version", ["0.1", "unsupported"])
def test_diagnostic_meshio_gets_only_a_private_fd_path_to_exact_bytes(tmp_path, monkeypatch, version):
    import meshio

    from airfoilfoam.postprocess.diagnostic_media import _mesh as media_mesh

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    path = case / "VTK/converted_0/internal.vtu"
    raw = path.read_bytes().replace(b"version='0.1'", f"version='{version}'".encode("ascii"))
    path.write_bytes(raw)
    original_read = meshio.read
    readers = []

    def checked_read(filename, *, file_format):
        # A fake read accepting any object would hide the original BytesIO bug.
        # Inspect the actual file, then delegate to the unmodified VTU reader.
        assert type(filename) is str and re.fullmatch(r"/proc/self/fd/[0-9]+", filename)
        assert file_format == "vtu"
        private = Path(filename)
        info = private.stat()
        assert stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
        assert info.st_uid == os.geteuid() and info.st_nlink == 0
        assert (info.st_dev, info.st_ino) != (path.stat().st_dev, path.stat().st_ino)
        assert private.read_bytes() == raw
        readers.append(filename)
        return original_read(filename, file_format=file_format)

    monkeypatch.setattr(meshio, "read", checked_read)
    if version == "0.1":
        frames = _frames(case, tuple(fields), fields)
        assert len(frames) == 1
        assert frames[0].sha256 == hashlib.sha256(raw).hexdigest()
        assert media_mesh(frames[0]).points.shape == (3, 3)
        assert len(readers) == 2
    else:
        # The real path dispatcher raises SystemExit after its ReadError.
        with pytest.raises(DiagnosticConversionError, match="genuine mesh/field data"):
            _frames(case, tuple(fields), fields)
        assert len(readers) == 1
    assert all(not Path(filename).exists() for filename in readers)
    assert path.read_bytes() == raw


@pytest.mark.parametrize("old,new", [
    ("Name='p'", "Name='k'"),  # dict readers must not erase duplicate arrays
    ("Name='p'", "Name='unrecorded'"),
    ("Name='U' format='ascii' NumberOfComponents='3'", "Name='U' format='ascii' NumberOfComponents='2'"),
    ("Name='p' format='ascii'>2</DataArray>", "Name='p' format='ascii'>nan</DataArray>"),
    ("NumberOfPoints='3'", "NumberOfPoints='4'"),
    (">0 0 0 1 0 0 0 1 0</DataArray>", ">nan 0 0 1 0 0 0 1 0</DataArray>"),
    ("Name='connectivity' format='ascii'>0 1 2", "Name='connectivity' format='ascii'>0 1 3"),
])
def test_diagnostic_native_field_and_mesh_corruption_is_rejected(
    tmp_path, old, new, diagnostic_verifier,
):
    from dataclasses import replace

    from airfoilfoam.postprocess.diagnostic_media import DiagnosticMediaError, _mesh as media_mesh

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    frame, = _frames(case, tuple(fields), fields)
    raw = frame.vtu_path.read_text(encoding="ascii")
    assert old in raw
    changed = raw.replace(old, new).encode("ascii")
    frame.vtu_path.write_bytes(changed)
    # Even freshly matching test pins cannot make malformed contents valid.
    forged = replace(frame, byte_size=len(changed), sha256=hashlib.sha256(changed).hexdigest())
    with pytest.raises(DiagnosticConversionError):
        _frames(case, tuple(fields), fields)
    with pytest.raises((DiagnosticConversionError, DiagnosticMediaError)):
        media_mesh(forged)
    with pytest.raises(RuntimeError):
        diagnostic_verifier.xml_proof(case, _diagnostic_frame_metadata(case, (forged,)), fields, times=tuple(fields))


def test_diagnostic_media_refuses_dtd_even_with_matching_test_pins(tmp_path, monkeypatch):
    from dataclasses import replace

    import meshio

    from airfoilfoam.postprocess.diagnostic_media import _mesh as media_mesh

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    frame, = _frames(case, tuple(fields), fields)
    raw = frame.vtu_path.read_bytes().replace(b"<VTKFile", b"<!DOCTYPE VTKFile><VTKFile", 1)
    frame.vtu_path.write_bytes(raw)
    forged = replace(frame, byte_size=len(raw), sha256=hashlib.sha256(raw).hexdigest())

    def unexpected_read(*args, **kwargs):
        pytest.fail("A DTD reached meshio before XML validation")

    monkeypatch.setattr(meshio, "read", unexpected_read)
    with pytest.raises(DiagnosticConversionError, match="XML declaration/entity"):
        media_mesh(forged)


def test_diagnostic_media_and_verifier_reject_changed_bytes_before_parsing(tmp_path, monkeypatch, diagnostic_verifier):
    import meshio

    from airfoilfoam.postprocess.diagnostic_media import DiagnosticMediaError, _mesh as media_mesh

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    frame, = _frames(case, tuple(fields), fields)
    raw = frame.vtu_path.read_bytes()
    frame.vtu_path.write_bytes(raw.replace(b"time='0.0160643059331'", b"time='0.0160643059332'"))

    def unexpected_read(*args, **kwargs):
        pytest.fail("Changed bytes reached meshio before pin validation")

    monkeypatch.setattr(meshio, "read", unexpected_read)
    with pytest.raises(DiagnosticMediaError, match="Frame changed before rendering"):
        media_mesh(frame)
    with pytest.raises(RuntimeError, match="Frame bytes differ"):
        diagnostic_verifier.xml_proof(case, _diagnostic_frame_metadata(case, (frame,)), fields, times=tuple(fields))


@pytest.mark.parametrize("anchor", ["header", "series-vtm", "series-vtu", "float64", "none"])
def test_diagnostic_rounded_native_times_need_independent_exact_identity(tmp_path, anchor):
    case, fields, series = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    vtk = case / "VTK"
    path = vtk / "converted_0/internal.vtu"
    raw = path.read_text(encoding="ascii")
    if anchor != "header":
        raw = "\n".join(line for line in raw.splitlines() if not line.startswith("<!--"))
    if anchor == "float64":
        raw = raw.replace("type='Float32' Name='TimeValue'", "type='Float64' Name='TimeValue'")
        raw = raw.replace(">0.0160643</DataArray>", ">0.0160643059331</DataArray>")
    path.write_text(raw, encoding="ascii")
    if anchor == "series-vtu":
        series["files"][0]["name"] = "converted_0/internal.vtu"
    maps = [series] if anchor.startswith("series-") else []
    if anchor == "none":
        with pytest.raises(DiagnosticConversionError, match="consistent actual-time metadata"):
            _export_time(path, vtk, maps)
    else:
        assert _export_time(path, vtk, maps) == float(next(iter(fields)))


@pytest.mark.parametrize("suffix", ["vtu", "vtm"])
@pytest.mark.parametrize("payload", [
    "<!DOCTYPE VTKFile>",
    '<!DOCTYPE VTKFile SYSTEM "file:///unread-native-dtd">',
    '<!DOCTYPE VTKFile [<!ENTITY time "0.0160643059331">]>',
    '<!DOCTYPE VTKFile [<!ENTITY % external SYSTEM "https://invalid.example/dtd">%external;]>',
    "<![CDATA[0.0160643]]>",
    "<!-- arbitrary comment -->",
    "<!-- time='0.0160643' -->",  # a second native-looking comment is not allowed
    "<?native arbitrary?>",
    "&time;", "&#49;", "&amp;",
])
def test_diagnostic_native_headers_preserve_xml_declaration_and_entity_refusal(
    tmp_path, suffix, payload, diagnostic_verifier,
):
    case, _, series = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    vtk = case / "VTK"
    frame = vtk / "converted_0/internal.vtu"
    path = frame if suffix == "vtu" else vtk / "converted_0.vtm"
    raw = path.read_text(encoding="ascii").replace("<VTKFile", payload + "<VTKFile", 1)
    path.write_text(raw, encoding="ascii")
    with pytest.raises(DiagnosticConversionError, match="XML declaration/entity"):
        _export_time(frame, vtk, [series])
    with pytest.raises(RuntimeError, match="declaration/entity/comment"):
        diagnostic_verifier.native_xml(path.read_bytes(), path.suffix)


@pytest.mark.parametrize("target,old,new", [
    ("vtu", "time='0.0160643059331'", "time='0.0160643059332'"),
    ("vtu", "time='0.0160643059331'", "time='0'"),
    ("vtu", "index='0'", "index='0.0160643059331'"),
    ("vtu", "region='region0'", "region='other'"),
    ("vtu", ">0.0160643</DataArray>", ">0.0160644</DataArray>"),
    ("vtu", ">0.0160643</DataArray>", ">0</DataArray>"),
    ("vtu", ">0.0160643</DataArray>", ">nan</DataArray>"),
    ("vtu", ">0.0160643</DataArray>", ">inf</DataArray>"),
    ("vtu", ">0.0160643</DataArray>", ">0.0160643 0.0160643</DataArray>"),
    ("vtu", "type='Float32' Name='TimeValue'", "type='Int32' Name='TimeValue'"),
    ("vtu", "NumberOfTuples='1'", "NumberOfTuples='2'"),
    ("vtu", "Name='TimeValue' NumberOfTuples='1' format='ascii'", "Name='TimeValue' format='binary'"),
    ("vtm", "time='0.0160643'", "time='0.0160644'"),
    ("vtm", ">0.01606430672109127</DataArray>", ">0.0160643059331</DataArray>"),
    ("vtm", "converted_0/internal.vtu", "converted_1/internal.vtu"),
    ("vtm", "converted_0/internal.vtu", "../internal.vtu"),
    ("vtm", "converted_0/internal.vtu", "/internal.vtu"),
    ("vtm", "converted_0/internal.vtu", "https://invalid.example/internal.vtu"),
    ("vtm", "<DataSet name='internal'", "<DataSet name='other'"),
    ("vtm", "</vtkMultiBlockDataSet>",
     "<DataSet name='internal' file='converted_0/internal.vtu' /></vtkMultiBlockDataSet>"),
    ("series", "0.0160643059331", "0.0160643059332"),
])
def test_diagnostic_native_time_and_map_conflicts_fail_closed(tmp_path, target, old, new):
    case, _, series = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    vtk = case / "VTK"
    frame = vtk / "converted_0/internal.vtu"
    if target == "series":
        series["files"][0]["time"] = float(new)
    else:
        path = frame if target == "vtu" else vtk / "converted_0.vtm"
        raw = path.read_text(encoding="ascii")
        assert old in raw
        path.write_text(raw.replace(old, new, 1), encoding="ascii")
    with pytest.raises(DiagnosticConversionError):
        _export_time(frame, vtk, [series])


@pytest.mark.parametrize("suffix", ["vtu", "vtm"])
def test_diagnostic_native_time_metadata_must_be_unambiguous(tmp_path, suffix):
    case, _, series = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    vtk = case / "VTK"
    frame = vtk / "converted_0/internal.vtu"
    path = frame if suffix == "vtu" else vtk / "converted_0.vtm"
    raw = path.read_text(encoding="ascii")
    start = raw.index("<DataArray ")
    end = raw.index("</DataArray>", start) + len("</DataArray>")
    array = raw[start:end]
    path.write_text(raw.replace(array, array + array, 1), encoding="ascii")
    with pytest.raises(DiagnosticConversionError, match="ambiguous time metadata"):
        _export_time(frame, vtk, [series])


def test_diagnostic_native_frames_never_select_a_nearby_requested_time(tmp_path):
    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    # Leave only native XML metadata, so this exercises the frame identity check
    # after series validation. The nearby request shares the rounded TimeValue.
    (case / "VTK/converted.vtm.series").unlink()
    nearby = "0.0160643059332"
    with pytest.raises(DiagnosticConversionError, match="extra, duplicate, or changed time"):
        _frames(case, (nearby,), {nearby: next(iter(fields.values()))})


@pytest.mark.parametrize("when", ["before-read", "after-read"])
def test_diagnostic_native_frame_bytes_cannot_change_after_time_validation(tmp_path, monkeypatch, when):
    import meshio

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    path = case / "VTK/converted_0/internal.vtu"
    validated = path.read_bytes()
    original_read = meshio.read
    readers = []

    def replace_after_read(filename, *, file_format):
        assert type(filename) is str and filename.startswith("/proc/self/fd/")
        assert file_format == "vtu"
        assert Path(filename).read_bytes() == validated
        readers.append(filename)
        raw = path.read_text(encoding="ascii")
        changed = raw.replace("time='0.0160643059331'", "time='0.0160643059332'")
        if when == "before-read":
            path.write_text(changed, encoding="ascii")
        mesh = original_read(filename, file_format=file_format)
        if when == "after-read":
            path.write_text(changed, encoding="ascii")
        return mesh

    monkeypatch.setattr(meshio, "read", replace_after_read)
    with pytest.raises(DiagnosticConversionError, match="Native frame changed during validation"):
        _frames(case, tuple(fields), fields)
    assert len(readers) == 1 and not Path(readers[0]).exists()
