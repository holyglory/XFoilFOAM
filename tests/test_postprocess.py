import json
from pathlib import Path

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


def _diagnostic_native_output(tmp_path, rows):
    # Synthetic tiny mesh, never solver evidence. Only the native header/array
    # layouts and time spellings mirror the recorded output. Full native proof
    # belongs to the existing governed diagnostic-times journey.
    case = tmp_path / "converted"
    vtk = case / "VTK"
    vtk.mkdir(parents=True)
    series = {"file-series-version": "1.0", "files": []}
    fields_by_time = {}
    for index, (time_name, displayed, stored) in enumerate(rows):
        fields = ("U", "p", "T", "rho", "k", "omega", "nut", "alphat")
        if index:
            fields += ("yPlus",)
        fields_by_time[time_name] = fields
        directory = vtk / f"converted_{index}"
        directory.mkdir()

        def arrays(count):
            return "".join(
                f"<DataArray type='Float32' Name='{name}' format='ascii'"
                + (" NumberOfComponents='3'" if name == "U" else "")
                + ">" + " ".join(["1 0 0" if name == "U" else "1"] * count)
                + "</DataArray>" for name in fields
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


@pytest.mark.parametrize("rows", [
    _NATIVE_DIAGNOSTIC_TIMES,
    # Both times have the same Float32/printed value. Keep both exact frames.
    (_NATIVE_DIAGNOSTIC_TIMES[1], ("0.0240962958188", "0.0240963", "0.024096295237541199")),
])
def test_diagnostic_native_frames_keep_exact_times_and_real_field_shapes(tmp_path, rows):
    from airfoilfoam.postprocess.diagnostic_media import _mesh as media_mesh

    case, fields_by_time, series = _diagnostic_native_output(tmp_path, rows)
    times = tuple(fields_by_time)
    frames = _frames(case, times, fields_by_time)
    assert tuple(frame.source_time for frame in frames) == times
    assert tuple(frame.actual_time for frame in frames) == tuple(map(float, times))
    assert len({frame.actual_time for frame in frames}) == len(times)
    for frame in frames:
        assert frame.fields == fields_by_time[frame.source_time]
        # This is the same exact-time check and genuine mesh reader used by
        # diagnostic_media; no renderer or native process is started here.
        assert _export_time(frame.vtu_path, case / "VTK", [series]) == frame.actual_time
        mesh = media_mesh(frame)
        assert mesh.points.shape == (3, 3)
        assert len(mesh.cells) == 1
        assert set(mesh.point_data) == set(mesh.cell_data) == set(frame.fields)
    assert "yPlus" not in frames[0].fields and "yPlus" in frames[1].fields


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
def test_diagnostic_native_headers_preserve_xml_declaration_and_entity_refusal(tmp_path, suffix, payload):
    case, _, series = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    vtk = case / "VTK"
    frame = vtk / "converted_0/internal.vtu"
    path = frame if suffix == "vtu" else vtk / "converted_0.vtm"
    raw = path.read_text(encoding="ascii").replace("<VTKFile", payload + "<VTKFile", 1)
    path.write_text(raw, encoding="ascii")
    with pytest.raises(DiagnosticConversionError, match="XML declaration/entity"):
        _export_time(frame, vtk, [series])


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


def test_diagnostic_native_frame_bytes_cannot_change_after_time_validation(tmp_path, monkeypatch):
    import meshio

    case, fields, _ = _diagnostic_native_output(tmp_path, _NATIVE_DIAGNOSTIC_TIMES[:1])
    path = case / "VTK/converted_0/internal.vtu"
    original_read = meshio.read

    def replace_after_read(*args, **kwargs):
        mesh = original_read(*args, **kwargs)
        raw = path.read_text(encoding="ascii")
        path.write_text(raw.replace("time='0.0160643059331'", "time='0.0160643059332'"), encoding="ascii")
        return mesh

    monkeypatch.setattr(meshio, "read", replace_after_read)
    with pytest.raises(DiagnosticConversionError, match="Native frame changed during validation"):
        _frames(case, tuple(fields), fields)
