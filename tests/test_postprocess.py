from pathlib import Path

import pytest

from airfoilfoam.postprocess.diagnostic_times import DiagnosticConversionError, _field, _Patch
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
