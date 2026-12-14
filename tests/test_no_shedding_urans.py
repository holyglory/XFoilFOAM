"""No-shedding URANS resolution (production failure validation-campaign-20260705).

Near-zero-lift cases (symmetric airfoils at alpha~0, or weakly-loaded points)
whose steady RANS does not converge are legitimately escalated to URANS. But at
alpha~0 there is essentially no vortex shedding, so the transient force history
is flat. The degenerate paths seen in production were:

  (a) FileExistsError copying the refined transient case when the retained
      start_time resolved to 0.0 (auto-refining a non-shedding case).
  (b) OpenFOAMError "URANS transient produced no coefficient.dat" (naca-0012
      alpha=0) — no periodic shedding to analyze.

The proper fix: detect no-shedding from the fluctuation amplitude BEFORE
auto-refine, skip refinement, and return a VALID steady-equivalent result whose
mean cl/cd/cm are the time-average of the transient window. Only genuinely
absent force data is an honest failure.
"""
import json
import math
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from airfoilfoam.models import CaseSpec, FluidProperties, RoughnessParams, SolverParams
from airfoilfoam.postprocess.unsteady import ForceHistory, force_history, is_no_shedding
from airfoilfoam import pipeline
from airfoilfoam.pipeline import (
    CaseOutcome,
    TransientResult,
    _run_transient_attempt,
    evaluate_urans_quality,
)


def _flat_history(
    cl_mean,
    cd_mean,
    *,
    cm_mean=0.0,
    t0=0.0,
    t1=1.0,
    n=400,
    noise_rms=0.0,
    cm_noise_rms=None,
):
    ts = [t0 + (t1 - t0) * i / (n - 1) for i in range(n)]
    return ForceHistory(
        t=ts,
        cl=[cl_mean] * n,
        cd=[cd_mean] * n,
        cm=[cm_mean] * n,
        cl_mean=cl_mean,
        cl_rms=noise_rms,
        cd_mean=cd_mean,
        cd_rms=noise_rms,
        cm_mean=cm_mean,
        cm_rms=noise_rms if cm_noise_rms is None else cm_noise_rms,
        shedding_freq_hz=0.0,
        strouhal=0.0,
        samples=n,
        period_s=None,
        retained_cycles=None,
        window_start=t0,
        window_end=t1,
    )


def _shedding_history(cl_mean, cd_mean, cl_rms, cd_rms, st=0.2, *, t0=0.0, t1=1.0, n=400):
    ts = [t0 + (t1 - t0) * i / (n - 1) for i in range(n)]
    return ForceHistory(
        t=ts,
        cl=[cl_mean] * n,
        cd=[cd_mean] * n,
        cm=[0.0] * n,
        cl_mean=cl_mean,
        cl_rms=cl_rms,
        cd_mean=cd_mean,
        cd_rms=cd_rms,
        cm_mean=0.0,
        cm_rms=0.0,
        shedding_freq_hz=st * 10.0,
        strouhal=st,
        samples=n,
        period_s=1.0 / (st * 10.0),
        retained_cycles=7,
        window_start=t0,
        window_end=t1,
    )


def _weak_slow_history(
    t0: float,
    t1: float,
    *,
    period_s: float = 2.0,
    period_visible: bool,
    n: int = 1001,
) -> ForceHistory:
    """A single weak St=0.05 wake trajectory, windowed at different horizons.

    The phase puts the first 0.72 s retained window around a broad lift maximum:
    its RMS falls just below the no-shedding amplitude threshold even though the
    longer trajectory is a real 0.02-Cl oscillation.  This is the production
    risk created by a six-guessed-cycle first precalc chunk.
    """
    ts = [t0 + (t1 - t0) * i / (n - 1) for i in range(n)]
    cl = [
        0.7 + 0.02 * math.cos(2.0 * math.pi * (t - 0.84) / period_s)
        for t in ts
    ]
    cd = [0.05] * n
    cl_mean = sum(cl) / n
    cl_rms = math.sqrt(sum((value - cl_mean) ** 2 for value in cl) / n)
    st = 0.05 if period_visible else 0.0
    return ForceHistory(
        t=ts,
        cl=cl,
        cd=cd,
        cm=[0.0] * n,
        cl_mean=cl_mean,
        cl_rms=cl_rms,
        cd_mean=0.05,
        cd_rms=0.0,
        cm_mean=0.0,
        cm_rms=0.0,
        shedding_freq_hz=0.5 if period_visible else 0.0,
        strouhal=st,
        samples=n,
        period_s=period_s if period_visible else None,
        retained_cycles=None,
        window_start=t0,
        window_end=t1,
    )


def _write_low_amplitude_inband_coeff(path: Path, span_s: float) -> None:
    """Real coefficient file with a tiny but spectrally clean St=0.2 ripple.

    Its amplitude is below the no-shedding floor, while its FFT peak is strong
    enough that the old period-first history path cropped the observation to
    the last three 0.5 s cycles.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    dt = 0.001
    n = int(round(span_s / dt)) + 1
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for i in range(n):
        t = min(span_s, i * dt)
        cl = 0.0006 + 0.0005 * math.sin(2.0 * math.pi * t / 0.5)
        rows.append(
            f"{t:.6f} 0.012 0 0 {cl:.9g} 0 0 -0.0004 0 0 0 0 0"
        )
    path.write_text("\n".join(rows) + "\n")


# --- detector -------------------------------------------------------------


def test_flat_lift_signal_is_no_shedding():
    # naca-0012 alpha=0 class: cl~0, cd small, no oscillation.
    assert is_no_shedding(_flat_history(cl_mean=0.0006, cd_mean=0.012))
    # Loaded but perfectly steady also counts as no-shedding.
    assert is_no_shedding(_flat_history(cl_mean=0.7, cd_mean=0.3))
    # Small numerical noise still classifies as steady.
    assert is_no_shedding(_flat_history(cl_mean=0.7, cd_mean=0.3, noise_rms=1e-4))


def test_no_shedding_requires_dense_quiet_all_channel_evidence():
    """A flat pair of endpoints or noisy Cm cannot certify a steady wake."""
    assert not is_no_shedding(
        _flat_history(cl_mean=0.0006, cd_mean=0.012, n=19)
    )
    assert not is_no_shedding(
        _flat_history(
            cl_mean=0.7,
            cd_mean=0.03,
            cm_mean=-0.08,
            cm_noise_rms=0.01,
        )
    )
    assert is_no_shedding(
        _flat_history(cl_mean=0.0006, cd_mean=0.012, n=20)
    )


def test_periodic_signal_is_not_no_shedding():
    # A genuine post-stall shedding history has a real oscillation amplitude.
    assert not is_no_shedding(_shedding_history(cl_mean=0.9, cd_mean=0.2, cl_rms=0.08, cd_rms=0.02))


def test_absent_history_is_not_no_shedding():
    # No force data at all is NOT no-shedding: it is an honest failure, and
    # there is nothing to average.
    assert not is_no_shedding(None)


@pytest.mark.parametrize("span_s,corrupt,accepted", [(0.075, False, True), (0.0333, False, False), (0.075, True, False)])
def test_retained_timestep_validation_uses_actual_physical_horizon_and_raw_certificate(
    tmp_path, span_s, corrupt, accepted,
):
    from scripts.materials.validate_low_mach_timestep import SPEC, grade_case

    coefficient = tmp_path / "postProcessing/forceCoeffs1/600/coefficient.dat"
    coefficient.parent.mkdir(parents=True)
    rows = ["# Time Cd Cl CmPitch"]
    for sample_index in range(2001):
        timestamp = 600.0000008 + span_s * sample_index / 2000.0
        lift = "nan" if corrupt and sample_index == 2000 else "-0.0444"
        rows.append(f"{timestamp:.12f} 0.0243765 {lift} -0.099")
    coefficient.write_text("\n".join(rows) + "\n")
    original = coefficient.read_bytes()
    result = grade_case(tmp_path, SPEC, SolverParams(force_transient=True, urans_fidelity="full"))

    assert result["acceptance_gates_passed"] is accepted
    assert result["required_no_shedding_observation_s"] == pytest.approx(0.07)
    assert result["invalid_raw_samples"] == int(corrupt)
    if accepted:
        certificate = result["no_shedding_certificate"]
        assert certificate["certified"]
        assert certificate["observed_observation_s"] == pytest.approx(0.07)
        assert certificate["observation_end_time"] == pytest.approx(600.0750008)
        assert result["post_discard_history"]["window_end"] - result["post_discard_history"]["window_start"] < 0.07
        assert result["urans_cycle_certificate"] is None
    else:
        assert result["no_shedding_certificate"] is None
    assert coefficient.read_bytes() == original


def test_retained_timestep_comparison_uses_exact_shared_window_without_rewriting_evidence(tmp_path):
    from scripts.materials.validate_low_mach_timestep import matched_window

    coefficient = tmp_path / "postProcessing/forceCoeffs1/600/coefficient.dat"
    coefficient.parent.mkdir(parents=True)
    timestamps = [600.0, 600.004, 600.01, 600.04, 600.071, 600.076]
    coefficient.write_text("# Time Cd Cl CmPitch\n" + "".join(
        f"{timestamp:.12f} 0.024 {-0.0444 + 0.01 * (timestamp - 600.0):.12g} -0.099\n"
        for timestamp in timestamps
    ))
    original = coefficient.read_bytes()
    window = matched_window(tmp_path, 600.005, 600.075)
    assert window["start"] == 600.005
    assert window["end"] == 600.075
    assert window["duration_s"] == pytest.approx(0.07)
    assert window["channels"]["cl"]["mean"] == pytest.approx(-0.0440)
    assert coefficient.read_bytes() == original
    with pytest.raises(ValueError, match="complete comparison window"):
        matched_window(tmp_path, 600.005, 600.08)


@pytest.mark.parametrize(
    "span_s,courant,enabled,noisy_moment,corrupt,ripple,expected_courant",
    [
        (0.02, 4.0, True, False, False, False, 4.0),
        (0.02, 4.0, True, False, False, True, 4.0),
        (0.003, 4.0, True, False, False, False, 1.0),
        (0.02, 4.0, False, False, False, False, 1.0),
        (0.02, 4.0, True, True, False, False, 1.0),
        (0.02, 4.0, True, False, True, False, 1.0),
        (0.02, 0.5, True, False, False, False, 0.5),
        (0.02, 15.0, True, False, False, False, 1.0),
    ],
)
def test_quiet_startup_releases_bounded_timestep_without_accepting_short_history(
    tmp_path, span_s, courant, enabled, noisy_moment, corrupt, ripple, expected_courant,
):
    system = tmp_path / "system"
    system.mkdir()
    startup_courant = min(courant, 1.0)
    startup_step = 1.3333333333333334e-6
    control = system / "controlDict"
    control.write_text(
        f"maxCo {startup_courant:g};\nmaxDeltaT {startup_step:.12g};\n"
        "writeInterval 0.000373345;\nrunTimeModifiable true;\n"
    )
    coefficient = tmp_path / "postProcessing/forceCoeffs1/600/coefficient.dat"
    coefficient.parent.mkdir(parents=True)
    rows = ["# Time Cd Cl CmPitch"]
    for sample_index in range(401):
        timestamp = 600.0 + span_s * sample_index / 400.0
        lift = -0.0444 + (0.0002 * math.sin(2.0 * math.pi * (timestamp - 600.0) / 0.005) if ripple else 0.0)
        moment = -0.099 + (0.01 * math.sin(sample_index) if noisy_moment else 0.0)
        if corrupt and sample_index == 400:
            moment = math.nan
        rows.append(f"{timestamp:.12f} 0.0243765 {lift:.12g} {moment:.12g}")
    coefficient.write_text("\n".join(rows) + "\n")
    solver = SolverParams(
        force_transient=True, urans_fidelity="full", transient_max_courant=courant,
    )
    spec = CaseSpec(chord=0.05, speed=30.0, aoa_deg=-5.0)
    monitor = pipeline._make_urans_monitor(
        tmp_path, spec, 600.0, solver_params=solver,
        settled_max_courant=courant, startup_max_delta_t=startup_step,
        allow_quiet_startup_release=enabled,
    )
    monitor()
    text = control.read_text()
    assert f"maxCo {expected_courant:g};" in text
    expected_step = startup_step * (courant if expected_courant > startup_courant else 1.0)
    assert float(re.search(r"maxDeltaT\s+([^;]+);", text)[1]) == pytest.approx(expected_step)
    if not ripple:
        assert "writeInterval 0.000373345;" in text
    assert "stopAt" not in text
    assert not (tmp_path / pipeline.URANS_EARLY_STOP_MARKER).exists()
    history = force_history(coefficient, speed=spec.speed, chord=spec.chord, discard_fraction=0.4)
    quality = evaluate_urans_quality(tmp_path, history, speed=spec.speed, chord=spec.chord)
    assert not quality.ok
    assert not quality.no_shedding


# --- decision routes through evaluate_urans_quality -----------------------


def test_no_shedding_takes_steady_mean_path_not_refine(tmp_path):
    hist = _flat_history(cl_mean=0.0006, cd_mean=0.012, t1=4.3)

    quality = evaluate_urans_quality(tmp_path, hist, speed=10.0, chord=1.0)

    # Valid steady-equivalent, and explicitly NOT refinable (auto-refining a
    # non-shedding case is what triggered the degenerate refined-copy crash).
    assert quality.ok
    assert quality.no_shedding
    assert not quality.can_refine
    assert quality.measured_period_s is None
    assert "no vortex shedding" in quality.reason


def test_no_shedding_certificate_refuses_a_corrupt_terminal_force_sample(tmp_path):
    """MUST-CATCH: the no-shedding escape hatch cannot hide NaN history."""
    hist = _flat_history(cl_mean=0.0006, cd_mean=0.012, t1=4.3)
    quality = evaluate_urans_quality(tmp_path, hist, speed=10.0, chord=1.0)
    assert quality.ok and quality.no_shedding

    hist.cd[-1] = math.nan
    certificate, reason = pipeline._no_shedding_observation_certificate(
        hist,
        quality,
        CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
    )

    assert certificate is None
    assert reason is not None
    assert "non-finite" in reason


def test_no_shedding_certificate_stamps_bounded_transport_statistics() -> None:
    """The live producer must not relabel raw stats as its transport witness."""
    history = _flat_history(
        cl_mean=0.7,
        cd_mean=0.035,
        cm_mean=-0.08,
        t1=4.3,
        n=21,
        noise_rms=0.0001,
    )
    # Model an otherwise finite projection whose first transmitted sample was
    # altered after source-window aggregation. The producer must stamp what it
    # actually transports; the control plane will reject a mismatched witness.
    history.cl[0] = 0.4
    quality = pipeline.UransQuality(
        ok=True,
        can_refine=False,
        no_shedding=True,
        reason="test no-shedding verdict",
        retained_start_time=0.0,
        retained_end_time=4.3,
    )

    certificate, reason = pipeline._no_shedding_observation_certificate(
        history,
        quality,
        CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
    )

    assert reason is None
    assert certificate is not None
    assert certificate.cl_mean == pytest.approx(0.7)
    assert certificate.cl_rms == pytest.approx(0.0001)
    assert certificate.transport_cl_mean == pytest.approx(0.6925)
    assert certificate.transport_cl_rms == pytest.approx(0.04683, abs=1e-5)
    assert certificate.transport_cl_mean != certificate.cl_mean
    assert certificate.transport_cl_rms != certificate.cl_rms


@pytest.mark.parametrize(
    ("retained_span_s", "accepted"),
    [(4.19, False), (4.21, True)],
)
def test_low_amplitude_inband_ripple_uses_full_no_shedding_observation_horizon(
    tmp_path,
    retained_span_s,
    accepted,
):
    """A tiny credible FFT line must not crop the physical flat-wake horizon.

    At U=10 m/s and c=1 m the shared floor is exactly 4.2 s. The below-floor
    trace remains pending physical acquisition; the above-floor trace is a
    valid steady-equivalent mean. Both retain their full real observation and
    expose no spurious shedding period.
    """
    coeff = tmp_path / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    _write_low_amplitude_inband_coeff(coeff, retained_span_s)
    history = force_history(
        coeff,
        speed=10.0,
        chord=1.0,
        discard_fraction=0.0,
        target_cycles=3,
    )
    minimum = pipeline._no_shedding_min_observation_s(10.0, 1.0)

    assert minimum == pytest.approx(4.2)
    assert is_no_shedding(history)
    assert history.period_s is None
    assert history.strouhal == 0.0
    assert history.t[-1] - history.t[0] == pytest.approx(retained_span_s)

    quality = evaluate_urans_quality(
        tmp_path,
        history,
        speed=10.0,
        chord=1.0,
        min_cycles=3.0,
        min_no_shedding_observation_s=minimum,
    )
    assert quality.ok is accepted
    assert quality.no_shedding is accepted
    if accepted:
        assert "no vortex shedding" in quality.reason
    else:
        assert "apparently flat" in quality.reason
        assert "slow-shedding observation horizon" in quality.reason

    # The mandatory precalc stationarity gate may not reinterpret a tiny FFT
    # ripple and bypass the no-shedding observation decision above.
    graded = pipeline._grade_precalc_established_oscillation(
        tmp_path,
        [coeff],
        CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
        SolverParams(
            force_transient=True,
            urans_fidelity="precalc",
            urans_min_periods=3,
            transient_discard_fraction=0.0,
        ),
        quality,
        early_stopped=False,
    )
    assert graded is quality


def test_precalc_short_apparent_flat_signal_is_not_yet_no_shedding(tmp_path):
    """Less than one slow plausible cycle cannot prove a wake is steady."""
    history = _weak_slow_history(0.48, 1.2, period_visible=False)
    minimum = pipeline._no_shedding_min_observation_s(10.0, 1.0)

    assert is_no_shedding(history)  # the short envelope really looks flat
    assert minimum == pytest.approx(4.2)  # 2.1 periods at the St=0.05 edge

    quality = evaluate_urans_quality(
        tmp_path,
        history,
        speed=10.0,
        chord=1.0,
        min_no_shedding_observation_s=minimum,
    )

    assert not quality.ok
    assert not quality.no_shedding
    assert quality.measured_period_s is None
    assert "apparently flat" in quality.reason
    assert "slow-shedding observation horizon" in quality.reason


def test_physical_tail_overrides_locally_flat_period_window(tmp_path):
    """MUST-CATCH: a quiet cropped phase cannot restart period acquisition.

    Production AoA 20 restored 0.148 s of one same-case trajectory.  Its final
    three-period publication slice spanned only about 0.011 s and looked flat,
    while the byte-backed 0.07 s slow-period tail was measurably non-flat.  The
    old quality gate ignored the long-tail verdict and exhausted acquisition
    repeatedly.  The physical tail owns the steady-vs-shedding decision; the
    compact window still owns periodic grading.
    """
    compact = _shedding_history(
        cl_mean=1.0,
        cd_mean=0.33,
        cl_rms=1e-4,
        cd_rms=1e-4,
        st=0.45,
        t0=0.137,
        t1=0.1482,
    )
    physical_tail = _shedding_history(
        cl_mean=1.0,
        cd_mean=0.33,
        cl_rms=0.02,
        cd_rms=0.004,
        st=0.45,
        t0=0.0782,
        t1=0.1482,
    )

    assert is_no_shedding(compact)
    assert not is_no_shedding(physical_tail)

    quality = evaluate_urans_quality(
        tmp_path,
        compact,
        speed=30.0,
        chord=0.05,
        min_cycles=3.0,
        min_no_shedding_observation_s=0.07,
        no_shedding_history=physical_tail,
    )

    assert quality.measured_period_s == pytest.approx(0.05 / (0.45 * 30.0))
    assert "apparently flat signal" not in quality.reason
    assert "period acquisition" not in quality.reason


def test_transient_attempt_routes_physical_tail_to_quality_gate(
    tmp_path, monkeypatch
):
    """The live solver path must not drop the long-tail amplitude verdict."""
    compact = _shedding_history(
        cl_mean=1.0,
        cd_mean=0.33,
        cl_rms=1e-4,
        cd_rms=1e-4,
        st=0.45,
        t0=0.137,
        t1=0.1482,
    )
    physical_tail = _shedding_history(
        cl_mean=1.0,
        cd_mean=0.33,
        cl_rms=0.02,
        cd_rms=0.004,
        st=0.45,
        t0=0.0782,
        t1=0.1482,
    )
    histories = iter((compact, physical_tail))
    monkeypatch.setattr(
        pipeline,
        "compute_force_history",
        lambda *_args, **_kwargs: next(histories),
    )

    class FakeRunner:
        def solver(self, case_dir, *_args, **_kwargs):
            coeff = (
                case_dir
                / "postProcessing"
                / "forceCoeffs1"
                / "0"
                / "coefficient.dat"
            )
            coeff.parent.mkdir(parents=True, exist_ok=True)
            rows = [
                "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
                "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
            ]
            # A real slow-wake witness needs temporal density too.  Match the
            # exact 0.07-s physical tail returned by the fake reducer while
            # supplying 41 raw rows, rather than relying on two endpoints.
            for index in range(41):
                t = 0.0782 + 0.07 * index / 40
                rows.append(
                    f"{t:.6g} 0.33 0 0 1 0 0 -0.17 0 0 0 0 0"
                )
            coeff.write_text("\n".join(rows) + "\n")
            return SimpleNamespace(ok=True, stdout="pimple ok")

    captured = {}

    def fake_evaluate(*_args, no_shedding_history=None, **_kwargs):
        captured["no_shedding_history"] = no_shedding_history
        return pipeline.UransQuality(
            ok=False,
            can_refine=True,
            reason="frames/cycle 0 < 20",
            measured_period_s=compact.period_s,
            retained_cycles=3.0,
        )

    monkeypatch.setattr(pipeline, "CaseBuilder", _FakeCaseBuilder)
    monkeypatch.setattr(pipeline, "evaluate_urans_quality", fake_evaluate)
    monkeypatch.setattr(
        pipeline,
        "_grade_precalc_established_oscillation",
        lambda _case, _paths, _spec, _params, quality, **_kwargs: quality,
    )
    monkeypatch.setattr(
        pipeline,
        "_grade_full_strict_stationarity",
        lambda _case, _paths, _spec, _params, quality, **_kwargs: quality,
    )

    transient_dir = tmp_path / "transient"
    (transient_dir / "0").mkdir(parents=True)
    result = _run_transient_attempt(
        transient_dir,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=CaseSpec(chord=0.05, speed=30.0, aoa_deg=20.0),
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(
            force_transient=True,
            urans_fidelity="precalc",
            urans_min_periods=3,
            transient_discard_fraction=0.4,
        ),
        runner=FakeRunner(),
        n_proc=1,
        timeout=120,
        run_time=0.08,
        delta_t=1e-5,
    )

    assert result is not None
    assert captured["no_shedding_history"] is physical_tail


def test_precalc_apparent_flat_signal_acquires_slow_period_in_same_case(
    tmp_path, monkeypatch
):
    """The apparent-flat first chunk follows bounded physical acquisition.

    The same weak St=0.05 trajectory is regraded as its retained window grows.
    It is not allowed to terminate as no-shedding at 0.36 real cycles; the
    controller reaches the physical slow edge and then the three-period target
    without copying or restarting the case.
    """
    speed = 10.0
    chord = 1.0
    guess_period = chord / (pipeline.TRANSIENT_INITIAL_STROUHAL * speed)
    minimum = pipeline._no_shedding_min_observation_s(speed, chord)
    discard = 0.4
    solver = SolverParams(
        force_transient=True,
        urans_fidelity="precalc",
        urans_min_periods=3,
        transient_discard_fraction=discard,
    )
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    def result_for(start: float, end: float) -> TransientResult:
        retained_start = discard * end
        retained_span = end - retained_start
        history = _weak_slow_history(
            retained_start,
            end,
            period_visible=retained_span + 1e-9 >= minimum,
        )
        quality = evaluate_urans_quality(
            tcase,
            history,
            speed=speed,
            chord=chord,
            min_cycles=3.0,
            min_frames_per_cycle=0.0,
            min_no_shedding_observation_s=minimum,
        )
        if quality.measured_period_s is not None:
            # Recorder density is outside this controller-policy regression;
            # model a healthy 30-frame/cycle tail so only aerodynamic horizon
            # acquisition determines the continuation size.
            quality = pipeline._quality_with(
                quality,
                retained_frame_count=max(1, round(30.0 * quality.retained_cycles)),
                frames_per_cycle=30.0,
            )
        return TransientResult(
            avg=SimpleNamespace(
                cl=history.cl_mean,
                cd=history.cd_mean,
                cm=history.cm_mean,
                cl_cd=history.cl_mean / history.cd_mean,
                cl_std=history.cl_rms,
                cd_std=history.cd_rms,
                cm_std=history.cm_rms,
            ),
            case_dir=tcase,
            force_history=history,
            quality=quality,
            start_time=start,
            end_time=end,
            run_time=end - start,
            wall_seconds=0.0,
        )

    first_end = 6.0 * guess_period
    (tcase / f"{first_end:.10g}").mkdir()
    first = result_for(0.0, first_end)
    assert is_no_shedding(first.force_history)
    assert not first.quality.no_shedding

    calls: list[dict] = []

    def fake_attempt(
        case_dir,
        *_args,
        run_time=None,
        coeff_start_time=None,
        refined=False,
        **_kwargs,
    ):
        start = pipeline._latest_time(case_dir)
        end = start + float(run_time)
        (case_dir / f"{end:.10g}").mkdir(exist_ok=True)
        calls.append(
            {
                "run_time": float(run_time),
                "coeff_start_time": coeff_start_time,
                "refined": refined,
            }
        )
        return result_for(start, end)

    monkeypatch.setattr(pipeline, "_run_transient_attempt", fake_attempt)
    result = pipeline._extend_transient_until_periods(
        tcase,
        first,
        0.0,
        None,
        None,
        {},
        CaseSpec(chord=chord, speed=speed, aoa_deg=15.0),
        None,
        None,
        solver,
        None,
        1,
        4 * 3600,
        guess_period / 5000.0,
    )

    assert result.quality.ok
    assert not result.quality.no_shedding
    assert result.quality.measured_period_s == pytest.approx(2.0)
    # 6 guessed cycles were already run; acquisition reaches 10, 20, then the
    # St=0.05 slow-edge acquisition horizon (37), before measured-period retention reaches
    # the three-cycle preliminary target.
    assert [call["run_time"] / guess_period for call in calls] == pytest.approx(
        [4.0, 10.0, 17.0, 23.0]
    )
    assert all(call["coeff_start_time"] == pytest.approx(0.0) for call in calls)
    assert all(not call["refined"] for call in calls)


def test_precalc_true_no_shedding_is_accepted_after_slow_horizon(tmp_path):
    minimum = pipeline._no_shedding_min_observation_s(10.0, 1.0)
    history = _flat_history(
        cl_mean=0.0006,
        cd_mean=0.012,
        t0=0.0,
        t1=minimum + 1e-6,
        n=1600,
    )

    quality = evaluate_urans_quality(
        tmp_path,
        history,
        speed=10.0,
        chord=1.0,
        min_no_shedding_observation_s=minimum,
    )

    assert quality.ok
    assert quality.no_shedding
    assert not quality.can_refine
    assert quality.measured_period_s is None


def test_period_acquisition_skips_exhausted_field_horizon_using_force_progress(
    tmp_path, monkeypatch
):
    """A lagging field write must not schedule a zero-progress continuation.

    Production angle 12 had force evidence at 20.000 guessed periods while the
    latest restartable field directory was still at 19.84. The controller used
    only the field directory to select the next 20-period horizon, so the
    resulting chunk could not advance beyond force evidence already retained.
    It must select the following physical slow-edge horizon from the strongest
    same-case progress token instead.
    """
    speed = 30.0
    chord = 0.05
    guess_period = chord / (pipeline.TRANSIENT_INITIAL_STROUHAL * speed)
    field_cycles = 19.8409264843968
    force_cycles = 20.0002196814797
    field_end = field_cycles * guess_period
    force_end = force_cycles * guess_period
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)
    (tcase / f"{field_end:.15g}").mkdir()

    first_history = _flat_history(
        cl_mean=0.893659,
        cd_mean=0.156141,
        t0=force_end - 0.00609854,
        t1=force_end,
        n=500,
    )
    minimum = pipeline._no_shedding_min_observation_s(speed, chord)
    first_quality = evaluate_urans_quality(
        tcase,
        first_history,
        speed=speed,
        chord=chord,
        min_cycles=3.0,
        min_no_shedding_observation_s=minimum,
    )
    assert not first_quality.ok
    assert pipeline.URANS_APPARENT_FLAT_OBSERVATION_MARKER in first_quality.reason
    first = TransientResult(
        avg=SimpleNamespace(cl=0.893659, cd=0.156141, cm=-0.136212),
        case_dir=tcase,
        force_history=first_history,
        quality=first_quality,
        start_time=0.0,
        end_time=force_end,
        run_time=force_end,
        wall_seconds=1.0,
    )
    calls: list[float] = []

    def fake_attempt(case_dir, *_args, run_time=None, **_kwargs):
        run_time = float(run_time)
        calls.append(run_time)
        # A sub-guess request reproduces the production no-progress boundary:
        # OpenFOAM retains no newer restart field or force sample.
        if run_time < guess_period:
            return first
        end = pipeline._latest_time(case_dir) + run_time
        (case_dir / f"{end:.15g}").mkdir()
        history = _flat_history(
            cl_mean=0.893659,
            cd_mean=0.156141,
            t0=0.0,
            t1=end,
            n=1500,
        )
        quality = evaluate_urans_quality(
            case_dir,
            history,
            speed=speed,
            chord=chord,
            min_cycles=3.0,
            min_no_shedding_observation_s=minimum,
        )
        return TransientResult(
            avg=SimpleNamespace(cl=0.893659, cd=0.156141, cm=-0.136212),
            case_dir=case_dir,
            force_history=history,
            quality=quality,
            start_time=field_end,
            end_time=end,
            run_time=run_time,
            wall_seconds=1.0,
        )

    monkeypatch.setattr(pipeline, "_run_transient_attempt", fake_attempt)
    solver = SolverParams(
        force_transient=True,
        urans_fidelity="precalc",
        urans_min_periods=3,
        transient_cycles=10,
        transient_discard_fraction=0.4,
    )
    result = pipeline._extend_transient_until_periods(
        tcase,
        first,
        0.0,
        None,
        None,
        {},
        CaseSpec(chord=chord, speed=speed, aoa_deg=12.0),
        None,
        None,
        solver,
        None,
        1,
        4 * 3600,
        guess_period / 5000.0,
    )

    slow_horizon = pipeline._period_acquisition_horizons(solver)[-1]
    assert calls == pytest.approx([(slow_horizon - force_cycles) * guess_period])
    assert result.quality.ok
    assert result.quality.no_shedding


def test_full_true_flat_signal_waits_for_same_physical_horizon(
    tmp_path, monkeypatch
):
    """Verified/full evidence must not certify steady flow more easily.

    The default ten-guess full run retains only 1.2 s here (0.6 cycles at the
    St=0.05 edge).  It therefore follows the same bounded, same-case physical
    acquisition to 20 and 37 guesses before accepting a truly flat wake.
    """
    speed = 10.0
    chord = 1.0
    discard = 0.4
    guess_period = chord / (pipeline.TRANSIENT_INITIAL_STROUHAL * speed)
    minimum = pipeline._no_shedding_min_observation_s(speed, chord)
    solver = SolverParams(
        force_transient=True,
        urans_fidelity="full",
        urans_min_periods=7,
        transient_cycles=10.0,
        transient_discard_fraction=discard,
    )
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    def result_for(start: float, end: float) -> TransientResult:
        history = _flat_history(
            cl_mean=0.0006,
            cd_mean=0.012,
            t0=discard * end,
            t1=end,
            n=1001,
        )
        quality = evaluate_urans_quality(
            tcase,
            history,
            speed=speed,
            chord=chord,
            min_cycles=7.0,
            min_no_shedding_observation_s=minimum,
        )
        return TransientResult(
            avg=SimpleNamespace(
                cl=history.cl_mean,
                cd=history.cd_mean,
                cm=history.cm_mean,
                cl_cd=history.cl_mean / history.cd_mean,
                cl_std=history.cl_rms,
                cd_std=history.cd_rms,
                cm_std=history.cm_rms,
            ),
            case_dir=tcase,
            force_history=history,
            quality=quality,
            start_time=start,
            end_time=end,
            run_time=end - start,
            wall_seconds=(end - start) * 100.0,
        )

    first_end = 10.0 * guess_period
    (tcase / f"{first_end:.10g}").mkdir()
    first = result_for(0.0, first_end)
    assert not first.quality.ok
    assert not first.quality.no_shedding
    assert first.force_history.t[-1] - first.force_history.t[0] == pytest.approx(1.2)

    calls: list[dict] = []

    def fake_attempt(
        case_dir,
        *_args,
        run_time=None,
        coeff_start_time=None,
        refined=False,
        **_kwargs,
    ):
        start = pipeline._latest_time(case_dir)
        end = start + float(run_time)
        (case_dir / f"{end:.10g}").mkdir(exist_ok=True)
        calls.append(
            {
                "run_time": float(run_time),
                "coeff_start_time": coeff_start_time,
                "refined": refined,
            }
        )
        return result_for(start, end)

    monkeypatch.setattr(pipeline, "_run_transient_attempt", fake_attempt)
    result = pipeline._extend_transient_until_periods(
        tcase,
        first,
        0.0,
        None,
        None,
        {},
        CaseSpec(chord=chord, speed=speed, aoa_deg=0.0),
        None,
        None,
        solver,
        None,
        1,
        12 * 3600,
        guess_period / 5000.0,
    )

    assert result.quality.ok
    assert result.quality.no_shedding
    retained_span = result.force_history.t[-1] - result.force_history.t[0]
    assert retained_span >= minimum
    assert retained_span == pytest.approx(
        pipeline._period_acquisition_horizons(solver)[-1]
        * guess_period
        * (1.0 - discard)
    )
    assert [call["run_time"] / guess_period for call in calls] == pytest.approx(
        [10.0, 17.0]
    )
    assert all(call["coeff_start_time"] == pytest.approx(0.0) for call in calls)
    assert all(not call["refined"] for call in calls)


def _full_observation_case(
    tmp_path, monkeypatch, *, origin=600.0, speed=30.0, chord=0.1,
    wall_seconds=5500.0, timeout=43200.0, span=None, rate_origin=None,
):
    """Exercise the existing continuation boundary with costed solver doubles.

    Defaults are synthetic cost/trace inputs. Private retained records are
    supplied separately by the governed caller, never copied into this suite.
    """
    from dataclasses import replace

    span = 20.0 * chord / speed if span is None else span
    end = origin + span
    period = 0.65 * span
    tcase = tmp_path / "transient"
    (tcase / f"{origin:.15g}").mkdir(parents=True)
    (tcase / f"{end:.15g}").mkdir(exist_ok=True)
    history = _flat_history(0.25, 0.04, t0=origin + 0.4 * span, t1=end)
    history.cl = [0.3 - 0.1 * i / (len(history.t) - 1) for i in range(len(history.t))]
    history.cl_mean = sum(history.cl) / len(history.cl)
    history.cl_rms = math.sqrt(sum((x - history.cl_mean) ** 2 for x in history.cl) / len(history.cl))
    history.period_s = period
    solver = SolverParams(
        force_transient=True, urans_fidelity="full", urans_min_periods=7,
        transient_cycles=10, transient_discard_fraction=0.4,
    )
    first = TransientResult(
        avg=SimpleNamespace(cl=history.cl_mean, cd=history.cd_mean, cm=0.0),
        case_dir=tcase, force_history=history,
        quality=pipeline.UransQuality(
            ok=False, can_refine=True, reason="retained cycles 0.92 < 7.00",
            measured_period_s=period, retained_cycles=0.6 * span / period,
        ),
        start_time=origin, end_time=end, run_time=span,
        wall_seconds=wall_seconds,
    )
    case = SimpleNamespace(
        tcase=tcase, first=first, solver=solver,
        spec=CaseSpec(speed=speed, chord=chord, aoa_deg=-5.0),
        origin=origin, rate_origin=rate_origin, timeout=timeout,
        calls=[], fraction=1.0, quiet=False, failure=None,
    )

    def fake_attempt(case_dir, *args, run_time, **kwargs):
        case.calls.append(dict(run_time=run_time, args=args, **kwargs))
        if case.failure == "timeout":
            raise pipeline.TransientTimeoutError("observation timed out", restartable=True)
        if case.failure == "crash":
            return None
        start = pipeline._latest_time(case_dir)
        end = start + run_time * case.fraction
        (case_dir / f"{end:.15g}").mkdir(exist_ok=True)
        quality = case.first.quality
        history = case.first.force_history
        if case.quiet:
            # The actual grader still owns acceptance. A short quiet suffix
            # cannot inherit the whole trajectory's physical observation.
            history = _flat_history(0.0006, 0.012, t0=case.origin, t1=end, n=2001)
            quality = evaluate_urans_quality(
                case_dir, history, speed, chord, min_cycles=7,
                min_no_shedding_observation_s=pipeline._no_shedding_min_observation_s(speed, chord),
                no_shedding_history=history, no_shedding_history_authoritative=True,
            )
        rate_span = case.first.end_time - (
            case.rate_origin if case.rate_origin is not None else case.origin
        )
        return replace(
            case.first, quality=quality, force_history=history,
            start_time=start, end_time=end, run_time=end - start,
            wall_seconds=case.first.wall_seconds * (end - start) / max(rate_span, 1e-12),
        )

    def run(**kwargs):
        return pipeline._extend_transient_until_periods(
            case.tcase, replace(case.first), case.origin, None, None, {},
            case.spec, None, None, case.solver, None, 1, case.timeout,
            chord / (pipeline.TRANSIENT_INITIAL_STROUHAL * speed * 5000.0),
            rate_origin=case.rate_origin, **kwargs,
        )

    monkeypatch.setattr(pipeline, "_run_transient_attempt", fake_attempt)
    case.run = run
    return case


def _full_resumed_raw_case(tmp_path, monkeypatch, *, origin=0.0, wall=5500.0, ambiguous=True, span_tc=20):
    """Saved raw coefficients and actual-shaped solver clock records, no private data.

    Only the external solver and the period ambiguity decision are doubled.
    Staging/execution integration lives in test_continuation; this fixture
    exercises the real first-call sizing, dictionaries, history and graders.
    """
    spec = CaseSpec(chord=0.1, speed=30.0, aoa_deg=0.0)
    tc = spec.chord / spec.speed
    latest = origin + span_tc * tc
    tcase = tmp_path / "transient_a3"
    (tcase / "system").mkdir(parents=True)
    (tcase / "system" / "controlDict").write_text("application pimpleFoam;\n")
    for t in (origin, latest):
        directory = tcase / f"{t:.17g}"
        directory.mkdir()
        for field in ("U", "p"):
            (directory / field).write_text(f"saved {field}\n")
    pipeline.write_transient_start_marker(tcase, origin)

    def coefficients(start, end, segment):
        path = tcase / "postProcessing" / "forceCoeffs1" / f"{segment:.17g}" / "coefficient.dat"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# Time Cd Cl Cm\n" + "".join(
            f"{start + (end-start)*i/2000:.17g} 0.012 0.0006 0\n" for i in range(2001)
        ))

    coefficients(origin, latest, origin)
    (tcase / "log.pimpleFoam").write_text(
        "Exec : decomposePar -latestTime -force\nCreate mesh for time = 0\n"
        "Exec : pimpleFoam -parallel\n"
        f"Create mesh for time = {origin:.17g}\n"
        f"Time = {origin + 0.5*(latest-origin):.17g}\n"
        f"ExecutionTime = 1 s  ClockTime = {wall / 2:.17g} s\n"
        f"Time = {latest:.17g}\nExecutionTime = 2 s  ClockTime = {wall:.17g} s\n"
    )
    period = 0.65 * (latest-origin)
    estimate = pipeline.PeriodEstimate(period, ambiguous, period, period)
    monkeypatch.setattr(pipeline, "estimate_period", lambda *a, **k: estimate)
    calls = []
    state = SimpleNamespace(fraction=1.0, timed_out=False, source_refined=False)

    class Solver:
        def solver(self, case_dir, app, n_proc, *, restart, **kwargs):
            assert case_dir == tcase and restart
            control = (case_dir / "system" / "controlDict").read_text()
            start = float(re.search(r"\bstartTime\s+([^;]+);", control)[1])
            end = float(re.search(r"\bendTime\s+([^;]+);", control)[1])
            calls.append((start, end, control, kwargs))
            actual_end = start + (end-start) * state.fraction
            coefficients(start, actual_end, start)
            directory = case_dir / f"{actual_end:.17g}"
            directory.mkdir(exist_ok=True)
            for field in ("U", "p"):
                (directory / field).write_text(f"continued {field}\n")
            return SimpleNamespace(
                ok=not state.timed_out, returncode=124 if state.timed_out else 0,
                timed_out=state.timed_out,
                stdout=f"Exec : pimpleFoam\nCreate mesh for time = {start:.17g}\nTime = {actual_end:.17g}\n"
                       f"ExecutionTime = 1 s  ClockTime = {wall:.17g} s\n",
            )

    solver = SolverParams(force_transient=True, urans_fidelity="full", urans_min_periods=7,
                          transient_cycles=10, transient_discard_fraction=0.4,
                          transient_auto_refine=False, write_images=[])

    def run():
        return pipeline._run_transient(
            tmp_path, None, pipeline.MeshParams(), spec,
            FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
            RoughnessParams(), solver, Solver(), 1, 43200,
            resume=pipeline.TransientResume(
                transient_start=origin, resume_from=pipeline._latest_time(tcase),
                transient_subdir=tcase.name, budget_stopped=True,
                source_refined=state.source_refined,
            ),
        )

    return SimpleNamespace(run=run, tcase=tcase, spec=spec, solver=solver,
                           origin=origin, latest=latest, calls=calls, state=state, tc=tc)


@pytest.mark.parametrize("fault", [None, "oversize", "long-line", "wrong-origin", "early-reset"])
def test_full_resume_streams_solver_log_with_independent_bounds(tmp_path, monkeypatch, fault):
    case = _full_resumed_raw_case(tmp_path, monkeypatch, origin=600.0)
    log = case.tcase / "log.pimpleFoam"
    # Put the original mesh line and first clock far from the final saved
    # time. A tail-only reader would miss the inconsistent earlier clock.
    prefix, end = log.read_bytes().rsplit(b"\nTime = ", 1)
    padding = b"Solving for Ux, initial residual = 0.001\n" * 100
    if fault == "long-line":
        padding += b"x" * 128 + b"\n"
    elif fault == "wrong-origin":
        prefix = prefix.replace(b"mesh for time = 600", b"mesh for time = 600.01")
    elif fault == "early-reset":
        prefix = prefix.replace(b"ClockTime = 2750", b"ClockTime = 7000")
    log.write_bytes(prefix + b"\n" + padding + b"Time = " + end)
    size = log.stat().st_size
    monkeypatch.setattr(pipeline, "_CONTINUATION_METADATA_MAX_BYTES", 128)
    monkeypatch.setattr(pipeline, "_CONTINUATION_SOLVER_LOG_MAX_BYTES", size - int(fault == "oversize"))
    monkeypatch.setattr(pipeline, "_CONTINUATION_SOLVER_LOG_MAX_LINE_BYTES", 128)
    resume = pipeline.TransientResume(case.origin, case.latest, transient_subdir=case.tcase.name)
    paths = pipeline._transient_coeff_selection(case.tcase, case.origin)
    cost = pipeline._saved_transient_solve_cost(case.tcase, resume, paths)
    if fault is None:
        assert cost == (case.origin, case.latest, 5500.0)
    else:
        assert cost is None


@pytest.mark.parametrize("origin", [0.0, 600.0])
@pytest.mark.parametrize("branch", ["ambiguous-expensive", "ambiguous-affordable", "confident-unaffordable"])
def test_full_resume_first_call_uses_saved_clock_and_real_grade(tmp_path, monkeypatch, origin, branch):
    case = _full_resumed_raw_case(tmp_path, monkeypatch, origin=origin,
        wall=50.0 if branch == "ambiguous-affordable" else 5500.0,
        ambiguous=branch != "confident-unaffordable")
    original = case.solver.model_dump(mode="json")
    result = case.run()
    marker = case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER
    if branch == "confident-unaffordable":
        assert not case.calls and not marker.exists()
        assert not result.quality.ok
        assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
        return
    assert len(case.calls) == 1
    start, end, control, _kwargs = case.calls[0]
    assert start == pytest.approx(case.latest)
    assert result.start_time == pytest.approx(origin)
    assert result.quality.ok and result.quality.no_shedding
    assert case.solver.model_dump(mode="json") == original
    assert pipeline.read_transient_start_marker(case.tcase) == origin
    certificate, error = pipeline._no_shedding_observation_certificate(
        result.force_history, result.quality, case.spec, raw_coefficient_paths=result.coeff_paths,
    )
    assert certificate is not None, error
    if branch == "ambiguous-expensive":
        assert end == pytest.approx(origin + 44*case.tc)
        recorded = json.loads(marker.read_text())
        assert recorded["cost_basis"] == "saved_solver_log"
        assert recorded["cost_origin"] == origin
        assert recorded["measured_wall_s"] == 5500.0
    else:
        assert end > origin + 44*case.tc
        assert not marker.exists()
    assert "writeInterval" in control and "maxDeltaT" in control


@pytest.mark.parametrize("guard", ["missing-cost", "wrong-origin", "wrong-time", "reset-clock",
    "expired-budget", "budget-during-grading", "elapsed", "impulse", "numerical",
    "archived-refined", "already-used"])
def test_full_resume_refuses_unjustified_first_observation(tmp_path, monkeypatch, guard):
    case = _full_resumed_raw_case(tmp_path, monkeypatch)
    log = case.tcase / "log.pimpleFoam"
    if guard == "missing-cost":
        log.unlink()
    elif guard == "wrong-origin":
        log.write_text(log.read_text().replace("Create mesh for time = 0", "Create mesh for time = -10"))
    elif guard == "wrong-time":
        log.write_text(log.read_text().replace(f"Time = {case.latest:.17g}", "Time = 0.1234"))
    elif guard == "reset-clock":
        log.write_text(log.read_text().replace("ClockTime = 5500", "ClockTime = 1"))
    elif guard == "expired-budget":
        monkeypatch.setattr(pipeline, "case_solver_remaining_seconds", lambda *a: 1.0)
    elif guard == "budget-during-grading":
        budgets = iter((43200.0, 1.0))
        monkeypatch.setattr(pipeline, "case_solver_remaining_seconds", lambda *a: next(budgets, 1.0))
    elif guard == "archived-refined":
        case.state.source_refined = True
    elif guard == "impulse":
        (case.tcase / pipeline.URANS_IMPULSE_RECOVERY_MARKER).write_text("{}\n")
    elif guard == "numerical":
        (case.tcase / pipeline.URANS_NUMERICAL_RECOVERY_DIR).mkdir()
    elif guard == "already-used":
        (case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).write_text("{}\n")
    if guard == "elapsed":
        now = pipeline.time.monotonic()
        _chunk, result = pipeline._initial_full_resume_chunk(
            case.tcase, pipeline.TransientResume(0.0, case.latest, transient_subdir=case.tcase.name),
            case.spec, case.solver, None, proposed_chunk=1.0, initial_period=2*case.tc,
            period=0.65*(case.latest-case.origin), timeout=43200,
            started=now-35000, deadline=now+8200,
        )
    else:
        result = case.run()
    assert result is not None and not result.quality.ok and not case.calls
    assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    assert (case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).exists() is (guard == "already-used")


def test_full_resume_partial_observation_keeps_marker_and_failed_grade(tmp_path, monkeypatch):
    case = _full_resumed_raw_case(tmp_path, monkeypatch, origin=600.0)
    case.state.fraction, case.state.timed_out = 0.25, True
    result = case.run()
    assert not result.quality.ok and pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    marker = case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER
    retained = marker.read_bytes()
    again = case.run()
    assert not again.quality.ok and len(case.calls) == 1
    assert marker.read_bytes() == retained


@pytest.mark.parametrize("span_tc", [2, 20])
def test_full_resume_without_clock_preserves_only_existing_small_acquisition(tmp_path, monkeypatch, span_tc):
    case = _full_resumed_raw_case(tmp_path, monkeypatch, origin=600.0, span_tc=span_tc)
    (case.tcase / "log.pimpleFoam").unlink()
    monkeypatch.setattr(pipeline, "estimate_period", lambda *a, **k: None)
    result = case.run()
    if span_tc == 20:
        assert case.calls and result.quality.ok
        assert case.calls[0][1] - case.calls[0][0] == pytest.approx(4*case.tc)
    else:
        assert not case.calls and not result.quality.ok
        assert "timing is unavailable" in result.quality.reason
    assert not (case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).exists()


@pytest.mark.parametrize("origin", [0.0, 422.0, 600.0])
@pytest.mark.parametrize("resumed", [False, True], ids=["fresh-cost", "resumed-cost"])
@pytest.mark.parametrize("quiet", [False, True], ids=["rejected-drift", "accepted-quiet"])
def test_full_tentative_period_observes_steady_horizon_with_measured_cost(
    tmp_path, monkeypatch, origin, quiet, resumed,
):
    case = _full_observation_case(tmp_path, monkeypatch, origin=origin)
    if resumed:
        case.rate_origin = origin + 0.01
    case.quiet = quiet
    if quiet:
        # Preserve a truly quiet prefix; the continuation must not rewrite a
        # drifting prefix into a quiet raw observation.
        original = case.first.force_history
        case.first.force_history = _flat_history(
            0.0006, 0.012, t0=original.t[0], t1=original.t[-1],
        )
        case.first.force_history.period_s = original.period_s
        case.first.avg = SimpleNamespace(cl=0.0006, cd=0.012, cm=0.0)
    original_solver = case.solver.model_dump(mode="json")
    estimate = pipeline._continuation_period_estimate(case.tcase, case.first, case.spec, case.solver)
    assert estimate is None or estimate.ambiguous
    with monkeypatch.context() as baseline:
        baseline.setattr(pipeline, "_full_observation_chunk", lambda *a, **k: None)
        refused = case.run()
    assert not case.calls
    assert pipeline.URANS_BUDGET_STOP_MARKER in refused.quality.reason
    assert not refused.quality.ok

    result = case.run()
    horizon = pipeline._no_shedding_min_observation_s(case.spec.speed, case.spec.chord)
    assert len(case.calls) == 1
    call = case.calls[0]
    padding = case.spec.chord / (pipeline.TRANSIENT_INITIAL_STROUHAL * case.spec.speed)
    checkpoint = horizon + padding
    assert call["run_time"] == pytest.approx(checkpoint - case.first.run_time)
    assert call["coeff_start_time"] == pytest.approx(origin)
    assert call["delta_t"] == pytest.approx(case.spec.chord / (0.5 * case.spec.speed * 5000.0))
    assert call["write_interval"] == pytest.approx(case.first.quality.measured_period_s / 30.0)
    assert call["max_delta_t"] == call["write_interval"]
    assert call["refined"] is False
    assert call["args"][6] is case.solver
    assert case.solver.model_dump(mode="json") == original_solver
    assert result.quality.ok is quiet
    assert result.quality.no_shedding is quiet
    current_span = case.first.end_time - (case.rate_origin if resumed else origin)
    assert result.wall_seconds == pytest.approx(
        case.first.wall_seconds * (1.0 + call["run_time"] / current_span)
    )
    marker = json.loads((case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).read_text())
    assert marker["cost_origin"] == (case.rate_origin if resumed else origin)
    assert marker["checkpoint_time"] == pytest.approx(origin + checkpoint)
    assert marker["horizon_s"] == pytest.approx(horizon)
    assert marker["projected_wall_s"] > 0
    if not quiet:
        assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
        assert not result.quality.can_refine


@pytest.mark.parametrize("condition", [
    "expensive", "zero-cost", "missing-history", "no-current-progress",
    "resume-cost-origin", "tiny-deficit", "horizon-met", "deadline", "case-budget",
    "already-used", "unmeasured-period",
])
def test_full_observation_requires_useful_affordable_progress(tmp_path, monkeypatch, condition):
    case = _full_observation_case(tmp_path, monkeypatch)
    if condition == "expensive":
        case.first.wall_seconds = 39000.0
    elif condition == "zero-cost":
        case.first.wall_seconds = 0.0
    elif condition == "missing-history":
        case.first.force_history = None
    elif condition in {"no-current-progress", "resume-cost-origin"}:
        # Prior jobs' retained physics must not be charged as progress of a
        # short/zero-progress current job when estimating solver cost.
        case.rate_origin = case.first.end_time - (0.002 if condition == "resume-cost-origin" else 0.0)
    elif condition in {"tiny-deficit", "horizon-met"}:
        horizon = pipeline._no_shedding_min_observation_s(case.spec.speed, case.spec.chord)
        end = case.origin + horizon - (1e-7 if condition == "tiny-deficit" else 0.0)
        (case.tcase / f"{end:.15g}").mkdir()
        case.first.wall_seconds *= (end - case.origin) / case.first.run_time
    elif condition == "already-used":
        (case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).write_text("{}\n")
    elif condition == "unmeasured-period":
        case.first.force_history.period_s = None
        case.first.quality = pipeline._quality_with(
            case.first.quality, measured_period_s=None,
            reason="URANS quality could not be measured: missing or flat shedding history.",
        )
    kwargs = {}
    if condition == "deadline":
        kwargs["deadline"] = pipeline.time.monotonic() + 1.0
    if condition == "case-budget":
        monkeypatch.setattr(pipeline, "case_solver_remaining_seconds", lambda *a: 1.0)
    result = case.run(**kwargs)
    marker = case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER
    if condition == "zero-cost":
        # Unknown cost leaves the ordinary legacy chunk unchanged; it cannot
        # justify the smaller cost-aware exception.
        assert case.calls and case.calls[0]["run_time"] > 0.14
    elif condition == "unmeasured-period":
        # The cheap existing acquisition checkpoint is preserved.
        assert case.calls
        assert case.calls[0]["run_time"] == pytest.approx(case.first.run_time)
    else:
        assert not case.calls
    assert marker.exists() is (condition == "already-used")
    assert not result.quality.ok


@pytest.mark.parametrize("guard", [
    "precalc", "stable-period", "chunk-repair", "recovery-cap", "impulse-recovery",
    "early-stop", "refined", "accepted", "steady", "budget-stop", "timed out",
    "stopped early", "failed", "crashed", "diverged", "grading error", "reducer-error",
    "evidence is missing", "recovery exhausted", "no-progress-stop", "numerical-recovery",
    "target-met",
])
def test_full_observation_preserves_terminal_and_periodic_guards(tmp_path, monkeypatch, guard):
    from airfoilfoam.postprocess.unsteady import CleanCycleAudit, PeriodEstimate

    case = _full_observation_case(tmp_path, monkeypatch)
    if guard == "precalc":
        case.solver = case.solver.model_copy(update={"urans_fidelity": pipeline.UransFidelity.precalc})
    elif guard == "stable-period":
        period = case.first.quality.measured_period_s
        monkeypatch.setattr(pipeline, "_continuation_period_estimate", lambda *a: PeriodEstimate(period, False, period, period))
    elif guard in {"chunk-repair", "recovery-cap"}:
        audit = CleanCycleAudit(
            period_s=case.first.quality.measured_period_s, phase_samples=20,
            cycles=(), terminal_clean_cycles=0, required_clean_cycles=5,
            template_cycles=0, shape_error=0.0,
            measured_periods=12 if guard == "recovery-cap" else 1,
        )
        case.first.quality = pipeline._quality_with(case.first.quality, clean_cycle_audit=audit)
    elif guard == "impulse-recovery":
        (case.tcase / pipeline.URANS_IMPULSE_RECOVERY_MARKER).write_text("{}\n")
    elif guard == "target-met":
        case.first.quality = pipeline._quality_with(
            case.first.quality, retained_cycles=7.0, reason="window not stationary",
        )
    elif guard == "numerical-recovery":
        (case.tcase / pipeline.URANS_NUMERICAL_RECOVERY_DIR).mkdir()
    elif guard in {"early-stop", "refined"}:
        setattr(case.first, "early_stopped" if guard == "early-stop" else "refined", True)
    elif guard in {"accepted", "steady"}:
        case.first.quality = pipeline._quality_with(case.first.quality, ok=True, no_shedding=guard == "steady")
    else:
        reason = {
            "budget-stop": pipeline.URANS_BUDGET_STOP_MARKER,
            "no-progress-stop": pipeline.URANS_CONTINUATION_REQUIRED_MARKER,
        }.get(guard, guard)
        # can_refine=True must not let a terminal reason into the exception.
        case.first.quality = pipeline._quality_with(case.first.quality, reason=reason)
    result = case.run()
    assert not case.calls
    assert not (case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER).exists()
    if guard == "recovery-cap":
        assert "clean-cycle recovery exhausted" in result.quality.reason


@pytest.mark.parametrize("outcome", ["partial", "tiny-residual", "no-progress", "timeout", "crash"])
def test_full_observation_partial_chunk_is_not_retried(tmp_path, monkeypatch, outcome):
    case = _full_observation_case(tmp_path, monkeypatch)
    case.fraction = {"partial": 0.25, "tiny-residual": 1.0 - 1e-7, "no-progress": 0.0}.get(outcome, 1.0)
    case.failure = outcome if outcome in {"timeout", "crash"} else None
    result = case.run()
    marker = case.tcase / pipeline.URANS_FULL_OBSERVATION_MARKER
    assert len(case.calls) == 1
    assert marker.is_file()
    assert not result.quality.ok
    if outcome == "no-progress":
        assert "no measurable simulated-time" in result.quality.reason
    elif outcome == "timeout":
        assert pipeline.URANS_BUDGET_STOP_MARKER in result.quality.reason
    elif outcome == "crash":
        assert "chunk crashed" in result.quality.reason
    # A later invocation with a restored pre-stop quality cannot renew the
    # trajectory's one opportunity, even after a partial extension.
    case.first.wall_seconds = result.wall_seconds
    case.run()
    assert len(case.calls) == 1


def test_full_observation_retained_real_prefix(tmp_path, monkeypatch):
    """Optional private replay: point the governed check at the diagnosis dir.

    XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR holds retained JSONL records
    and transient-start-<sha256>.json files from the original trajectories.
    The compact transported force windows can size work; they must never
    become raw acceptance certificates or extrapolated forces.
    """
    import hashlib
    import os

    root = os.environ.get("XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR")
    if not root:
        pytest.skip("private retained evidence was not supplied by the governed caller")
    root = Path(root)
    requests = {}
    attempts = []
    for line in (root / "hz-named-attempts.jsonl").read_text().splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        if "request" in row:
            requests[row["id"]] = row["request"]["engineRequest"]
        elif row.get("regime") == "urans":
            attempts.append(row)
    wanted = {("FX83W108", -5): True, ("AG27", -5): False, ("AG27", 1): True, ("E339", -5): True, ("E339", -4): False, ("E339", -2): False}
    seen = set()
    for row in attempts:
        request = requests[row["sim_job_id"]]
        name = request["airfoil"]["name"].upper()
        name = "AG27" if name.startswith("AG27") else re.sub(r"[^A-Z0-9]", "", name)
        key = (name, row["aoa_deg"])
        if key not in wanted:
            continue
        seen.add(key)
        evidence = row["evidence"]
        stored = evidence["force_history"]
        # A force trace starts at the first saved timestep. Even that small
        # offset can select the wrong period-acquisition boundary.
        marker, = [a for a in evidence["evidence_artifacts"]
                   if a["path"].endswith("/openfoam/transient/transient_start.json")]
        digest = marker["sha256"]
        assert re.fullmatch(r"[a-f0-9]{64}", digest)
        original = (root / f"transient-start-{digest}.json").read_bytes()
        assert len(original) == marker["byte_size"] and hashlib.sha256(original).hexdigest() == digest
        origin = json.loads(original)["transient_start"]
        assert math.isfinite(origin) and origin <= stored["source_start_time"] < stored["window_end"], key
        chord = request["chord_lengths"][0]
        speed = request["speeds"][0]
        case = _full_observation_case(
            tmp_path / f"prefix-{len(seen)}", monkeypatch,
            origin=origin, speed=speed, chord=chord,
            wall_seconds=evidence["solver_active_seconds"],
            timeout=evidence["solver_budget"]["limit_seconds"],
            span=stored["window_end"] - origin,
        )
        history = case.first.force_history
        # The grader reads the dimensionless shedding frequency from the
        # attempt, separately from the compact history's period and Hz fields.
        history.strouhal = evidence["strouhal"]
        assert history.strouhal == pytest.approx(stored["shedding_freq_hz"] * chord / speed), key
        for name in ("t", "cl", "cd", "cm", "period_s", "window_start", "window_end", "samples", "retained_cycles", "shedding_freq_hz"):
            setattr(history, name, stored[name])
        for channel in ("cl", "cd", "cm"):
            setattr(history, channel + "_mean", evidence[channel])
            setattr(history, channel + "_rms", evidence[channel + "_std"])
        case.solver = SolverParams.model_validate(request["solver"])
        case.spec = CaseSpec(chord=chord, speed=speed, aoa_deg=row["aoa_deg"])
        case.first.quality = evaluate_urans_quality(
            case.tcase, history, speed, chord, min_cycles=7,
            min_no_shedding_observation_s=pipeline._no_shedding_min_observation_s(speed, chord),
        )
        assert not case.first.quality.ok
        with monkeypatch.context() as baseline:
            baseline.setattr(pipeline, "_full_observation_chunk", lambda *a, **k: None)
            refused = case.run()
        assert not case.calls, key
        assert pipeline.URANS_BUDGET_STOP_MARKER in refused.quality.reason, key
        result = case.run()
        assert bool(case.calls) is wanted[key], key
        assert len(case.calls) <= 1
        assert not result.quality.ok
        assert not result.quality.no_shedding
        assert result.quality.aperiodic_mean_certificate is None
    assert seen == set(wanted)

    # These retained controls contain certificates and metadata, not raw force
    # arrays. Preserve their accepted state without fabricating a raw replay.
    controls = 0
    for line in (root / "hub-accepted-controls-evidence.jsonl").read_text().splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        evidence = row["evidence"]
        certificate = evidence["no_shedding_certificate"]
        assert row["converged"] and row["valid_for_polar"]
        assert certificate["certified"]
        assert certificate["observed_observation_s"] + 1e-9 >= certificate["required_observation_s"]
        match = re.fullmatch(r"c([0-9p]+)_u([0-9p]+)", evidence["case_slug"])
        assert match is not None
        chord, speed = (float(value.replace("p", ".")) for value in match.groups())
        history = evidence["force_history"]
        case = _full_observation_case(
            tmp_path / f"control-{controls}", monkeypatch,
            origin=history["source_start_time"], speed=speed, chord=chord,
            span=history["window_end"] - history["source_start_time"],
            wall_seconds=evidence["solver_active_seconds"],
        )
        case.first.force_history = None
        case.first.quality = pipeline._quality_with(
            case.first.quality, ok=True, no_shedding=True, can_refine=False,
            reason="retained certified steady control",
        )
        result = case.run()
        assert not case.calls
        assert result.quality.ok and result.quality.no_shedding
        controls += 1
    assert controls == 3


def test_shedding_history_takes_normal_path(tmp_path):
    # 8 s history, period 0.5 s -> 16 cycles; sparse frames -> refinable.
    hist = _shedding_history(cl_mean=0.9, cd_mean=0.2, cl_rms=0.08, cd_rms=0.02, st=0.05, t0=0.0, t1=8.0)
    for t in (0.0, 4.0, 8.0):
        (tmp_path / f"{t:.12g}").mkdir(parents=True, exist_ok=True)

    quality = evaluate_urans_quality(tmp_path, hist, speed=10.0, chord=1.0)

    assert not quality.no_shedding
    assert quality.measured_period_s is not None


def test_missing_history_is_honest_clean_failure(tmp_path):
    quality = evaluate_urans_quality(tmp_path, None, speed=10.0, chord=1.0)

    assert not quality.ok
    assert not quality.can_refine
    assert not quality.no_shedding
    assert "could not be measured" in quality.reason


# --- mean equals the average of the provided steady history ---------------


class _FakeCaseBuilder:
    def __init__(self, *_args, **_kwargs):
        pass

    def write_transient(self, *_args, **_kwargs):
        pass


def _write_flat_coeff(path: Path, cl: float, cd: float, cm: float, n: int = 60):
    rows = ["# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"]
    for i in range(n):
        t = 0.01 * (i + 1)
        rows.append(f"{t:.4f} {cd:.6g} 0 0 {cl:.6g} 0 0 {cm:.6g} 0 0 0 0 0")
    path.write_text("\n".join(rows) + "\n")


def test_no_shedding_tail_rejects_a_terminal_nonfinite_raw_row(tmp_path):
    """A NaN written after valid coefficients extends the physical tail.

    The permissive coefficient reader omits the NaN itself, so the live
    no-shedding gate must still see its timestamp and refuse to certify the
    preceding clean-looking history as a complete terminal observation.
    """
    coeff = tmp_path / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    _write_flat_coeff(coeff, cl=0.0006, cd=0.012, cm=-0.0002, n=430)
    with coeff.open("a") as stream:
        stream.write("4.31 0.012 0 0 nan 0 0 -0.0002 0 0 0 0 0\n")

    history = pipeline._force_history_for_no_shedding_horizon(
        [coeff],
        CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
        target_cycles=3,
    )

    assert history is None


def test_restart_boundary_force_impulses_do_not_mint_false_shedding(tmp_path):
    """Production-shaped integration guard: a flat trajectory split across
    continuation segments remains no-shedding even when each older segment's
    terminal boundary row is numerically inconsistent.

    Raw evidence is retained unchanged; only the merged analysis series gives
    ownership of a restart boundary to the newer segment.
    """

    header = "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    paths: list[Path] = []
    for start, end in ((0.0, 0.04), (0.04, 0.08), (0.08, 0.12)):
        path = (
            tmp_path
            / "postProcessing"
            / "forceCoeffs1"
            / f"{start:g}"
            / "coefficient.dat"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        rows = [header]
        for index in range(41):
            t = start + index * 0.001
            cl = 1.0 if index == 40 and end < 0.12 else 0.7
            cd = 0.01 if index == 40 and end < 0.12 else 0.025
            rows.append(
                f"{t:.6f} {cd:.8g} 0 0 {cl:.8g} 0 0 -0.1 0 0 0 0 0"
            )
        path.write_text("\n".join(rows) + "\n")
        paths.append(path)

    history = force_history(
        paths,
        speed=30.0,
        chord=0.05,
        discard_fraction=0.0,
        target_cycles=3,
        alpha_deg=2.0,
    )

    assert is_no_shedding(history)
    assert history.period_s is None
    assert history.strouhal == 0.0
    assert history.cl_mean == pytest.approx(0.7)
    assert history.cd_mean == pytest.approx(0.025)


@pytest.mark.parametrize("force_transient", [False, True])
def test_no_shedding_mean_equals_average_of_steady_history(tmp_path, monkeypatch, force_transient):
    cl_true, cd_true, cm_true = 0.0009, 0.0121, -0.0004

    class FakeRunner:
        def solver(self, case_dir, *_args, monitor=None, **_kwargs):
            coeff = case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
            coeff.parent.mkdir(parents=True, exist_ok=True)
            # Retain about 4.27 s, safely beyond the shared 4.2 s slow-shedding
            # observation floor after the default 40% startup discard.
            _write_flat_coeff(coeff, cl_true, cd_true, cm_true, n=712)
            assert monitor is not None
            monitor()
            return SimpleNamespace(ok=True, stdout="pimple ok")

    monkeypatch.setattr(pipeline, "CaseBuilder", _FakeCaseBuilder)
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    control = tcase / "system/controlDict"
    control.parent.mkdir()
    control.write_text("maxCo 1;\nmaxDeltaT 0.00008;\nwriteInterval 0.01;\nrunTimeModifiable true;\n")

    result = _run_transient_attempt(
        tcase,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(force_transient=force_transient, urans_fidelity="full", transient_max_courant=4.0),
        runner=FakeRunner(),
        n_proc=1,
        timeout=120,
        run_time=7.2,
        delta_t=0.00004,
        max_delta_t=0.00008,
    )

    # No crash, and a valid steady-equivalent result.
    assert result is not None
    assert result.quality.ok
    assert result.quality.no_shedding
    assert not result.quality.can_refine
    # Mean coefficients equal the (constant) steady history values.
    assert result.avg.cl == pytest.approx(cl_true, abs=1e-9)
    assert result.avg.cd == pytest.approx(cd_true, abs=1e-9)
    assert result.avg.cm == pytest.approx(cm_true, abs=1e-9)
    assert float(re.search(r"maxCo\s+([^;]+);", control.read_text())[1]) == 1.0
    assert float(re.search(r"maxDeltaT\s+([^;]+);", control.read_text())[1]) == pytest.approx(0.00008)


def test_early_stop_no_shedding_uses_trailing_physical_horizon(
    tmp_path, monkeypatch
):
    """A spurious early-stop marker must not turn a flat wake into URANS.

    The OpenCFD 2606 canary produced this exact control-flow collision: a tiny
    numerical ripple armed the periodic early-stop marker, while the final
    force trace had no credible shedding frequency.  The startup portion is
    intentionally violent here so only the trailing 2.1 slow-period physical
    horizon is a valid no-shedding observation or averaging window.
    """
    cl_tail, cd_tail, cm_tail = -0.0046, 0.01514, 0.001065
    speed, chord = 166.0, 0.05
    required = pipeline._no_shedding_min_observation_s(speed, chord)
    end_time = 0.03

    class FakeRunner:
        def solver(self, case_dir, *_args, **_kwargs):
            coeff = (
                case_dir
                / "postProcessing"
                / "forceCoeffs1"
                / "0"
                / "coefficient.dat"
            )
            coeff.parent.mkdir(parents=True, exist_ok=True)
            rows = [
                "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
                "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
            ]
            for i in range(3001):
                t = end_time * i / 3000
                if t < end_time - required:
                    # A non-flat startup that must be excluded from both the
                    # physical verdict and the reported steady-equivalent mean.
                    phase = 2.0 * math.pi * t / 0.004
                    cl = 0.08 * math.sin(phase)
                    cd = 0.04 + 0.015 * math.cos(phase)
                    cm = 0.01 * math.sin(phase)
                else:
                    cl, cd, cm = cl_tail, cd_tail, cm_tail
                rows.append(
                    f"{t:.10g} {cd:.10g} 0 0 {cl:.10g} 0 0 "
                    f"{cm:.10g} 0 0 0 0 0"
                )
            coeff.write_text("\n".join(rows) + "\n")
            pipeline._write_early_stop_marker(
                case_dir,
                pipeline.StablePeriodResult(
                    ok=True,
                    reason="two stable periods with sufficient frames",
                    stable=True,
                    period_s=0.004,
                    window_start=0.02,
                    window_end=end_time,
                    cycles=2,
                    frame_count=60,
                    frames_per_cycle=30.0,
                ),
                retain_from=0.0,
            )
            return SimpleNamespace(ok=True, stdout="pimple ok")

    monkeypatch.setattr(pipeline, "CaseBuilder", _FakeCaseBuilder)
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    result = _run_transient_attempt(
        tcase,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=CaseSpec(chord=chord, speed=speed, aoa_deg=0.0),
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(
            force_transient=True,
            urans_fidelity="precalc",
            transient_discard_fraction=0.4,
        ),
        runner=FakeRunner(),
        n_proc=1,
        timeout=120,
        run_time=end_time,
        delta_t=1e-5,
        coeff_start_time=0.0,
    )

    assert result is not None and result.early_stopped
    assert result.quality.ok and result.quality.no_shedding
    assert "no vortex shedding" in result.quality.reason
    assert result.force_history is not None
    assert result.force_history.window_end - result.force_history.window_start == pytest.approx(
        required, abs=2e-5
    )
    assert result.avg.cl == pytest.approx(cl_tail, abs=2e-7)
    assert result.avg.cd == pytest.approx(cd_tail, abs=2e-7)
    assert result.avg.cm == pytest.approx(cm_tail, abs=2e-7)


def test_trailing_physical_horizon_does_not_hide_real_slow_shedding(tmp_path):
    """Two-plus real St=0.05 cycles are not a flat-wake false positive."""
    speed, chord = 166.0, 0.05
    slow_period = chord / (pipeline.SHEDDING_STROUHAL_BAND[0] * speed)
    required = pipeline._no_shedding_min_observation_s(speed, chord)
    coeff = tmp_path / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for i in range(3001):
        t = required * i / 3000
        phase = 2.0 * math.pi * t / slow_period
        rows.append(
            f"{t:.10g} {0.015 + 0.002 * math.cos(phase):.10g} 0 0 "
            f"{0.01 * math.sin(phase):.10g} 0 0 0 0 0 0 0 0"
        )
    coeff.write_text("\n".join(rows) + "\n")

    history = pipeline._force_history_for_no_shedding_horizon(
        [coeff],
        CaseSpec(chord=chord, speed=speed, aoa_deg=0.0),
        target_cycles=3,
    )

    assert history is not None
    assert history.window_end - history.window_start <= required + 2e-5
    assert not is_no_shedding(history)


def test_physical_horizon_preserves_full_relaxing_tail_before_flat_slice(tmp_path):
    """MUST-CATCH: the amplitude verdict must retain the full physical tail.

    The production AoA 20 continuation restored a long, still-relaxing force
    trace whose final three FFT periods happened to be quiet.  Period-windowing
    the physical decision history reduced 0.07 s of real evidence to roughly
    0.011 s; that local slice then looked steady and falsely exhausted the
    no-shedding acquisition path.  The helper used for the steady/shedding
    decision must return the complete slow-wake horizon even when its spectrum
    contains a credible in-band period.
    """
    speed, chord = 30.0, 0.05
    required = pipeline._no_shedding_min_observation_s(speed, chord)
    end_time = 0.15624685
    period = 0.00365176
    quiet_start = end_time - 3.0 * period
    cutoff = end_time - required
    coeff = tmp_path / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.parent.mkdir(parents=True)
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for i in range(7801):
        t = end_time * i / 7800
        progress = min(max((t - cutoff) / max(quiet_start - cutoff, 1e-12), 0.0), 1.0)
        amplitude = 0.018 if t < quiet_start else 0.0002
        phase = 2.0 * math.pi * t / period
        cl = 1.15 - 0.15 * progress + amplitude * math.sin(phase)
        cd = 0.36 - 0.03 * progress + 0.15 * amplitude * math.cos(phase)
        rows.append(
            f"{t:.12g} {cd:.12g} 0 0 {cl:.12g} 0 0 -0.17 0 0 0 0 0"
        )
    coeff.write_text("\n".join(rows) + "\n")

    history = pipeline._force_history_for_no_shedding_horizon(
        [coeff],
        CaseSpec(chord=chord, speed=speed, aoa_deg=20.0),
        target_cycles=3,
    )

    assert history is not None
    assert history.window_start == pytest.approx(cutoff, abs=2e-5)
    assert history.window_end == pytest.approx(end_time, abs=2e-5)
    assert history.window_end - history.window_start == pytest.approx(
        required, abs=2e-5
    )
    assert not is_no_shedding(history)


def test_no_shedding_finalize_recovers_naca0012_alpha0_as_steady(tmp_path, monkeypatch):
    """naca-0012 alpha=0 class: escalated to URANS, no shedding -> recovered as a
    valid CONVERGED STEADY point (unsteady=false), never a crash."""
    from airfoilfoam.models import MeshParams
    from airfoilfoam.pipeline import TransientResult, UransQuality
    from airfoilfoam.postprocess.forces import AveragedCoefficients

    cl_true, cd_true, cm_true = 0.0006, 0.0118, -0.0002
    # The finalizer now requires the same physical slow-wake horizon as a
    # production no-shedding result; a one-second mock must not bypass it.
    hist = _flat_history(cl_mean=cl_true, cd_mean=cd_true, t1=4.3)
    avg = AveragedCoefficients(
        cl=cl_true, cd=cd_true, cm=cm_true, cl_std=0.0, cd_std=0.0, cm_std=0.0, samples=hist.samples
    )

    def fake_transient(case_dir, *_args, **_kwargs):
        return TransientResult(
            avg=avg,
            case_dir=case_dir,
            force_history=hist,
            quality=UransQuality(
                ok=True,
                can_refine=False,
                no_shedding=True,
                reason="URANS steady (no vortex shedding): time-averaged coefficients are the physical answer.",
            ),
            start_time=0.0,
            end_time=1.0,
            run_time=1.0,
        )

    class FakeRunner:
        def application(self, *_args, **_kwargs):
            return SimpleNamespace(ok=True, check=lambda: None)

    monkeypatch.setattr(pipeline, "_run_transient", fake_transient)
    outcome = CaseOutcome(spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0), reynolds=666_666)

    pipeline._finalize_outcome(
        tmp_path,
        outcome,
        airfoil=SimpleNamespace(name="naca-0012", contour=[]),
        resolved=MeshParams(),
        spec=outcome.spec,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(force_transient=True, write_images=[]),
        runner=FakeRunner(),
        n_proc=1,
        render_images=False,
        solver_timeout=7200,
    )

    # Recovered as a valid point, and marked steady (not unsteady).
    assert outcome.converged
    assert not outcome.unsteady
    assert outcome.cl == pytest.approx(cl_true)
    assert outcome.cd == pytest.approx(cd_true)
    # A non-shedding case has no meaningful Strouhal to report.
    assert outcome.strouhal is None
    assert outcome.no_shedding_certificate is not None
    assert outcome.no_shedding_certificate.observed_observation_s >= (
        outcome.no_shedding_certificate.required_observation_s
    )


def test_finalize_rejects_short_flat_urans_before_publishing_transient_media(
    tmp_path, monkeypatch
):
    """A warning-only flat trace below the physical horizon is not a point.

    OpenCFD 2606 exposed this exact shape in the production canary: pimpleFoam
    reached its requested field horizon, but the force function-object history
    stopped at 0.00722634 s, below the 0.0126506 s slow-shedding observation
    floor.  The old finalizer nevertheless set ``converged=true`` and rendered
    mean/video media with ``frame_track=null``.  Raw solve evidence must still
    be archived, but no derived transient media or accepted coefficients may
    escape this gate.
    """
    from airfoilfoam.models import MeshParams
    from airfoilfoam.openfoam.runner import HardSolverError
    from airfoilfoam.postprocess.forces import AveragedCoefficients

    hist = _flat_history(
        cl_mean=-0.004595975527344631,
        cd_mean=0.01513725538636765,
        t0=0.00482046,
        t1=0.0120468,
        n=400,
    )
    reason = (
        "URANS period acquisition exhausted the physical slow-shedding horizon "
        "(39.0 initial guesses); URANS quality could not be measured: an "
        "apparently flat signal spans 0.00722634s, below the physical "
        "slow-shedding observation horizon 0.0126506s."
    )
    transient_dir = tmp_path / "transient"
    transient_dir.mkdir()
    (tmp_path / "system").mkdir()
    (tmp_path / "system" / "controlDict").write_text("application simpleFoam;\n")
    (transient_dir / "system").mkdir()
    (transient_dir / "system" / "controlDict").write_text(
        "application pimpleFoam;\n"
    )
    pipeline.write_transient_start_marker(transient_dir, 0.0)
    (transient_dir / "constant").mkdir()
    (transient_dir / "constant" / "transportProperties").write_text(
        "transportModel Newtonian;\n"
    )
    (transient_dir / "log.pimpleFoam").write_text(
        "Time = 0.0235548\nEnd\n"
    )
    coeff_dir = transient_dir / "postProcessing" / "forceCoeffs1" / "0"
    coeff_dir.mkdir(parents=True)
    (coeff_dir / "coefficient.dat").write_text(
        "# Time Cd Cs Cl CmRoll CmPitch CmYaw Cd(f) Cd(r) Cs(f) Cs(r) Cl(f) Cl(r)\n"
        "0.0120468 0.0151 0 -0.0046 0 0.00106 0 0 0 0 0 0 0\n"
    )
    latest_time = transient_dir / "0.0235548"
    latest_time.mkdir()
    (latest_time / "U").write_text("internalField uniform (166 0 0);\n")

    def fake_transient(*_args, **_kwargs):
        return TransientResult(
            avg=AveragedCoefficients(
                cl=hist.cl_mean,
                cd=hist.cd_mean,
                cm=hist.cm_mean,
                cl_std=hist.cl_rms,
                cd_std=hist.cd_rms,
                cm_std=hist.cm_rms,
                samples=hist.samples,
            ),
            case_dir=transient_dir,
            force_history=hist,
            quality=pipeline.UransQuality(
                ok=False,
                can_refine=False,
                no_shedding=False,
                reason=reason,
            ),
            start_time=0.0,
            end_time=0.0235548,
            run_time=0.0235548,
        )

    class FakeRunner:
        commands = []

        def application(self, *_args, **_kwargs):
            command = str(_args[1]) if len(_args) > 1 else ""
            self.commands.append(command)
            if "foamToVTK" in command:
                raise RuntimeError("VTK conversion intentionally unavailable")
            return SimpleNamespace(ok=True, check=lambda: None)

    media_calls = []

    def forbidden_media(*_args, **_kwargs):
        media_calls.append(True)
        return {"velocity_magnitude": "should-not-exist.png"}

    monkeypatch.setattr(pipeline, "_run_transient", fake_transient)
    monkeypatch.setattr(pipeline, "render_contours", forbidden_media)
    monkeypatch.setattr(pipeline, "render_mean_contours", forbidden_media)
    monkeypatch.setattr(
        pipeline,
        "render_animations",
        lambda *_args, **_kwargs: (
            media_calls.append(True)
            or SimpleNamespace(
                videos={"velocity_magnitude": "should-not-exist.mp4"},
                errors={},
            )
        ),
    )
    runner = FakeRunner()
    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=166.0, aoa_deg=0.0),
        reynolds=553_333,
    )

    with pytest.raises(HardSolverError, match="URANS evidence rejected"):
        pipeline._finalize_outcome(
            tmp_path,
            outcome,
            airfoil=SimpleNamespace(name="NACA0012", contour=[]),
            resolved=MeshParams(),
            spec=outcome.spec,
            fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
            roughness=RoughnessParams(),
            solver_params=SolverParams(
                force_transient=True,
                urans_fidelity="precalc",
                write_images=["velocity_magnitude"],
                frame_fields=["velocity_magnitude"],
            ),
            runner=runner,
            n_proc=1,
            render_images=True,
            solver_timeout=14_400,
        )

    # Rejected attempts do not depend on a derived VTK conversion that may
    # itself fail. Their original OpenFOAM bytes are archived directly.
    assert not any("foamToVTK" in command for command in runner.commands)
    manifest = json.loads((tmp_path / "evidence" / "evidence_manifest.json").read_text())
    files = {entry["path"]: entry["role"] for entry in manifest["files"]}
    assert manifest["media"]["requestedFields"] == []
    assert files["openfoam/system/controlDict"] == "dictionary"
    assert files["openfoam/transient/system/controlDict"] == "dictionary"
    assert (
        files["openfoam/transient/transient_start.json"]
        == "continuation_state"
    )
    assert files["openfoam/logs/transient/log.pimpleFoam"] == "log"
    assert (
        files["openfoam/postProcessing/forceCoeffs1/0/coefficient.dat"]
        == "force_coefficients"
    )
    assert files["time_directories/0.0235548/U"] == "time_directory"
    assert (tmp_path / "evidence" / "engine_evidence.tar.zst").is_file()
    assert not media_calls
    assert not outcome.converged
    assert outcome.frame_track is None
    assert outcome.images == {}
    assert outcome.mean_images == {}
    assert outcome.video == {}
