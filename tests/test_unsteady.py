"""Unit tests for URANS force-history + Strouhal extraction (no OpenFOAM needed)."""
import math
import signal
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from airfoilfoam import pipeline
from airfoilfoam.cancellation import JobCancelled
from airfoilfoam.postprocess.unsteady import (
    FINAL_CLEAN_CYCLE_MINIMUM,
    FAST_CLEAN_CYCLE_MINIMUM,
    ForceHistory,
    additional_periods_for_clean_suffix,
    audit_period_cycles,
    clean_cycle_recovery_exhausted,
    clean_periodic_tail,
    coefficient_series,
    required_clean_cycle_count,
    dominant_frequency,
    estimate_period,
    force_history,
    integer_period_window,
    measure_period,
    shedding_frequency_band,
    stable_two_period_window,
    strouhal,
    terminal_period_estimate,
    with_clean_cycle_recovery_progress,
)
from airfoilfoam.postprocess.images import find_all_vtus, select_vtus
from airfoilfoam.models import CaseSpec, FailureDisposition, ImageField
from airfoilfoam.openfoam.execution import CompressibleExecution
from airfoilfoam.openfoam.runner import (
    DeterministicMeshError,
    HardSolverError,
    InfrastructureError,
    InsufficientMpiSlotsError,
    RunResult,
)
from airfoilfoam.pipeline import (
    CaseOutcome,
    TransientResult,
    UransQuality,
    _run_full_urans_replacement,
    _run_transient_attempt,
    evaluate_urans_quality,
    _finalize_outcome,
    refined_transient_timing,
    should_abort_rans_sweep_for_urans,
    solve_polar_marched,
)
from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState


def test_high_mach_precise_startup_uses_conservative_courant_ceiling():
    gas = GasThermodynamics(
        gas_constant=287.05,
        heat_capacity_cp=1005,
        transport_model="constant",
        reference_dynamic_viscosity=1.82e-5,
        reference_temperature_k=288.15,
        prandtl=0.71,
        provenance="isolated startup policy fixture",
    )
    state = ThermodynamicState(temperature_k=288.15, pressure_pa=101325)
    runner = SimpleNamespace(
        flow_execution=CompressibleExecution("rhoCentralFoam", gas, state, 0.85)
    )
    precise = pipeline._urans_startup_max_courant(
        pipeline.SolverParams(force_transient=True, transient_max_courant=4),
        runner,
        CaseSpec(chord=1.0, speed=3.0 * gas.speed_of_sound(state), aoa_deg=0.0),
    )
    subsonic = pipeline._urans_startup_max_courant(
        pipeline.SolverParams(force_transient=True, transient_max_courant=4),
        runner,
        CaseSpec(chord=1.0, speed=0.9 * gas.speed_of_sound(state), aoa_deg=0.0),
    )
    assert precise == pytest.approx(pipeline.URANS_HIGH_MACH_STARTUP_MAX_COURANT)
    assert subsonic == pytest.approx(pipeline.URANS_STARTUP_MAX_COURANT)


def _held_rans_fixture(directory, outcome):
    if not outcome.converged:
        return
    path = Path(directory) / f"fixture-held-{outcome.spec.aoa_deg}.dat"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("# Time Cd Cl CmPitch\n" + "".join(
        f"{iteration} {outcome.cd} {outcome.cl} {outcome.cm}\n" for iteration in range(1, 201)
    ))
    outcome.method_key = "openfoam.rans"
    outcome.fidelity = "rans"
    outcome.rans_hold_certificate = pipeline._rans_hold_certificate_from_raw(path)
    assert outcome.rans_hold_certificate is not None


def test_dominant_frequency_recovers_known_tone():
    f = 2.0  # Hz
    n = 600
    times = [i * 0.01 for i in range(n)]  # 6 s, dt = 0.01
    values = [0.75 + 0.05 * math.sin(2 * math.pi * f * t) for t in times]
    got = dominant_frequency(times, values)
    # FFT bin spacing here is ~1/6 Hz; recovered peak should be within a bin or two.
    assert abs(got - f) < 0.35


def test_dominant_frequency_handles_degenerate_input():
    assert dominant_frequency([0, 1, 2], [1, 1, 1]) == 0.0  # too few samples
    assert dominant_frequency([0.0] * 16, [0.0] * 16) == 0.0  # zero span / flat


def test_strouhal_formula():
    assert strouhal(2.0, 1.0, 20.0) == 0.1
    assert strouhal(5.0, 0.5, 10.0) == 0.25
    assert strouhal(2.0, 1.0, 0.0) == 0.0  # guard against zero speed


def test_thick_section_wake_scale_corroborates_high_frequency_period():
    """MUST-CATCH: the AH81K144WFKLAPPE 0° production class.

    Its clean tail repeats at about 1,076 Hz.  That is outside the legacy
    chord-only 30–300 Hz band, but its measured t/c=0.22 makes St_t=0.394:
    a physically plausible thickness-scale wake.  Both independent halves
    agree to much better than 1%, so it must not be called numerical merely
    because the section is thick.
    """
    speed = 30.0
    chord = 0.05
    thickness_ratio = 0.22
    frequency = 1075.7
    times = np.linspace(0.0, 0.02, 10_001)
    lift = -0.448 + 0.0042 * np.sin(2.0 * math.pi * frequency * times)

    legacy = estimate_period(
        times,
        lift,
        speed=speed,
        chord=chord,
        alpha_deg=0.0,
    )
    geometry_aware = estimate_period(
        times,
        lift,
        speed=speed,
        chord=chord,
        alpha_deg=0.0,
        section_thickness_ratio=thickness_ratio,
    )
    band = shedding_frequency_band(
        speed,
        chord,
        alpha_deg=0.0,
        section_thickness_ratio=thickness_ratio,
    )

    assert legacy is None
    assert band is not None
    assert band[0] == pytest.approx(30.0)
    assert band[1] == pytest.approx(1363.636, rel=1e-4)
    assert geometry_aware is not None
    assert not geometry_aware.ambiguous
    assert geometry_aware.period_s == pytest.approx(1.0 / frequency, rel=0.01)
    assert geometry_aware.first_half_s == pytest.approx(
        geometry_aware.second_half_s, rel=0.01
    )


@pytest.mark.parametrize("with_flow_context", [False, True])
def test_period_tracking_keeps_overlap_correction_opt_in(with_flow_context):
    """Clean-tail accuracy must not change ordinary continuation estimates.

    A short cosine observation exposes the legacy finite-overlap attenuation.
    General tracking must keep that cadence; only explicit terminal-evidence
    refinement removes it.  The continuation suites separately pin the
    three-period resume boundary and projected wall-budget decisions.
    """
    period = 0.5
    times = np.linspace(0.0, 4.5 * period, 901)
    lift = 0.7 + 0.05 * np.cos(2.0 * math.pi * times / period)
    band = (0.2, 2.0) if with_flow_context else None
    context = dict(speed=10.0, chord=1.0) if with_flow_context else {}

    tracked = measure_period(times, lift, period_band=band)
    explicit_raw = measure_period(
        times, lift, period_band=band, refine_overlap=False,
    )
    refined = measure_period(
        times, lift, period_band=band, refine_overlap=True,
    )
    estimate = estimate_period(times, lift, **context)

    assert tracked is not None and tracked == explicit_raw
    assert 0.97 * period < tracked < 0.995 * period
    assert refined == pytest.approx(period, rel=0.001)
    assert estimate is not None and not estimate.ambiguous
    assert estimate.period_s == tracked


@pytest.mark.parametrize("phase_shift", [0.0, math.pi / 2.0])
def test_thick_section_clean_tail_excludes_late_corrupt_prefix(tmp_path, phase_shift):
    """A geometry-scale wake still uses the strict clean-suffix contract."""
    speed = 30.0
    chord = 0.05
    frequency = 1075.7
    path = tmp_path / "coefficient.dat"
    lines = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    times = np.linspace(0.0, 0.05, 25_001)
    for t in times:
        if t < 0.03:
            # Corruption extends beyond the legacy 40% discard boundary.
            cl = -0.25 + 0.18 * math.sin(2.0 * math.pi * 71.0 * t)
            cd = 0.06 + 0.025 * math.cos(2.0 * math.pi * 47.0 * t)
        else:
            phase = 2.0 * math.pi * frequency * t + phase_shift
            cl = -0.448 + 0.0042 * math.sin(phase)
            cd = 0.0327 + 0.00018 * math.cos(
                phase + 0.2
            )
        lines.append(
            f"{t:.12g} {cd:.12g} 0 0 {cl:.12g} 0 0 "
            "0.099 0 0 0 0 0"
        )
    path.write_text("\n".join(lines) + "\n")
    original = path.read_bytes()

    history = force_history(
        path,
        speed,
        chord,
        discard_fraction=0.4,
        target_cycles=3,
        alpha_deg=0.0,
        section_thickness_ratio=0.22,
    )

    assert history.period_s == pytest.approx(1.0 / frequency, rel=0.01)
    assert history.retained_cycles == 3
    assert history.window_start is not None
    assert history.window_start > 0.045
    assert min(history.cl) > -0.46
    assert max(history.cl) < -0.43

    # Publication and terminal recovery explicitly refine overlap.  Short clean
    # suffixes and their independent halves must measure the physical cadence
    # accurately, whatever phase the final sample happens to have.
    source = coefficient_series(path)
    tail = clean_periodic_tail(
        *source,
        speed=speed,
        chord=chord,
        required_cycles=4.5,
        alpha_deg=0.0,
        section_thickness_ratio=0.22,
    )
    recovery = terminal_period_estimate(
        *source,
        speed=speed,
        chord=chord,
        required_cycles=4.5,
        alpha_deg=0.0,
        section_thickness_ratio=0.22,
    )
    assert tail is not None and tail.audit.certified
    assert recovery is not None and not recovery.ambiguous
    for estimate in (tail.estimate, recovery):
        assert estimate.period_s == pytest.approx(1.0 / frequency, rel=0.01)
        assert estimate.first_half_s == pytest.approx(1.0 / frequency, rel=0.01)
        assert estimate.second_half_s == pytest.approx(1.0 / frequency, rel=0.01)
    assert tail.series[0][0] > 0.045
    assert min(tail.series[1]) > -0.46
    assert max(tail.series[1]) < -0.43
    assert path.read_bytes() == original


def _write_coeff(path, f, n=600, dt=0.01, cl0=0.75, cd0=0.30):
    lines = ["# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"]
    for i in range(n):
        t = i * dt
        cl = cl0 + 0.05 * math.sin(2 * math.pi * f * t)
        cd = cd0 + 0.01 * math.sin(2 * math.pi * f * t + 0.7)
        cm = -0.10
        row = [t, cd, 0.0, 0.0, cl, 0.0, 0.0, cm, 0.0, 0.0, 0.0, 0.0, 0.0]
        lines.append(" ".join(f"{v:.6g}" for v in row))
    path.write_text("\n".join(lines) + "\n")


def _write_coeff_with_late_startup_burst(path: Path) -> None:
    """Prod-shaped URANS history: a clean wake follows a late startup burst.

    The burst deliberately extends beyond the legacy 40% discard boundary.
    It is not part of the converged wake and must remain only in immutable raw
    evidence, never in the published/certified force window.
    """
    lines = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    samples = 10_001
    for i in range(samples):
        t = 2.0 * i / (samples - 1)
        cl = 0.4 + 0.05 * math.sin(2 * math.pi * 10.0 * t)
        cd = 0.03 + 0.006 * math.sin(2 * math.pi * 10.0 * t + 0.5)
        cm = -0.05 + 0.003 * math.sin(2 * math.pi * 10.0 * t + 0.9)
        if 0.8 <= t <= 1.16:
            envelope = math.sin(math.pi * (t - 0.8) / 0.36) ** 2
            cl += 2.0 * envelope * math.sin(2 * math.pi * 211.0 * t)
            cd += 1.0 * envelope * math.sin(2 * math.pi * 162.47 * t)
            cm += 0.6 * envelope * math.sin(2 * math.pi * 253.2 * t)
        row = [t, cd, 0.0, 0.0, cl, 0.0, 0.0, cm, 0.0, 0.0, 0.0, 0.0, 0.0]
        lines.append(" ".join(f"{value:.12g}" for value in row))
    path.write_text("\n".join(lines) + "\n")


def test_force_history_from_coefficient_dat(tmp_path):
    f = 2.0
    coeff = tmp_path / "coefficient.dat"
    _write_coeff(coeff, f, n=600, dt=0.01)
    hist = force_history(coeff, speed=20.0, chord=1.0, discard_fraction=0.4, max_points=400)

    # The exported window is the final integer number of measured periods.
    assert hist.retained_cycles == 7
    assert hist.period_s == pytest.approx(0.5, rel=0.03)
    assert hist.t[-1] - hist.t[0] == pytest.approx(7 * hist.period_s)
    assert hist.samples > 300
    assert len(hist.cl) <= 400 and len(hist.cl) > 100
    assert len(hist.t) == len(hist.cl) == len(hist.cd)

    assert abs(hist.cl_mean - 0.75) < 0.01
    assert abs(hist.cd_mean - 0.30) < 0.01
    assert hist.cl_rms > 0.02  # oscillation amplitude ~0.05/sqrt(2)

    # measured Strouhal: f c / U = 2 * 1 / 20 = 0.1
    assert abs(hist.strouhal - 0.1) < 0.03
    assert hist.shedding_freq_hz > 0


@pytest.mark.parametrize("time_origin", [0.0, 600.0])
@pytest.mark.parametrize("samples_per_period", [40, 160])
@pytest.mark.parametrize(
    ("observed_cycles", "retained_cycles"), [(6.75, 6), (6.95, 6), (12.0, 7)],
)
def test_force_history_keeps_corroborated_seven_period_cadence(
    tmp_path, time_origin, samples_per_period, observed_cycles, retained_cycles,
):
    """FFT remeasurement must not crop seven clean cycles to six."""
    period = 0.02
    elapsed = np.linspace(
        0.0, observed_cycles * period, int(observed_cycles * samples_per_period) + 1,
    )
    phase = 2.0 * math.pi * elapsed / period
    coeff = tmp_path / "coefficient.dat"
    coeff.write_text("# Time Cd Cl CmPitch\n" + "".join(
        f"{time_origin + t:.12g} {cd:.12g} {cl:.12g} {cm:.12g}\n"
        for t, cd, cl, cm in zip(
            elapsed,
            0.03 + 0.003 * np.sin(phase),
            0.47 + 0.06 * np.sin(phase),
            -0.02 + 0.002 * np.sin(phase),
        )
    ))
    original = coeff.read_bytes()
    source = coefficient_series(coeff)
    tail = clean_periodic_tail(
        *source, speed=25.0, chord=0.1, required_cycles=7,
    )

    history = force_history(
        coeff, speed=25.0, chord=0.1, discard_fraction=0.0, target_cycles=7,
    )

    assert history.retained_cycles == retained_cycles
    assert history.period_s == pytest.approx(period, rel=0.01)
    assert history.shedding_freq_hz == pytest.approx(1.0 / history.period_s, rel=1e-14)
    assert history.strouhal == pytest.approx(history.shedding_freq_hz * 0.1 / 25.0, rel=1e-14)
    assert history.window_start == history.t[0] >= source[0][0]
    assert history.window_end == history.t[-1] == source[0][-1]
    assert history.t[-1] - history.t[0] == pytest.approx(
        retained_cycles * history.period_s, rel=1e-11, abs=1e-13,
    )
    if retained_cycles == 7:
        assert tail is not None and tail.audit.certified
        assert history.period_s == tail.estimate.period_s
        assert history.window_start == tail.series[0][0]
    else:
        # A genuinely incomplete seven-period observation still uses the
        # physical-band FFT fallback and may publish only six whole periods.
        assert tail is None
        assert history.shedding_freq_hz == dominant_frequency(
            source[0], source[1], freq_band=shedding_frequency_band(25.0, 0.1),
        )
    assert coeff.read_bytes() == original


def test_force_history_publishes_only_clean_periods_after_late_startup_burst(
    tmp_path: Path,
):
    """MUST-CATCH: startup corruption after 40% cannot poison a clean tail."""
    coeff = tmp_path / "coefficient.dat"
    _write_coeff_with_late_startup_burst(coeff)

    hist = force_history(
        coeff,
        speed=20.0,
        chord=1.0,
        discard_fraction=0.4,
        target_cycles=3,
    )

    assert hist.period_s == pytest.approx(0.1, rel=0.03)
    assert hist.retained_cycles == 3
    assert hist.window_start is not None and hist.window_start >= 1.69
    assert max(hist.cl) < 0.46
    assert min(hist.cl) > 0.34


def test_clean_periodic_tail_finds_short_suffix_after_long_corrupt_history():
    """MUST-CATCH: continuation history length cannot hide a clean final wake.

    The former shortest candidate was 2.5% of the complete trajectory. After
    many same-case continuations that can still include dozens of corrupt
    startup cycles even though the final five periods are clean and sufficient
    for certification.
    """
    dt = 0.001
    end = 40.0
    period = 0.125
    clean_start = end - 5.5 * period
    times = np.arange(0.0, end + dt / 2.0, dt)
    cl = 0.4 + 0.18 * np.sin(2.0 * math.pi * 1.3 * times) + 0.004 * times
    cd = 0.04 + 0.08 * np.sin(2.0 * math.pi * 1.7 * times + 0.3) + 0.001 * times
    cm = -0.03 + 0.06 * np.sin(2.0 * math.pi * 0.9 * times + 0.8) - 0.001 * times
    clean = times >= clean_start
    cl[clean] = 0.4 + 0.05 * np.sin(2.0 * math.pi * 8.0 * times[clean])
    cd[clean] = 0.03 + 0.006 * np.sin(
        2.0 * math.pi * 8.0 * times[clean] + 0.5
    )
    cm[clean] = -0.05 + 0.003 * np.sin(
        2.0 * math.pi * 8.0 * times[clean] + 0.9
    )

    tail = clean_periodic_tail(
        times,
        cl,
        cd,
        cm,
        speed=20.0,
        chord=1.0,
        required_cycles=4.5,
    )

    assert tail is not None
    assert tail.estimate.period_s == pytest.approx(period, rel=0.03)
    assert tail.series[0][0] >= clean_start
    assert tail.series[0][-1] - tail.series[0][0] == pytest.approx(
        4.5 * period,
        rel=0.03,
    )
    assert max(tail.series[1]) < 0.46
    assert min(tail.series[1]) > 0.34


def _clean_cycle_series(
    *,
    period: float = 0.2,
    cycles: int = 7,
    dt: float = 0.001,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """A resolved three-channel periodic wake for clean-cycle fixtures."""
    times = np.arange(0.0, cycles * period + dt / 2.0, dt)
    phase = 2.0 * math.pi * times / period
    return (
        times,
        0.70 + 0.08 * np.sin(phase),
        0.030 + 0.010 * np.sin(phase + 0.6),
        -0.050 + 0.004 * np.sin(phase + 1.1),
    )


def test_clean_cycle_audit_discards_a_broken_early_period_but_certifies_suffix():
    """MUST-CATCH: an old startup impulse cannot poison a clean final wake."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    # One isolated early solver step, intentionally much larger than the
    # waveform so the hard impulse gate—not a changed physical mean—owns it.
    cl[np.argmin(abs(times - 0.11))] = 4.0

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    assert audit.certified
    assert audit.required_clean_cycles == FAST_CLEAN_CYCLE_MINIMUM
    assert audit.cycles[0].disposition == "hard_corrupt"
    assert "impulsive discontinuity" in audit.cycles[0].hard_reasons
    assert audit.terminal_clean_cycles >= 3


def test_clean_cycle_audit_selects_only_the_fixed_publication_window():
    """Extra clean tail evidence must not silently widen FAST's mean window."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=7)
    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    assert audit.certified
    assert audit.terminal_clean_cycles >= 5
    assert audit.terminal_clean_start == pytest.approx(0.0)
    # The exact published coefficients use only the last three clean cycles;
    # the older clean tail remains audited provenance, not an implicit average.
    assert audit.selected_start == pytest.approx(0.8)


def test_clean_cycle_audit_requires_a_contiguous_terminal_suffix():
    """MUST-CATCH: a broken last period requests recovery, not publication."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    cl[np.argmin(abs(times - 1.31))] = 4.0

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    assert not audit.certified
    assert audit.terminal_clean_cycles == 0
    assert audit.cycles[-1].disposition == "hard_corrupt"
    # This fixture already contains seven measured FAST periods.  A damaged
    # final period normally earns a three-period repair chunk, but the
    # physical FAST ceiling is nine, so only two more periods are admissible.
    assert additional_periods_for_clean_suffix(
        audit, fidelity="fast", required_cycles=3
    ) == 2


def test_clean_tail_does_not_normalise_away_a_terminal_nonfinite_sample():
    """MUST-CATCH: a NaN in the final cycle cannot be interpolated away.

    ``clean_periodic_tail`` needs a normalised series for period estimation,
    but that normalisation must not turn a raw terminal defect into a smooth
    gap-free waveform.  The raw row stays immutable; the certification view
    simply rejects its owning period and asks the controller for recovery.
    """
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    cl[np.argmin(abs(times - 1.31))] = math.nan
    frames = np.arange(0.0, times[-1] + 0.0005, 0.005)

    tail = clean_periodic_tail(
        times,
        cl,
        cd,
        cm,
        speed=20.0,
        chord=1.0,
        required_cycles=3,
        fidelity="fast",
        frame_times=frames,
        min_frames_per_cycle=20,
    )

    assert tail is None


def test_clean_cycle_audit_detects_a_single_step_at_the_20_sample_floor():
    """The minimum write cadence must not create an impulse blind spot."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, dt=0.01)
    cl[np.argmin(abs(times - 1.31))] = 4.0

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    assert audit.cycles[-1].samples >= 20
    assert "impulsive discontinuity" in audit.cycles[-1].hard_reasons


def _period_boundary_sample_series(
    *,
    interior_samples: tuple[int, int, int],
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Three 1-second cycles with exact shared time boundaries.

    The 58-row variant was the old false-pass shape: inclusive adjacent
    windows counted each boundary twice and reported 20 samples in all three
    cycles. The 60-row shape independently owns exactly 20 rows per cycle.
    """
    times: list[float] = [0.0]
    for cycle, count in enumerate(interior_samples):
        times.extend(
            cycle + (index + 1) / (count + 1)
            for index in range(count)
        )
        if cycle < 2:
            times.append(float(cycle + 1))
    times.append(3.0)
    raw = np.asarray(sorted(set(times)), dtype=float)
    phase = 2.0 * math.pi * raw
    return (
        raw,
        0.70 + 0.08 * np.sin(phase),
        0.030 + 0.010 * np.sin(phase + 0.6),
        -0.050 + 0.004 * np.sin(phase + 1.1),
    )


def test_clean_cycle_sample_floor_does_not_double_count_shared_period_boundaries():
    """MUST-CATCH: 58 distinct rows cannot certify three 20-sample cycles."""
    sparse = _period_boundary_sample_series(interior_samples=(18, 18, 18))
    sparse_audit = audit_period_cycles(
        *sparse,
        1.0,
        fidelity="fast",
        required_cycles=3,
        min_frames_per_cycle=0,
    )
    assert [cycle.samples for cycle in sparse_audit.cycles] == [19, 19, 20]
    assert not sparse_audit.certified
    assert all(
        "samples " in reason
        for cycle in sparse_audit.cycles[:2]
        for reason in cycle.hard_reasons
        if reason.startswith("samples ")
    )

    resolved = _period_boundary_sample_series(interior_samples=(19, 19, 18))
    resolved_audit = audit_period_cycles(
        *resolved,
        1.0,
        fidelity="fast",
        required_cycles=3,
        min_frames_per_cycle=0,
    )
    assert [cycle.samples for cycle in resolved_audit.cycles] == [20, 20, 20]
    assert resolved_audit.certified


def test_clean_cycle_audit_catches_cm_only_nonrepeatable_cycle():
    """Cl/Cd can be smooth while a moment coefficient is still unsettled."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    final = times >= 1.2
    # Double only the Cm waveform in the final cycle. It stays continuous at
    # the endpoints, so it must be a soft repeatability verdict rather than a
    # manufactured sharp-step false positive.
    cm[final] = -0.050 + 0.008 * np.sin(
        2.0 * math.pi * times[final] / period + 1.1
    )

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    assert not audit.certified
    assert audit.cycles[-1].disposition == "settling_outlier"
    assert any(reason.startswith("cm ") for reason in audit.cycles[-1].soft_reasons)
    assert audit.cycles[-1].cl_shape_error < 0.02
    assert audit.cycles[-1].cd_shape_error < 0.02


def test_clean_cycle_audit_marks_an_isolated_high_frequency_burst_hard():
    """A smooth high-frequency numerical burst is not a resolved wake shape."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    middle = (times >= 0.6) & (times <= 0.8)
    # The burst is continuous at cycle boundaries and has no one-row jump.
    # It therefore exercises the independent spectral hard-corruption guard.
    cl[middle] += 0.05 * np.sin(2.0 * math.pi * 18.0 * times[middle] / period)

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
    )

    burst = audit.cycles[3]
    assert burst.disposition == "hard_corrupt"
    assert "cl high-frequency burst" in burst.hard_reasons
    # Later clean cycles remain valid; an old burst cannot force a needless
    # same-case rerun once a contiguous terminal certificate exists.
    assert audit.certified


def test_clean_cycle_audit_requires_frames_in_every_selected_cycle():
    """Twenty frames in one period cannot subsidize an empty neighbour."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period)
    # Six well-resolved cycles and a deliberately sparse final one.
    frames = np.concatenate(
        (
            np.arange(0.0, 1.2, 0.005),
            np.array([1.23, 1.31, 1.39]),
        )
    )

    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
        frame_times=frames,
        min_frames_per_cycle=20,
    )

    assert not audit.certified
    assert audit.cycles[-1].disposition == "hard_corrupt"
    assert any(reason.startswith("frames ") for reason in audit.cycles[-1].hard_reasons)


def test_clean_cycle_floors_and_adaptive_guard_chunk_are_tier_specific():
    assert required_clean_cycle_count(fidelity="fast", required_cycles=2.0) == 3
    assert required_clean_cycle_count(fidelity="full", required_cycles=3.0) == 5
    assert FAST_CLEAN_CYCLE_MINIMUM == 3
    assert FINAL_CLEAN_CYCLE_MINIMUM == 5

    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=3)
    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="full",
        required_cycles=3,
    )
    assert audit.terminal_clean_cycles == 3
    assert not audit.certified
    assert additional_periods_for_clean_suffix(
        audit, fidelity="full", required_cycles=3
    ) == 2
    assert additional_periods_for_clean_suffix(
        audit, fidelity="fast", required_cycles=3, borderline=True
    ) == 3


def test_clean_cycle_recovery_uses_only_the_explicit_tier_caps():
    """MUST-CATCH: seven clean periods do not prematurely stop recovery."""
    period = 0.2

    def audit_for(*, cycles: int, fidelity: str):
        times, cl, cd, cm = _clean_cycle_series(period=period, cycles=cycles)
        return audit_period_cycles(
            times,
            cl,
            cd,
            cm,
            period,
            fidelity=fidelity,
            required_cycles=3,
        )

    # The former generic seven-cycle guard would have abandoned both of these
    # before their approved FAST/FINAL recovery ceilings.
    assert not clean_cycle_recovery_exhausted(audit_for(cycles=7, fidelity="fast"), fidelity="fast")
    assert clean_cycle_recovery_exhausted(audit_for(cycles=9, fidelity="fast"), fidelity="fast")
    assert not clean_cycle_recovery_exhausted(audit_for(cycles=9, fidelity="full"), fidelity="full")
    assert clean_cycle_recovery_exhausted(audit_for(cycles=12, fidelity="full"), fidelity="full")


def test_clean_cycle_recovery_cap_uses_authenticated_physical_progress_not_tail_length():
    """A short candidate tail must not reset FINAL's 12-period ceiling."""
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=3)
    tail_audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="full",
        required_cycles=5,
    )
    assert len(tail_audit.cycles) == 3
    progressed = with_clean_cycle_recovery_progress(
        tail_audit,
        origin_time=0.0,
        latest_time=12.0 * period,
    )
    assert progressed is not None
    assert progressed.physical_periods == 12
    assert clean_cycle_recovery_exhausted(progressed, fidelity="full")
    assert (
        additional_periods_for_clean_suffix(
            progressed,
            fidelity="full",
            required_cycles=5,
        )
        == 0
    )


@pytest.mark.parametrize(
    ("fidelity", "cycles", "required_cycles", "expected"),
    [
        # A newly corrupt terminal period normally earns three periods, but
        # the cap is physical: FAST 8/9 and FINAL 11/12 have only one period
        # left to measure before the reducer must emit a critical exhaustion.
        ("fast", 8, 3, 1),
        ("full", 11, 5, 1),
        ("fast", 9, 3, 0),
        ("full", 12, 5, 0),
    ],
)
def test_clean_cycle_recovery_chunk_never_crosses_remaining_tier_cap(
    fidelity: str,
    cycles: int,
    required_cycles: int,
    expected: int,
):
    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=cycles)
    # Break a sample well inside the final period so the audit owns an actual
    # terminal corrupt cycle rather than a fabricated end-point ambiguity.
    final_midpoint = (cycles - 0.45) * period
    cl[np.argmin(abs(times - final_midpoint))] = 4.0
    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity=fidelity,
        required_cycles=required_cycles,
    )

    assert len(audit.cycles) == cycles
    assert not audit.cycles[-1].clean
    assert additional_periods_for_clean_suffix(
        audit,
        fidelity=fidelity,
        required_cycles=required_cycles,
    ) == expected


def test_clean_periodic_tail_promotes_an_alternating_half_cycle_to_its_vector_repeat():
    """A T/2 harmonic lock must not reject a wake that repeats every 2T."""
    half_period = 0.2
    times = np.arange(0.0, 2.0 + 0.0005, 0.001)
    cycle = np.floor((times + 1e-9) / half_period).astype(int)
    amplitude = np.where(cycle % 2 == 0, 0.08, 0.12)
    phase = 2.0 * math.pi * times / half_period
    cl = 0.70 + amplitude * np.sin(phase)
    cd = 0.030 + 0.125 * amplitude * np.sin(phase + 0.6)
    cm = -0.050 + 0.050 * amplitude * np.sin(phase + 1.1)

    # The scalar Cl tracker reasonably sees the strong half-period harmonic.
    # The vector cycle audit must then test 2T and choose the actual repeat.
    initial = estimate_period(times, cl, speed=25.0, chord=1.0)
    assert initial is not None
    assert initial.period_s == pytest.approx(half_period, rel=0.02)

    tail = clean_periodic_tail(
        times,
        cl,
        cd,
        cm,
        speed=25.0,
        chord=1.0,
        required_cycles=3,
        fidelity="fast",
    )

    assert tail is not None
    assert tail.cadence_adjusted
    assert tail.estimate.period_s == pytest.approx(2.0 * half_period, rel=0.02)
    assert tail.clean_cycles >= 3


def test_integer_period_window_uses_final_whole_periods():
    window = integer_period_window([0.0, 0.1, 1.0, 2.0, 3.95, 4.0], period_s=0.5, discard_fraction=0.4, target_cycles=7)

    assert window is not None
    assert window.cycles == 4
    assert window.end == pytest.approx(4.0)
    assert window.start == pytest.approx(2.0)


@pytest.mark.parametrize("time_origin", [0.0, 600.0])
@pytest.mark.parametrize("observed_cycles", [6.75, 7.0 - 1e-7])
def test_integer_period_window_does_not_round_up_incomplete_seven_periods(
    time_origin, observed_cycles,
):
    period = 0.02
    end = time_origin + observed_cycles * period
    window = integer_period_window(
        [time_origin, end], period, discard_fraction=0.0, target_cycles=7,
    )

    assert window is not None
    assert window.cycles == 6
    assert time_origin <= window.start < window.end == end
    assert window.end - window.start == pytest.approx(6.0 * period, rel=1e-11)


def test_stable_two_period_window_accepts_two_matching_periods_with_frames(tmp_path: Path):
    coeff = tmp_path / "coefficient.dat"
    _write_coeff(coeff, f=5.0, n=500, dt=0.002)
    frame_times = [0.6 + i * (0.4 / 40) for i in range(41)]

    result = stable_two_period_window(
        coeff,
        speed=25.0,
        chord=1.0,
        frame_times=frame_times,
        min_frames_per_cycle=20,
    )

    assert result.ok
    assert result.stable
    assert result.cycles == 2
    assert result.period_s == pytest.approx(0.2, rel=0.03)
    assert result.frames_per_cycle >= 20


def test_live_monitor_reuses_only_exact_source_bytes(tmp_path: Path, monkeypatch):
    from airfoilfoam.postprocess import live_coefficients
    from airfoilfoam.postprocess.unsteady import coefficient_series

    coeff = tmp_path / "0" / "coefficient.dat"
    coeff.parent.mkdir()
    _write_coeff(coeff, f=5, n=500, dt=0.002)
    lines = coeff.read_bytes().splitlines(keepends=True)
    original = b"".join(lines)
    reader = live_coefficients.LiveCoefficientReader()
    parsed = []
    parse = live_coefficients._data_lines

    def observe(source):
        parsed.append(len(source))
        return parse(source)

    monkeypatch.setattr(live_coefficients, "_data_lines", observe)
    frames = [i * 0.005 for i in range(200)]

    def compare(paths):
        kwargs = dict(speed=25, chord=1, frame_times=frames)
        assert stable_two_period_window(paths, **kwargs, live_reader=reader) == stable_two_period_window(paths, **kwargs)
        cached = reader.read(paths)
        if cached is not None:
            for observed, expected in zip(cached, coefficient_series(paths), strict=True):
                assert observed.tobytes() == expected.tobytes()

    coeff.write_bytes(b"".join(lines[:-8]))
    compare([coeff])
    coeff.write_bytes(original)
    compare([coeff])
    assert parsed == [len(lines) - 8, 8]
    assert stable_two_period_window([coeff], speed=25, chord=1, frame_times=frames, live_reader=reader).ok

    # Reuse an inode and size while changing one older value.
    changed = original.replace(b"0.75", b"0.95", 1)
    assert changed != original and len(changed) == len(original)
    coeff.write_bytes(changed)
    compare([coeff])
    assert parsed[-1] == len(lines)
    coeff.write_bytes(changed[:-10])
    compare([coeff])
    coeff.write_bytes(original + b"1.002 2 3 4 nan 6 7 8\n")
    compare([coeff])
    coeff.write_bytes(original + lines[-1])  # Duplicate timestamp.
    compare([coeff])
    coeff.write_bytes(original + b"# Time Cl Cd Cm\n1.002 0.7 0.3 -0.1\n")
    compare([coeff])
    restart = tmp_path / "0.5" / "coefficient.dat"
    restart.parent.mkdir()
    restart.write_bytes(lines[0])
    compare([coeff, restart])  # A header-only successor still owns the old segment's seam.

    # An atomic rotation must invalidate even an otherwise identical prefix.
    coeff.write_bytes(original)
    compare([coeff])
    rotated = coeff.with_suffix(".new")
    rotated.write_bytes(changed)
    rotated.replace(coeff)
    before = len(parsed)
    compare([coeff])
    assert parsed[before:] == [len(lines)]

    # Complete truncation, then regrowth, must never retain the removed rows.
    coeff.write_bytes(b"".join(lines[:100]))
    compare([coeff])
    coeff.write_bytes(original)
    compare([coeff])
    coeff.unlink()
    kwargs = dict(speed=25, chord=1, frame_times=frames)
    assert stable_two_period_window([coeff], **kwargs, live_reader=reader) == stable_two_period_window([coeff], **kwargs)
    coeff.write_bytes(original)
    compare([coeff])

    # Both labelled layouts, headerless legacy rows, missing moments, and
    # newline conventions retain the general reader's exact interpretation.
    layouts = [
        b"# Time Cd Cl CmPitch\n0 0.3 0.7 -0.1\n0.1 0.4 0.8 -0.2\n",
        b"# Time Cm Cd Cl\n0 -0.1 0.3 0.7\n0.1 -0.2 0.4 0.8\n",
        b"0 0.3 0 0 0.7 0 0 -0.1 0 0 0 0 0\n0.1 0.4 0 0 0.8 0 0 -0.2 0 0 0 0 0\n",
        b"# Time Cd Cl\n0 0.3 0.7\n0.1 0.4 0.8\n",
    ]
    for raw in layouts:
        coeff.write_bytes(raw)
        compare([coeff])
        coeff.write_bytes(raw.replace(b"\n", b"\r\n"))
        compare([coeff])
    for suffix in (
        b"1.002 2 3\n",  # Ragged numeric row.
        b"1.002 2 3 4 inf 6 7 8\n",
        b"0.0000000000001 2 3 4 5 6 7 8\n",  # Older/near-duplicate time.
        b"# ordinary appended comment\n",
        b"unfinished row",  # The last write has not reached a newline.
    ):
        coeff.write_bytes(original)
        compare([coeff])
        with coeff.open("ab") as stream:
            stream.write(suffix)
        compare([coeff])
    coeff.write_bytes(lines[0])
    compare([coeff])
    coeff.write_bytes(original)
    compare([coeff])
    compare((coeff,))
    compare(coeff)  # Direct Path inputs deliberately keep the general reader.

    # Oversized histories must decline the cache before reading or allocating
    # their bytes. The production fallback, rather than a sampled history, owns them.
    with coeff.open("ab") as stream:
        stream.truncate(128 * 1024**2 + 1)
    assert reader.read([coeff]) is None


@pytest.mark.skipif(
    not Path(".codex-artifacts/force-history-corpus").is_dir(),
    reason="requires the private authenticated Nov 25 force-history capture",
)
def test_live_monitor_replays_authenticated_long_job_history():
    """Exercise the actual closure on real output in the existing Python graph.

    The caller stages a read-only corpus link and a 7756769e src snapshot.
    Every channel byte, decision and dictionary effect must match the baseline.
    The private inputs and measured artifacts never enter version control.
    """
    import subprocess
    import sys
    import os
    import tempfile

    output_root = Path(".codex-artifacts/force-history-gated-replay")
    output_root.mkdir(exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="replay-", dir=output_root)) / "summary.json"

    subprocess.run(
        [
            sys.executable, "-B", "scripts/materials/compare_live_force_monitor.py",
            "--corpus", ".codex-artifacts/force-history-corpus",
            "--baseline", ".codex-artifacts/force-history-baseline",
            "--candidate", ".",
            "--output", str(output),
        ],
        check=True,
        env={**os.environ, "OPENBLAS_NUM_THREADS": "1", "PYTHONDONTWRITEBYTECODE": "1"},
    )


def test_stable_two_period_window_requires_animation_frames(tmp_path: Path):
    coeff = tmp_path / "coefficient.dat"
    _write_coeff(coeff, f=5.0, n=500, dt=0.002)

    result = stable_two_period_window(
        coeff,
        speed=25.0,
        chord=1.0,
        frame_times=[0.6, 0.8, 1.0],
        min_frames_per_cycle=20,
    )

    assert not result.ok
    assert result.stable
    assert "frames/cycle" in result.reason


def test_stable_two_period_window_uses_clean_tail_after_late_startup_burst(
    tmp_path: Path,
):
    """The live early-stop monitor must not be poisoned by discarded startup."""
    coeff = tmp_path / "coefficient.dat"
    _write_coeff_with_late_startup_burst(coeff)
    frame_times = [1.8 + i * (0.2 / 60) for i in range(61)]

    result = stable_two_period_window(
        coeff,
        speed=20.0,
        chord=1.0,
        frame_times=frame_times,
        discard_fraction=0.4,
        min_frames_per_cycle=20,
    )

    assert result.ok
    assert result.stable
    assert result.period_s == pytest.approx(0.1, rel=0.03)
    assert result.window_start is not None and result.window_start >= 1.79
    assert result.frames_per_cycle >= 20


def test_stable_two_period_window_rejects_impulsive_candidate(tmp_path: Path):
    """A one-step jump can look phase-similar after amplitude normalization.

    It is corrupt numerical evidence, not a repeatable physical period, and
    must not release the conservative startup timestep or certify early stop.
    """
    coeff = tmp_path / "coefficient.dat"
    times = np.arange(0.0, 1.002, 0.002)
    period = 0.2

    def cl_at(t: float) -> float:
        wave = 0.7 + 0.08 * math.sin(2.0 * math.pi * t / period)
        return 3.7 if abs(t - 0.7) < 1e-12 else wave

    lines = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for t in times:
        row = [
            t,
            0.03,
            0.0,
            0.0,
            cl_at(float(t)),
            0.0,
            0.0,
            -0.05,
            0.0,
            0.0,
            0.0,
            0.0,
            0.0,
        ]
        lines.append(" ".join(f"{value:.12g}" for value in row))
    coeff.write_text("\n".join(lines) + "\n")
    frame_times = [0.6 + i * (0.4 / 60) for i in range(61)]

    result = stable_two_period_window(
        coeff,
        speed=25.0,
        chord=1.0,
        frame_times=frame_times,
        min_frames_per_cycle=20,
    )

    assert not result.ok
    assert not result.stable
    assert "impulsive discontinuity" in result.reason


def test_stable_two_period_window_does_not_classify_restart_seam_as_impulse(
    tmp_path: Path,
):
    """A known OpenFOAM restart boundary is not a new physical solver impulse.

    The live monitor must keep the ordinary period-similarity gate in charge at
    a continuation seam instead of arming expensive numerical recovery. The
    final clean-tail selector remains strict and will not publish this
    deliberately unsettled two-period window.
    """
    header = (
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) "
        "CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    )
    period = 0.2

    def rows(start: float, end: float, mean_shift: float) -> list[str]:
        output = [header]
        for t in np.arange(start, end + 0.0005, 0.001):
            cl = 0.7 + mean_shift + 0.08 * math.sin(2.0 * math.pi * t / period)
            cd = 0.03 + 0.4 * mean_shift + 0.01 * math.sin(
                2.0 * math.pi * t / period + 0.7
            )
            row = [
                t,
                cd,
                0.0,
                0.0,
                cl,
                0.0,
                0.0,
                -0.05,
                0.0,
                0.0,
                0.0,
                0.0,
                0.0,
            ]
            output.append(" ".join(f"{value:.12g}" for value in row))
        return output

    first = tmp_path / "forceCoeffs1" / "0" / "coefficient.dat"
    second = tmp_path / "forceCoeffs1" / "0.6" / "coefficient.dat"
    first.parent.mkdir(parents=True)
    second.parent.mkdir(parents=True)
    first_rows = rows(0.0, 0.599, 0.0)
    second_rows = rows(0.6, 0.8, 0.08)
    first.write_text("\n".join(first_rows) + "\n")
    second.write_text("\n".join(second_rows) + "\n")

    # A flattened history has no restart provenance and therefore correctly
    # treats the same mean jump as an unexplained impulse.
    flattened = tmp_path / "flattened.dat"
    flattened.write_text(
        "\n".join(first_rows + second_rows[1:]) + "\n"
    )
    frame_times = [0.4 + i * (0.4 / 80) for i in range(81)]
    strict = stable_two_period_window(
        flattened,
        speed=25.0,
        chord=1.0,
        frame_times=frame_times,
        min_frames_per_cycle=20,
    )
    segmented = stable_two_period_window(
        [first, second],
        speed=25.0,
        chord=1.0,
        frame_times=frame_times,
        min_frames_per_cycle=20,
    )

    assert not strict.ok
    assert "impulsive discontinuity" in strict.reason
    assert not segmented.ok
    assert "impulsive discontinuity" not in segmented.reason
    assert "periods differ" in segmented.reason


def _history(t0, t1, st=0.6634408650015379, n=400, cl_rms=0.05, cd_rms=0.01):
    ts = [t0 + (t1 - t0) * i / (n - 1) for i in range(n)]
    return ForceHistory(
        t=ts,
        cl=[0.7] * n,
        cd=[0.3] * n,
        cm=[-0.1] * n,
        cl_mean=0.7,
        cl_rms=cl_rms,
        cd_mean=0.3,
        cd_rms=cd_rms,
        cm_mean=-0.1,
        cm_rms=0.0,
        shedding_freq_hz=st * 7.303255616469686,
        strouhal=st,
        samples=n,
        period_s=1.0 / (st * 7.303255616469686) if st else None,
        retained_cycles=7 if st else None,
        window_start=t0,
        window_end=t1,
    )


def _make_time_dirs(case_dir, times):
    for t in times:
        (case_dir / f"{t:.12g}").mkdir(parents=True, exist_ok=True)


def test_urans_quality_flags_current_sparse_animation_case(tmp_path):
    speed = 7.303255616469686
    hist = _history(221.01577688779508, 224.1077570847098)
    times = [220.0 + (224.1077570847098 - 220.0) * i / 48 for i in range(49)]
    times.append(224.1077570847098)
    _make_time_dirs(tmp_path, times)

    quality = evaluate_urans_quality(tmp_path, hist, speed=speed, chord=1.0)

    assert not quality.ok
    assert quality.can_refine
    assert quality.retained_cycles > 7
    assert quality.frames_per_cycle < 20
    assert "frames/cycle" in quality.reason


def test_urans_quality_passes_after_dense_refined_frames(tmp_path):
    speed = 7.303255616469686
    st = 0.6634408650015379
    period = 1.0 / (st * speed)
    hist = _history(10.0, 10.0 + 7.0 * period, st=st)
    times = [hist.t[0] + (hist.t[-1] - hist.t[0]) * i / 140 for i in range(141)]
    _make_time_dirs(tmp_path, times)

    quality = evaluate_urans_quality(tmp_path, hist, speed=speed, chord=1.0)

    assert quality.ok
    assert not quality.can_refine
    assert quality.retained_cycles == pytest.approx(7.0)
    assert quality.frames_per_cycle >= 20


def test_urans_frame_write_cadence_is_separate_from_quality_gate():
    assert pipeline.URANS_MIN_FRAMES_PER_CYCLE == pytest.approx(20.0)
    assert pipeline.URANS_FRAME_WRITE_PER_CYCLE == pytest.approx(30.0)


def test_refined_transient_timing_uses_measured_period():
    period = 0.2063864970944712
    timing = refined_transient_timing(
        measured_period_s=period,
        original_run_time_s=4.1077570847098,
        original_delta_t=0.00013692523615699336,
        discard_fraction=0.25,
    )

    assert timing.write_interval == pytest.approx(period / pipeline.URANS_FRAME_WRITE_PER_CYCLE)
    assert timing.delta_t == pytest.approx(min(0.00013692523615699336, period / 5000))
    assert timing.run_time_s >= (7 * period) / 0.75
    assert timing.max_delta_t <= timing.write_interval


def test_refined_transient_timing_can_use_safer_write_cadence():
    measured_period = 0.6384676775739064
    cadence_period = 1.0 / (0.75 * 7.5)
    timing = refined_transient_timing(
        measured_period_s=measured_period,
        original_run_time_s=1.0666666666666667,
        original_delta_t=0.00005333333333333333,
        discard_fraction=0.4,
        cadence_period_s=cadence_period,
    )

    assert timing.write_interval == pytest.approx(
        measured_period / pipeline.URANS_FRAME_WRITE_PER_CYCLE
    )
    assert timing.run_time_s >= (7 * measured_period) / 0.6
    assert (timing.run_time_s / timing.write_interval) == pytest.approx(
        round(timing.run_time_s / timing.write_interval)
    )


def test_urans_quality_missing_strouhal_does_not_refine(tmp_path):
    # Flat force history with no strouhal AND no fluctuation: a physically
    # steady (no-shedding) URANS. It must resolve as a valid steady-mean point,
    # never as a refinable shedding case (auto-refining it triggers the
    # degenerate refined-copy crash).
    hist = _history(0.0, 4.3, st=0.0, cl_rms=0.0, cd_rms=0.0)

    quality = evaluate_urans_quality(tmp_path, hist, speed=10.0, chord=1.0)

    assert quality.ok
    assert quality.no_shedding
    assert not quality.can_refine
    assert quality.measured_period_s is None
    assert "no vortex shedding" in quality.reason


def test_vtu_selector_returns_final_retained_window(tmp_path):
    vtk = tmp_path / "VTK"
    period = 0.2
    final_time = 12.0
    start = final_time - 7 * period
    for i in range(240):
        t = 8.0 + (final_time - 8.0) * i / 239
        d = vtk / f"transient_{t:.6f}"
        d.mkdir(parents=True)
        (d / "internal.vtu").write_text("")

    selected = select_vtus(find_all_vtus(tmp_path), start_time=start, end_time=final_time, max_frames=140)
    selected_times = [float(p.parent.name.split("_")[-1]) for p in selected]

    assert len(selected) <= 140
    assert selected_times[0] >= start
    assert selected_times[-1] <= final_time
    assert selected_times[-1] - selected_times[0] == pytest.approx(7 * period, rel=0.03)


def test_vtu_selector_uses_physical_time_for_foam_index_dirs(tmp_path):
    vtk = tmp_path / "VTK"
    for index, t in enumerate((606.0, 606.5, 607.0), start=2000):
        d = vtk / f"case_{index}"
        d.mkdir(parents=True)
        (d / "internal.vtu").write_text(
            f"<?xml version='1.0'?>\n<!-- time='{t}' index='{index}' -->\n"
        )

    selected = select_vtus(find_all_vtus(tmp_path), start_time=606.4, end_time=607.1)

    assert [p.parent.name for p in selected] == ["case_2001", "case_2002"]


def _rans_outcome(
    aoa,
    *,
    converged=True,
    error=None,
    cl=0.4,
    cd=0.02,
    failure_disposition=FailureDisposition.none,
):
    return CaseOutcome(
        spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=aoa),
        reynolds=666_666,
        cl=cl,
        cd=cd,
        converged=converged,
        error=error,
        failure_disposition=failure_disposition,
    )


def test_core_rans_failure_aborts_whole_sweep_for_urans():
    hard = FailureDisposition.hard_solver
    assert should_abort_rans_sweep_for_urans(
        3.0, _rans_outcome(3.0, converged=False, failure_disposition=hard)
    )
    assert should_abort_rans_sweep_for_urans(
        0.0, _rans_outcome(0.0, error="solver diverged", failure_disposition=hard)
    )
    assert should_abort_rans_sweep_for_urans(
        5.0, _rans_outcome(5.0, cd=-0.01, failure_disposition=hard)
    )
    assert should_abort_rans_sweep_for_urans(
        2.0, _rans_outcome(2.0, cl=math.nan, failure_disposition=hard)
    )


def test_rans_abort_rule_is_limited_to_attached_core_range():
    hard = FailureDisposition.hard_solver
    assert not should_abort_rans_sweep_for_urans(
        -1.0, _rans_outcome(-1.0, converged=False, failure_disposition=hard)
    )
    assert not should_abort_rans_sweep_for_urans(
        6.0, _rans_outcome(6.0, converged=False, failure_disposition=hard)
    )
    assert not should_abort_rans_sweep_for_urans(3.0, _rans_outcome(3.0, converged=True))


@pytest.mark.parametrize(
    "disposition",
    [FailureDisposition.deterministic_mesh, FailureDisposition.infrastructure],
)
def test_core_non_solver_failure_does_not_abort_whole_sweep(disposition):
    """FALSE-POSITIVE GUARD: rejected evidence in the attached range is not
    itself permission to spend a whole polar of URANS. Mesh and execution
    failures remain repair/retry work even when the point has no coefficients."""
    outcome = _rans_outcome(
        2.0,
        converged=False,
        # Deliberately solver-looking text: policy must use the typed field,
        # not accidentally promote because a launcher/mesh message contains
        # words such as "solver" or "diverged".
        error="simpleFoam solver diverged before force evidence",
        cl=None,
        cd=None,
        failure_disposition=disposition,
    )
    assert not should_abort_rans_sweep_for_urans(2.0, outcome)


def test_failure_disposition_serializes_on_engine_polar_point():
    from airfoilfoam.jobs import _outcome_to_point

    outcome = _rans_outcome(
        2.0,
        converged=False,
        failure_disposition=FailureDisposition.hard_solver,
    )
    payload = _outcome_to_point("engine-job", "polar/a0", outcome).model_dump(mode="json")

    assert payload["failure_disposition"] == "hard_solver"


def test_whole_polar_urans_replacement_reuses_shared_mesh(tmp_path, monkeypatch):
    from airfoilfoam import physics
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    shared_mesh = tmp_path / "mesh"
    seen_meshes = []

    def fake_run_case(
        case_dir,
        airfoil,
        spec,
        fluid,
        roughness,
        mesh_params,
        solver_params,
        mesher,
        runner,
        n_proc=1,
        render_images=True,
        solver_timeout=7200,
        mesh_dir=None,
        cancel_check=None,
        phase_progress=None,
        case_slug=None,
        media_budget_s=None,
    ):
        seen_meshes.append(mesh_dir)
        assert solver_params.force_transient
        assert solver_params.transient_auto_refine
        assert solver_params.urans_fidelity.value == "precalc"
        return CaseOutcome(
            spec=spec,
            reynolds=physics.reynolds(spec.speed, spec.chord, fluid.nu),
            cl=0.1 * spec.aoa_deg,
            cd=0.02,
            cl_cd=(0.1 * spec.aoa_deg) / 0.02,
            unsteady=True,
            converged=True,
            fidelity=f"urans_{solver_params.urans_fidelity.value}",
        )

    monkeypatch.setattr(pipeline, "run_case", fake_run_case)
    fluid = FluidProperties(density=1.225, kinematic_viscosity=1.5e-5)
    points = _run_full_urans_replacement(
        tmp_path / "polar",
        shared_mesh,
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=fluid,
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=None,
        runner=None,
        aoas=[0.0, 2.0, 4.0],
    )

    assert len(points) == 3
    assert seen_meshes == [shared_mesh, shared_mesh, shared_mesh]
    assert all(p.outcome.unsteady for p in points)
    assert all(p.outcome.fidelity == "urans_precalc" for p in points)


@pytest.mark.parametrize(
    "failure",
    [
        RunResult(
            command="mpirun --use-hwthread-cpus -np 8 simpleFoam -parallel",
            returncode=124,
            stdout="Command timed out after 1200s",
            timed_out=True,
        ),
        RunResult(
            command="mpirun --use-hwthread-cpus -np 8 simpleFoam -parallel",
            returncode=1,
            stdout=(
                "There are not enough slots available in the system to satisfy "
                "the 8 slots that were requested"
            ),
        ),
        InsufficientMpiSlotsError(requested=8, available=4),
        DeterministicMeshError("checkMesh deterministic gate: negative-volume cells"),
    ],
    ids=[
        "solver-command-timeout",
        "openmpi-runtime-slot-refusal",
        "declared-capacity-refusal",
        "deterministic-mesh",
    ],
)
def test_marched_execution_or_mesh_failure_is_retained_but_never_promoted(
    tmp_path, monkeypatch, failure
):
    """MUST-CATCH: production-shaped timeout, MPI-capacity and deterministic
    mesh failures at 2 degrees stay evidence-only and cannot trigger the
    expensive whole-polar fallback."""
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    def fake_cold(*_args, **_kwargs):
        if isinstance(failure, BaseException):
            raise failure
        return failure

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(
        pipeline,
        "_run_full_urans_replacement",
        lambda *_args, **_kwargs: pytest.fail("non-solver failure must not promote"),
    )

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "shared-mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=SimpleNamespace(patches=lambda _resolved: {}),
        runner=None,
        aoas=[2.0, 6.0],
        render_images=False,
    )

    assert not result.promoted_to_urans
    assert result.points == []
    assert len(result.attempts) == 2
    first = result.attempts[0].outcome
    expected = (
        FailureDisposition.deterministic_mesh
        if isinstance(failure, DeterministicMeshError)
        else FailureDisposition.infrastructure
    )
    assert first.failure_disposition == expected


@pytest.mark.parametrize("evidence", ["watchdog", "direct-sigfpe", "rank-sigfpe"])
@pytest.mark.parametrize("aoa,promotes", [(0.0, True), (5.0, True), (-1.0, False), (6.0, False)])
def test_marched_watchdog_divergence_is_hard_solver_failure_and_promotes(
    tmp_path, monkeypatch, evidence, aoa, promotes,
):
    """MUST-CATCH: a numerical divergence condemnation is aerodynamic/numerical
    solver evidence, unlike a timeout or launcher failure, so it promotes when
    it occurs in the inclusive 0..5 degree range."""
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    def fake_cold(polar_dir, *_args, **_kwargs):
        if evidence == "rank-sigfpe":
            from test_ladder_gate_regression import _native_solver_exit

            return _native_solver_exit(polar_dir, "simpleFoam")
        if evidence == "direct-sigfpe":
            return RunResult("simpleFoam", -signal.SIGFPE, "direct solver signal")
        pipeline.write_divergence_condemnation(
            polar_dir,
            "simpleFoam residuals and force coefficients diverged monotonically",
        )
        return RunResult(
            command="simpleFoam",
            returncode=143,
            stdout="watchdog terminated divergent solver",
            timed_out=False,
        )

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_run_full_urans_replacement", lambda *_a, **_k: [])

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "shared-mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=SimpleNamespace(patches=lambda _resolved: {}),
        runner=None,
        aoas=[aoa, 10.0],
        render_images=False,
    )

    assert result.promoted_to_urans is promotes
    assert len(result.attempts) == (1 if promotes else 2)
    assert result.attempts[0].outcome.failure_disposition == FailureDisposition.hard_solver


@pytest.mark.parametrize("source", ["direct", "rank"])
@pytest.mark.parametrize("monitored", [False, True])
def test_sigfpe_is_hard_solver_evidence_but_other_signals_remain_infrastructure(
    tmp_path, source, monitored,
):
    """MUST-CATCH: the production-shaped simpleFoam SIGFPE is numerical
    evidence; a generic process signal with the same log wording is not."""
    from test_ladder_gate_regression import _native_solver_exit

    result = (
        _native_solver_exit(tmp_path, "simpleFoam", monitored=monitored)
        if source == "rank" else RunResult(
            command="simpleFoam", returncode=-signal.SIGFPE,
            stdout="FOAM FATAL ERROR: Floating point exception",
        )
    )
    original_code = result.returncode
    with pytest.raises(HardSolverError, match="SIGFPE"):
        pipeline._checked_solver_result(
            tmp_path, result,
        )
    assert isinstance(pipeline._transient_process_failure(tmp_path, result, march_stop=None), HardSolverError)
    assert result.returncode == original_code

    with pytest.raises(InfrastructureError):
        pipeline._checked_solver_result(
            tmp_path,
            RunResult(
                command="simpleFoam",
                returncode=-signal.SIGTERM,
                stdout="FOAM FATAL ERROR: Floating point exception",
            ),
        )


@pytest.mark.parametrize("monitored", [False, True])
@pytest.mark.parametrize("disposition", [
    "exit136", "launcher136", "decompose136", "reconstruct136", "caught", "stdout", "timeout",
])
def test_pipeline_never_infers_rank_signal_from_launcher_stage_or_log(
    tmp_path, monitored, disposition,
):
    """Run real stage/launcher exits; neither classifier may fabricate a rank wait."""
    from test_ladder_gate_regression import _native_solver_exit

    from airfoilfoam.openfoam.runner import CommandTimeoutError

    result = _native_solver_exit(tmp_path, "pimpleFoam", monitored=monitored, disposition=disposition)
    transient_failure = pipeline._transient_process_failure(tmp_path, result, march_stop=None)
    if result.ok:
        assert pipeline._checked_solver_result(tmp_path, result) is result
        assert transient_failure is None
    elif result.timed_out:
        with pytest.raises(CommandTimeoutError):
            pipeline._checked_solver_result(tmp_path, result)
        assert transient_failure is None
    else:
        with pytest.raises(InfrastructureError):
            pipeline._checked_solver_result(tmp_path, result)
        assert isinstance(transient_failure, InfrastructureError)


@pytest.mark.parametrize("monitored", [False, True])
def test_rank_signal_cannot_override_material_timeout_stop_or_be_replayed(tmp_path, monitored):
    from dataclasses import replace
    from test_ladder_gate_regression import _native_solver_exit

    from airfoilfoam.openfoam.runner import CommandTimeoutError, MaterialDomainError, solver_rank_sigfpe

    result = _native_solver_exit(tmp_path, "pimpleFoam", monitored=monitored)
    for copied in (
        replace(result),
        RunResult(result.command, result.returncode, result.stdout),
    ):
        assert not solver_rank_sigfpe(copied)
        with pytest.raises(InfrastructureError):
            pipeline._checked_solver_result(tmp_path, copied)
        assert isinstance(pipeline._transient_process_failure(tmp_path, copied, march_stop=None), InfrastructureError)
    assert pipeline._transient_process_failure(tmp_path, result, march_stop="march-rate budget") is None
    timed_out = replace(result, returncode=124, timed_out=True)
    pipeline.write_divergence_condemnation(tmp_path, "stale condemnation")
    with pytest.raises(CommandTimeoutError):
        pipeline._checked_solver_result(tmp_path, timed_out)
    assert pipeline._transient_process_failure(tmp_path, timed_out, march_stop=None) is None
    pipeline.clear_divergence_condemnation(tmp_path)

    material = _native_solver_exit(tmp_path, "pimpleFoam", monitored=monitored, disposition="material")
    with pytest.raises(MaterialDomainError):
        pipeline._checked_solver_result(tmp_path, material)
    assert isinstance(pipeline._transient_process_failure(tmp_path, material, march_stop=None), MaterialDomainError)


def test_marched_sweep_cancellation_is_not_promoted_to_urans(tmp_path, monkeypatch):
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    def fake_cold(*_args, **_kwargs):
        raise JobCancelled("cancelled")

    def fake_urans(*_args, **_kwargs):
        raise AssertionError("cancelled RANS must not trigger URANS promotion")

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_run_full_urans_replacement", fake_urans)

    with pytest.raises(JobCancelled):
        solve_polar_marched(
            tmp_path / "polar",
            tmp_path / "mesh",
            airfoil=SimpleNamespace(),
            chord=1.0,
            speed=10.0,
            fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
            roughness=RoughnessParams(),
            resolved=MeshParams(),
            solver_params=SolverParams(),
            mesher=SimpleNamespace(patches=lambda _resolved: {}),
            runner=SimpleNamespace(),
            aoas=[0.0, 2.0],
        )


def test_force_transient_rejects_missing_frame_track(tmp_path, monkeypatch):
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams
    from airfoilfoam.openfoam.runner import HardSolverError

    class FakeRunner:
        def application(self, *_args, **_kwargs):
            return SimpleNamespace(ok=True, check=lambda: None)

    avg = SimpleNamespace(cl=0.45, cd=0.08, cm=-0.02, cl_cd=5.625, cl_std=0.01, cd_std=0.002, cm_std=0.001)

    def fake_transient(case_dir, *_args, **_kwargs):
        return TransientResult(
            avg=avg,
            case_dir=case_dir,
            force_history=None,
            quality=UransQuality(ok=True, can_refine=False, reason="ok"),
            start_time=0.0,
            end_time=1.0,
            run_time=1.0,
        )

    monkeypatch.setattr(pipeline, "_run_transient", fake_transient)
    outcome = CaseOutcome(spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0), reynolds=666_666)

    with pytest.raises(HardSolverError, match="no integer-period frame track"):
        _finalize_outcome(
            tmp_path,
            outcome,
            airfoil=SimpleNamespace(name="unit airfoil", contour=[]),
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

    assert outcome.unsteady
    assert not outcome.converged
    assert outcome.cl == pytest.approx(0.45)
    assert outcome.cd == pytest.approx(0.08)


def test_final_clean_cycle_certificate_supersedes_stale_exhaustion(
    tmp_path, monkeypatch
):
    """MUST-CATCH: final raw clean cycles outrank an in-flight exhaustion.

    Production A63A108C alpha 12 stored a certified four-cycle suffix while
    retaining the earlier recovery-exhausted error.  Reproduce that ordering
    with real coefficient rows and real frame times: finalization may clear
    only the provisional quality rejection and must publish the certified
    periodic evidence.
    """

    from airfoilfoam.models import (
        FluidProperties,
        MeshParams,
        RoughnessParams,
        SolverParams,
    )

    class FakeRunner:
        def application(self, *_args, **_kwargs):
            return SimpleNamespace(ok=True, check=lambda: None)

    period = 0.2
    # Nine raw periods leave 5.4 periods after the normal 40% startup discard,
    # enough for the independent 4.5-cycle cadence corroboration as well as
    # the final three-cycle publication suffix.
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=9)
    tcase = tmp_path / "transient"
    coeff = tcase / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
    coeff.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        "# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"
    ]
    for t, cl_value, cd_value, cm_value in zip(times, cl, cd, cm):
        rows.append(
            f"{t:.12g} {cd_value:.12g} 0 0 {cl_value:.12g} 0 0 "
            f"{cm_value:.12g} 0 0 0 0 0"
        )
    coeff.write_text("\n".join(rows) + "\n")
    (tcase / "system").mkdir(parents=True)
    (tcase / "system" / "controlDict").write_text("application pimpleFoam;\n")
    frame_times = np.arange(0.0, 9 * period + 1e-9, period / 30.0)
    for frame_time in frame_times:
        (tcase / f"{float(frame_time):.12g}").mkdir(exist_ok=True)
    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
        frame_times=frame_times,
    )
    assert audit.certified
    history = ForceHistory(
        t=times.tolist(),
        cl=cl.tolist(),
        cd=cd.tolist(),
        cm=cm.tolist(),
        cl_mean=float(np.mean(cl)),
        cl_rms=float(np.std(cl)),
        cd_mean=float(np.mean(cd)),
        cd_rms=float(np.std(cd)),
        cm_mean=float(np.mean(cm)),
        cm_rms=float(np.std(cm)),
        shedding_freq_hz=1.0 / period,
        strouhal=1.0 / (period * 10.0),
        samples=len(times),
        period_s=period,
        retained_cycles=9,
        window_start=float(times[0]),
        window_end=float(times[-1]),
    )
    stale_reason = (
        "URANS clean-cycle recovery exhausted: 4 terminal clean cycles across "
        "9 measured periods; automatic publication is withheld for solver recovery."
    )
    transient = TransientResult(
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
        quality=UransQuality(
            ok=False,
            can_refine=False,
            reason=stale_reason,
            measured_period_s=period,
            retained_cycles=9,
            clean_cycle_audit=audit,
        ),
        start_time=0.0,
        end_time=float(times[-1]),
        run_time=float(times[-1]),
        coeff_paths=[coeff],
    )
    monkeypatch.setattr(pipeline, "_run_transient", lambda *_args, **_kwargs: transient)
    outcome = CaseOutcome(
        spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=12.0),
        reynolds=666_666,
    )

    _finalize_outcome(
        tmp_path,
        outcome,
        airfoil=SimpleNamespace(name="unit airfoil", contour=[]),
        resolved=MeshParams(),
        spec=outcome.spec,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(
            force_transient=True,
            urans_fidelity="precalc",
            write_images=[],
        ),
        runner=FakeRunner(),
        n_proc=1,
        render_images=False,
        solver_timeout=7200,
    )

    assert outcome.converged
    assert outcome.urans_cycle_certificate is not None
    assert outcome.urans_cycle_certificate.certified
    assert outcome.urans_cycle_certificate.terminal_clean_cycles >= 3
    assert stale_reason not in outcome.quality_warnings


def test_diagnostic_clean_cycles_are_not_serialized_as_certified():
    """A cycle audit without corroborated cadence remains diagnostic only."""

    period = 0.2
    times, cl, cd, cm = _clean_cycle_series(period=period, cycles=4)
    frame_times = np.arange(0.0, 4 * period + 1e-9, period / 30.0)
    audit = audit_period_cycles(
        times,
        cl,
        cd,
        cm,
        period,
        fidelity="fast",
        required_cycles=3,
        frame_times=frame_times,
    )
    assert audit.certified

    certificate = pipeline._evidence_backed_cycle_certificate(
        audit,
        publishable=False,
    )

    assert certificate is not None
    assert not certificate.certified
    assert certificate.selected_cycle_start_index is None
    assert not any(
        cycle.disposition.value == "selected" for cycle in certificate.cycles
    )


@pytest.mark.parametrize("failure", [None, "direct-sigfpe", "rank-sigfpe"])
@pytest.mark.parametrize("processor", [None, "processor0", "processors2_0-1"])
def test_transient_attempt_accepts_force_coefficients_under_zero_folder(
    tmp_path, monkeypatch, failure, processor,
):
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, RoughnessParams, SolverParams

    written_solver_params = []
    written_clocks = []
    failed_bytes = {}
    failed_archive_snapshot = {}
    tcase = tmp_path / "transient"
    retained = (
        tcase
        / pipeline.URANS_NUMERICAL_RECOVERY_DIR
        / f"v{pipeline.URANS_RECOVERY_VERSION}"
        / "event_001"
        / "pass_1_numerical"
    )
    processor_roots = (
        ("processor0", "processor1") if processor == "processor0"
        else (processor,) if processor is not None else ()
    )

    def assert_failed_originals():
        for relative, content in failed_bytes.items():
            if relative.parts[0] == "0.1":
                destination = retained / "last_time" / relative
            elif relative.parts[0] in {"0", "0.05"}:
                destination = retained / "time" / relative
            else:
                destination = retained / relative
            assert destination.read_bytes() == content

    class FakeCaseBuilder:
        def __init__(self, *args, **_kwargs):
            self.solver_params = args[6]

        def write_transient(self, *_args, **_kwargs):
            written_solver_params.append(self.solver_params)
            written_clocks.append(_args[1:4])

    class FakeRunner:
        calls = 0

        def application(self, _case_dir, command, **_kwargs):
            return RunResult(command, 0, "reconstructed fixture")

        def solver(self, case_dir, *_args, **_kwargs):
            self.calls += 1
            if failure is not None and self.calls == 1:
                output = {
                    "0/U": b"failed root seed",
                    "0.05/U": b"failed intermediate field",
                    "0.1/U": b"failed latest field",
                    "postProcessing/forceCoeffs1/0/coefficient.dat": b"# Time Cd Cl CmPitch\n0.1 9 99 -9\n",
                }
                for rank_root in processor_roots:
                    for time_name in ("0", "0.05", "0.1"):
                        output[f"{rank_root}/{time_name}/U"] = (
                            f"failed {rank_root} field at {time_name}".encode()
                        )
                    output[f"{rank_root}/postProcessing/forceCoeffs1/0/coefficient.dat"] = (
                        f"failed {rank_root} history".encode()
                    )
                for name, content in output.items():
                    path = case_dir / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(content)
                    failed_bytes[Path(name)] = content
                if failure == "rank-sigfpe":
                    from test_ladder_gate_regression import _native_solver_exit

                    return _native_solver_exit(case_dir, "pimpleFoam", monitored=True)
                return RunResult("pimpleFoam", -signal.SIGFPE, "direct floating point signal")
            if failure is not None:
                # Every original must already be retained before the retry
                # writes new output into the restored serial/MPI case.
                assert_failed_originals()
                failed_archive_snapshot.update({
                    path.relative_to(retained): path.read_bytes()
                    for path in retained.rglob("*") if path.is_file()
                })
                assert (case_dir / "0/U").read_bytes() == b"safe initial field"
                assert not (case_dir / "0.05").exists() and not (case_dir / "0.1").exists()
                assert not any(case_dir.glob("processor*"))
                assert not pipeline._coeff_files(case_dir)
            coeff = case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
            coeff.parent.mkdir(parents=True, exist_ok=True)
            rows = ["# Time Cd Cd(f) Cd(r) Cl Cl(f) Cl(r) CmPitch CmRoll CmYaw Cs Cs(f) Cs(r)"]
            for i in range(20):
                t = 0.01 * (i + 1)
                rows.append(f"{t:.4f} 0.020 0 0 0.500 0 0 -0.010 0 0 0 0 0")
            coeff.write_text("\n".join(rows) + "\n")
            return SimpleNamespace(ok=True, stdout="pimple ok")

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)
    (tcase / "0").mkdir(parents=True)
    (tcase / "0/U").write_bytes(b"safe initial field")
    runner = FakeRunner()

    result = _run_transient_attempt(
        tcase,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0),
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(),
        runner=runner,
        n_proc=2 if processor_roots or failure == "rank-sigfpe" else 1,
        timeout=120,
        run_time=0.2,
        delta_t=0.001,
    )

    assert result is not None
    assert result.avg.cl == pytest.approx(0.5)
    assert result.avg.cd == pytest.approx(0.02)
    assert written_solver_params
    assert written_solver_params[0].transient_max_courant == pytest.approx(
        pipeline.URANS_STARTUP_MAX_COURANT
    )
    assert runner.calls == len(written_solver_params) == (2 if failure else 1)
    if failure:
        import json

        assert written_solver_params[1].momentum_scheme == "upwind"
        assert written_solver_params[1].transient_max_courant <= 1
        assert written_clocks[1][:2] == written_clocks[0][:2]
        assert written_clocks[1][2] == written_clocks[0][2] * pipeline.URANS_NUMERICAL_RECOVERY_DELTA_T_FACTOR
        assert_failed_originals()
        assert {
            path.relative_to(retained): path.read_bytes()
            for path in retained.rglob("*") if path.is_file()
        } == failed_archive_snapshot
        metadata = json.loads((retained / "failure.json").read_bytes())
        assert metadata["classification"] == "numerical"
        assert metadata["returnCode"] == (136 if failure == "rank-sigfpe" else -signal.SIGFPE)


def test_finalizer_archives_first_pass_failure_before_propagating(
    tmp_path, monkeypatch
):
    """MUST-CATCH: a terminal automatic URANS failure still reaches the
    immutable evidence archiver before the batch records its critical result."""

    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    captured: dict[str, object] = {}

    def failed_transient(case_dir, *_args, subdir="transient", **_kwargs):
        failed = (
            Path(case_dir)
            / subdir
            / pipeline.URANS_NUMERICAL_RECOVERY_DIR
            / "v2"
            / "event_001"
            / "pass_1_numerical"
        )
        failed.mkdir(parents=True)
        (failed / "failure.json").write_text('{"classification":"numerical"}\n')
        raise HardSolverError("version-2 conservative retry exhausted")

    def capture_archive(case_dir, post_dir, outcome, **kwargs):
        captured["case_dir"] = Path(case_dir)
        captured["post_dir"] = Path(post_dir)
        captured["outcome"] = outcome
        captured["failure_exists"] = (
            Path(post_dir)
            / pipeline.URANS_NUMERICAL_RECOVERY_DIR
            / "v2"
            / "event_001"
            / "pass_1_numerical"
            / "failure.json"
        ).is_file()

    monkeypatch.setattr(pipeline, "_run_transient", failed_transient)
    monkeypatch.setattr(pipeline, "_archive_case_evidence", capture_archive)
    spec = CaseSpec(chord=1.0, speed=10.0, aoa_deg=15.0)
    outcome = CaseOutcome(spec=spec, reynolds=666_666)

    with pytest.raises(HardSolverError, match="conservative retry exhausted"):
        _finalize_outcome(
            tmp_path,
            outcome,
            airfoil=SimpleNamespace(name="unit", contour=[]),
            resolved=MeshParams(),
            spec=spec,
            fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
            roughness=RoughnessParams(),
            solver_params=SolverParams(force_transient=True, write_images=[]),
            runner=SimpleNamespace(),
            n_proc=1,
            render_images=False,
            solver_timeout=7200,
        )

    assert captured["post_dir"] == tmp_path / "transient"
    assert captured["failure_exists"] is True
    assert outcome.unsteady and not outcome.converged
    assert outcome.fidelity == "urans_full"


def test_transient_attempt_early_stop_retains_gate_minimum_periods(tmp_path, monkeypatch):
    """Early stop fires only after URANS_STABLE_RETAINED_CYCLES (+margin)
    periods of certified-stable data exist past the FIRST stable window start,
    so early-stopped points retain >= the node acceptance gate (5 periods) —
    never the old 2-period stop the classifier deterministically rejected."""
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, RoughnessParams, SolverParams

    period = 0.2  # f = 5 Hz

    class FakeCaseBuilder:
        def __init__(self, *_args, **_kwargs):
            pass

        def write_transient(self, case_dir, *_args, **_kwargs):
            system = case_dir / "system"
            system.mkdir(parents=True, exist_ok=True)
            (system / "controlDict").write_text(
                "stopAt endTime;\nendTime 3;\nwriteInterval 0.1;\nmaxDeltaT 0.1;\nrunTimeModifiable true;\n"
            )

    class FakeRunner:
        def solver(self, case_dir, *_args, monitor=None, **_kwargs):
            coeff = case_dir / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat"
            coeff.parent.mkdir(parents=True, exist_ok=True)

            def grow_to(t_end: float) -> None:
                n = int(round(t_end / 0.002))
                _write_coeff(coeff, f=5.0, n=n, dt=0.002, cl0=0.7, cd0=0.2)
                i = 0
                while 0.6 + i * 0.005 <= t_end + 1e-9:
                    (case_dir / f"{0.6 + i * 0.005:.6f}").mkdir(parents=True, exist_ok=True)
                    i += 1

            # First poll: stable two-period window detected (window start
            # ~t=0.8) but retention target not reached -> NO stop yet.
            grow_to(1.2)
            if monitor is not None:
                monitor()
            assert not (case_dir / "urans_early_stop.json").exists()
            # Data accumulates past stable_since + (5 + 0.5) periods -> stop.
            grow_to(2.2)
            if monitor is not None:
                monitor()
            return SimpleNamespace(ok=True, stdout="pimple ok")

    monkeypatch.setattr(pipeline, "CaseBuilder", FakeCaseBuilder)
    tcase = tmp_path / "transient"
    (tcase / "0").mkdir(parents=True)

    result = _run_transient_attempt(
        tcase,
        airfoil=None,
        tmesh=None,
        patches={},
        spec=CaseSpec(chord=1.0, speed=25.0, aoa_deg=0.0),
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        solver_params=SolverParams(),
        runner=FakeRunner(),
        n_proc=1,
        timeout=120,
        run_time=3.0,
        delta_t=0.001,
    )

    assert result is not None
    assert result.early_stopped
    marker = pipeline._read_early_stop_marker(tcase)
    assert marker is not None
    # retain_from = start of the FIRST certified-stable window.
    assert isinstance(marker.get("retain_from"), float)
    assert result.force_history is not None
    # Retention floor: the early stop must never retain fewer whole periods
    # than the node gate (packages/core FRAME_TRACK_MIN_PERIODS = 5).
    assert result.force_history.retained_cycles == int(pipeline.URANS_STABLE_RETAINED_CYCLES)
    assert result.force_history.retained_cycles >= 5
    assert result.quality.ok
    assert result.quality.retained_cycles == pytest.approx(
        pipeline.URANS_STABLE_RETAINED_CYCLES, rel=0.05
    )
    assert "early-stop target met" in result.quality.reason


def test_marched_core_rans_failure_stops_rans_and_promotes_full_urans(tmp_path, monkeypatch):
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True

        def __init__(self, stdout: str):
            self.stdout = stdout

        def check(self):
            return self

    rans_aoas = []
    shared_mesh = tmp_path / "shared-mesh"
    requested_aoas = [-1.0, 0.0, 1.0, 2.0, 6.0]

    def fake_cold(*args, **kwargs):
        spec = args[5]
        rans_aoas.append(spec.aoa_deg)
        return FakeRunResult("Time = 1\nSIMPLE solution converged in 1 iterations\n")

    def fake_warm(_polar_dir, spec, *_args, **_kwargs):
        rans_aoas.append(spec.aoa_deg)
        if spec.aoa_deg == 2.0:
            return FakeRunResult("Time = 2\n")
        return FakeRunResult("Time = 2\nSIMPLE solution converged in 1 iterations\n")

    def fake_finalize(_case_dir, outcome, *_args, **_kwargs):
        outcome.cl = 0.1 * outcome.spec.aoa_deg
        outcome.cd = 0.02
        outcome.cm = 0.0
        outcome.cl_cd = outcome.cl / outcome.cd
        _held_rans_fixture(_case_dir, outcome)

    def fake_full_urans(
        polar_dir,
        mesh_dir,
        _airfoil,
        chord,
        speed,
        _fluid,
        _roughness,
        _resolved,
        _solver_params,
        _mesher,
        _runner,
        aoas,
        **_kwargs,
    ):
        assert mesh_dir == shared_mesh
        assert list(aoas) == sorted(requested_aoas)
        points = []
        for i, aoa in enumerate(sorted(aoas)):
            outcome = CaseOutcome(
                spec=CaseSpec(chord=chord, speed=speed, aoa_deg=aoa),
                reynolds=666_666,
                cl=0.2 * aoa,
                cd=0.03,
                cm=0.0,
                cl_cd=(0.2 * aoa) / 0.03,
                unsteady=True,
                converged=True,
            )
            points.append(pipeline.StoredCaseOutcome(slug=f"{polar_dir.name}/urans_a{i}", outcome=outcome))
        return points

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_solve_warm", fake_warm)
    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)
    monkeypatch.setattr(pipeline, "_run_full_urans_replacement", fake_full_urans)

    result = solve_polar_marched(
        tmp_path / "polar",
        shared_mesh,
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=FakeMesher(),
        runner=None,
        aoas=requested_aoas,
        render_images=False,
    )

    # The primary RANS sweep starts at the 0-degree attached-flow anchor;
    # the +2-degree hard failure still promotes the exact original request.
    assert rans_aoas == [0.0, 1.0, 2.0]
    assert result.promoted_to_urans
    assert "switching the whole polar to URANS" in result.abort_reason
    assert [p.outcome.spec.aoa_deg for p in result.attempts] == [0.0, 1.0, 2.0]
    assert [p.outcome.spec.aoa_deg for p in result.points] == sorted(requested_aoas)
    assert all(p.outcome.unsteady for p in result.points)


@pytest.mark.parametrize("missing_hold", [False, True])
def test_primary_rans_zero_anchor_restores_only_accepted_fields(tmp_path, monkeypatch, missing_hold):
    """MUST-CATCH A18: branch order and rejected-state recovery are explicit.

    The first negative point starts from the saved 0-degree fields.  When -2
    is rejected, -3 restores the last accepted negative field (-1), rather
    than continuing the rejected latestTime.  Stable output labels still use
    the original sorted-AoA positions.
    """
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True

        def __init__(self, stdout: str):
            self.stdout = stdout

        def check(self):
            return self

    calls = []
    restores = []
    phases = []
    published = []

    def fake_cold(*args, **_kwargs):
        calls.append(("cold", args[5].aoa_deg))
        return FakeRunResult("Time = 1\nSIMPLE solution converged in 1 iterations\n")

    def fake_warm(_polar_dir, spec, *_args, **_kwargs):
        calls.append(("warm", spec.aoa_deg))
        stdout = "Time = 2\n"
        if spec.aoa_deg != -2.0 or missing_hold:
            stdout += "SIMPLE solution converged in 1 iterations\n"
        return FakeRunResult(stdout)

    def fake_finalize(_case_dir, outcome, *_args, **_kwargs):
        outcome.cl = 0.1 * outcome.spec.aoa_deg
        outcome.cd = 0.02
        outcome.cm = 0.0
        outcome.cl_cd = outcome.cl / outcome.cd
        _held_rans_fixture(_case_dir, outcome)
        if missing_hold and outcome.spec.aoa_deg == -2.0:
            outcome.rans_hold_certificate = None

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_solve_warm", fake_warm)
    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)
    monkeypatch.setattr(
        pipeline,
        "_snapshot_steady_march_state",
        lambda _polar_dir, name: Path(name),
    )
    monkeypatch.setattr(
        pipeline,
        "_restore_steady_march_state",
        lambda _polar_dir, checkpoint: restores.append(checkpoint.name) or True,
    )
    monkeypatch.setattr(
        pipeline,
        "_publish_steady_seed",
        lambda *_args, **_kwargs: published.append(_args[5].aoa_deg),
    )

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(transient_fallback=False, write_images=[]),
        mesher=FakeMesher(),
        runner=None,
        aoas=[-3.0, -2.0, -1.0, 0.0, 1.0, 2.0],
        render_images=False,
        phase_progress=lambda _phase, aoa, slug, *_args: phases.append((aoa, slug)),
    )

    assert calls == [
        ("cold", 0.0),
        ("warm", 1.0),
        ("warm", 2.0),
        ("warm", -1.0),
        ("warm", -2.0),
        ("warm", -3.0),
    ]
    assert restores == ["zero", "last"]
    # Only non-negative accepted steady points may enter the shared seed cache.
    assert published == [0.0, 1.0, 2.0]
    assert phases == [
        (0.0, "polar/a3"),
        (1.0, "polar/a4"),
        (2.0, "polar/a5"),
        (-1.0, "polar/a2"),
        (-2.0, "polar/a1"),
        (-3.0, "polar/a0"),
    ]
    assert [item.outcome.spec.aoa_deg for item in result.attempts] == [0.0, 1.0, 2.0, -1.0, -2.0, -3.0]
    assert [item.outcome.spec.aoa_deg for item in result.points] == [-3.0, -2.0, -1.0, 0.0, 1.0, 2.0]
    unsettled = next(item.outcome for item in result.points if item.outcome.spec.aoa_deg == -2.0)
    assert unsettled.converged is missing_hold
    assert unsettled.rans_hold_certificate is None


def test_steady_march_checkpoint_restores_accepted_case_without_touching_evidence(tmp_path):
    """A checkpoint replaces mutable fields/dictionaries, never archived AoA evidence."""
    polar_dir = tmp_path / "polar"
    (polar_dir / "300").mkdir(parents=True)
    (polar_dir / "300" / "U").write_text("accepted U\n")
    (polar_dir / "system").mkdir()
    (polar_dir / "system" / "controlDict").write_text("accepted dictionaries\n")
    evidence = polar_dir / "a3" / "evidence"
    evidence.mkdir(parents=True)
    (evidence / "manifest.json").write_text("immutable evidence\n")

    checkpoint = pipeline._snapshot_steady_march_state(polar_dir, "last")
    assert checkpoint is not None

    (polar_dir / "300" / "U").write_text("rejected U\n")
    (polar_dir / "600").mkdir()
    (polar_dir / "600" / "U").write_text("rejected later U\n")
    (polar_dir / "system" / "controlDict").write_text("rejected fallback dictionaries\n")
    (polar_dir / "postProcessing").mkdir()
    (polar_dir / "postProcessing" / "stale").write_text("stale\n")
    (polar_dir / "processor0").mkdir()

    assert pipeline._restore_steady_march_state(polar_dir, checkpoint)
    assert (polar_dir / "300" / "U").read_text() == "accepted U\n"
    assert not (polar_dir / "600").exists()
    assert (polar_dir / "system" / "controlDict").read_text() == "accepted dictionaries\n"
    assert not (polar_dir / "postProcessing").exists()
    assert not (polar_dir / "processor0").exists()
    assert (evidence / "manifest.json").read_text() == "immutable evidence\n"


def test_marched_primary_rans_honors_profile_iterations_and_short_timeout(tmp_path, monkeypatch):
    """The PRIMARY steady RANS stage runs the profile's full n_iterations
    budget (the worker-side rans_max_iterations cap is scoped to URANS-init
    steady stages; 2026-07-07 gate incident: profile n_iterations=3000 ran
    with controlDict endTime 600) while still using the short RANS wall-clock
    timeout; the promoted URANS replacement keeps the guard timeout."""
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True

        def __init__(self, stdout: str):
            self.stdout = stdout

        def check(self):
            return self

    rans_timeouts = []
    rans_iterations = []
    urans_timeout = None

    def fake_cold(*args, **_kwargs):
        rans_timeouts.append(args[10])
        rans_iterations.append(args[8].n_iterations)
        return FakeRunResult("Time = 1\nSIMPLE solution converged in 1 iterations\n")

    def fake_warm(*args, **_kwargs):
        rans_timeouts.append(args[4])
        rans_iterations.append(args[2].n_iterations)
        return FakeRunResult("Time = 2\n")

    def fake_finalize(_case_dir, outcome, *_args, **_kwargs):
        outcome.cl = 0.1
        outcome.cd = 0.02
        outcome.cm = 0.0
        outcome.cl_cd = 5.0
        _held_rans_fixture(_case_dir, outcome)

    def fake_full_urans(*_args, **kwargs):
        nonlocal urans_timeout
        urans_timeout = kwargs["solver_timeout"]
        return []

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_solve_warm", fake_warm)
    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)
    monkeypatch.setattr(pipeline, "_run_full_urans_replacement", fake_full_urans)

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(n_iterations=3000),
        mesher=FakeMesher(),
        runner=None,
        aoas=[0.0, 1.0],
        render_images=False,
        solver_timeout=7200,
        rans_solver_timeout=123,
        rans_max_iterations=456,
    )

    assert result.promoted_to_urans
    assert rans_timeouts == [123, 123]
    # MUST-CATCH (gate incident): the worker cap (456 here, 600 in prod) must
    # NOT shrink the primary steady budget below the profile's n_iterations.
    assert rans_iterations == [3000, 3000]
    assert urans_timeout == 7200


def test_rejected_non_core_rans_with_force_data_ships_honest_points(tmp_path, monkeypatch):
    """MUST-CATCH (2026-07-07 ladder-gate incident, job a2379532): a
    non-converged steady RANS point that produced REAL force data ships as an
    honest point (converged=false) instead of silently vanishing into the
    attempts bucket — a fully-non-converged (e.g. single-point) job must never
    ship points=[] / "All cases failed" when force data exists."""
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True
        stdout = "Time = 1\n"

        def check(self):
            return self

    def fake_cold(*_args, **_kwargs):
        return FakeRunResult()

    def fake_warm(*_args, **_kwargs):
        return FakeRunResult()

    def fake_finalize(_case_dir, outcome, *_args, **_kwargs):
        outcome.cl = 0.2
        outcome.cd = 0.02
        outcome.cm = 0.0
        outcome.cl_cd = 10.0
        outcome.converged = False

    monkeypatch.setattr(pipeline, "_solve_cold_marched", fake_cold)
    monkeypatch.setattr(pipeline, "_solve_warm", fake_warm)
    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", lambda *a, **k: pytest.fail(
        "a rejected (non-converged) steady point must never publish a warm-start seed"
    ))

    accepted_flags = []

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=FakeMesher(),
        runner=None,
        aoas=[-1.0, 6.0],
        render_images=False,
        outcome_progress=lambda _stored, accepted: accepted_flags.append(accepted),
    )

    assert not result.promoted_to_urans
    # Honest points ship (converged=false) AND stay in attempts as evidence.
    assert [p.outcome.spec.aoa_deg for p in result.points] == [-1.0, 6.0]
    assert all(not p.outcome.converged for p in result.points)
    assert all(p.outcome.error is None for p in result.points)
    assert [p.outcome.spec.aoa_deg for p in result.attempts] == [-1.0, 6.0]
    # Each outcome is recorded first as an attempt, then as an accepted point.
    assert accepted_flags == [False, True, False, True]


def test_missing_coefficient_evidence_is_infrastructure_and_never_promotes(
    tmp_path, monkeypatch
):
    """MUST-CATCH: a true crash (no coefficient data at all — _finalize_outcome
    raises) keeps the pre-existing behavior: evidence-only attempt with a
    truthful error, honestly ABSENT from the polar points."""
    from airfoilfoam import pipeline
    from airfoilfoam.models import FluidProperties, MeshParams, RoughnessParams, SolverParams
    from airfoilfoam.openfoam.runner import OpenFOAMError

    class FakeMesher:
        def patches(self, resolved):
            return {}

    class FakeRunResult:
        ok = True
        stdout = "Time = 1\n"

        def check(self):
            return self

    monkeypatch.setattr(pipeline, "_solve_cold_marched", lambda *a, **k: FakeRunResult())
    monkeypatch.setattr(pipeline, "_solve_warm", lambda *a, **k: FakeRunResult())

    def fake_finalize(_case_dir, _outcome, *_args, **_kwargs):
        raise OpenFOAMError("forceCoeffs produced no coefficient.dat")

    monkeypatch.setattr(pipeline, "_finalize_outcome", fake_finalize)

    result = solve_polar_marched(
        tmp_path / "polar",
        tmp_path / "mesh",
        airfoil=None,
        chord=1.0,
        speed=10.0,
        fluid=FluidProperties(density=1.225, kinematic_viscosity=1.5e-5),
        roughness=RoughnessParams(),
        resolved=MeshParams(),
        solver_params=SolverParams(),
        mesher=FakeMesher(),
        runner=None,
        aoas=[2.0, 6.0],
        render_images=False,
    )

    assert not result.promoted_to_urans
    assert result.points == []
    assert len(result.attempts) == 2
    assert all(
        item.outcome.failure_disposition == FailureDisposition.infrastructure
        for item in result.attempts
    )
    assert all("no coefficient.dat" in item.outcome.error for item in result.attempts)


def _rans_contour_finalization_case(tmp_path, monkeypatch, *, energy=None):
    """Real case writing/classification/rendering/archival; only CFD execution
    and foamToVTK are recorded test doubles. No shared fixtures are mutated."""
    import meshio
    import matplotlib.tri as mtri
    from airfoilfoam.airfoil import Airfoil, parse_airfoil
    from airfoilfoam.config import Settings
    from airfoilfoam.models import ImageField, RansFailurePolicy

    source = Path(__file__).parents[1] / "packages/db/seed/selig-database/ag26.dat"
    airfoil = Airfoil.from_contour("ag26", parse_airfoil(source.read_text()))
    mesh_dir = tmp_path / "mesh"
    mesh = mesh_dir / "constant/polyMesh"
    mesh.mkdir(parents=True)
    for name in ("points", "faces", "owner", "neighbour", "boundary"):
        (mesh / name).write_text(f"isolated contour-finalization mesh fixture: {name}\n")
    settings = Settings(
        _env_file=None, data_dir=tmp_path, evidence_bucket=None,
        evidence_remote_only=False, evidence_zstd_level=1,
    )
    monkeypatch.setattr(pipeline, "get_settings", lambda: settings)
    controls = SimpleNamespace(
        convergence="none", bad_fields={"p"}, failure=None,
        coefficients=(0.4, 0.02, -0.01), raw={}, solve_calls=0,
        first_order_fallback=False, solve_schemes=[], failed_pass_raw={}, cold_end=3000,
    )
    params = pipeline.SolverParams(
        flow_solver_family="simpleFoam", warm_start=True,
        n_iterations=3000, convergence_tolerance=1e-5,
        momentum_scheme="linearUpwind", force_transient=False, transient_fallback=False,
        transient_cycles=10, transient_max_courant=4,
        rans_failure_policy=RansFailurePolicy.continue_rans,
        write_images=[ImageField.pressure, ImageField.velocity_magnitude, ImageField.turbulent_kinetic_energy],
    )
    fluid = pipeline.FluidProperties(density=1.225, kinematic_viscosity=1.5e-5)
    roughness = pipeline.RoughnessParams()
    mesh_params = pipeline.MeshParams()
    spec = CaseSpec(chord=1.0, speed=10.0, aoa_deg=0.0)
    mesher = pipeline.BlockMeshCGrid()
    case_dir = tmp_path / "case"

    def recorded_solve(directory, _runner, solver_params, *_args, **_kwargs):
        controls.solve_calls += 1
        controls.solve_schemes.append(solver_params.momentum_scheme)
        assert solver_params.n_iterations == 3000
        failed_pass = controls.first_order_fallback and solver_params.momentum_scheme == "linearUpwind"
        last_iteration = 1328 if failed_pass else controls.cold_end
        coeff = directory / "postProcessing/forceCoeffs1/0/coefficient.dat"
        coeff.parent.mkdir(parents=True, exist_ok=True)
        lines = ["# Time Cd Cl CmPitch"]
        cl0, cd0, cm0 = (13.0, 7.0, -0.5) if failed_pass else controls.coefficients
        for i in range(1, last_iteration + 1):
            factor = (
                1.0 if controls.convergence in {"residual", "force"}
                else 1.0 + 0.05 * math.sin(2 * math.pi * i / 40)
                if controls.convergence == "oscillation"
                else i / 3000
            )
            lines.append(f"{i} {cd0 * factor:.16g} {cl0 * factor:.16g} {cm0 * factor:.16g}")
        coeff.write_text("\n".join(lines) + "\n")
        fields = directory / str(last_iteration)
        fields.mkdir(exist_ok=True)
        for name in ("U", "p", "k", "nut", *(("T",) if energy else ())):
            (fields / name).write_text(
                f"isolated raw {name} field fixture; "
                + ("nonfinite\n" if name in controls.bad_fields else "finite\n")
            )
        yplus = directory / "postProcessing/yPlus/0/yPlus.dat"
        yplus.parent.mkdir(parents=True, exist_ok=True)
        yplus.write_text(f"# Time patch min max average\n{last_iteration} airfoil 0.1 2.4 1.2\n")
        raw = {
            str(path.relative_to(directory)): path.read_bytes()
            for path in [coeff, yplus, *fields.iterdir()]
        }
        log = f"Time = {last_iteration}\nSolving for Ux, Initial residual = 0.1\n"
        if failed_pass:
            controls.failed_pass_raw = raw
            return RunResult(solver_params.flow_solver_family, 1, log + "Floating point exception\n")
        controls.raw = raw
        if controls.convergence == "residual":
            log += f"SIMPLE solution converged in {last_iteration} iterations\n"
        return RunResult(solver_params.flow_solver_family, 0, log)

    class RecordedRunner:
        external_paths_visible = True

        def application(self, directory, command, **_kwargs):
            if command.startswith("foamToVTK"):
                if controls.failure == "vtk":
                    return RunResult(command, 1, "recorded VTK conversion failure")
                if controls.failure == "cancel":
                    raise JobCancelled("cancelled during VTK conversion")
                xs, ys = np.meshgrid(np.linspace(-2, 3, 8), np.linspace(-2, 2, 7))
                x, y = xs.ravel(), ys.ravel()
                data = {
                    "U": np.column_stack([10 + x, y, np.zeros_like(x)]),
                    "p": x + y, "k": 1 + x * x, "nut": 0.01 + y * y,
                }
                for name in controls.bad_fields:
                    data[name][0] = np.nan
                vtk = directory / "VTK/case_3000/internal.vtu"
                vtk.parent.mkdir(parents=True, exist_ok=True)
                triang = mtri.Triangulation(x, y)
                meshio.write(vtk, meshio.Mesh(
                    np.column_stack([x, y, np.zeros_like(x)]),
                    [("triangle", triang.triangles)], point_data=data,
                ))
                controls.raw[str(vtk.relative_to(directory))] = vtk.read_bytes()
            return RunResult(command, 0, "")

    runner = RecordedRunner()
    if energy is not None:
        from airfoilfoam.models import PolarRequest
        from airfoilfoam.openfoam.execution import configure_flow_execution
        from airfoilfoam.thermodynamics import GasThermodynamics, ThermodynamicState

        gas = GasThermodynamics(
            gas_constant=287.05, heat_capacity_cp=1005, transport_model="constant",
            reference_dynamic_viscosity=1.82e-5, reference_temperature_k=298, prandtl=0.71,
            provenance="isolated marched compressible dictionary regression",
        )
        state = ThermodynamicState(temperature_k=298, pressure_pa=100000)
        fluid = pipeline.FluidProperties(
            density=gas.density(state), dynamic_viscosity=gas.dynamic_viscosity(298), gas=gas,
        )
        params = params.model_copy(update={
            "flow_solver_family": "rhoSimpleFoam", "turbulent_prandtl": 0.85,
            "compressible_energy_form": energy[0], "compressible_energy_advection": energy[1],
            "compressible_startup": "uniform_freestream",
        })
        configure_flow_execution(runner, PolarRequest(
            airfoil={"name": "ag26", "coordinates": source.read_text()}, fluid=fluid, flow_state=state,
            solver=params, aoa={"angles": [-1, 0, 1]}, chord_lengths=[1.0], speeds=[10.0],
        ))
    monkeypatch.setattr(pipeline, "solve_cold_steady", recorded_solve)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", lambda *_a, **_k: pytest.fail(
        "rejected attempt must never publish an accepted warm-start seed"
    ))

    def run(marched=False, *, aoas=None, profile=None, cancel_check=None, render_images=True):
        profile = profile or params
        if marched:
            return solve_polar_marched(
                case_dir, mesh_dir, airfoil, 1.0, 10.0, fluid, roughness,
                pipeline.resolve_mesh_params(mesh_params, spec, fluid), profile, mesher, runner,
                aoas or [0.0], render_images=render_images, solver_timeout=7200,
                media_budget_s=600, cancel_check=cancel_check,
            )
        return pipeline.run_case(
            case_dir, airfoil, spec, fluid, roughness, mesh_params, profile, mesher, runner,
            mesh_dir=mesh_dir, render_images=True, solver_timeout=7200,
            media_budget_s=600, cancel_check=cancel_check,
        )

    return SimpleNamespace(
        run=run, controls=controls, case_dir=case_dir, params=params,
        airfoil=airfoil, spec=spec, fluid=fluid, roughness=roughness,
        mesh_params=mesh_params, runner=runner, recorded_solve=recorded_solve,
    )


@pytest.mark.parametrize("requested,energy", [
    ("linearUpwind", None),
    ("upwind", None),
    ("linearUpwind", ("sensibleInternalEnergy", "momentum")),
    ("linearUpwind", ("sensibleEnthalpy", "momentum")),
    ("linearUpwind", ("sensibleEnthalpy", "upwind")),
])
def test_march_uses_requested_order_after_accepted_fallback_and_anchor_restore(
    archive_tmp_path, monkeypatch, requested, energy,
):
    """Run the actual march, hold reducer, checkpoint and evidence writer on recorded CFD."""
    import hashlib
    import json
    from airfoilfoam.evidence_store import extract_verified_evidence_archive
    from airfoilfoam.jobs import _outcome_to_point

    publish = pipeline._publish_steady_seed
    case = _rans_contour_finalization_case(archive_tmp_path, monkeypatch, energy=energy)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", publish)
    case.params.momentum_scheme = requested
    case.controls.first_order_fallback = requested == "linearUpwind"
    case.controls.bad_fields = set()
    case.controls.convergence = "residual"
    writes, starts = [], []
    application = case.runner.application

    def inspect(directory, command, **kwargs):
        if ".type -value" in command:
            return RunResult(command, 0, "fixedValue\n")
        return application(directory, command, **kwargs)

    def cold(directory, *args, **kwargs):
        writes.append((directory / "system/fvSchemes").read_bytes())
        return case.recorded_solve(directory, *args, **kwargs)

    def warm(directory, app, n_proc, timeout):
        assert app == case.params.flow_solver_family and n_proc == 1
        start = int(pipeline._latest_time(directory))
        checkpoint = directory / pipeline._STEADY_MARCH_STATE_DIR / "zero"
        starts.append((start, (checkpoint / "system/fvSchemes").read_bytes()))
        writes.append((directory / "system/fvSchemes").read_bytes())
        end = start + 3000
        (directory / str(end) / "uniform").mkdir(parents=True)
        (directory / str(end) / "uniform/time").write_text(f"value {end};\n")
        for field in ("U", "p", "k", "nut", *(("T",) if energy else ())):
            (directory / str(end) / field).write_bytes((directory / str(start) / field).read_bytes())
        coeff = directory / f"postProcessing/forceCoeffs1/{start}/coefficient.dat"
        coeff.parent.mkdir(parents=True)
        coeff.write_text("# Time Cd Cl CmPitch\n" + "".join(
            f"{i} 0.02 0.4 -0.01\n" for i in range(start + 1, end + 1)
        ))
        return RunResult(app, 0, f"Time = {end}\nSIMPLE solution converged in 3000 iterations\n")

    monkeypatch.setattr(pipeline, "solve_cold_steady", cold)
    monkeypatch.setattr(case.runner, "application", inspect)
    monkeypatch.setattr(case.runner, "solver", warm, raising=False)
    result = case.run(True, aoas=[-1.0, 0.0, 1.0], render_images=False)
    assert [a.outcome.error for a in result.attempts] == [None] * 3
    assert [a.outcome.spec.aoa_deg for a in result.attempts] == [0, 1, -1]
    assert case.controls.solve_schemes == (["linearUpwind", "upwind"] if requested == "linearUpwind" else ["upwind"])
    assert b"div(phi,U) bounded Gauss upwind;" in b" ".join(writes[-3].split())
    assert starts == [(3000, writes[-3])] * 2  # both warm branches started at the unmodified anchor
    assert len(result.points) == 3 and case.params.momentum_scheme == requested
    for attempt, index, executed in zip(result.attempts, (1, 2, 0), writes[-3:], strict=True):
        outcome = attempt.outcome
        assert pipeline._steady_seed_accepted(outcome)
        assert outcome.first_order_fallback is (index == 1 and requested == "linearUpwind")
        point = _outcome_to_point("recorded-march", attempt.slug, outcome)
        assert point.first_order_fallback is outcome.first_order_fallback
        assert "_steady_schemes_sha256" not in point.model_dump()
        evidence = case.case_dir / f"a{index}/evidence"
        manifest = (evidence / "evidence_manifest.json").read_bytes()
        restored = archive_tmp_path / f"restored-{index}"
        assert extract_verified_evidence_archive(
            evidence / "engine_evidence.tar.zst", restored, compression="zstd", expected_manifest=manifest,
        ) == len(json.loads(manifest)["files"])
        assert (restored / "openfoam/system/fvSchemes").read_bytes() == executed
        assert executed == (writes[-3] if outcome.first_order_fallback else writes[0])
        # These four production dictionaries are the complete member witnesses
        # used by steady-scheme.ts. A generator change must not silently leave
        # an entire campaign without verifiable archives. Diagnostic enthalpy
        # variants below have their own distinct bytes and are not nominated.
        if energy is None or energy == ("sensibleInternalEnergy", "momentum"):
            first = outcome.first_order_fallback or requested == "upwind"
            witness = {
                (False, False): (1386, "134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e"),
                (False, True): (1372, "2f372f6296f60f1ad91e242fac0402af1f5d8ef36b7c235588a262b6d9763cde"),
                (True, False): (1666, "167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c"),
                (True, True): (1610, "9e0f41ea07301e17a2d3b29473a31acacda9dd764aa01bb93b36362d8cd59256"),
            }[energy is not None, first]
            assert (len(executed), hashlib.sha256(executed).hexdigest()) == witness
        if energy:
            variable = "h" if energy[0] == "sensibleEnthalpy" else "e"
            for name in ("U", variable, "K", "Ekp"):
                low = outcome.first_order_fallback or (name != "U" and energy[1] == "upwind")
                scheme = "upwind" if low else "linearUpwind limited"
                assert f"div(phi,{name}) bounded Gauss {scheme};" in " ".join(executed.decode().split())


@pytest.mark.parametrize("gas, fault", [
    (False, "stale"), (True, "stale"), (True, "no_temperature"),
    (False, "pressure"), (False, "clock"), (False, "force"), (True, "truncated_log"),
    (True, "early"), (False, None), (True, None),
])
def test_warm_ceiling_archives_exact_fields_before_accepting_a_force_plateau(
    archive_tmp_path, monkeypatch, gas, fault,
):
    """Reproduce the 2366 -> 5366 boundary through the marcher and real archive reader."""
    import json
    from airfoilfoam.evidence_store import extract_verified_evidence_archive
    from airfoilfoam.openfoam.rans_hold import root_entry

    case = _rans_contour_finalization_case(
        archive_tmp_path, monkeypatch, energy=("sensibleInternalEnergy", "momentum") if gas else None,
    )
    case.controls.cold_end = 2366
    case.controls.convergence = "residual"
    case.controls.bad_fields = set()
    published = []
    monkeypatch.setattr(pipeline, "_publish_steady_seed",
                        lambda _cache, _case, _foil, _chord, _mesh, spec, *_a, **_kw: published.append(spec.aoa_deg))
    application = case.runner.application

    def inspect(directory, command, **kwargs):
        if ".type -value" in command:
            return RunResult(command, 0, "fixedValue\n")
        return application(directory, command, **kwargs)

    def warm(directory, app, n_proc, timeout):
        control = (directory / "system/controlDict").read_text()
        start = int(pipeline._latest_time(directory))
        end = int(root_entry(control, "endTime"))
        interval = int(root_entry(control, "writeInterval"))
        assert (start, end, interval) == (2366, 5366, 3000)
        assert root_entry(control, "startFrom") == "latestTime"
        assert root_entry(control, "deltaT") == "1"
        assert "writeControl timeStep;" in " ".join(control.split("functions", 1)[1].split())
        # An absolute cadence writes at 3000, but the elapsed cadence starts
        # at the accepted field. Simulate lost writes independently of the generator.
        elapsed = root_entry(control, "writeControl") == "runTime"
        saved = start + interval if elapsed and fault != "stale" else end // interval * interval
        if fault == "early":
            saved = end = start + 473
        fields = directory / str(saved)
        (fields / "uniform").mkdir(parents=True)
        (fields / "uniform/time").write_text(f"value {saved - (fault == 'clock')};\n")
        for name in ("U", "p", "k", "nut", *(("T",) if gas else ())):
            if (name, fault) not in (("T", "no_temperature"), ("p", "pressure")):
                (fields / name).write_text(f"recorded field {name} at {saved}\n")
        file = directory / f"postProcessing/forceCoeffs1/{start}/coefficient.dat"
        file.parent.mkdir(parents=True)
        file.write_text("# Time Cd Cl CmPitch\n" + "".join(
            f"{i} 0.02 0.4 -0.01\n" for i in range(start + 1, end + 1 - (fault == "force"))
        ))
        log = "".join(f"Time = {i}\n" for i in range(start + 1, end + 1 - (fault == "truncated_log")))
        if fault == "early":
            log += f"SIMPLE solution converged in {end} iterations\n"
        return RunResult(app, 0, log + "End\n")

    monkeypatch.setattr(case.runner, "application", inspect)
    monkeypatch.setattr(case.runner, "solver", warm, raising=False)
    result = case.run(True, aoas=[0, 1], render_images=False)
    assert len(result.attempts) == 2 and not result.promoted_to_urans
    original, attempt = [item.outcome for item in result.attempts]
    assert pipeline._steady_seed_accepted(original)
    evidence = case.case_dir / "a1/evidence"
    manifest = (evidence / "evidence_manifest.json").read_bytes()
    restored = archive_tmp_path / "warm-readback"
    assert extract_verified_evidence_archive(
        evidence / "engine_evidence.tar.zst", restored, compression="zstd", expected_manifest=manifest,
    ) == len(json.loads(manifest)["files"])
    assert root_entry((restored / "openfoam/system/controlDict").read_text(), "writeControl") == "runTime"
    force = restored / "openfoam/postProcessing/forceCoeffs1/2366/coefficient.dat"
    assert pipeline.analyze_rans_hold(force).certified  # Even every adversarial force record holds.
    if fault not in (None, "early"):
        assert attempt.failure_disposition == FailureDisposition.infrastructure
        assert "Warm RANS" in attempt.error
        assert not attempt.converged and attempt.rans_hold_certificate is None
        assert not pipeline._steady_seed_accepted(attempt)
        assert len(result.points) == 1 and published == [0]
        if fault == "stale":
            assert (restored / "time_directories/3000/U").is_file()
            assert not (restored / "time_directories/5366").exists()
    else:
        end = 2839 if fault == "early" else 5366
        assert attempt.error is None and pipeline._steady_seed_accepted(attempt)
        assert attempt.rans_hold_certificate.end_iteration == end
        assert (restored / f"time_directories/{end}/U").read_text() == f"recorded field U at {end}\n"
        assert len(result.points) == 2 and published == [0, 1]


@pytest.mark.parametrize("drift", ["carried", "post-solve"])
def test_march_refuses_unrecognized_or_changed_steady_schemes(archive_tmp_path, monkeypatch, drift):
    """A changed dictionary must never be repaired as a fallback or published as executed."""
    publish = pipeline._publish_steady_seed
    case = _rans_contour_finalization_case(archive_tmp_path, monkeypatch)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", publish)
    case.controls.first_order_fallback = True
    case.controls.bad_fields = set()
    case.controls.convergence = "residual"
    schemes = case.case_dir / "system/fvSchemes"
    altered = b"unrecognized dictionary fixture\n"
    anchor = case.case_dir / "a0/evidence/engine_evidence.tar.zst"
    pinned = []
    if drift == "carried":
        snapshot = pipeline._snapshot_steady_march_state

        def change_carried(directory, name):
            checkpoint = snapshot(directory, name)
            pinned.append(anchor.read_bytes())
            schemes.write_bytes(altered)
            return checkpoint

        monkeypatch.setattr(pipeline, "_snapshot_steady_march_state", change_carried)
        monkeypatch.setattr(case.runner, "solver", lambda *a, **k: pytest.fail("unverified warm start"), raising=False)
    else:
        def change_after_solve(*args, **kwargs):
            result = case.recorded_solve(*args, **kwargs)
            if result.ok:
                schemes.write_bytes(altered)
            return result

        monkeypatch.setattr(pipeline, "solve_cold_steady", change_after_solve)
    result = case.run(True, aoas=[0, 1] if drift == "carried" else [0], render_images=False)
    failed = result.attempts[-1].outcome
    assert failed.failure_disposition == FailureDisposition.infrastructure
    assert "fvSchemes" in failed.error and not failed.evidence_artifacts
    assert schemes.read_bytes() == altered
    assert not result.promoted_to_urans
    if drift == "carried":
        assert result.points == result.attempts[:1] and pinned == [anchor.read_bytes()]
    else:
        assert not result.points and not anchor.exists()


@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
@pytest.mark.parametrize("coefficients", [(0.4, 0.02, -0.01), (-262.0, -8.88, -1.2)])
def test_nonfinite_contours_retain_independently_rejected_rans_attempt(
    archive_tmp_path, monkeypatch, marched, first_order_fallback, coefficients,
):
    import hashlib
    import json
    from airfoilfoam.evidence_store import extract_verified_evidence_archive

    case = _rans_contour_finalization_case(archive_tmp_path, monkeypatch)
    case.controls.coefficients = coefficients
    case.controls.first_order_fallback = first_order_fallback
    if first_order_fallback:
        from airfoilfoam.models import RansFailurePolicy

        # Exact production recipe: a failed linearUpwind pass, then a completed
        # simpleFoam/upwind pass, with all eight fields and external promotion.
        case.params.rans_failure_policy = RansFailurePolicy.abort_for_precalc
        case.params.write_images = list(ImageField)
    assert case.params.turbulence.model.value == "kOmegaSST"
    assert case.params.warm_start and case.params.flow_solver_family == "simpleFoam"
    assert not case.params.force_transient and not case.params.transient_fallback
    assert case.params.convergence_tolerance == 1e-5
    assert case.params.transient_cycles == 10 and case.params.transient_max_courant == 4
    finalizations = []
    original_finalize = pipeline._finalize_outcome

    def finalize(directory, outcome, *args, **kwargs):
        # The persisted contour/infrastructure error is assigned by the outer
        # catcher AFTER finalization; it is not an existing solver error here.
        assert outcome.error is None
        assert outcome.failure_disposition == FailureDisposition.none
        assert outcome.first_order_fallback == first_order_fallback
        assert not outcome.converged and not outcome.unsteady
        finalizations.append(outcome)
        return original_finalize(directory, outcome, *args, **kwargs)

    monkeypatch.setattr(pipeline, "_finalize_outcome", finalize)
    requested_aoas = [0.0, 5.0, 10.0] if first_order_fallback else [0.0]
    result = case.run(marched, aoas=requested_aoas)
    assert case.controls.solve_schemes == (
        ["linearUpwind", "upwind"] if first_order_fallback else ["linearUpwind"]
    )
    if marched:
        assert result.points == []
        assert not result.promoted_to_urans
        if first_order_fallback:
            assert result.precalc_promotion.trigger_aoa_deg == 0.0
            assert result.precalc_promotion.attempted_aoas == [0.0]
            assert result.precalc_promotion.intentionally_omitted_aoas == [5.0, 10.0]
        else:
            assert result.precalc_promotion is None
        assert len(result.attempts) == 1
        outcome = result.attempts[0].outcome
        evidence = case.case_dir / "a0/evidence"
        prefix = "a0/"
    else:
        outcome = result
        evidence = case.case_dir / "evidence"
        prefix = ""
    assert finalizations == [outcome]
    assert outcome.first_order_fallback == first_order_fallback
    coeff_path = case.case_dir / "postProcessing/forceCoeffs1/0/coefficient.dat"
    expected = pipeline.parse_force_coefficients(coeff_path)
    analysis = pipeline.analyze_steady_oscillation(coeff_path)
    assert not pipeline.force_is_steady(coeff_path)
    assert analysis is not None and not analysis.mean_stable
    assert not outcome.converged and not outcome.unsteady
    assert outcome.method_key == "openfoam.rans" and outcome.fidelity == "rans"
    assert outcome.failure_disposition == FailureDisposition.hard_solver
    assert outcome.error.startswith("HardSolverError: steady RANS did not converge")
    assert "non-finite field data" in outcome.error
    assert "ValueError:" not in outcome.error
    assert not pipeline.steady_outcome_shippable(outcome)
    assert pipeline.rans_outcome_rejected_for_polar(outcome)
    assert not pipeline._steady_seed_accepted(outcome)
    assert outcome.iterations == 3000
    assert (outcome.cl, outcome.cd, outcome.cm) == (expected.cl, expected.cd, expected.cm)
    assert outcome.cl_cd == expected.cl_cd
    assert outcome.steady_history.model_dump() == pipeline.SteadyHistory(
        iterations=analysis.iterations, cl=analysis.cl, cd=analysis.cd, cm=analysis.cm,
        window=pipeline.SteadyHistoryWindow(start_iter=analysis.window_start_iter, end_iter=analysis.window_end_iter),
        mean_stable=analysis.mean_stable, note=analysis.note,
    ).model_dump()
    unavailable = {"pressure", "pressure_coefficient"} if first_order_fallback else {"pressure"}
    assert outcome.images == {
        field.value: f"{prefix}images/{field.value}.png"
        for field in case.params.write_images if field.value not in unavailable
    }
    assert any("steady RANS did not converge" in note for note in outcome.quality_warnings)
    assert any("instantaneous contour unavailable: pressure:" in note for note in outcome.quality_warnings)
    assert all((case.case_dir / image).stat().st_size > 0 for image in outcome.images.values())
    manifest_bytes = (evidence / "evidence_manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    assert manifest["media"]["requestedFields"] == [field.value for field in case.params.write_images]
    assert manifest["media"]["unavailable"] == {"instantaneous": sorted(unavailable)}
    restored = archive_tmp_path / "restored"
    count = extract_verified_evidence_archive(
        evidence / "engine_evidence.tar.zst", restored,
        compression="zstd", expected_manifest=manifest_bytes,
    )
    assert count == len(manifest["files"])
    for entry in manifest["files"]:
        payload = (restored / entry["path"]).read_bytes()
        assert len(payload) == entry["byteSize"]
        assert hashlib.sha256(payload).hexdigest() == entry["sha256"]
    for relative, original in case.controls.raw.items():
        assert (case.case_dir / relative).read_bytes() == original
        archived = (
            relative if relative.startswith("VTK/")
            else f"time_directories/{relative}" if relative.startswith("3000/")
            else f"openfoam/{relative}"
        )
        assert (restored / archived).read_bytes() == original
    if first_order_fallback:
        failed_manifest_path, = restored.rglob("failed-pass.manifest.json")
        failed_manifest_bytes = failed_manifest_path.read_bytes()
        failed_manifest = json.loads(failed_manifest_bytes)
        assert failed_manifest["failedPass"]["accepted"] is False
        assert failed_manifest["failedPass"]["returnCode"] == 1
        failed_restored = archive_tmp_path / "restored_failed_pass"
        failed_count = extract_verified_evidence_archive(
            failed_manifest_path.with_name("failed-pass.archive.tar.zst"), failed_restored,
            compression="zstd", expected_manifest=failed_manifest_bytes,
        )
        assert failed_count == len(failed_manifest["files"])
        assert case.controls.failed_pass_raw
        for relative, original in case.controls.failed_pass_raw.items():
            assert (failed_restored / "openfoam" / relative).read_bytes() == original
    assert {"time_directory", "force_coefficients", "vtk_window", "mesh", "dictionary", "engine_bundle", "manifest"} <= {
        a.kind for a in outcome.evidence_artifacts
    }


@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
def test_rejected_rans_with_finite_contours_keeps_existing_shippable_diagnostic(
    tmp_path, monkeypatch, marched, first_order_fallback,
):
    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.first_order_fallback = first_order_fallback
    case.controls.bad_fields = set()
    result = case.run(marched)
    outcome = result.attempts[0].outcome if marched else result
    assert outcome.error is None
    assert outcome.first_order_fallback == first_order_fallback
    assert outcome.failure_disposition == FailureDisposition.hard_solver
    assert not outcome.converged
    assert pipeline.steady_outcome_shippable(outcome)
    assert set(outcome.images) == {"pressure", "velocity_magnitude", "turbulent_kinetic_energy"}
    if marched:
        assert result.points == result.attempts


@pytest.mark.parametrize("convergence", ["residual", "force", "oscillation"])
@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
def test_eligible_rans_nonfinite_contours_remain_infrastructure_failure(
    tmp_path, monkeypatch, convergence, marched, first_order_fallback,
):
    import matplotlib.pyplot as plt

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.first_order_fallback = first_order_fallback
    case.controls.convergence = convergence
    try:
        result = case.run(marched)
        outcome = result.attempts[0].outcome if marched else result
        assert outcome.converged
        assert outcome.first_order_fallback == first_order_fallback
        assert outcome.failure_disposition == FailureDisposition.infrastructure
        assert outcome.error.startswith("ValueError:")
        assert outcome.evidence_artifacts == []
        assert not any("instantaneous contour unavailable" in note for note in outcome.quality_warnings)
        if marched:
            assert result.points == [] and not result.promoted_to_urans
    finally:
        plt.close("all")


@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
def test_eligible_rans_finite_contours_keep_acceptance_after_final_retry(
    tmp_path, monkeypatch, marched, first_order_fallback,
):
    # Keep the real seed-publication guard; without a cache it returns without
    # writing anything. This success case must retain its genuine raw hold proof.
    publish_seed = pipeline._publish_steady_seed
    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    monkeypatch.setattr(pipeline, "_publish_steady_seed", publish_seed)
    case.controls.first_order_fallback = first_order_fallback
    case.controls.convergence = "residual"
    case.controls.bad_fields = set()
    result = case.run(marched)
    outcome = result.attempts[0].outcome if marched else result
    assert outcome.converged and not outcome.unsteady
    assert outcome.first_order_fallback == first_order_fallback
    assert outcome.method_key == "openfoam.rans" and outcome.fidelity == "rans"
    assert outcome.error is None and outcome.failure_disposition == FailureDisposition.none
    assert not pipeline.rans_outcome_rejected_for_polar(outcome)
    assert pipeline.steady_outcome_shippable(outcome)
    assert outcome.rans_hold_certificate is not None and outcome.rans_hold_certificate.certified
    assert pipeline._steady_seed_accepted(outcome)
    assert (outcome.cl, outcome.cd, outcome.cm) == pytest.approx((0.4, 0.02, -0.01))
    assert set(outcome.images) == {"pressure", "velocity_magnitude", "turbulent_kinetic_energy"}
    assert outcome.evidence_artifacts
    assert not any("instantaneous contour unavailable" in note for note in outcome.quality_warnings)
    if marched:
        assert result.points == result.attempts
        assert not result.promoted_to_urans and result.precalc_promotion is None


@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
@pytest.mark.parametrize("failure", ["vtk", "raw", "archive", "renderer"])
def test_rejected_rans_contour_recovery_does_not_hide_infrastructure_failure(
    tmp_path, monkeypatch, marched, first_order_fallback, failure,
):
    import matplotlib.pyplot as plt

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.first_order_fallback = first_order_fallback
    case.controls.failure = failure
    case.params.write_images = [ImageField.pressure]
    message = "recorded VTK conversion failure" if failure == "vtk" else "z array must not contain non-finite values within the triangulation"

    def fail(*_args, **_kwargs):
        if failure == "renderer":
            raise ValueError(message)
        raise OSError(message)

    if failure == "raw":
        monkeypatch.setattr(pipeline, "_copy_tree_files", fail)
    elif failure == "archive":
        monkeypatch.setattr(pipeline, "create_local_evidence_archive", fail)
    elif failure == "renderer":
        case.controls.bad_fields = set()
        monkeypatch.setattr(plt.Axes, "tricontourf", fail)
    try:
        result = case.run(marched)
        outcome = result.attempts[0].outcome if marched else result
        assert outcome.first_order_fallback == first_order_fallback
        assert outcome.failure_disposition == FailureDisposition.infrastructure
        assert message in outcome.error
        assert outcome.evidence_artifacts == []
        assert not pipeline.steady_outcome_shippable(outcome)
        if marched:
            assert result.points == [] and not result.promoted_to_urans
    finally:
        plt.close("all")


@pytest.mark.parametrize("marched", [False, True])
@pytest.mark.parametrize("first_order_fallback", [False, True])
@pytest.mark.parametrize("stage", ["vtk", "renderer", "after_nonfinite_preflight"])
def test_rejected_rans_contour_recovery_never_swallows_cancellation(
    tmp_path, monkeypatch, marched, first_order_fallback, stage,
):
    import matplotlib.pyplot as plt

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.first_order_fallback = first_order_fallback
    if stage == "vtk":
        case.controls.failure = "cancel"
    elif stage == "renderer":
        def cancel(*_args, **_kwargs):
            raise JobCancelled("cancelled during contour rendering")
        monkeypatch.setattr(plt.Axes, "tricontourf", cancel)
    else:
        original = pipeline.render_contours
        def finish_render(*args, **kwargs):
            result = original(*args, **kwargs)
            assert kwargs["nonfinite_errors"]
            case.controls.cancel_ready = True
            return result
        monkeypatch.setattr(pipeline, "render_contours", finish_render)

    def check_cancel():
        if getattr(case.controls, "cancel_ready", False):
            raise JobCancelled("cancelled after non-finite preflight")

    try:
        with pytest.raises(JobCancelled):
            case.run(marched, cancel_check=check_cancel)
        # A first failed pass may already have its own immutable retry archive;
        # cancellation must not publish the final attempt's evidence bundle.
        evidence = case.case_dir / ("a0/evidence" if marched else "evidence")
        assert not (evidence / "evidence_manifest.json").exists()
        manifests = list(case.case_dir.rglob("evidence_manifest.json"))
        if first_order_fallback:
            from airfoilfoam.openfoam.steady_retry import STEADY_RETRY_EVIDENCE_DIR

            assert len(manifests) == 1
            assert manifests[0].is_relative_to(case.case_dir / STEADY_RETRY_EVIDENCE_DIR)
        else:
            assert manifests == []
    finally:
        plt.close("all")


@pytest.mark.parametrize("guard", [
    "existing_error", "infrastructure", "deterministic_mesh",
    "urans_method", "urans_fidelity", "unsteady", "transient_fallback",
])
def test_nonfinite_contour_recovery_requires_independent_steady_rans_provenance(tmp_path, monkeypatch, guard):
    import matplotlib.pyplot as plt

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.case_dir.mkdir()
    case.recorded_solve(case.case_dir, case.runner, case.params)
    outcome = CaseOutcome(spec=case.spec, reynolds=666_666)
    if guard == "existing_error":
        outcome.error = "prior execution error"
    elif guard == "infrastructure":
        outcome.failure_disposition = FailureDisposition.infrastructure
    elif guard == "deterministic_mesh":
        outcome.failure_disposition = FailureDisposition.deterministic_mesh
    elif guard == "urans_method":
        outcome.method_key = "openfoam.urans"
    elif guard == "urans_fidelity":
        outcome.fidelity = "urans_full"
    elif guard == "unsteady":
        outcome.unsteady = True
    else:
        case.params.transient_fallback = True
        monkeypatch.setattr(pipeline, "_run_transient", lambda *_a, **_k: None)
    try:
        with pytest.raises(ValueError):
            _finalize_outcome(
                case.case_dir, outcome, case.airfoil, case.mesh_params, case.spec,
                case.fluid, case.roughness, case.params, case.runner, 1, True, 7200,
                media_budget_s=600,
            )
        assert outcome.evidence_artifacts == []
        assert not any("instantaneous contour unavailable" in note for note in outcome.quality_warnings)
    finally:
        plt.close("all")


@pytest.mark.parametrize("marched", [False, True])
def test_all_nonfinite_requested_contours_still_archive_a_rejected_attempt(tmp_path, monkeypatch, marched):
    import json

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.params.write_images = [ImageField.pressure]
    result = case.run(marched)
    outcome = result.attempts[0].outcome if marched else result
    evidence = case.case_dir / ("a0/evidence" if marched else "evidence")
    manifest = json.loads((evidence / "evidence_manifest.json").read_text())
    assert outcome.failure_disposition == FailureDisposition.hard_solver
    assert not outcome.converged and outcome.images == {}
    assert not pipeline.steady_outcome_shippable(outcome)
    assert manifest["media"]["unavailable"] == {"instantaneous": ["pressure"]}
    assert (evidence / "engine_evidence.tar.zst").stat().st_size > 0
    if marched:
        assert result.points == []


@pytest.mark.parametrize("marched", [False, True])
def test_converged_negative_coefficients_do_not_earn_nonfinite_contour_recovery(tmp_path, monkeypatch, marched):
    import matplotlib.pyplot as plt

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.convergence = "residual"
    case.controls.coefficients = (-262.0, -8.88, -1.2)
    try:
        result = case.run(marched)
        outcome = result.attempts[0].outcome if marched else result
        assert outcome.converged and outcome.cd < 0
        assert pipeline.rans_outcome_rejected_for_polar(outcome)
        assert outcome.failure_disposition == FailureDisposition.infrastructure
        assert outcome.error.startswith("ValueError:")
        assert outcome.evidence_artifacts == []
        if marched:
            assert result.points == [] and not result.promoted_to_urans
    finally:
        plt.close("all")


@pytest.mark.parametrize("aoa,promotes", [(-1.0, False), (0.0, True), (5.0, True), (6.0, False)])
@pytest.mark.parametrize("first_order_fallback", [False, True])
def test_archived_nonfinite_rans_attempt_keeps_existing_core_promotion_scope(
    tmp_path, monkeypatch, aoa, promotes, first_order_fallback,
):
    from airfoilfoam.models import RansFailurePolicy

    case = _rans_contour_finalization_case(tmp_path, monkeypatch)
    case.controls.first_order_fallback = first_order_fallback
    case.params.rans_failure_policy = RansFailurePolicy.abort_for_precalc
    case.params.write_images = [ImageField.pressure]
    requested = [aoa, aoa + 10]
    result = case.run(True, aoas=requested)
    assert result.points == [] and not result.promoted_to_urans
    assert all(item.outcome.failure_disposition == FailureDisposition.hard_solver for item in result.attempts)
    assert all(item.outcome.first_order_fallback == first_order_fallback for item in result.attempts)
    assert all(not pipeline.steady_outcome_shippable(item.outcome) for item in result.attempts)
    for index, item in enumerate(result.attempts):
        evidence = case.case_dir / f"a{index}/evidence"
        assert (evidence / "engine_evidence.tar.zst").stat().st_size > 0
        assert item.outcome.evidence_artifacts
    if promotes:
        assert case.controls.solve_calls == (2 if first_order_fallback else 1)
        assert [item.outcome.spec.aoa_deg for item in result.attempts] == [aoa]
        assert result.precalc_promotion.trigger_aoa_deg == aoa
        assert result.precalc_promotion.attempted_aoas == [aoa]
        assert result.precalc_promotion.intentionally_omitted_aoas == [aoa + 10]
    else:
        assert case.controls.solve_calls == (4 if first_order_fallback else 2)
        assert [item.outcome.spec.aoa_deg for item in result.attempts] == requested
        assert result.precalc_promotion is None
