"""Run CFD cases end to end: mesh -> solve -> coefficients -> images.

Two entry points:
- ``run_case``: a single, self-contained case (mesh + solve).
- ``solve_polar_marched``: one polar (fixed chord/speed, AoA sweep) that meshes
  once and *marches* the angle of attack, warm-starting each AoA from the
  previous converged field. ``prepare_mesh`` builds a mesh once for reuse.
"""
from __future__ import annotations

import gzip
import zlib
import hashlib
import json
import logging
import os
import re
import signal
import shutil
import time
import uuid
from dataclasses import dataclass, field
from functools import partial
import math
from pathlib import Path, PurePosixPath
from typing import Callable, Optional

from . import physics
from .airfoil import Airfoil, max_concave_curvature
from .cache import EngineCache, SeedHit
from .capabilities import (
    FAST_RHO_COMPACT_MESHER,
    FAST_WAKE_MESHER,
    MESH_IDENTITY_VERSION,
    MESH_RECOVERY_VERSION,
    URANS_RECOVERY_VERSION,
)
from .case.builder import CaseBuilder
from .cancellation import JobCancelled
from .config import Settings, get_settings
from .evidence_runtime import (
    create_local_evidence_archive,
    evidence_archive_path,
    publish_evidence_archive,
    remove_verified_local_raw_evidence,
    restore_verified_continuation_evidence,
    verify_remote_evidence_restore,
)
from .evidence_store import (
    ARCHIVE_MIME_TYPE,
    EvidenceArchiveError,
    EvidenceCapacityError,
    EvidenceIntegrityError,
    EvidenceStoreError,
    EvidenceUnavailableError,
)
from .meshing.base import MESH_WRITE_PRECISION, Mesher, MeshResult, get_mesher
from .meshing.blockmesh import BlockMeshCGrid, FINITE_EDGE_TOPOLOGY
from .meshing.wall import verify_airfoil_wall
from .material_domain import check_material_domain, material_domain_failure
from .models import (
    AperiodicMeanCertificate,
    FRAME_IMAGE_ARTIFACT_KIND,
    PRECALC_WALLFN_MAX_CONCAVE_CURVATURE,
    CaseSpec,
    CaseSolverBudget,
    EvidenceArtifact,
    EngineIdentity,
    EngineRuntimeIdentity,
    FailureDisposition,
    FluidProperties,
    FrameChannelStats,
    FrameSample,
    FrameTrack,
    FrameTrackStats,
    FrameTrackWindow,
    JobPhase,
    MeshParams,
    NoSheddingCertificate,
    RansFailurePolicy,
    FastWakeHoldGuard,
    FastFiniteDHoldGuard,
    FastRhoTailHoldGuard,
    FastRhoTailHoldGuardV2,
    FastGasSelectorHoldGuard,
    PolarRequest,
    RansHoldCertificate,
    RansHoldChannel,
    RansPrecalcPromotion,
    RoughnessParams,
    SolverParams,
    SteadyHistory,
    SteadyHistoryWindow,
    UransCycleCertificate,
    UransCycleCertificateCycle,
    UransCycleDisposition,
    UransFidelity,
    apply_urans_fidelity,
    derive_precalc_resolved_wall_mesh_params,
    effective_mesh_params,
    urans_budget_seconds,
    urans_point_fidelity,
)
from .openfoam.budget import (
    BudgetedRunner,
    begin_case_budget,
    case_solver_seconds,
    case_solver_active_seconds,
    case_solver_budget,
    case_solver_remaining_seconds,
)
from .openfoam.execution import is_compressible, is_density_based
from .openfoam.steady_retry import (
    STEADY_RETRY_EVIDENCE_DIR,
    complete_steady_retry_transfer,
    preserve_failed_steady_pass,
    recover_steady_retry_transfers,
    require_steady_retry_custody,
    restage_published_steady_retry_evidence,
    stage_steady_retry_evidence,
)
from .openfoam.acoustic_startup import acoustic_startup_step
from .openfoam.potential_initialization import (
    PRESSURE_INITIALIZATION_DIR,
    initialize_compressible_velocity,
    initialize_quiescent_velocity,
)
from .openfoam.runner import (
    CommandTimeoutError,
    DeterministicMeshError,
    HardSolverError,
    InfrastructureError,
    LocalRunner,
    MaterialDomainError,
    OpenFOAMError,
    RunResult,
    Runner,
    solver_rank_sigfpe,
)
from .openfoam.dialects import (
    FOUNDATION_14_IDENTITY,
    OPENCFD_2406_IDENTITY,
    OPENCFD_2606_IDENTITY,
    dialect_for_runner,
    find_force_coefficient_files,
)
from .postprocess.forces import (
    AveragedCoefficients,
    RansHoldAnalysis,
    RansHoldChannelAnalysis,
    RANS_HOLD_CERTIFICATE_VERSION,
    analyze_steady_oscillation,
    analyze_rans_hold,
    force_is_steady,
    parse_force_coefficients,
    parse_y_plus,
    time_averaged_coefficients,
)
from .postprocess.images import (
    NonFiniteContourDataError,
    available_vtu_times,
    find_all_vtus,
    render_animations,
    render_contours,
    render_frame_track_images,
    render_mean_contours,
    select_vtus,
)
from .postprocess.aperiodic import reduce_aperiodic_mean
from .postprocess.residuals import parse_convergence, parse_local_steady_convergence
from .openfoam.local_startup import solve_cold_steady
from .openfoam.fast_wake_hold import guard_fast_wake_hold
from .openfoam.fast_finite_d import FiniteDRun, FiniteDRunner, guard_finite_d_hold
from .openfoam.fast_rho_tail_hold import guard_fast_gas_selector_hold, guard_fast_rho_tail_hold, reject_startup_pressure
from .openfoam.fast_gas_selector import (
    GasSelection, RhoTailProjection, prepare_gas_startup, prepare_rho_tail_projection,
)
from .openfoam.rans_hold import (
    HOLD_MARKER, atomic_dictionary, complete_rans_hold, require_warm_terminal, restart_control, root_entry,
)
from .postprocess.unsteady import (
    CLEAN_CYCLE_CERTIFICATION_VERSION,
    DRIFT_ABS_FLOOR,
    ESTABLISHED_MIN_CYCLES,
    PERIOD_AMBIGUITY_TOLERANCE,
    PERIOD_ESTIMATE_MIN_CYCLES,
    SHEDDING_STROUHAL_BAND,
    ChannelWindowStats,
    CleanCycleAudit,
    ForceHistory,
    PeriodEstimate,
    PeriodWindowStats,
    StablePeriodResult,
    additional_periods_for_clean_suffix,
    audit_period_cycles,
    clean_cycle_max_periods,
    clean_cycle_recovery_exhausted,
    clean_cycle_minimum,
    clean_periodic_tail,
    coefficient_invalid_value_times,
    coefficient_series,
    discard_startup,
    estimate_period,
    force_history as compute_force_history,
    force_history_transport_statistics,
    frame_coefficients,
    frame_target_times,
    is_no_shedding,
    NO_SHEDDING_ABS_FLOOR,
    NO_SHEDDING_MIN_SAMPLE_COUNT,
    NO_SHEDDING_REL_TOL,
    no_shedding_min_observation_s,
    period_window_stats,
    stable_two_period_window,
    terminal_period_estimate,
    trailing_period_series,
    with_clean_cycle_recovery_progress,
)

CancelCheck = Optional[Callable[[], None]]

logger = logging.getLogger(__name__)

#: A fresh steady case may seed its initial fields from a previously solved
#: angle at the same mesh/fluid/speed when the donor is within this many degrees.
SEED_MAX_ANGLE_DELTA_DEG = 2.0


def _check_cancel(cancel_check: CancelCheck) -> None:
    if cancel_check is not None:
        cancel_check()


def _case_builder(runner, airfoil, patches, resolved, spec, fluid, roughness, solver, **kwargs):
    if not is_compressible(runner):
        return CaseBuilder(airfoil, patches, resolved, spec, fluid, roughness, solver, **kwargs)
    from .case.compressible import CompressibleCaseBuilder
    from .thermodynamics import CompressibleTimeWindow

    context = runner.flow_execution
    family = context.family
    window = None
    if family in {"rhoCentralFoam", "rhoPimpleFoam"}:
        duration = spec.chord / spec.speed
        acoustic_step = 0.001 * spec.chord / (spec.speed + context.gas.speed_of_sound(context.state))
        window = CompressibleTimeWindow(
            start_time=0, end_time=duration, delta_t=acoustic_step,
            maximum_delta_t=acoustic_step, write_interval=duration / 100,
            maximum_courant=min(0.5, solver.transient_max_courant),
        )
    return CompressibleCaseBuilder(
        airfoil, patches, resolved, spec, fluid, roughness, solver,
        gas=context.gas, state=context.state, solver_family=family,
        turbulent_prandtl=context.turbulent_prandtl, time_window=window, **kwargs,
    )


def _uses_potential_compressible_startup(runner, solver_params) -> bool:
    return not (
        is_compressible(runner)
        and getattr(solver_params, "compressible_startup", "potential") == "uniform_freestream"
        and getattr(solver_params, "flow_solver_family", None) == "rhoSimpleFoam"
    )


def _is_forced_physical_compressible_transient(runner, solver_params) -> bool:
    context = getattr(runner, "flow_execution", None)
    return (
        is_compressible(runner)
        and solver_params.force_transient
        and getattr(context, "family", None) in {"rhoPimpleFoam", "rhoCentralFoam"}
    )


def _potential_initialization(case_dir, runner, patches, dialect, solver_params=None):
    if is_compressible(runner):
        return initialize_compressible_velocity(
            case_dir,
            runner,
            patches,
            dialect.potential_foam_command,
            startup_mode=getattr(solver_params, "compressible_startup", "potential"),
        )
    return runner.application(case_dir, dialect.potential_foam_command, timeout=600)


@dataclass
class CaseOutcome:
    spec: CaseSpec
    reynolds: float
    solver_active_seconds: Optional[float] = None
    solver_budget: Optional[CaseSolverBudget] = None
    engine: Optional[EngineRuntimeIdentity] = None
    method_key: str = "openfoam.rans"
    cl: Optional[float] = None
    cd: Optional[float] = None
    cm: Optional[float] = None
    cl_cd: Optional[float] = None
    cl_std: Optional[float] = None
    cd_std: Optional[float] = None
    cm_std: Optional[float] = None
    unsteady: bool = False
    converged: bool = False
    iterations: Optional[int] = None
    final_residual: Optional[float] = None
    y_plus_avg: Optional[float] = None
    y_plus_max: Optional[float] = None
    n_cells: int = 0
    first_order_fallback: bool = False
    images: dict[str, str] = field(default_factory=dict)  # field -> path relative to case dir
    strouhal: Optional[float] = None
    video: dict[str, str] = field(default_factory=dict)  # field -> mp4 path relative to case dir
    mean_images: dict[str, str] = field(default_factory=dict)  # field -> mean png path
    evidence_artifacts: list[EvidenceArtifact] = field(default_factory=list)
    #: Exact trajectory that produced this attempt. A case may retain both a
    #: base and cadence-refined transient; cross-job continuation must resume
    #: this selected child rather than rediscovering one by directory name.
    continuation_transient_subdir: Optional[str] = None
    force_history: Optional[ForceHistory] = None
    frame_track: Optional[FrameTrack] = None
    #: Versioned per-cycle reduction beside the frozen ``frame_track``
    #: transport. Emitted for every new shedding URANS attempt, including a
    #: non-certified attempt which must be continued rather than published.
    urans_cycle_certificate: Optional[UransCycleCertificate] = None
    #: Versioned statistically stationary mean for explicitly non-periodic
    #: preliminary URANS. It never claims phase-repeatable shedding.
    aperiodic_mean_certificate: Optional[AperiodicMeanCertificate] = None
    #: Versioned physical-observation proof for a URANS result whose wake is
    #: genuinely steady.  This is intentionally separate from the periodic
    #: clean-cycle certificate: no-shedding has no meaningful period, but it
    #: still needs a slow-wake horizon and real force samples before it can be
    #: selected as a steady-equivalent polar point.
    no_shedding_certificate: Optional[NoSheddingCertificate] = None
    #: Versioned all-channel final-window proof for current steady RANS.  It
    #: remains ``None`` when the raw source cannot prove the hold; that is an
    #: explicit current-engine null on the wire, distinct from legacy payload
    #: omission and intentionally handled fail-closed by the control plane.
    rans_hold_certificate: Optional[RansHoldCertificate] = None
    fast_wake_hold_guard: Optional[FastWakeHoldGuard] = None
    fast_rho_tail_hold_guard: Optional[FastRhoTailHoldGuardV2 | FastRhoTailHoldGuard] = None
    fast_gas_selector_hold_guard: Optional[FastGasSelectorHoldGuard] = None
    fast_finite_d_hold_guard: Optional[FastFiniteDHoldGuard] = None
    finite_d_run: Optional[FiniteDRun] = None
    gas_selection: Optional[GasSelection] = None
    rho_tail_projection: Optional[RhoTailProjection] = None
    #: Solve tier that produced the reported values (contract echo):
    #: "rans" | "urans_precalc" | "urans_full".
    fidelity: str = "rans"
    #: Steady-solve coefficient history (steady_history contract): shipped for
    #: oscillating-averaged acceptances AND for non-stabilising steady solves;
    #: None for classic pointwise convergence.
    steady_history: Optional[SteadyHistory] = None
    quality_warnings: list[str] = field(default_factory=list)
    failure_disposition: FailureDisposition = FailureDisposition.none
    error: Optional[str] = None
    # Internal launch pin only. The existing authenticated dictionary member
    # and first_order_fallback flag carry this evidence across the wire.
    _steady_schemes_sha256: Optional[str] = field(default=None, init=False, repr=False)
    _warm_clock: Optional[tuple[int, int, bool]] = field(default=None, init=False, repr=False)


def _rans_hold_certificate_from_raw(
    coefficient_path: Path,
) -> Optional[RansHoldCertificate]:
    """Build a proof-only RANS certificate from the exact raw final window.

    The reducer deliberately returns ``None`` for a short, malformed,
    non-finite, non-monotone, or unsettled Cl/Cd/Cm window.  It must never
    serialize a downsampled steady-history diagnostic as a hold proof.
    """
    analysis: Optional[RansHoldAnalysis] = analyze_rans_hold(coefficient_path)
    if analysis is None or not analysis.certified:
        return None

    def channel(value: RansHoldChannelAnalysis) -> RansHoldChannel:
        return RansHoldChannel(
            mean=value.mean,
            min_value=value.min_value,
            max_value=value.max_value,
            peak_to_peak=value.peak_to_peak,
            relative_spread=value.relative_spread,
        )

    return RansHoldCertificate(
        reducer_version=RANS_HOLD_CERTIFICATE_VERSION,
        sample_count=analysis.sample_count,
        required_sample_count=analysis.required_sample_count,
        start_iteration=analysis.start_iteration,
        end_iteration=analysis.end_iteration,
        relative_tolerance=analysis.relative_tolerance,
        absolute_floor=analysis.absolute_floor,
        cl=channel(analysis.cl),
        cd=channel(analysis.cd),
        cm=channel(analysis.cm),
    )


@dataclass
class StoredCaseOutcome:
    """A solver outcome plus the case slug used to serve its media files."""

    slug: str
    outcome: CaseOutcome


@dataclass
class PolarMarchResult:
    """Final polar points plus rejected/intermediate attempts captured as evidence."""

    points: list[StoredCaseOutcome] = field(default_factory=list)
    attempts: list[StoredCaseOutcome] = field(default_factory=list)
    promoted_to_urans: bool = False
    abort_reason: Optional[str] = None
    precalc_promotion: Optional[RansPrecalcPromotion] = None


def _spec_with_airfoil_geometry(
    spec: CaseSpec,
    airfoil: Optional[Airfoil],
) -> CaseSpec:
    """Attach immutable derived geometry needed by wake-period measurement."""
    if spec.section_thickness_ratio is not None or airfoil is None:
        return spec
    thickness_ratio = getattr(airfoil, "max_thickness_fraction", 0.0)
    if not math.isfinite(thickness_ratio) or thickness_ratio <= 0:
        return spec
    return spec.model_copy(
        update={"section_thickness_ratio": thickness_ratio}
    )


def _time_of(coeff_path) -> float:
    try:
        return float(coeff_path.parent.name)
    except ValueError:
        return -1.0


def _coeff_files(case_dir: Path) -> list:
    return find_force_coefficient_files(case_dir)


def _transient_coeff_selection(case_dir: Path, since: Optional[float]) -> list:
    """The coefficient.dat segments belonging to the transient itself.

    A restart writes each continuation segment into its own
    ``forceCoeffs1/<startTime>`` directory; the steady-initialisation history
    (pseudo-time iteration counts, written before ``since``) must never be
    merged into the transient force signal."""
    files = _coeff_files(case_dir)
    if not files:
        return []
    if since is None:
        return [files[-1]]
    return [f for f in files if _time_of(f) >= since - 1e-9] or [files[-1]]


def _coeff_last_time(coeff_path: Path) -> Optional[float]:
    """Last simulated time recorded in a forceCoeffs coefficient.dat (None if empty)."""
    try:
        last: Optional[str] = None
        with coeff_path.open() as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                last = stripped
        return float(last.split()[0]) if last else None
    except (OSError, ValueError, IndexError):
        return None


_LOG_DELTA_T_RE = re.compile(r"deltaT = ([0-9+\-.eE]+)")


def _last_log_delta_t(log_text: str) -> Optional[float]:
    """Last adaptive 'deltaT = ...' the solver reported (None if it never did)."""
    value: Optional[float] = None
    for match in _LOG_DELTA_T_RE.finditer(log_text):
        try:
            value = float(match.group(1))
        except ValueError:
            continue
    return value


class TransientTimeoutError(CommandTimeoutError):
    """An incomplete transient window, with explicit checkpoint availability."""

    def __init__(self, message: str, *, restartable: bool = True):
        super().__init__(message)
        self.restartable = restartable


def _transient_timeout_message(
    timeout_s: float, reached_t: Optional[float], end_t: float, delta_t: Optional[float]
) -> str:
    """Truthful description of a URANS solver-timeout failure (never blames a
    'missing' coefficient.dat for a run that simply ran out of wall-clock budget)."""
    reached = f"{reached_t:.6g}" if reached_t is not None else "unknown"
    dt = f"{delta_t:.3g}" if delta_t is not None else "unknown"
    return (
        f"URANS transient timed out after {timeout_s:g}s at t={reached} of {end_t:.6g}s "
        f"(dt collapsed to {dt})"
    )


#: Marker dropped into a case directory by the heartbeat-thread divergence
#: watchdog (tasks.py) when it kills a diverging solver. The pipeline turns it
#: into a truthful OpenFOAMError so the case flows the EXISTING failed/timeout
#: grading path (attempt evidence retained, honest error) — never the stall
#: detector's whole-job kill, and never a graded window of garbage.
DIVERGENCE_MARKER_FILENAME = "divergence_condemned.json"

#: Version-2 transient numerical recovery owns exactly one conservative retry.
#: The retry is not a new physical attempt: it restores the byte-for-byte
#: last-known-good same-case state, then reruns the failed chunk with first-order
#: convection and a Co<=1 cap.  Both failed passes remain immutable evidence.
URANS_NUMERICAL_RECOVERY_DIR = "numerical_recovery"
URANS_RECOVERY_CHECKPOINT_DIR = "_urans_recovery_checkpoint_v2"
STEADY_INITIALIZATION_EVIDENCE_DIR = "steady_initialization"
URANS_NUMERICAL_RECOVERY_MAX_COURANT = 1.0
URANS_NUMERICAL_RECOVERY_DELTA_T_FACTOR = 0.25
URANS_HIGH_MACH_STARTUP_THRESHOLD = 2.0
URANS_HIGH_MACH_STARTUP_MAX_COURANT = 0.1
# A normal URANS chunk also starts at Co<=1 until the live force monitor proves
# that the latest two physical periods repeat.  Unlike numerical recovery, the
# configured ceiling is then restored in-place for production throughput.
URANS_STARTUP_MAX_COURANT = 1.0


def _urans_startup_max_courant(solver_params, runner, spec) -> float:
    ceiling = min(float(solver_params.transient_max_courant), URANS_STARTUP_MAX_COURANT)
    if not solver_params.force_transient or not is_density_based(runner):
        return ceiling
    context = runner.flow_execution
    speed_of_sound = context.gas.speed_of_sound(context.state)
    mach = spec.speed / speed_of_sound
    if math.isfinite(mach) and mach >= URANS_HIGH_MACH_STARTUP_THRESHOLD:
        return min(ceiling, URANS_HIGH_MACH_STARTUP_MAX_COURANT)
    return ceiling


def write_divergence_condemnation(case_dir: Path, reason: str) -> None:
    """Persist the watchdog's truthful condemnation for the solving pipeline."""
    case_dir.mkdir(parents=True, exist_ok=True)
    (case_dir / DIVERGENCE_MARKER_FILENAME).write_text(
        json.dumps({"reason": reason, "condemned_at": time.time()}, indent=2) + "\n"
    )


def read_divergence_condemnation(case_dir: Path) -> Optional[str]:
    """The watchdog's condemnation reason for this case, or None."""
    marker = case_dir / DIVERGENCE_MARKER_FILENAME
    try:
        payload = json.loads(marker.read_text())
    except (OSError, ValueError):
        return None
    reason = payload.get("reason") if isinstance(payload, dict) else None
    return str(reason) if reason else None


def clear_divergence_condemnation(case_dir: Path) -> None:
    """Drop a stale marker before a FRESH solver attempt (each attempt earns
    its own verdict; a condemned steady init must not poison the URANS pass,
    and a condemned 2nd-order steady solve must not poison the upwind retry)."""
    try:
        (case_dir / DIVERGENCE_MARKER_FILENAME).unlink()
    except FileNotFoundError:
        pass
    except OSError:
        pass


def _raise_if_condemned(case_dir: Path) -> None:
    reason = read_divergence_condemnation(case_dir)
    if reason:
        raise HardSolverError(reason)


def _checked_solver_result(case_dir: Path, result: RunResult) -> RunResult:
    """Check one solver result while preserving machine-readable provenance.

    ``RunResult.timed_out`` is authoritative execution evidence and is checked
    before a possibly stale divergence marker. A solver process killed by the
    operating system's SIGFPE is also structured numerical evidence, including
    an MPI rank termination authenticated for this exact solver launch by
    ``solver_rank_sigfpe``. SIGFPE is distinct from shell launch, timeout, or
    worker failures. Other non-zero exits remain fail-closed infrastructure
    errors. No display-string parsing
    participates in this classification.
    """
    check_material_domain(case_dir, result)
    if getattr(result, "timed_out", False):
        # RunResult.check raises CommandTimeoutError from the typed flag.
        result.check()
    if not result.ok:
        _raise_if_condemned(case_dir)
        if result.returncode == -signal.SIGFPE or solver_rank_sigfpe(result):
            raise HardSolverError(
                f"OpenFOAM solver terminated with SIGFPE: {result.command}"
            )
        try:
            result.check()
        except InfrastructureError:
            raise
        except OpenFOAMError as exc:
            # A generic non-zero launcher/solver exit does not prove an
            # aerodynamic failure. OpenMPI admission, container/runtime,
            # filesystem and executable failures commonly return the same
            # code as an OpenFOAM numerical abort. Only the typed watchdog
            # condemnation above may widen a polar; ambiguous exits fail
            # closed into the infrastructure retry path.
            raise InfrastructureError(str(exc)) from exc
    return result.check()


def _checked_initialization_result(
    case_dir: Path,
    result: RunResult | object,
    *,
    stage: str,
) -> RunResult | object:
    """Require a successful initialization command and classify it as infra.

    ``potentialFoam`` prepares an initial field; it is not aerodynamic evidence.
    A launcher, executable, timeout, or generic non-zero failure here must be
    retried as infrastructure instead of being allowed to poison pimpleFoam or
    widening a polar as a numerical RANS/URANS failure.
    """

    if bool(getattr(result, "ok", False)):
        return result
    command = str(getattr(result, "command", stage))
    returncode = getattr(result, "returncode", "unknown")
    stdout = str(getattr(result, "stdout", ""))
    try:
        check = getattr(result, "check", None)
        if callable(check):
            check()
    except InfrastructureError as exc:
        raise InfrastructureError(f"{stage} initialization failed: {exc}") from exc
    except OpenFOAMError as exc:
        raise InfrastructureError(f"{stage} initialization failed: {exc}") from exc
    tail = "\n".join(stdout.splitlines()[-20:])
    detail = f"\n{tail}" if tail else ""
    raise InfrastructureError(
        f"{stage} initialization failed ({returncode}): {command}{detail}"
    )


def _transient_process_failure(
    case_dir: Path,
    result: RunResult | object,
    *,
    march_stop: str | None,
) -> OpenFOAMError | None:
    """Return the typed failure for one pimpleFoam process, if any.

    Only the structured divergence watchdog marker and SIGFPE prove a
    numerical failure eligible for conservative recovery.  A timeout or the
    explicit march-rate stop is graded by the existing partial-window path;
    every other non-zero exit is infrastructure and must not consume the
    numerical recovery pass.
    """

    domain_failure = material_domain_failure(case_dir, result)
    if domain_failure is not None:
        return domain_failure
    timed_out = (
        bool(getattr(result, "timed_out", False))
        or (
            not bool(getattr(result, "ok", False))
            and getattr(result, "returncode", None) == 124
        )
        or march_stop is not None
    )
    if timed_out:
        return None
    condemnation = read_divergence_condemnation(case_dir)
    if condemnation:
        return HardSolverError(condemnation)
    if bool(getattr(result, "ok", False)):
        return None
    command = str(getattr(result, "command", "pimpleFoam"))
    returncode = getattr(result, "returncode", None)
    if returncode == -signal.SIGFPE or (
        isinstance(result, RunResult) and solver_rank_sigfpe(result)
    ):
        return HardSolverError(
            f"OpenFOAM solver terminated with SIGFPE: {command}"
        )
    stdout = str(getattr(result, "stdout", ""))
    tail = "\n".join(stdout.splitlines()[-40:])
    detail = f"\n{tail}" if tail else ""
    return InfrastructureError(
        f"OpenFOAM transient process failed ({returncode}): {command}{detail}"
    )


def _numeric_time_names(case_dir: Path) -> list[str]:
    names: list[tuple[float, str]] = []
    for child in case_dir.iterdir() if case_dir.exists() else []:
        if not child.is_dir():
            continue
        try:
            value = float(child.name)
        except ValueError:
            continue
        names.append((value, child.name))
    return [name for _, name in sorted(names)]


def _create_transient_recovery_checkpoint(case_dir: Path) -> Path:
    """Snapshot the minimum restartable state immediately before pimpleFoam."""

    checkpoint = case_dir / URANS_RECOVERY_CHECKPOINT_DIR
    if checkpoint.exists():
        raise InfrastructureError(
            "URANS numerical recovery found a stale last-known-good checkpoint; "
            "refusing to overwrite evidence from an interrupted restoration"
        )
    latest = _latest_time_dir(case_dir)
    if latest is None:
        raise InfrastructureError(
            "URANS numerical recovery cannot checkpoint a case without a time directory"
        )
    checkpoint.mkdir(parents=True)
    baseline_times = _numeric_time_names(case_dir)
    (checkpoint / "checkpoint.json").write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "uransRecoveryVersion": URANS_RECOVERY_VERSION,
                "baselineTimes": baseline_times,
                "latestTime": latest.name,
                "createdAt": time.time(),
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    shutil.copytree(latest, checkpoint / "latest_time", symlinks=True)
    for name in ("system", "postProcessing"):
        source = case_dir / name
        if source.is_dir():
            shutil.copytree(source, checkpoint / name, symlinks=True)
    return checkpoint


def _restore_transient_recovery_checkpoint(case_dir: Path, checkpoint: Path) -> None:
    """Restore the exact last-known-good trajectory and remove failed output."""

    try:
        metadata = json.loads((checkpoint / "checkpoint.json").read_text())
        baseline_times = metadata["baselineTimes"]
        latest_name = metadata["latestTime"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise InfrastructureError(
            f"URANS numerical recovery checkpoint is unreadable: {exc}"
        ) from exc
    if (
        not isinstance(baseline_times, list)
        or not all(isinstance(name, str) for name in baseline_times)
        or not isinstance(latest_name, str)
    ):
        raise InfrastructureError("URANS numerical recovery checkpoint metadata is invalid")
    baseline = set(baseline_times)
    for name in _numeric_time_names(case_dir):
        path = case_dir / name
        if name not in baseline or name == latest_name:
            shutil.rmtree(path)
    latest_snapshot = checkpoint / "latest_time"
    if not latest_snapshot.is_dir():
        raise InfrastructureError(
            "URANS numerical recovery checkpoint is missing its latest-time fields"
        )
    shutil.copytree(latest_snapshot, case_dir / latest_name, symlinks=True)
    for name in ("system", "postProcessing"):
        destination = case_dir / name
        if destination.exists():
            shutil.rmtree(destination)
        source = checkpoint / name
        if source.is_dir():
            shutil.copytree(source, destination, symlinks=True)
    for processor in case_dir.glob("processor*"):
        if processor.is_dir():
            shutil.rmtree(processor)
    clear_divergence_condemnation(case_dir)
    clear_march_markers(case_dir)


def _remove_transient_recovery_checkpoint(checkpoint: Path) -> None:
    try:
        shutil.rmtree(checkpoint)
    except FileNotFoundError:
        pass


def _next_transient_recovery_event(case_dir: Path) -> Path:
    root = case_dir / URANS_NUMERICAL_RECOVERY_DIR / f"v{URANS_RECOVERY_VERSION}"
    root.mkdir(parents=True, exist_ok=True)
    existing = []
    for child in root.iterdir():
        match = re.fullmatch(r"event_(\d+)", child.name)
        if child.is_dir() and match:
            existing.append(int(match.group(1)))
    event = root / f"event_{(max(existing, default=0) + 1):03d}"
    event.mkdir()
    return event


def _preserve_transient_failure_evidence(
    case_dir: Path,
    event_dir: Path,
    *,
    pass_number: int,
    classification: str,
    result: RunResult | object,
    failure: OpenFOAMError,
    start_time: float,
    target_end_time: float,
) -> None:
    """Copy immutable failed-pass evidence before restoring the checkpoint."""

    pass_dir = event_dir / f"pass_{pass_number}_{classification}"
    pass_dir.mkdir()
    stdout = str(getattr(result, "stdout", ""))
    (pass_dir / "log.pimpleFoam").write_text(stdout, encoding="utf-8")
    (pass_dir / "failure.json").write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "uransRecoveryVersion": URANS_RECOVERY_VERSION,
                "pass": pass_number,
                "classification": classification,
                "failureType": type(failure).__name__,
                "failure": str(failure),
                "command": str(getattr(result, "command", "pimpleFoam")),
                "returnCode": getattr(result, "returncode", None),
                "timedOut": bool(getattr(result, "timed_out", False)),
                "startTime": start_time,
                "targetEndTime": target_end_time,
                "lastWrittenTime": _latest_time(case_dir),
                "capturedAt": time.time(),
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    for name in ("system", "postProcessing"):
        source = case_dir / name
        if source.is_dir():
            shutil.copytree(source, pass_dir / name, symlinks=True)
    latest = _latest_time_dir(case_dir)
    if latest is not None:
        shutil.copytree(latest, pass_dir / "last_time" / latest.name, symlinks=True)
    # Checkpoint restoration removes every failed root time and processor
    # tree. Retain the intermediate fields and rank-local force histories too,
    # including collated layouts, before allowing that restoration.
    for name in _numeric_time_names(case_dir):
        if latest is None or name != latest.name:
            shutil.copytree(case_dir / name, pass_dir / "time" / name, symlinks=True)
    for processor in case_dir.glob("processor*"):
        if processor.is_dir():
            shutil.copytree(processor, pass_dir / processor.name, symlinks=True)
    marker = case_dir / DIVERGENCE_MARKER_FILENAME
    if marker.is_file():
        shutil.copy2(marker, pass_dir / marker.name)


def _record_outcome_failure(outcome: CaseOutcome, exc: BaseException) -> None:
    """Persist error text and structured provenance on a case outcome."""
    if isinstance(exc, MaterialDomainError):
        disposition = FailureDisposition.material_domain
    elif isinstance(exc, DeterministicMeshError):
        disposition = FailureDisposition.deterministic_mesh
    elif isinstance(exc, InfrastructureError) or isinstance(exc, (TimeoutError, OSError)):
        disposition = FailureDisposition.infrastructure
    elif isinstance(exc, HardSolverError):
        disposition = FailureDisposition.hard_solver
    else:
        # Unknown application/runtime exceptions are not aerodynamic evidence.
        # They remain infrastructure until a narrower typed source proves
        # otherwise; this is intentionally fail-closed for URANS promotion.
        disposition = FailureDisposition.infrastructure
    outcome.failure_disposition = disposition
    outcome.error = f"{type(exc).__name__}: {exc}"


def _record_unexceptional_rans_rejection(outcome: CaseOutcome) -> None:
    """Classify data-backed RANS rejection that did not throw an exception."""
    # A successful URANS point may be unsteady without being rejected. Use the
    # finalized provenance: a RANS request can also finish via URANS fallback.
    # Keep the existing rejection and typed-failure handling for all other cases.
    if (
        outcome.converged
        and outcome.method_key == "openfoam.urans"
        and outcome.fidelity in ("urans_precalc", "urans_full")
        and outcome.cl is not None and math.isfinite(outcome.cl)
        and outcome.cd is not None and math.isfinite(outcome.cd) and outcome.cd > 0
    ):
        return
    if (
        outcome.failure_disposition == FailureDisposition.none
        and outcome.error is None
        and rans_outcome_rejected_for_polar(outcome)
    ):
        outcome.failure_disposition = FailureDisposition.hard_solver


# --------------------------------------------------------------------------- #
# March-rate guard markers (in-chunk hopeless-march early stop).
#
# Prod 2026-07-09 (job 571efe9f, s1223 c1 u50 @ Re 3.4M): a precalc transient
# reached t=0.0094 s of 0.4 s in the FULL 7200 s budget (~85 h projected).
# With no shedding cycle completed there is no measurable period, so the
# between-chunks budget projection guard can never engage — the run burns the
# whole wall budget blind. The heartbeat thread's march-rate watchdog
# (tasks.MarchRateWatchdog) projects the TRAILING simulated-time rate against
# the chunk target and stops provably hopeless marches early, leaving
# restartable state — graded through the same honest timeout path (continuable
# budget-stop), NOT the divergence path (whose partial window is garbage).
# --------------------------------------------------------------------------- #

#: Written by the pipeline before every pimpleFoam chunk launch: the chunk's
#: simulated-time target, its wall budget, and the launch wall-clock instant.
#: Its presence is what arms the heartbeat march-rate watchdog for a case.
MARCH_BUDGET_MARKER_FILENAME = "march_budget.json"

#: Written by the march-rate watchdog when it stops a hopeless march; read by
#: the grading path to grade the partial window as a continuable budget stop.
MARCH_STOP_MARKER_FILENAME = "march_stopped.json"

# OpenCFD 2606 sigStopAtWriteNow.cxx: the handler is one-shot and Time.C
# propagates its write-and-stop request across MPI ranks at the next iteration.
MARCH_WRITE_STOP_SIGNAL = int(signal.SIGUSR2)


def write_march_budget_marker(
    case_dir: Path, end_t: float, budget_s: float, wall_start: float,
    *, native_write_stop: bool = False,
) -> None:
    """Arm the march-rate watchdog for the chunk about to launch."""
    case_dir.mkdir(parents=True, exist_ok=True)
    path = case_dir / MARCH_BUDGET_MARKER_FILENAME
    tmp = path.with_name(f".{path.name}.tmp")
    payload = {"end_t": float(end_t), "budget_s": float(budget_s), "wall_start": float(wall_start)}
    if native_write_stop:
        payload["write_stop_signal"] = MARCH_WRITE_STOP_SIGNAL
    tmp.write_text(
        json.dumps(
            payload,
            indent=2,
        )
        + "\n"
    )
    os.replace(tmp, path)


def update_march_budget_target(case_dir: Path, end_t: float) -> bool:
    """Keep the live watchdog target aligned with a monitor-extended chunk.

    The early-stop monitor may extend ``controlDict.endTime`` after measuring a
    real period.  Preserve the armed chunk's original ``wall_start`` and
    ``budget_s`` (therefore its original wall deadline) while atomically moving
    only the simulated-time target.  Without this update the watchdog disarms
    as soon as the solver crosses the stale original target, even though
    pimpleFoam is still marching toward the longer controller-owned horizon.
    """
    marker = read_march_budget_marker(case_dir)
    if marker is None:
        return False
    write_march_budget_marker(
        case_dir,
        end_t=float(end_t),
        budget_s=marker["budget_s"],
        wall_start=marker["wall_start"],
        native_write_stop=marker.get("write_stop_signal") == MARCH_WRITE_STOP_SIGNAL,
    )
    return True


def read_march_budget_marker(case_dir: Path) -> Optional[dict]:
    """The armed chunk's {end_t, budget_s, wall_start}, or None."""
    try:
        payload = json.loads((case_dir / MARCH_BUDGET_MARKER_FILENAME).read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    out = {}
    for key in ("end_t", "budget_s", "wall_start"):
        value = payload.get(key)
        if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            return None
        out[key] = float(value)
    if payload.get("write_stop_signal") == MARCH_WRITE_STOP_SIGNAL:
        out["write_stop_signal"] = MARCH_WRITE_STOP_SIGNAL
    return out


def write_march_stop(case_dir: Path, reason: str, *, write_stop: dict | None = None) -> None:
    """Persist the march-rate watchdog's truthful early-stop for grading."""
    case_dir.mkdir(parents=True, exist_ok=True)
    payload = {"reason": reason, "stopped_at": time.time()}
    if write_stop is not None:
        payload["write_stop"] = write_stop
    path = case_dir / MARCH_STOP_MARKER_FILENAME
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(payload, indent=2) + "\n")
    os.replace(tmp, path)


def read_march_stop_record(case_dir: Path) -> dict | None:
    try:
        payload = json.loads((case_dir / MARCH_STOP_MARKER_FILENAME).read_text())
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def read_march_stop(case_dir: Path) -> Optional[str]:
    """The march-rate watchdog's early-stop reason for this case, or None."""
    payload = read_march_stop_record(case_dir)
    reason = payload.get("reason") if payload else None
    return str(reason) if reason else None


def clear_march_markers(case_dir: Path) -> None:
    """Disarm the guard and drop a stale stop verdict before a fresh chunk."""
    for name in (MARCH_BUDGET_MARKER_FILENAME, MARCH_STOP_MARKER_FILENAME):
        try:
            (case_dir / name).unlink()
        except OSError:
            pass


def _latest_time_dir(case_dir: Path):
    best, best_v = None, -1.0
    for d in case_dir.iterdir():
        if not d.is_dir():
            continue
        try:
            v = float(d.name)
        except ValueError:
            continue
        if v > best_v:
            best, best_v = d, v
    return best


def _latest_time(case_dir: Path) -> float:
    d = _latest_time_dir(case_dir)
    return float(d.name) if d is not None else 0.0


def resolve_mesh_params(
    mesh_params: MeshParams, spec: CaseSpec, fluid: FluidProperties
) -> MeshParams:
    """Fill in the first-cell height from the target y+ if not given explicitly."""
    if mesh_params.first_cell_height_chords is not None:
        return mesh_params
    height_m = physics.first_cell_height_for_yplus(
        mesh_params.target_y_plus, spec.speed, spec.chord, fluid.nu
    )
    height_chords = height_m / spec.chord
    return mesh_params.model_copy(update={"first_cell_height_chords": height_chords})


def _concavity_disclosure(prefix: str, curvature: float) -> str:
    return (
        f"{prefix} ran the resolved-wall mesh: concave geometry "
        f"(max concave curvature {curvature:.2f}/c) folds the wall-function layer"
    )


def _user_defined_mesh_disclosure(fidelity: UransFidelity) -> str:
    if fidelity == UransFidelity.precalc:
        return "precalc URANS tier runs a user-defined precalc mesh"
    return "full URANS tier runs a user-defined mesh"


def _full_wall_function_mesh_disclosure() -> str:
    return "full URANS tier uses a wall-function mesh (y+~40) derived from the RANS mesh profile"


def _airfoil_max_concave_curvature(airfoil) -> float:
    contour = getattr(airfoil, "contour", None)
    if contour is None:
        return 0.0
    try:
        return max_concave_curvature(contour)
    except Exception as exc:  # noqa: BLE001 - geometry guard must never block meshing
        logger.warning("failed to measure airfoil concavity for mesh guard: %s", exc)
        return 0.0


def effective_mesh_params_for_airfoil(
    mesh: MeshParams,
    solver: SolverParams,
    airfoil,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
) -> tuple[MeshParams, list[str]]:
    """Effective mesh params plus any disclosure warnings with geometry available."""
    if not solver.force_transient:
        return mesh, []

    if solver.urans_fidelity == UransFidelity.precalc and urans_precalc_mesh is not None:
        return urans_precalc_mesh, [_user_defined_mesh_disclosure(UransFidelity.precalc)]
    if solver.urans_fidelity == UransFidelity.full and urans_mesh is not None:
        return urans_mesh, [_user_defined_mesh_disclosure(UransFidelity.full)]

    derived = effective_mesh_params(mesh, solver)
    if abs(derived.target_y_plus - TRANSIENT_WALL_YPLUS) > 1e-9:
        return derived, []
    curvature = _airfoil_max_concave_curvature(airfoil)
    if curvature <= PRECALC_WALLFN_MAX_CONCAVE_CURVATURE:
        if solver.urans_fidelity == UransFidelity.full:
            return derived, [_full_wall_function_mesh_disclosure()]
        return derived, []
    if solver.urans_fidelity == UransFidelity.precalc:
        guarded = derive_precalc_resolved_wall_mesh_params(mesh)
        prefix = "precalc"
    else:
        guarded = mesh
        prefix = "full URANS tier"
    warning = _concavity_disclosure(prefix, curvature)
    logger.warning(
        "%s mesh uses resolved-wall spacing for concave airfoil %s: "
        "max concave curvature %.2f/c > %.2f/c",
        prefix,
        getattr(airfoil, "name", "<unknown>"),
        curvature,
        PRECALC_WALLFN_MAX_CONCAVE_CURVATURE,
    )
    return guarded, [warning]


def _standalone_transient_mesh_params(
    resolved: MeshParams,
    airfoil,
    spec: CaseSpec,
    fluid: FluidProperties,
    solver_params: SolverParams,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
) -> tuple[MeshParams, list[str]]:
    if solver_params.urans_fidelity == UransFidelity.precalc and urans_precalc_mesh is not None:
        return (
            resolve_mesh_params(urans_precalc_mesh, spec, fluid),
            [_user_defined_mesh_disclosure(UransFidelity.precalc)],
        )
    if solver_params.urans_fidelity == UransFidelity.full and urans_mesh is not None:
        return (
            resolve_mesh_params(urans_mesh, spec, fluid),
            [_user_defined_mesh_disclosure(UransFidelity.full)],
        )
    if solver_params.force_transient:
        return resolved, []

    curvature = _airfoil_max_concave_curvature(airfoil)
    if curvature > PRECALC_WALLFN_MAX_CONCAVE_CURVATURE:
        warning = _concavity_disclosure("transient", curvature)
        logger.warning(
            "standalone transient mesh uses resolved-wall spacing for concave airfoil %s: "
            "max concave curvature %.2f/c > %.2f/c",
            getattr(airfoil, "name", "<unknown>"),
            curvature,
            PRECALC_WALLFN_MAX_CONCAVE_CURVATURE,
        )
        return resolved, [warning]
    h = physics.first_cell_height_for_yplus(TRANSIENT_WALL_YPLUS, spec.speed, spec.chord, fluid.nu)
    return (
        resolved.model_copy(
            update={
                "first_cell_height_chords": h / spec.chord,
                "n_surface": min(resolved.n_surface, 90),
                "n_radial": min(resolved.n_radial, 56),
                "n_wake": min(resolved.n_wake, 50),
                "farfield_radius_chords": min(resolved.farfield_radius_chords, 12.0),
                "wake_length_chords": min(resolved.wake_length_chords, 10.0),
            }
        ),
        [],
    )


@dataclass(frozen=True)
class MeshQaResult:
    max_non_ortho_deg: Optional[float] = None
    failed_checks: int = 0
    negative_volume: bool = False
    #: Every failed check is benign wall-layer anisotropy (checkMesh's
    #: "***High aspect ratio cells found" heuristic). High-AR cells are the
    #: NORMAL shape of a boundary-layer mesh at high Re (prod false positive
    #: 2026-07-11: sd8020 c1.0 u100, AR 4871, non-ortho only 72.4 deg — the
    #: transient p/pFinal smoother was hardened for exactly this anisotropy),
    #: so an aspect-ratio-ONLY failure is a disclosure, not a fatal verdict.
    aspect_ratio_only_failure: bool = False
    max_aspect_ratio: Optional[float] = None
    high_aspect_cells: Optional[int] = None


_CHECKMESH_NON_ORTHO_RE = re.compile(
    r"Mesh\s+non-orthogonality\s+Max:\s*([0-9.+\-eE]+)", re.IGNORECASE
)
_CHECKMESH_FAILED_RE = re.compile(r"Failed\s+([1-9]\d*)\s+mesh\s+checks?", re.IGNORECASE)
# checkMesh marks each FAILED check with a leading "***" line; single-star
# lines are advisories that did not fail the check.
_CHECKMESH_FAILLINE_RE = re.compile(r"^\s*\*\*\*(.+)$", re.MULTILINE)
_CHECKMESH_ASPECT_RE = re.compile(
    r"High aspect ratio cells found,\s*Max aspect ratio:\s*([0-9.+\-eE]+),\s*number of cells\s+(\d+)",
    re.IGNORECASE,
)


def _parse_check_mesh_output(output: str) -> MeshQaResult:
    max_non_ortho: Optional[float] = None
    match = _CHECKMESH_NON_ORTHO_RE.search(output)
    if match:
        try:
            max_non_ortho = float(match.group(1))
        except ValueError:
            max_non_ortho = None
    failed_checks = 0
    failed = _CHECKMESH_FAILED_RE.search(output)
    if failed:
        try:
            failed_checks = int(failed.group(1))
        except ValueError:
            failed_checks = 0
    lower = output.lower()
    negative_volume = "negative volume" in lower or "negative cell volume" in lower
    fail_lines = _CHECKMESH_FAILLINE_RE.findall(output)
    aspect_lines = [line for line in fail_lines if "high aspect ratio" in line.lower()]
    aspect_only = bool(failed_checks) and bool(fail_lines) and len(aspect_lines) == len(fail_lines)
    max_aspect: Optional[float] = None
    high_cells: Optional[int] = None
    aspect_match = _CHECKMESH_ASPECT_RE.search(output)
    if aspect_match:
        try:
            max_aspect = float(aspect_match.group(1))
            high_cells = int(aspect_match.group(2))
        except ValueError:
            max_aspect = None
            high_cells = None
    return MeshQaResult(
        max_non_ortho_deg=max_non_ortho,
        failed_checks=failed_checks,
        negative_volume=negative_volume,
        aspect_ratio_only_failure=aspect_only,
        max_aspect_ratio=max_aspect,
        high_aspect_cells=high_cells,
    )


def _run_transient_mesh_qa_gate(
    case_dir: Path, runner: Runner, quality_warnings: Optional[list[str]] = None
) -> Optional[MeshQaResult]:
    try:
        result = runner.application(case_dir, "checkMesh -time 0", timeout=MESH_CHECK_TIMEOUT_S)
    except InfrastructureError:
        raise
    except Exception as exc:  # noqa: BLE001 - launcher/runtime plumbing
        raise InfrastructureError(f"checkMesh could not be launched: {exc}") from exc
    output = getattr(result, "stdout", "") or ""
    try:
        (case_dir / "log.checkMesh").write_text(output)
    except OSError as exc:
        raise InfrastructureError(
            f"checkMesh output could not be preserved as evidence: {exc}"
        ) from exc
    qa = _parse_check_mesh_output(output)
    returncode = int(getattr(result, "returncode", 0) or 0)
    process_ok = bool(getattr(result, "ok", returncode == 0)) and returncode == 0

    # A timeout/process kill proves only that the QA probe was unavailable.
    # Its partial stdout may contain an earlier, apparently healthy summary;
    # that text must never outrank the structured process result.
    if bool(getattr(result, "timed_out", False)) or returncode == 124:
        raise InfrastructureError(
            f"checkMesh timed out before producing a trustworthy verdict (return code {returncode})"
        )
    if returncode in {125, 126, 127, 137, 143, -9, -15}:
        raise InfrastructureError(
            "checkMesh was unavailable or terminated by the execution environment "
            f"(return code {returncode})"
        )
    if returncode != 0 and re.search(
        r"(?:out of memory|oom[-_ ]kill|killed process|cannot allocate memory)",
        output,
        re.IGNORECASE,
    ):
        raise InfrastructureError(
            "checkMesh stopped because the execution environment reported an "
            f"out-of-memory/process-kill condition (return code {returncode})"
        )

    aspect_ratio_only_waiver = (
        qa.failed_checks > 0
        and qa.aspect_ratio_only_failure
        and qa.max_aspect_ratio is not None
        and qa.high_aspect_cells is not None
        and (process_ok or returncode == 1)
    )
    reasons: list[str] = []
    if qa.max_non_ortho_deg is not None and qa.max_non_ortho_deg > MESH_MAX_NON_ORTHO_DEG:
        reasons.append(
            f"checkMesh max non-orthogonality exceeds {MESH_MAX_NON_ORTHO_DEG:.1f} deg"
        )
    if qa.failed_checks > 0 and not aspect_ratio_only_waiver:
        reasons.append(f"checkMesh reported Failed {qa.failed_checks} mesh checks")
    if qa.negative_volume:
        reasons.append("checkMesh reported negative-volume cells")
    if reasons:
        if qa.max_non_ortho_deg is not None:
            prefix = (
                "mesh degenerate at this fidelity tier "
                f"(max non-orthogonality {qa.max_non_ortho_deg:.1f} deg): "
            )
        else:
            prefix = "mesh degenerate at this fidelity tier: "
        raise DeterministicMeshError(prefix + "; ".join(reasons) + "; see log.checkMesh")

    # The sole intentional non-zero exception is the fully parsed production
    # aspect-ratio-only wall-layer heuristic. Every other non-zero result is an
    # unavailable probe, even when its partial text happens to include a benign
    # max-nonorthogonality line. It therefore cannot write a verified marker,
    # publish a cache entry, or advance the deterministic recovery ladder.
    if not process_ok and not aspect_ratio_only_waiver:
        if returncode:
            detail = f"checkMesh exited {returncode} without a deterministic mesh verdict"
        else:
            detail = "checkMesh reported an unsuccessful process status without a deterministic mesh verdict"
        raise InfrastructureError(detail)
    if qa.max_non_ortho_deg is None:
        logger.warning("checkMesh output for %s had no non-orthogonality summary; mesh QA gate skipped", case_dir)
        return None
    if aspect_ratio_only_waiver:
        ar = f"{qa.max_aspect_ratio:.0f}" if qa.max_aspect_ratio is not None else "unknown"
        cells = qa.high_aspect_cells if qa.high_aspect_cells is not None else "some"
        warning = (
            f"mesh quality warning: {cells} high-aspect-ratio wall cells (max aspect ratio {ar}) — "
            "checkMesh aspect-ratio heuristic waived: this is the normal anisotropy of a "
            "wall-function boundary layer at high Re, and the transient pressure solver is "
            "configured for it"
        )
        logger.warning("%s: %s", case_dir, warning)
        if quality_warnings is not None:
            quality_warnings.append(warning)
    if qa.max_non_ortho_deg > MESH_WARN_NON_ORTHO_DEG:
        warning = (
            f"mesh quality warning: max non-orthogonality {qa.max_non_ortho_deg:.1f} deg "
            f"at this fidelity tier (limit {MESH_MAX_NON_ORTHO_DEG:.1f} deg)"
        )
        logger.warning("%s: %s", case_dir, warning)
        if quality_warnings is not None:
            quality_warnings.append(warning)
    return qa


TRANSIENT_WALL_YPLUS = 40.0  # wall-function y+ for transient mesh; mirrors models.URANS_PRECALC_WALL_YPLUS
MESH_MAX_NON_ORTHO_DEG = 85.0
MESH_WARN_NON_ORTHO_DEG = 75.0
MESH_CHECK_TIMEOUT_S = 300
# Quality-driven geometry recovery remains below the wall-function layer size
# that produced a real low-speed 20-32C skewness failure (0.01575c) and passed
# the same real checkMesh replay at 0.006c. This is a maximum, not a replacement
# y+ target: thinner requested/resolved layers are never enlarged.
MESH_RECOVERY_MAX_FIRST_CELL_HEIGHT_CHORDS = 0.006
MESH_RECOVERY_FINE_FIRST_CELL_HEIGHT_CHORDS = 0.003
MESH_RECOVERY_PUBLIC_MESHER = "blockmesh-cgrid"
MESH_RECOVERY_MESHER_CANDIDATES = (
    "blockmesh-cgrid-segmented-normal-20",
    "blockmesh-cgrid-segmented-normal-24",
    "blockmesh-cgrid-segmented-normal-29",
    "blockmesh-cgrid-segmented-normal-32",
    "blockmesh-cgrid-segmented-te-normal-20",
    "blockmesh-cgrid-segmented-te-normal-24",
    "blockmesh-cgrid-segmented-camber-c150-a200-s5",
    "blockmesh-cgrid-segmented-camber-c300-a200-s10",
    "blockmesh-cgrid-segmented-camber-c150-a195-s12",
    "blockmesh-cgrid-segmented-camber-c300-a195-s26",
    "cartesian2d-external-boundary-layer",
)
MESH_RECOVERY_FINE_WALL_MESHERS = frozenset(
    {
        "blockmesh-cgrid-segmented-camber-c300-a195-s26",
        "cartesian2d-external-boundary-layer",
    }
)
SHARED_MESH_QA_MARKER = "mesh-qa-verified.json"
SHARED_MESH_EVIDENCE_DIR = "mesh-evidence"
SHARED_MESH_EVIDENCE_MANIFEST = "manifest.json"
SHARED_MESH_EVIDENCE_CHECKSUM = "manifest.sha256"
SHARED_MESH_EVIDENCE_SCHEMA_VERSION = 1
MESH_ATTEMPT_LOG_TAIL_LINES = 80
MESH_ATTEMPT_TEXT_MAX_CHARS = 16_384
TRANSIENT_INIT_ITERS = 600  # short steady init before the transient
TRANSIENT_INITIAL_STROUHAL = 0.5
# Prod s1223 jobs 7ff36caf/0cba5e9b on the y+40 precalc mesh showed the fresh
# startup dt ramp growing 1.2x/step toward the new Courant-4 ceiling before the
# separated flow was developed, then blowing up. Keep only the FIRST fresh chunk
# at roughly Co <= 1 (dt <= 2x the Strouhal period/5000 guess); resumed,
# extension, and refined chunks use their measured-period cadence/caps.
STARTUP_MAX_DELTA_T_FACTOR = 2.0
#: Extra span-retention (cycles) the extension loop targets past the whole-
#: cycle requirement: the quality gate counts INTEGER cycles, so breaking at a
#: fractional span-retention of exactly `target` leaves the gate one whole
#: cycle short (prod naca-4412 −15° u=100: span ~2.8 graded as 2.00 < 3.00).
RETENTION_SAFETY_CYCLES = 0.6
URANS_REFINED_CADENCE_STROUHAL = 0.75
URANS_MIN_RETAINED_CYCLES = 7.0
#: Early-stop retention target. The two-period comparator only DETECTS a
#: repeatable limit cycle; once detected the run keeps integrating until this
#: many periods of certified-stable data exist (measured from the start of the
#: first stable window), so early-stopped points retain at least the node
#: acceptance gate (packages/core/src/polar-fit.ts FRAME_TRACK_MIN_PERIODS = 5,
#: pinned cross-runtime). Stopping at 2 stable periods shipped startup-biased
#: means and points the classifier then deterministically rejected.
URANS_STABLE_RETAINED_CYCLES = 5.0
#: Extra periods integrated past the retention target before the early stop
#: fires, so the downstream re-measured period (autocorrelation on the retained
#: tail) can never floor the whole-period count below the retention target.
URANS_STABLE_STOP_MARGIN_CYCLES = 0.5
URANS_MIN_FRAMES_PER_CYCLE = 20.0
# Execution-only optimization: do not charge quick cases for a cold prefix parse.
URANS_FORCE_HISTORY_REUSE_MIN_ACTIVE_SECONDS = 3600.0


def _canonical_json_digest(payload: object) -> str:
    """SHA-256 for a compact, key-sorted JSON value.

    Mesh identity deliberately uses the logical OpenFOAM files only.  It must
    not depend on filesystem mtimes, cache hit state, the job directory, or
    quality/evidence sidecars whose contents can legitimately differ while
    the mesh itself is identical.
    """

    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _logical_mesh_file_record(path: Path) -> tuple[str, int]:
    """Return ``(sha256, byte_size)`` over a mesh file's logical bytes.

    OpenFOAM may gzip individual ``polyMesh`` members.  Compression headers
    embed non-physical details such as timestamps, so a ``.gz`` member is
    represented by the decompressed bytes under the equivalent suffix-free
    path.  Reading to EOF also validates the gzip trailer before an identity
    can be emitted.
    """

    digest = hashlib.sha256()
    byte_size = 0
    try:
        # Keep the two call forms explicit: ``Path.open`` is an instance
        # method, while ``gzip.open`` takes the path as its first argument.
        source_context = (
            gzip.open(path, "rb")
            if path.suffix.lower() == ".gz"
            else path.open("rb")
        )
        with source_context as source:
            while True:
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                byte_size += len(chunk)
    except (OSError, EOFError, gzip.BadGzipFile) as exc:
        raise InfrastructureError(
            f"cannot read logical mesh member {path}: {exc}"
        ) from exc
    return digest.hexdigest(), byte_size


def resolved_mesh_identity(
    mesh_dir: Path,
    resolved: MeshParams,
    actual_mesher: Mesher,
    chord: float,
) -> dict[str, object]:
    """Fingerprint the exact shared ``polyMesh`` and its resolved recipe.

    ``contentSha256`` is a digest of a canonical file manifest built from all
    regular members below ``constant/polyMesh``.  ``recipeSha256`` separately
    identifies the resolved, physical mesh recipe that was requested and the
    implementation that generated it.  This makes a batch-independent mesh
    compatibility key available without claiming that matching Reynolds or a
    display label implies matching wall spacing.
    """

    mesh_dir = Path(mesh_dir)
    poly_mesh = mesh_dir / "constant" / "polyMesh"
    if not poly_mesh.is_dir():
        raise InfrastructureError(
            f"resolved mesh identity requires constant/polyMesh: {poly_mesh}"
        )

    records: list[dict[str, object]] = []
    seen_paths: set[str] = set()
    for member in sorted(poly_mesh.rglob("*"), key=lambda item: item.as_posix()):
        # The prepared shared mesh must be material bytes, not an alias to a
        # mutable case tree.  Point cases may symlink the whole polyMesh, but
        # this function is called only for the prepared source mesh.
        if member.is_symlink():
            raise InfrastructureError(
                f"resolved mesh identity refuses symlinked member {member}"
            )
        if not member.is_file():
            continue
        relative = member.relative_to(poly_mesh).as_posix()
        logical_relative = relative[:-3] if relative.lower().endswith(".gz") else relative
        if not logical_relative or logical_relative in seen_paths:
            raise InfrastructureError(
                "resolved mesh identity has ambiguous logical member path "
                f"{logical_relative!r} in {poly_mesh}"
            )
        seen_paths.add(logical_relative)
        sha256, byte_size = _logical_mesh_file_record(member)
        records.append(
            {
                "path": logical_relative,
                "logicalByteSize": byte_size,
                "sha256": sha256,
            }
        )
    if not records:
        raise InfrastructureError(
            f"resolved mesh identity found no regular polyMesh members in {poly_mesh}"
        )

    content_sha256 = _canonical_json_digest(
        {
            "schemaVersion": MESH_IDENTITY_VERSION,
            "files": records,
        }
    )
    recipe_sha256 = _canonical_json_digest(
        {
            "schemaVersion": MESH_IDENTITY_VERSION,
            "chordM": float(chord),
            "params": resolved.model_dump(mode="json"),
            "mesher": {
                "name": actual_mesher.name,
                "cacheVersion": actual_mesher.cache_version,
            },
        }
    )
    return {
        "schemaVersion": MESH_IDENTITY_VERSION,
        "contentSha256": content_sha256,
        "recipeSha256": recipe_sha256,
        "fileCount": len(records),
        "logicalByteSize": sum(int(record["logicalByteSize"]) for record in records),
    }
#: Field-write cadence for URANS frame/media evidence. This is deliberately
#: denser than ``URANS_MIN_FRAMES_PER_CYCLE``: the latter is the cross-runtime
#: quality gate, while this controls how many real states the player can export.
URANS_FRAME_WRITE_PER_CYCLE = 30.0
URANS_ANIMATION_FRAMES = 141
URANS_MAX_ANIMATION_FRAMES = 220
URANS_EARLY_STOP_MARKER = "urans_early_stop.json"
URANS_IMPULSE_RECOVERY_MARKER = "urans_impulse_recovery.json"
# Scheduling state only: one costed observation opportunity per trajectory.
URANS_FULL_OBSERVATION_MARKER = "urans_full_observation.json"
# A discontinuity-free tail is mandatory evidence, but an isolated numerical
# impulse is recoverable in-place.  The live OpenCFD 2606 canary that exposed
# this path cleared only after pressure/transport solves were tightened and the
# PIMPLE correction loop was deepened; changing the timestep alone did not
# help.  Keep these values explicit so the recovery is reproducible from the
# archived fvSolution and monotonic engine capability version.
URANS_IMPULSE_PRESSURE_TOLERANCE = 1e-8
URANS_IMPULSE_PRESSURE_REL_TOL = 0.01
URANS_IMPULSE_TRANSPORT_TOLERANCE = 1e-9
URANS_IMPULSE_TRANSPORT_REL_TOL = 0.01
URANS_IMPULSE_OUTER_CORRECTORS = 4
URANS_IMPULSE_CORRECTORS = 3
#: A flat URANS signal is not enough evidence of physically steady flow until
#: the retained force history spans the slow edge of the plausible shedding
#: band.  Two periods are the minimum needed to distinguish a weak, slowly
#: emerging wake from a genuinely flat signal; the extra tenth period keeps
#: the evidence floor clear of an exact two-cycle edge verdict.
# Compatibility name retained for runbook/tests that report this policy.  The
# authoritative computation itself now lives beside the shared unsteady
# reducer, so archive and live proof horizons cannot drift.
URANS_NO_SHEDDING_MIN_SLOW_PERIODS = 2.1
#: The acquisition controller overshoots the evidence floor by another tenth
#: of a slow period so
#: discrete coefficient sampling and startup-discard rounding cannot leave a
#: physically sufficient run a few samples short of acceptance.
URANS_PERIOD_ACQUISITION_SLOW_PERIODS = 2.2
#: Internal quality-reason marker for an amplitude-flat trace whose retained
#: observation has not yet crossed the physical slow-shedding horizon. The
#: established-oscillation grader must leave this state to the period-
#: acquisition controller; a spurious FFT line may not bypass the horizon.
URANS_APPARENT_FLAT_OBSERVATION_MARKER = "an apparently flat signal spans"
#: Frame-export window pinned by the contract: last min(3, K) whole periods.
URANS_FRAME_SPAN_PERIODS = 3
#: A non-marker trailing certificate is intentionally short.  If its cycle
#: means still move monotonically by more than this fraction of the honest Cl
#: scale, the apparent flatness is too large to dismiss as coefficient-file
#: precision: the longer retained trajectory must adjudicate persistent
#: relaxation versus bounded slow modulation.  This is an evidence-selection
#: trigger, not a looser acceptance tolerance; all existing period, amplitude,
#: density, and established-oscillation gates still apply.
PRECALC_SHORT_TAIL_CONTEXT_FRACTION = 1e-3
#: Fraction of the per-attempt solver timeout the projected refined URANS pass
#: may consume; beyond this the refinement is skipped (it would deterministically
#: time out and burn hours of CPU) and the base window is graded honestly.
URANS_REFINE_BUDGET_FRACTION = 0.8
#: Fallback media wall-budget fraction of solver_timeout when the caller does
#: not pass an explicit budget (jobs.py passes Settings.media_budget_seconds()
#: — same default). Mirrors Settings.media_budget_fraction.
MEDIA_BUDGET_FRACTION_DEFAULT = 0.5


def _early_stop_retained_cycles(solver_params: Optional[SolverParams]) -> float:
    """Tier-owned accepted-cycle target used to grade an early stop.

    Precalc is deliberately the fast preliminary tier, so its established
    oscillation needs the tier-owned three whole periods.  Full fidelity keeps
    the existing five-period acceptance floor even though its ordinary
    non-early-stopped horizon is seven periods.
    """
    if (
        solver_params is not None
        and solver_params.urans_fidelity == UransFidelity.precalc
    ):
        return float(apply_urans_fidelity(solver_params).urans_min_periods)
    return URANS_STABLE_RETAINED_CYCLES


def _early_stop_certification_cycles(
    solver_params: Optional[SolverParams],
) -> float:
    """Total stable span required before the live monitor may stop.

    The accepted tier target still owns the force-history retention bar.  The
    live certification span additionally includes the existing stop margin
    *after* satisfying the period estimator's two-independent-halves floor.
    The live phase comparator and final autocorrelation grader estimate cadence
    independently, so stopping at the exact four-period floor can become fewer
    than four re-measured periods after even a small estimator difference.
    This is 4.5 periods for precalc and leaves full fidelity's existing
    5.5-period span unchanged.
    """
    return (
        max(
            _early_stop_retained_cycles(solver_params),
            2.0 * PERIOD_ESTIMATE_MIN_CYCLES,
        )
        + URANS_STABLE_STOP_MARGIN_CYCLES
    )


def _fresh_transient_cycles(solver_params: SolverParams) -> float:
    """Guessed-period horizon for the first fresh transient chunk.

    A precalc run should reach its three retained periods plus the existing
    whole-cycle margin, then let measured-period continuation take over.  Full
    fidelity intentionally preserves the configured ``transient_cycles``
    horizon.
    """
    if solver_params.urans_fidelity != UransFidelity.precalc:
        return float(solver_params.transient_cycles)
    target = float(apply_urans_fidelity(solver_params).urans_min_periods)
    retained_fraction = max(
        1e-6,
        1.0 - min(max(solver_params.transient_discard_fraction, 0.0), 0.95),
    )
    return (target + RETENTION_SAFETY_CYCLES) / retained_fraction


def _no_shedding_min_observation_s(speed: float, chord: float) -> float:
    """Retained time needed before URANS may certify a flat wake.

    The slow side of the physical shedding band is chord based (matching
    :func:`shedding_period_band`), so this horizon covers 2.1 complete cycles
    at ``St=SHEDDING_STROUHAL_BAND[0]``.  Callers validate positive case speed
    and chord before solving; an invalid value returns infinity so this safety
    gate fails closed if it is ever called outside that boundary.
    """
    return no_shedding_min_observation_s(speed, chord)


def _no_shedding_observation_certificate(
    history: Optional[ForceHistory],
    quality: "UransQuality",
    spec: CaseSpec,
    *,
    raw_coefficient_paths: list[Path] | None = None,
) -> tuple[Optional[NoSheddingCertificate], str | None]:
    """Build the current-engine proof for a physically steady URANS wake.

    A no-shedding boolean is a solver-internal conclusion, not publishable
    evidence on its own.  This adapter makes the exact retained observation
    auditable on the wire: it requires finite, strictly ordered force samples,
    a real slow-wake physical duration, and coefficient statistics that still
    meet the stamped amplitude floor.  It intentionally never manufactures a
    certificate from a summary, a final time marker, or a missing history.
    """
    if not quality.ok or not quality.no_shedding:
        return None, "URANS did not produce an accepted no-shedding quality verdict"
    if history is None:
        return None, "URANS no-shedding verdict has no retained force history"

    channels = (history.t, history.cl, history.cd, history.cm)
    transport_count = len(history.t)
    if (
        transport_count < NO_SHEDDING_MIN_SAMPLE_COUNT
        or any(len(channel) != transport_count for channel in channels)
    ):
        return None, "URANS no-shedding force-history channels are incomplete"
    try:
        numbers = [float(value) for channel in channels for value in channel]
        source_count = int(history.samples)
    except (TypeError, ValueError, OverflowError):
        return None, "URANS no-shedding force-history values are malformed"
    if source_count < NO_SHEDDING_MIN_SAMPLE_COUNT:
        return None, "URANS no-shedding source history has too few raw samples"
    if source_count < transport_count:
        return None, "URANS no-shedding source sample count is below transported history"
    if not all(math.isfinite(value) for value in numbers):
        return None, "URANS no-shedding force history contains non-finite values"
    if any(
        float(history.t[index + 1]) <= float(history.t[index])
        for index in range(transport_count - 1)
    ):
        return None, "URANS no-shedding force-history times are not strictly increasing"

    def _finite_time(candidate: object) -> float | None:
        try:
            value = float(candidate)
        except (TypeError, ValueError, OverflowError):
            return None
        return value if math.isfinite(value) else None

    # ``evaluate_urans_quality`` owns these endpoints for a real current run.
    # The history endpoints are a strict compatible fallback for direct engine
    # tests and archival fixtures which reconstruct the same raw observation.
    start = _finite_time(quality.retained_start_time)
    end = _finite_time(quality.retained_end_time)
    if start is None:
        start = _finite_time(history.window_start)
    if end is None:
        end = _finite_time(history.window_end)
    if start is None:
        start = float(history.t[0])
    if end is None:
        end = float(history.t[-1])
    if end <= start:
        return None, "URANS no-shedding observation window is invalid"

    first_time = float(history.t[0])
    last_time = float(history.t[-1])
    endpoint_tolerance = 1e-9 * max(1.0, abs(start), abs(end), abs(first_time), abs(last_time))
    if abs(first_time - start) > endpoint_tolerance or abs(last_time - end) > endpoint_tolerance:
        return None, "URANS no-shedding observation window does not match retained force samples"

    required = _no_shedding_min_observation_s(spec.speed, spec.chord)
    observed = end - start
    if not math.isfinite(required) or required <= 0:
        return None, "URANS no-shedding physical observation horizon is invalid"
    if observed + endpoint_tolerance < required:
        return None, (
            "URANS no-shedding observation is below the physical slow-wake horizon "
            f"({observed:.6g}s < {required:.6g}s)"
        )

    if raw_coefficient_paths:
        # A permissive coefficient reader intentionally drops non-finite rows
        # for visualization.  A certification path must recover those raw
        # timestamps before deciding which terminal physical window it owns;
        # otherwise a NaN written after the last valid row could make the
        # earlier trajectory look like a complete clean observation.
        try:
            raw_times, _raw_cl, _raw_cd, _raw_cm = coefficient_series(
                raw_coefficient_paths
            )
            invalid_times = coefficient_invalid_value_times(raw_coefficient_paths)
        except Exception as exc:  # noqa: BLE001 - proof must fail closed
            return None, f"URANS no-shedding raw coefficient evidence is unreadable: {exc}"
        if raw_times.size == 0:
            return None, "URANS no-shedding raw coefficient evidence has no finite samples"
        invalid_latest = (
            max(float(timestamp) for timestamp in invalid_times)
            if invalid_times.size
            else float("-inf")
        )
        raw_latest = max(float(raw_times[-1]), invalid_latest)
        expected_start = raw_latest - required
        raw_tolerance = 1e-9 * max(
            1.0,
            abs(raw_latest),
            abs(expected_start),
            abs(start),
            abs(end),
        )
        if abs(end - raw_latest) > raw_tolerance:
            return None, (
                "URANS no-shedding retained history does not reach the latest raw "
                "coefficient timestamp"
            )
        if abs(start - expected_start) > raw_tolerance:
            return None, (
                "URANS no-shedding retained history is not the exact terminal "
                "physical observation horizon"
            )
        if any(
            expected_start - raw_tolerance
            <= float(timestamp)
            <= raw_latest + raw_tolerance
            for timestamp in invalid_times
        ):
            return None, (
                "URANS no-shedding terminal physical observation contains a "
                "non-finite coefficient sample"
            )
        source_count = int(
            sum(
                expected_start - raw_tolerance
                <= float(timestamp)
                <= raw_latest + raw_tolerance
                for timestamp in raw_times
            )
        )
        if source_count < NO_SHEDDING_MIN_SAMPLE_COUNT:
            return None, "URANS no-shedding terminal history has too few raw samples"
        if source_count < transport_count:
            return None, "URANS no-shedding raw sample count is below transported history"

    try:
        transport_statistics = force_history_transport_statistics(history)
        certificate = NoSheddingCertificate(
            reducer_version="no-shedding-v1",
            certified=True,
            required_observation_s=required,
            observation_start_time=start,
            observation_end_time=end,
            observed_observation_s=observed,
            source_sample_count=source_count,
            transport_sample_count=transport_count,
            relative_tolerance=NO_SHEDDING_REL_TOL,
            absolute_floor=NO_SHEDDING_ABS_FLOOR,
            cl_mean=float(history.cl_mean),
            cd_mean=float(history.cd_mean),
            cm_mean=float(history.cm_mean),
            cl_rms=float(history.cl_rms),
            cd_rms=float(history.cd_rms),
            cm_rms=float(history.cm_rms),
            transport_cl_mean=transport_statistics.cl_mean,
            transport_cd_mean=transport_statistics.cd_mean,
            transport_cm_mean=transport_statistics.cm_mean,
            transport_cl_rms=transport_statistics.cl_rms,
            transport_cd_rms=transport_statistics.cd_rms,
            transport_cm_rms=transport_statistics.cm_rms,
        )
    except (TypeError, ValueError, OverflowError) as exc:
        return None, f"URANS no-shedding observation certificate is invalid: {exc}"
    return certificate, None


def _force_history_for_no_shedding_horizon(
    coeff_paths: list[Path],
    spec: CaseSpec,
    *,
    target_cycles: int,
) -> Optional[ForceHistory]:
    """Grade the trailing physical slow-wake horizon for no-shedding.

    A periodic early-stop marker intentionally retains its certified cycle
    window and disables the normal startup discard.  That is correct for a
    real limit cycle, but a tiny numerical ripple can arm the marker on an
    otherwise steady wake.  In that collision the full startup transient must
    neither defeat the amplitude-flat verdict nor bias the reported mean.

    Select the last complete 2.1 slow-period observation using real coefficient
    timestamps.  The exact mathematical cutoff is interpolated between its two
    byte-backed neighboring samples, so adaptive timesteps cannot shorten the
    physical floor by one sample. Genuine St=0.05 shedding still contributes
    more than two complete cycles and fails the amplitude-flat test.
    """
    if not coeff_paths:
        return None
    try:
        times, _cl, _cd, _cm = coefficient_series(coeff_paths)
        invalid_times = coefficient_invalid_value_times(coeff_paths)
    except Exception:  # noqa: BLE001 - ordinary in-flight evidence degradation
        return None
    if times.size < 2:
        return None
    first = float(times[0])
    last_valid = float(times[-1])
    raw_latest = max(
        last_valid,
        max(float(timestamp) for timestamp in invalid_times)
        if invalid_times.size
        else float("-inf"),
    )
    total_span = raw_latest - first
    if not math.isfinite(total_span) or total_span <= 0:
        return None
    required = _no_shedding_min_observation_s(spec.speed, spec.chord)
    cutoff = first
    if math.isfinite(required) and required > 0 and total_span > required:
        cutoff = raw_latest - required
    # `coefficient_series` deliberately removes bad rows for ordinary plots.
    # A current no-shedding proof owns the exact terminal physical horizon, so
    # any non-finite raw sample inside it (including one after the last valid
    # row) must force a normal URANS recovery instead of being averaged away.
    raw_tolerance = 1e-9 * max(1.0, abs(cutoff), abs(raw_latest))
    if any(
        cutoff - raw_tolerance <= float(timestamp) <= raw_latest + raw_tolerance
        for timestamp in invalid_times
    ):
        return None
    try:
        history = compute_force_history(
            coeff_paths,
            spec.speed,
            spec.chord,
            0.0,
            target_cycles=target_cycles,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
            observation_start_time=cutoff,
            preserve_observation_window=True,
        )
    except Exception:  # noqa: BLE001 - caller retains its primary force history
        return None
    if not history.t:
        return None
    # Do not silently move the endpoint back to the last valid row after an
    # invalid terminal write.  The later certificate repeats this proof from
    # raw members before publication; this early guard keeps the quality path
    # from mistakenly taking its fallback steady shortcut.
    if (
        abs(float(history.t[-1]) - raw_latest) > raw_tolerance
        or (total_span >= required and abs(float(history.t[0]) - cutoff) > raw_tolerance)
    ):
        return None
    return history


class MediaBudget:
    """Wall-clock budget for one case's post-solve media/frame stage.

    No timeout covered post-solve rendering before 2026-07-07 (the 7200 s
    guard is solver-subprocess-only), so an in-process render grind ran
    forever. On breach the media stage degrades LOUDLY per the existing
    media-loss machinery — the job completes with whatever rendered."""

    def __init__(self, seconds: float):
        self.seconds = max(0.0, float(seconds))
        self._t0 = time.monotonic()

    def elapsed(self) -> float:
        return time.monotonic() - self._t0

    def exceeded(self) -> bool:
        return self.elapsed() >= self.seconds

    def deadline(self) -> float:
        """The ``time.monotonic`` instant the budget runs out (for renderers)."""
        return self._t0 + self.seconds


@dataclass
class UransQuality:
    ok: bool
    can_refine: bool
    reason: str
    measured_period_s: Optional[float] = None
    retained_cycles: float = 0.0
    retained_frame_count: int = 0
    frames_per_cycle: float = 0.0
    retained_start_time: Optional[float] = None
    retained_end_time: Optional[float] = None
    # True when the transient is physically steady (no vortex shedding); its
    # time-averaged coefficients are the valid answer and no refine is possible.
    no_shedding: bool = False
    #: Versioned per-cycle evidence audit.  It remains a runtime object here;
    #: finalization serializes it beside the immutable force/field artifacts.
    clean_cycle_audit: Optional[CleanCycleAudit] = None
    #: Successful non-periodic mean proof, or typed reducer diagnostics while
    #: the same physical case may still collect useful evidence.
    aperiodic_mean_certificate: Optional[AperiodicMeanCertificate] = None
    aperiodic_reasons: tuple[str, ...] = ()
    aperiodic_additional_convective_times: Optional[float] = None


@dataclass
class RefinedTransientTiming:
    measured_period_s: float
    run_time_s: float
    delta_t: float
    write_interval: float
    max_delta_t: float


@dataclass
class TransientResult:
    avg: "object"  # AveragedCoefficients
    case_dir: Path  # the (coarse-wall) transient case, for y+/image post-processing
    force_history: Optional[ForceHistory]
    quality: UransQuality
    start_time: float
    end_time: float
    run_time: float
    refined: bool = False
    early_stopped: bool = False
    #: Measured wall-clock seconds spent inside the transient solver run; used
    #: to project whether a refined pass can fit the solver timeout budget.
    wall_seconds: float = 0.0
    #: coefficient.dat segments of THIS transient (steady-init history
    #: excluded), merged for grading and for the frame_track stats.
    coeff_paths: list[Path] = field(default_factory=list)


def _numeric_time_dirs(case_dir: Path) -> list[float]:
    times: list[float] = []
    for d in case_dir.iterdir():
        if not d.is_dir():
            continue
        try:
            times.append(float(d.name))
        except ValueError:
            continue
    return sorted(times)


def _field_frame_count(case_dir: Path, start_time: float, end_time: float) -> int:
    return sum(1 for t in _numeric_time_dirs(case_dir) if start_time <= t <= end_time)


def _foam_value(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, float):
        return f"{value:.12g}"
    return str(value)


def _set_foam_dict_entries(dict_path: Path, entries: dict[str, object]) -> None:
    if not dict_path.exists():
        return
    text = dict_path.read_text()
    for key, value in entries.items():
        value_text = _foam_value(value)
        pattern = re.compile(rf"(^\s*{re.escape(key)}\s+)([^;]*)(;)", re.MULTILINE)
        replacement = rf"\g<1>{value_text}\3"
        if pattern.search(text):
            text = pattern.sub(replacement, text, count=1)
        else:
            text += f"\n{key:<16} {value_text};\n"
    # ``runTimeModifiable`` makes OpenFOAM poll this file while pimpleFoam is
    # live.  Path.write_text() truncates the live inode before rewriting it;
    # OpenCFD 2606 can observe that intermediate file and remove the
    # ``forceCoeffs`` function object while continuing the solve.  Stage the
    # complete dictionary beside the target and publish it with one atomic
    # rename so every reader sees either the complete old or complete new
    # dictionary.
    tmp = dict_path.with_name(f".{dict_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(text)
        os.replace(tmp, dict_path)
    finally:
        tmp.unlink(missing_ok=True)


def _set_control_dict_entries(control_dict: Path, entries: dict[str, object]) -> None:
    _set_foam_dict_entries(control_dict, entries)


def _set_foam_block_entries(
    dict_path: Path,
    block_entries: dict[str, dict[str, object]],
) -> None:
    """Atomically update entries inside simple generated dictionary blocks.

    The generated transient fvSolution blocks used here contain no nested
    dictionaries.  Match the complete named block first, then replace only its
    direct scalar entries.  Missing blocks/entries fail closed: silently
    appending a similarly named top-level key would not change OpenFOAM
    numerics and would make the recovery provenance dishonest.
    """
    if not dict_path.exists():
        raise InfrastructureError(
            f"URANS numerical recovery dictionary is missing: {dict_path}"
        )
    original = dict_path.read_text()
    text = original
    for block_name, entries in block_entries.items():
        block_pattern = re.compile(
            rf"(^\s*{re.escape(block_name)}\s*\{{)(.*?)(^\s*\}})",
            re.MULTILINE | re.DOTALL,
        )
        block_match = block_pattern.search(text)
        if block_match is None:
            raise InfrastructureError(
                f"URANS numerical recovery block {block_name!r} is missing "
                f"from {dict_path}"
            )
        body = block_match.group(2)
        for key, value in entries.items():
            entry_pattern = re.compile(
                rf"(^\s*{re.escape(key)}\s+)([^;]*)(;)",
                re.MULTILINE,
            )
            if entry_pattern.search(body) is None:
                raise InfrastructureError(
                    f"URANS numerical recovery entry {block_name}.{key} is "
                    f"missing from {dict_path}"
                )
            body = entry_pattern.sub(
                rf"\g<1>{_foam_value(value)}\3",
                body,
                count=1,
            )
        text = (
            text[: block_match.start(2)]
            + body
            + text[block_match.end(2) :]
        )
    if text == original:
        return
    tmp = dict_path.with_name(f".{dict_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(text)
        os.replace(tmp, dict_path)
    finally:
        tmp.unlink(missing_ok=True)


def _apply_urans_impulse_solution_entries(tcase: Path) -> None:
    """Install the pressure/PIMPLE side of the impulse-recovery rung."""
    _set_foam_block_entries(
        tcase / "system" / "fvSolution",
        {
            "p": {
                "tolerance": URANS_IMPULSE_PRESSURE_TOLERANCE,
                "relTol": URANS_IMPULSE_PRESSURE_REL_TOL,
            },
            "pFinal": {
                "tolerance": URANS_IMPULSE_PRESSURE_TOLERANCE,
                "relTol": 0,
            },
            '"(k|omega|U).*"': {
                "tolerance": URANS_IMPULSE_TRANSPORT_TOLERANCE,
                "relTol": URANS_IMPULSE_TRANSPORT_REL_TOL,
            },
            "PIMPLE": {
                "nOuterCorrectors": URANS_IMPULSE_OUTER_CORRECTORS,
                "nCorrectors": URANS_IMPULSE_CORRECTORS,
            },
        },
    )


def _write_urans_quality_recovery_marker(
    tcase: Path,
    marker: dict[str, object],
) -> None:
    """Publish one complete recovery marker for live and controller triggers."""
    marker_path = tcase / URANS_IMPULSE_RECOVERY_MARKER
    tmp = marker_path.with_name(f".{marker_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(
            json.dumps(marker, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, marker_path)
    finally:
        tmp.unlink(missing_ok=True)


def _urans_quality_recovery_max_courant(*ceilings: object) -> float:
    return min(
        [URANS_STARTUP_MAX_COURANT]
        + [
            float(ceiling)
            for ceiling in ceilings
            if isinstance(ceiling, (int, float))
            and not isinstance(ceiling, bool)
            and math.isfinite(float(ceiling))
            and float(ceiling) > 0
        ]
    )


def _urans_quality_recovery_marker(
    *,
    trigger_source: str,
    trigger_reason: str,
    trigger_time: float,
    startup_max_delta_t: float | None,
    configured_max_courant: float | None = None,
    period_s: float | None = None,
    window_start: float | None = None,
    window_end: float | None = None,
) -> dict[str, object]:
    return {
        "trigger_source": trigger_source,
        "trigger_reason": trigger_reason,
        "trigger_time": trigger_time,
        "period_s": period_s,
        "window_start": window_start,
        "window_end": window_end,
        "max_courant": _urans_quality_recovery_max_courant(configured_max_courant),
        "max_delta_t": startup_max_delta_t,
        "pressure_tolerance": URANS_IMPULSE_PRESSURE_TOLERANCE,
        "pressure_rel_tolerance": URANS_IMPULSE_PRESSURE_REL_TOL,
        "transport_tolerance": URANS_IMPULSE_TRANSPORT_TOLERANCE,
        "transport_rel_tolerance": URANS_IMPULSE_TRANSPORT_REL_TOL,
        "outer_correctors": URANS_IMPULSE_OUTER_CORRECTORS,
        "correctors": URANS_IMPULSE_CORRECTORS,
    }


def _arm_controller_urans_quality_recovery(
    tcase: Path,
    *,
    startup_max_delta_t: float | None,
    configured_max_courant: float | None = None,
) -> None:
    """Persist the controller-selected retry rung before dictionaries exist.

    ``write_transient`` regenerates the dictionaries for every chunk. The
    marker is therefore installed first and the existing restore path applies
    its exact settings immediately after generation, before pimpleFoam starts.
    """
    marker_path = tcase / URANS_IMPULSE_RECOVERY_MARKER
    if marker_path.is_file():
        return
    _write_urans_quality_recovery_marker(
        tcase,
        _urans_quality_recovery_marker(
            trigger_source="controller_retry",
            trigger_reason=(
                "repeated preliminary URANS attempt starts on conservative "
                "quality-recovery numerics"
            ),
            trigger_time=_latest_time(tcase),
            startup_max_delta_t=startup_max_delta_t,
            configured_max_courant=configured_max_courant,
        ),
    )


def _arm_urans_impulse_recovery(
    tcase: Path,
    result: StablePeriodResult,
    *,
    startup_max_delta_t: float | None,
    configured_max_courant: float | None = None,
) -> None:
    """Tighten live PIMPLE numerics after an impulsive candidate is observed."""
    _apply_urans_impulse_solution_entries(tcase)
    control_entries: dict[str, object] = {
        "maxCo": _urans_quality_recovery_max_courant(configured_max_courant),
        "runTimeModifiable": True,
    }
    if (
        startup_max_delta_t is not None
        and math.isfinite(float(startup_max_delta_t))
        and float(startup_max_delta_t) > 0
    ):
        control_entries["maxDeltaT"] = float(startup_max_delta_t)
    _set_control_dict_entries(
        tcase / "system" / "controlDict",
        control_entries,
    )
    _write_urans_quality_recovery_marker(
        tcase,
        _urans_quality_recovery_marker(
            trigger_source="live_quality_detector",
            trigger_reason=result.reason,
            trigger_time=_latest_time(tcase),
            startup_max_delta_t=startup_max_delta_t,
            configured_max_courant=configured_max_courant,
            period_s=result.period_s,
            window_start=result.window_start,
            window_end=result.window_end,
        ),
    )


def _restore_urans_impulse_recovery(
    tcase: Path,
    *,
    fallback_max_delta_t: float | None,
    configured_max_courant: float | None = None,
) -> None:
    """Reapply a persisted impulse rung before a continuation starts.

    The marker owns the original conservative timestep ceiling.  A later
    continuation can otherwise inherit a cadence-sized ``maxDeltaT`` from its
    regenerated controlDict even though ``maxCo`` remains conservative.
    """
    marker_path = tcase / URANS_IMPULSE_RECOVERY_MARKER
    try:
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        marker = {}
    if not isinstance(marker, dict):
        marker = {}
    stored_max_delta_t = marker.get("max_delta_t")
    max_delta_t = (
        float(stored_max_delta_t)
        if isinstance(stored_max_delta_t, (int, float))
        and math.isfinite(float(stored_max_delta_t))
        and float(stored_max_delta_t) > 0
        else fallback_max_delta_t
    )
    control_entries: dict[str, object] = {
        "maxCo": _urans_quality_recovery_max_courant(
            configured_max_courant, marker.get("max_courant")
        ),
        "runTimeModifiable": True,
    }
    if (
        isinstance(max_delta_t, (int, float))
        and math.isfinite(float(max_delta_t))
        and float(max_delta_t) > 0
    ):
        control_entries["maxDeltaT"] = float(max_delta_t)
    _apply_urans_impulse_solution_entries(tcase)
    _set_control_dict_entries(
        tcase / "system" / "controlDict",
        control_entries,
    )


def _sanitize_freestream_init_time_state(case_dir: Path, initial_delta_t: float) -> bool:
    """Reset a SIMPLE-init pseudo-time restart to the intended transient dt.

    OpenFOAM v2406 restores ``deltaT`` from ``latestTime/uniform/time`` before
    the first pimpleFoam step. A 600-iteration simpleFoam init writes pseudo-time
    ``deltaT 1``/``deltaT0 1``; for a 0.4 s startup span, Time::run sees
    ``600 < 600.4 - 0.5*1`` as false and exits after zero steps. The forensic
    fingerprint is the first Courant line exploding (mean 167 / max 31446) from
    an inherited 1 s step.
    """
    if not (case_dir / "log.simpleFoam.init").is_file():
        return False
    try:
        dt = float(initial_delta_t)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(dt) or dt <= 0:
        return False
    latest = _latest_time_dir(case_dir)
    if latest is None:
        return False
    time_state = latest / "uniform" / "time"
    if not time_state.is_file():
        return False
    before = time_state.read_text()
    _set_foam_dict_entries(time_state, {"deltaT": dt, "deltaT0": dt})
    return time_state.read_text() != before


def _read_early_stop_marker(case_dir: Path) -> dict[str, object] | None:
    path = case_dir / URANS_EARLY_STOP_MARKER
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
    except Exception:  # noqa: BLE001
        return None
    return data if isinstance(data, dict) else None


def _early_stop_retained_series(tcase: Path, t, cl, cd, cm):
    """Certified-stable tail of an early-stopped run's coefficient series.

    Early-stopped runs must NOT use a fraction-based startup discard (their
    span is short, a fraction either over- or under-cuts) and must NOT use the
    raw full span (the startup transient biases the time-weighted means and
    trips the stationarity drift check). The early-stop marker records
    ``retain_from`` — the start of the certified-stable region — so the stats
    window is exactly the data the two-period comparator certified. Falls back
    to the last retention-target periods via the marker period, then to the
    full series (graded honestly downstream) when no marker data exists.
    """
    marker = _read_early_stop_marker(tcase) or {}
    retain_from = marker.get("retain_from")
    if not isinstance(retain_from, (int, float)) or not math.isfinite(float(retain_from)):
        retain_from = None
        period = marker.get("period_s")
        if (
            isinstance(period, (int, float))
            and math.isfinite(float(period))
            and float(period) > 0
            and len(t)
        ):
            retain_from = float(t[-1]) - (
                URANS_STABLE_RETAINED_CYCLES + URANS_STABLE_STOP_MARGIN_CYCLES
            ) * float(period)
    if retain_from is None:
        return t, cl, cd, cm
    mask = t >= float(retain_from)
    if int(mask.sum()) < 4:
        return t, cl, cd, cm
    return t[mask], cl[mask], cd[mask], cm[mask]


def _write_early_stop_marker(
    case_dir: Path, result: StablePeriodResult, retain_from: float | None = None
) -> None:
    (case_dir / URANS_EARLY_STOP_MARKER).write_text(
        json.dumps(
            {
                # Start of the certified-stable region: downstream frame-track
                # stats retain ONLY t >= retain_from (startup excluded).
                "retain_from": retain_from,
                "reason": result.reason,
                "period_s": result.period_s,
                "window_start": result.window_start,
                "window_end": result.window_end,
                "cycles": result.cycles,
                "frame_count": result.frame_count,
                "frames_per_cycle": result.frames_per_cycle,
                "similarity": result.similarity,
                "mean_drift": result.mean_drift,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )


# --------------------------------------------------------------------------- #
# Cross-job URANS continuation (task: continue budget-stopped transients).
#
# A transient stopped by the wall-clock budget guard leaves its case dir
# intact on the shared volume (the timeout path never deletes state; latestTime
# fields stay written). A continuation job copies that saved case state into
# the new job's case dir, restarts pimpleFoam from latestTime with a fresh
# (usually increased) budget and merges the coefficient history across the job
# boundary — the SAME restart-segment mechanics the in-run continuation chunks
# already use (``_transient_coeff_selection`` keyed on the transient's start).
# --------------------------------------------------------------------------- #

#: Continuable-grade marker (pinned cross-runtime contract with
#: packages/core/src/urans-quality.ts URANS_BUDGET_STOP_MARKER, matched by the
#: node continuable predicate as a substring of quality warnings): every URANS
#: grading path that stops on WALL-CLOCK grounds while leaving restartable
#: saved case state — the between-chunks budget projection guard, the
#: mid-chunk solver timeout partial grade, and a timed-out continuation chunk
#: — must embed exactly this substring in its quality reason. Rewording it is
#: a test failure on BOTH sides (tests/test_continuation.py pins the literal
#: here; the node fixtures pin it there).
URANS_BUDGET_STOP_MARKER = "stopped by the wall-clock budget guard"

#: A different restartable outcome from a wall-budget stop: the bounded
#: in-process controller used all of its same-case chunks, but the measured
#: window still needs more integration.  The control plane matches this exact
#: marker so the saved state remains continuable; it must never be conflated
#: with ``URANS_BUDGET_STOP_MARKER`` because no wall-clock claim is being made.
URANS_CONTINUATION_REQUIRED_MARKER = "requires further same-case integration"

#: Stable machine-readable prefixes for failures before continuation CFD starts.
#: ``permanent`` means the same immutable source address cannot become valid by
#: retrying it unchanged; ``transient`` means capacity or storage reachability
#: may recover without changing the source evidence.
CONTINUATION_PERMANENT_FAILURE_MARKER = "continuation_source_permanent"
CONTINUATION_TRANSIENT_FAILURE_MARKER = "continuation_source_transient"

#: Marker persisted in a transient case dir recording the coefficient-history
#: start time of the transient (the steady-init history written before it must
#: never merge into the force signal). Written when a fresh transient starts;
#: continuation jobs read it to keep merging across jobs.
TRANSIENT_START_MARKER = "transient_start.json"

#: Top-level directories of a saved case that a continuation never needs:
#: derived media and evidence are rebuilt from scratch after the resumed
#: solve, VTK frames are re-converted by foamToVTK, and stale decompositions
#: are re-created by the runner's ``decomposePar -latestTime -force``.
CONTINUATION_SKIP_DIRS = frozenset(
    {
        "evidence",
        "images",
        "frames",
        "VTK",
        "custom_renders",
        "_seed_stage",
        URANS_RECOVERY_CHECKPOINT_DIR,
    }
)


class ContinuationPermanentError(OpenFOAMError):
    """The immutable continuation source is incompatible, corrupt, or absent."""


class ContinuationTransientError(InfrastructureError):
    """Continuation is valid in principle but storage/capacity is unavailable."""


@dataclass
class TransientResume:
    """Resume a STAGED transient case across jobs: restart from latestTime and
    merge the coefficient history from the transient's original start time."""

    #: Original transient start (coefficient merge boundary across ALL segments).
    transient_start: float
    #: latestTime of the saved case at staging — this job's own integration
    #: starts here, so wall-rate projections must measure from this origin.
    resume_from: float
    #: Minimum measured-period tail justified by the immutable source result.
    #: Ordinary shortfall/budget continuation stays at one period; a source
    #: that explicitly failed stationarity or field cadence requires three.
    corrective_tail_periods: float = 1.0
    #: Exact trajectory selected by staging, including marched/refined cases.
    transient_subdir: str = "transient"
    #: An immutable source wall-budget stop, not the current job's quality.
    budget_stopped: bool = False
    #: An archive may have normalized a refined trajectory to "transient".
    source_refined: bool = False
    #: Set by execution, never inferred from an unrelated saved sibling.
    active_transient_subdir: str | None = field(default=None, init=False)


@dataclass
class ContinuationSource:
    """A staged continuation case: where the restartable transient lives."""

    transient_subdir: str
    transient_start: float
    resume_from: float
    corrective_tail_periods: float = 1.0
    budget_stopped: bool = False
    source_refined: bool = False


@dataclass(frozen=True)
class ContinuationEvidenceLocation:
    """Exact archive address recorded for one source solver point."""

    evidence_dir: Path
    archive_name: str | None = None
    archive_sha256: str | None = None
    archive_size: int | None = None


@dataclass(frozen=True)
class ContinuationJobMetadata:
    """Canonical source-job metadata relevant to one continuation address."""

    case_slug: str | None
    engine: EngineIdentity | None
    result: dict[str, object] | None
    has_canonical_metadata: bool
    solver: SolverParams | None = None


_CONTINUATION_METADATA_MAX_BYTES = 64 * 1024**2
# Solver stdout includes every physical step. Stream it from the first byte
# so the command, mesh origin and any intervening clock reset stay visible.
_CONTINUATION_SOLVER_LOG_MAX_BYTES = 2 * 1024**3
_CONTINUATION_SOLVER_LOG_MAX_LINE_BYTES = 64 * 1024
_CONTINUATION_METADATA_SCHEMA_VERSION = 1
_KNOWN_CONTINUATION_ENGINES = (
    OPENCFD_2406_IDENTITY,
    OPENCFD_2606_IDENTITY,
    FOUNDATION_14_IDENTITY,
)


def _continuation_permanent(message: str) -> ContinuationPermanentError:
    return ContinuationPermanentError(
        f"{CONTINUATION_PERMANENT_FAILURE_MARKER}: {message}"
    )


def _continuation_transient(message: str) -> ContinuationTransientError:
    return ContinuationTransientError(
        f"{CONTINUATION_TRANSIENT_FAILURE_MARKER}: {message}"
    )


def _continuation_cases_root(src_case: Path) -> Path | None:
    return next(
        (
            parent
            for parent in (src_case, *src_case.parents)
            if parent.name == "cases"
        ),
        None,
    )


def _read_continuation_metadata_file(
    path: Path,
    *,
    label: str,
) -> dict[str, object] | None:
    if not (path.exists() or path.is_symlink()):
        return None
    if not path.is_file() or path.is_symlink():
        raise _continuation_permanent(
            f"source {label} is not a safe regular file: {path}"
        )
    try:
        byte_size = path.stat().st_size
    except OSError as exc:
        raise _continuation_transient(
            f"cannot stat source {label} {path}: {exc}"
        ) from exc
    if byte_size > _CONTINUATION_METADATA_MAX_BYTES:
        raise _continuation_permanent(
            f"source {label} exceeds the "
            f"{_CONTINUATION_METADATA_MAX_BYTES}-byte safety limit"
        )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise _continuation_transient(
            f"cannot read source {label} {path}: {exc}"
        ) from exc
    except ValueError as exc:
        raise _continuation_permanent(
            f"source {label} is not valid JSON: {exc}"
        ) from exc
    if not isinstance(payload, dict):
        raise _continuation_permanent(f"source {label} is not a JSON object")
    return payload


def _read_case_continuation_result(
    job_root: Path,
    case_slug: str,
) -> dict[str, object] | None:
    """Read the bounded per-case source projection when present.

    The SHA-256 filename is only an address; the embedded exact case slug is
    revalidated before any identity or restart evidence is trusted.
    """

    digest = hashlib.sha256(case_slug.encode("utf-8")).hexdigest()
    payload = _read_continuation_metadata_file(
        job_root / "continuation-metadata" / f"{digest}.json",
        label="per-case continuation metadata",
    )
    if payload is None:
        return None
    if (
        payload.get("schema_version") != _CONTINUATION_METADATA_SCHEMA_VERSION
        or payload.get("case_slug") != case_slug
    ):
        raise _continuation_permanent(
            "per-case continuation metadata has an invalid schema or address"
        )
    return payload


def _logical_engine_identity(
    value: object,
    *,
    label: str,
) -> EngineIdentity | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise _continuation_permanent(f"{label} engine identity is not an object")
    try:
        return EngineIdentity.model_validate(value)
    except ValueError as exc:
        raise _continuation_permanent(
            f"{label} engine identity is invalid: {exc}"
        ) from exc


def _known_engine_for_namespace(
    namespace: str,
    *,
    label: str,
) -> EngineIdentity:
    matches = [
        identity
        for identity in _KNOWN_CONTINUATION_ENGINES
        if identity.compatibility_key == namespace
    ]
    if len(matches) != 1:
        raise _continuation_permanent(
            f"{label} names unknown or ambiguous engine namespace {namespace!r}"
        )
    return matches[0]


def _collect_result_engine_metadata(
    payload: dict[str, object],
    identities: list[tuple[str, EngineIdentity]],
    namespaces: list[tuple[str, str]],
) -> None:
    for key in ("requested_engine", "engine"):
        identity = _logical_engine_identity(
            payload.get(key),
            label=f"source result {key}",
        )
        if identity is not None:
            identities.append((f"source result {key}", identity))
    polars = payload.get("polars")
    if polars is None:
        return
    if not isinstance(polars, list):
        raise _continuation_permanent("source result polars is not a list")
    for polar_index, polar in enumerate(polars):
        if not isinstance(polar, dict):
            raise _continuation_permanent(
                f"source result polar {polar_index} is not an object"
            )
        for collection_name in ("points", "attempts"):
            rows = polar.get(collection_name, [])
            if not isinstance(rows, list):
                raise _continuation_permanent(
                    f"source result polar {polar_index} {collection_name} is not a list"
                )
            for row_index, row in enumerate(rows):
                if not isinstance(row, dict):
                    raise _continuation_permanent(
                        "source result "
                        f"{collection_name}[{row_index}] is not an object"
                    )
                row_label = (
                    f"source result polar {polar_index} "
                    f"{collection_name}[{row_index}]"
                )
                identity = _logical_engine_identity(
                    row.get("engine"),
                    label=row_label,
                )
                if identity is not None:
                    identities.append((row_label, identity))
                artifacts = row.get("evidence_artifacts", [])
                if not isinstance(artifacts, list):
                    raise _continuation_permanent(
                        f"{row_label} evidence_artifacts is not a list"
                    )
                for artifact_index, artifact in enumerate(artifacts):
                    if not isinstance(artifact, dict):
                        raise _continuation_permanent(
                            f"{row_label} artifact {artifact_index} is not an object"
                        )
                    metadata = artifact.get("metadata")
                    if not isinstance(metadata, dict):
                        continue
                    namespace = metadata.get("engineNamespace")
                    if namespace is None:
                        continue
                    if not isinstance(namespace, str) or not namespace:
                        raise _continuation_permanent(
                            f"{row_label} artifact {artifact_index} has an invalid "
                            "engineNamespace"
                        )
                    namespaces.append(
                        (
                            f"{row_label} artifact {artifact_index}",
                            namespace,
                        )
                    )


def _load_continuation_job_metadata(src_case: Path) -> ContinuationJobMetadata:
    cases_root = _continuation_cases_root(src_case)
    if cases_root is None:
        return ContinuationJobMetadata(None, None, None, False)
    try:
        case_slug = src_case.relative_to(cases_root).as_posix()
    except ValueError:
        return ContinuationJobMetadata(None, None, None, False)
    job_root = cases_root.parent
    bounded_result = _read_case_continuation_result(job_root, case_slug)
    documents = {
        "request": _read_continuation_metadata_file(
            job_root / "request.json", label="request.json"
        ),
        "status": _read_continuation_metadata_file(
            job_root / "status.json", label="status.json"
        ),
        "result": bounded_result
        or _read_continuation_metadata_file(
            job_root / "result.json", label="result.json"
        ),
    }
    identities: list[tuple[str, EngineIdentity]] = []
    namespaces: list[tuple[str, str]] = []
    request = documents["request"]
    source_solver = None
    if request is not None:
        if "solver" in request:
            try:
                source_solver = SolverParams.model_validate(request["solver"])
            except ValueError as exc:
                raise _continuation_permanent(
                    "source request has invalid resolved solver parameters"
                ) from exc
        identity = _logical_engine_identity(
            request.get("expected_engine"),
            label="source request",
        )
        if identity is not None:
            identities.append(("source request", identity))
    status = documents["status"]
    if status is not None:
        for key in ("requested_engine", "engine"):
            identity = _logical_engine_identity(
                status.get(key),
                label=f"source status {key}",
            )
            if identity is not None:
                identities.append((f"source status {key}", identity))
    result = documents["result"]
    if result is not None:
        _collect_result_engine_metadata(result, identities, namespaces)

    identity_values = {identity.handshake_key: identity for _, identity in identities}
    if len(identity_values) > 1:
        details = ", ".join(
            f"{label}={identity.handshake_key}"
            for label, identity in identities
        )
        raise _continuation_permanent(
            f"source job records conflicting engine identities: {details}"
        )
    namespace_values = set(namespace for _, namespace in namespaces)
    if len(namespace_values) > 1:
        details = ", ".join(
            f"{label}={namespace}"
            for label, namespace in namespaces
        )
        raise _continuation_permanent(
            f"source job records conflicting engine namespaces: {details}"
        )

    engine = next(iter(identity_values.values()), None)
    if namespace_values:
        namespace = next(iter(namespace_values))
        namespace_engine = _known_engine_for_namespace(
            namespace,
            label="source job",
        )
        if engine is not None and engine.compatibility_key != namespace:
            raise _continuation_permanent(
                "source job engine namespace disagrees with its exact identity: "
                f"{namespace!r} vs {engine.handshake_key}"
            )
        engine = engine or namespace_engine
    has_metadata = any(document is not None for document in documents.values())
    if engine is None and has_metadata:
        # The pre-cutover engine did not persist identity fields.  The durable
        # cutover decision pins genuine omission to OpenCFD 2406; it must never
        # be reinterpreted as the current default.
        engine = OPENCFD_2406_IDENTITY
    return ContinuationJobMetadata(
        case_slug=case_slug,
        engine=engine,
        result=result,
        has_canonical_metadata=has_metadata,
        solver=source_solver,
    )


def _require_same_continuation_engine(
    source: EngineIdentity,
    expected: EngineIdentity,
    *,
    source_label: str,
) -> None:
    if source != expected:
        raise _continuation_permanent(
            f"{source_label} uses {source.handshake_key}, but continuation "
            f"requires {expected.handshake_key}; cross-engine field/history "
            "merging is forbidden"
        )


def _require_exact_source_result_point(
    metadata: ContinuationJobMetadata,
    aoa_deg: float | None,
) -> dict[str, object] | None:
    if aoa_deg is None or metadata.result is None or metadata.case_slug is None:
        return None
    polars = metadata.result.get("polars")
    if not isinstance(polars, list):
        raise _continuation_permanent(
            "source result cannot prove the requested continuation point"
        )
    matching_case_seen = False
    for polar in polars:
        if not isinstance(polar, dict):
            continue
        # A continuation normally targets a rejected attempt. Prefer that row
        # if a legacy result document happens to expose the same case in both
        # collections, because its quality warnings own corrective sizing.
        for collection_name in ("attempts", "points"):
            rows = polar.get(collection_name, [])
            if not isinstance(rows, list):
                continue
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if row.get("case_slug") != metadata.case_slug:
                    continue
                matching_case_seen = True
                point_aoa = row.get("aoa_deg")
                if (
                    isinstance(point_aoa, (int, float))
                    and math.isfinite(float(point_aoa))
                    and math.isclose(
                        float(point_aoa),
                        float(aoa_deg),
                        rel_tol=0.0,
                        abs_tol=1e-9,
                    )
                ):
                    return row
    if matching_case_seen:
        raise _continuation_permanent(
            f"source result case {metadata.case_slug!r} has no point at exact "
            f"AoA {aoa_deg:g}"
        )
    raise _continuation_permanent(
        f"source result does not contain continuation case "
        f"{metadata.case_slug!r} at AoA {aoa_deg:g}"
    )


def _continuation_corrective_tail_periods(
    source_result: dict[str, object] | None,
    requested_corrective_tail_periods: int | None = None,
) -> float:
    """Return the validated archive request or source-evidence corrective tail.

    The archive reducer has a more complete view of the terminal raw evidence
    than the live result projection.  When its exact same-case recommendation
    is present, preserve it rather than trying to infer a lower tail from a
    collapsed warning list.  Direct internal callers still reject malformed
    values so a bypass of the API model cannot turn a fresh/corrupt request
    into an unbounded physical run.
    """

    if requested_corrective_tail_periods is not None:
        if (
            isinstance(requested_corrective_tail_periods, bool)
            or not isinstance(requested_corrective_tail_periods, int)
            or not 1 <= requested_corrective_tail_periods <= 3
        ):
            raise _continuation_permanent(
                "continuation corrective_tail_periods must be an integer from 1 through 3"
            )
        return float(requested_corrective_tail_periods)

    if source_result is None:
        return 1.0
    frame_track = source_result.get("frame_track")
    if (
        isinstance(frame_track, dict)
        and frame_track.get("stationary") is False
    ):
        return URANS_NONSTATIONARY_EXTENSION_PERIODS
    warnings = source_result.get("quality_warnings")
    if not isinstance(warnings, list):
        return 1.0
    corrective_markers = (
        "not stationary",
        "established-oscillation",
        "frames/cycle",
    )
    if any(
        isinstance(warning, str)
        and any(marker in warning.lower() for marker in corrective_markers)
        for warning in warnings
    ):
        return URANS_NONSTATIONARY_EXTENSION_PERIODS
    return 1.0


def _restored_manifest_payload(restored: Path) -> dict[str, object]:
    path = restored / "evidence_manifest.json"
    if not path.is_file() or path.is_symlink():
        raise EvidenceIntegrityError(
            "restored continuation evidence has no safe evidence_manifest.json"
        )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise EvidenceIntegrityError(
            f"restored continuation evidence manifest is invalid: {exc}"
        ) from exc
    if not isinstance(payload, dict):
        raise EvidenceIntegrityError(
            "restored continuation evidence manifest is not an object"
        )
    return payload


def _manifest_continuation_engine(
    manifest: dict[str, object],
) -> EngineIdentity:
    raw_engine = manifest.get("engine")
    namespace = manifest.get("engineNamespace")
    if namespace is not None and (not isinstance(namespace, str) or not namespace):
        raise EvidenceIntegrityError(
            "continuation evidence manifest has an invalid engineNamespace"
        )
    try:
        engine = _logical_engine_identity(
            raw_engine,
            label="continuation evidence manifest",
        )
    except ContinuationPermanentError as exc:
        raise EvidenceIntegrityError(str(exc)) from exc
    if engine is None and isinstance(namespace, str):
        try:
            engine = _known_engine_for_namespace(
                namespace,
                label="continuation evidence manifest",
            )
        except ContinuationPermanentError as exc:
            raise EvidenceIntegrityError(str(exc)) from exc
    if engine is None:
        # Historical evidence omitted engine provenance; omission remains the
        # exact legacy OpenCFD 2406 identity rather than inheriting the caller's
        # current default.
        engine = OPENCFD_2406_IDENTITY
    if isinstance(namespace, str) and engine.compatibility_key != namespace:
        raise EvidenceIntegrityError(
            "continuation evidence manifest engineNamespace disagrees with "
            f"its exact identity: {namespace!r} vs {engine.handshake_key}"
        )
    return engine


def _validate_restored_continuation_identity(
    restored: Path,
    *,
    aoa_deg: float | None,
    source_engine: EngineIdentity | None,
    expected_engine: EngineIdentity | None,
) -> None:
    manifest = _restored_manifest_payload(restored)
    manifest_aoa = manifest.get("aoaDeg")
    if aoa_deg is not None:
        if (
            not isinstance(manifest_aoa, (int, float))
            or not math.isfinite(float(manifest_aoa))
            or not math.isclose(
                float(manifest_aoa),
                float(aoa_deg),
                rel_tol=0.0,
                abs_tol=1e-9,
            )
        ):
            raise EvidenceIntegrityError(
                "continuation evidence manifest AoA does not match the requested "
                f"point: manifest={manifest_aoa!r}, requested={aoa_deg:g}"
            )
    manifest_engine = _manifest_continuation_engine(manifest)
    if source_engine is not None and manifest_engine != source_engine:
        raise EvidenceIntegrityError(
            "continuation evidence manifest engine disagrees with source job: "
            f"{manifest_engine.handshake_key} vs {source_engine.handshake_key}"
        )
    if expected_engine is not None and manifest_engine != expected_engine:
        raise EvidenceIntegrityError(
            "continuation evidence engine is incompatible with the requested "
            f"runtime: {manifest_engine.handshake_key} vs "
            f"{expected_engine.handshake_key}"
        )


def write_transient_start_marker(tcase: Path, transient_start: float) -> None:
    tcase.mkdir(parents=True, exist_ok=True)
    (tcase / TRANSIENT_START_MARKER).write_text(
        json.dumps({"transient_start": float(transient_start)}, indent=2) + "\n"
    )


def read_transient_start_marker(tcase: Path) -> Optional[float]:
    try:
        payload = json.loads((tcase / TRANSIENT_START_MARKER).read_text())
    except (OSError, ValueError):
        return None
    value = payload.get("transient_start") if isinstance(payload, dict) else None
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def _infer_transient_start(tcase: Path) -> float:
    """Recover the transient's start for saved cases predating the marker.

    Mechanics-faithful heuristic: a steady-seeded transient (warm start from
    the job's steady RANS field) starts at 0 with no in-case init log; an
    init-seeded transient ran a short simpleFoam init in the case first
    (``log.simpleFoam.init``), whose pseudo-time forceCoeffs segment sits at 0,
    so the transient owns the first POSITIVE segment."""
    seg_times = sorted({_time_of(f) for f in _coeff_files(tcase)})
    if (tcase / "log.simpleFoam.init").exists():
        positive = [t for t in seg_times if t > 0]
        if positive:
            return positive[0]
    return seg_times[0] if seg_times else 0.0


def _find_continuable_transient(
    src_case: Path,
    expected_subdir: str | None = None,
) -> str:
    """Return the exact selected transient or fail rather than guessing.

    A full-fidelity attempt can retain both ``transient`` and
    ``transient_refined``.  The result row identifies which one produced its
    evidence.  Legacy rows without that provenance may continue only when the
    case has one unambiguous trajectory; archive hydration remains safe because
    the selected archived trajectory is materialised as the sole ``transient``.
    """

    if expected_subdir is not None:
        if (
            not expected_subdir.startswith("transient")
            or Path(expected_subdir).name != expected_subdir
            or expected_subdir in {".", ".."}
        ):
            raise OpenFOAMError(
                f"saved case {src_case.name} records unsafe transient trajectory "
                f"{expected_subdir!r}"
            )
        if (src_case / expected_subdir).is_dir():
            return expected_subdir
        raise OpenFOAMError(
            f"saved case {src_case.name} does not contain its selected transient "
            f"trajectory {expected_subdir!r}"
        )
    candidates = sorted(
        d.name
        for d in src_case.iterdir()
        if d.is_dir() and d.name.startswith("transient")
    )
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        raise OpenFOAMError(
            f"saved case {src_case.name} has no transient directory to continue"
        )
    raise OpenFOAMError(
        f"saved case {src_case.name} has multiple transient directories "
        f"({', '.join(candidates)}); cannot disambiguate the continuation target"
    )


def _hardlinkable(rel: Path) -> bool:
    """Files safe to hardlink instead of copy: bulk data the resumed run only
    READS or supersedes with new directories — numeric time-dir fields and the
    polyMesh. Everything modified in place (system/ dicts via write_text /
    foamDictionary, log.* via write_text) or appended near-in-place
    (postProcessing segment reuse edge) gets a REAL copy."""
    parts = rel.parts
    if "postProcessing" in parts:
        # forceCoeffs/yPlus segment dirs are numeric-named; a restart landing
        # on an identical startTime would rewrite the file through a hardlink
        # and corrupt the source job's evidence. Always real-copy.
        return False
    if "polyMesh" in parts:
        return True
    for part in parts[:-1]:
        try:
            float(part)
        except ValueError:
            continue
        return True
    return False


def _copy_case_tree(src_case: Path, dst_case: Path) -> None:
    """Copy a saved case dir into the new job (hardlinking bulk data where
    safe, falling back to a real copy across devices). Follows symlinks so a
    shared-mesh polyMesh symlink materialises as real files; skips derived
    media/evidence dirs and stale live-case markers. Historical numerical
    recovery evidence is copied in full, without sharing writable inodes."""
    if dst_case.exists():
        shutil.rmtree(dst_case)
    dst_case.mkdir(parents=True, exist_ok=True)
    for root, dirs, files in os.walk(src_case, followlinks=True):
        rel_root = Path(root).relative_to(src_case)
        preserved_recovery = URANS_NUMERICAL_RECOVERY_DIR in rel_root.parts
        dirs[:] = sorted(
            d
            for d in dirs
            if preserved_recovery
            or (d not in CONTINUATION_SKIP_DIRS and not d.startswith("processor"))
        )
        dst_root = dst_case / rel_root
        dst_root.mkdir(parents=True, exist_ok=True)
        for name in sorted(files):
            # Live verdicts/arming must not poison the fresh chunk. The same
            # filenames inside a preserved failed pass are diagnostic receipts.
            if not preserved_recovery and name in (
                DIVERGENCE_MARKER_FILENAME,
                MARCH_BUDGET_MARKER_FILENAME,
                MARCH_STOP_MARKER_FILENAME,
            ):
                continue
            src = Path(root) / name
            if not src.is_file():
                continue  # dangling symlink etc.
            dst = dst_root / name
            if not preserved_recovery and _hardlinkable(rel_root / name):
                try:
                    os.link(src, dst)
                    continue
                except OSError:
                    pass  # cross-device or FS without hardlinks: real copy below
            shutil.copy2(src, dst, follow_symlinks=True)


def _continuation_control_entry(control: str, key: str) -> str | None:
    """Read one literal root entry; comments and nested entries are not proof."""
    tokens = re.findall(
        r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\])*"|[{};]|[^\s{};"]+',
        control,
        flags=re.DOTALL,
    )
    depth = 0
    values = []
    for index, token in enumerate(tokens):
        if token.startswith(("//", "/*")):
            continue
        if token == "{":
            depth += 1
        elif token == "}":
            depth -= 1
        elif depth == 0 and token == key:
            if index + 2 < len(tokens) and tokens[index + 2] == ";":
                values.append(tokens[index + 1].strip('"'))
            else:
                return None
        if depth < 0:
            return None
    return values[0] if depth == 0 and len(values) == 1 else None


def _validate_restartable_continuation_case(
    src_case: Path,
    expected_subdir: str | None = None,
    expected_engine: EngineIdentity | None = None,
    source_solver: SolverParams | None = None,
) -> str:
    """Return the exact restartable transient subdir or fail truthfully."""

    transient_subdir = _find_continuable_transient(src_case, expected_subdir)
    src_t = src_case / transient_subdir
    latest = _latest_time_dir(src_t)
    if latest is None:
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} has no time directories; "
            f"nothing to restart from"
        )
    family = source_solver.flow_solver_family if source_solver is not None else None
    compressible = family in {"rhoSimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"}
    required_fields = ("U", "p")
    if compressible and source_solver is not None:
        if (
            expected_engine is None
            or expected_engine.distribution != "opencfd"
            or expected_engine.version != "2606"
            or source_solver.turbulence.model.value != "kOmegaSST"
        ):
            raise OpenFOAMError(
                "saved compressible transient requires its original OpenCFD 2606 SST "
                "solver request; not restartable"
            )
        if family == "rhoCentralFoam" and not source_solver.force_transient:
            raise OpenFOAMError(
                "source request uses local-steady rhoCentralFoam, not a physical-time "
                "transient; not restartable"
            )
        required_fields += ("T", "k", "omega", "nut", "alphat")
    missing_fields = [
        name for name in required_fields
        if not any(
            path.is_file() and path.stat().st_size > 0
            and (not compressible or _complete_march_field(path, name))
            for path in (latest / name, latest / f"{name}.gz")
        )
    ]
    if missing_fields:
        field_problem = "has missing or incomplete fields" if compressible else "is missing fields"
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} latestTime {latest.name} "
            f"{field_problem} {', '.join(missing_fields)}; not restartable"
        )
    control_path = src_t / "system" / "controlDict"
    if not control_path.is_file():
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} has no system/controlDict; "
            f"not restartable"
        )
    open_cfd_dictionaries = ("transportProperties", "turbulenceProperties")
    foundation_dictionaries = ("physicalProperties", "momentumTransport")
    if compressible:
        required_dictionaries = ("thermophysicalProperties", "turbulenceProperties")
    elif expected_engine is not None:
        if expected_engine.distribution == "opencfd":
            required_dictionaries = open_cfd_dictionaries
        elif expected_engine.distribution == "foundation":
            required_dictionaries = foundation_dictionaries
        else:
            raise OpenFOAMError(
                f"saved transient {src_case.name}/{transient_subdir} targets "
                f"unsupported OpenFOAM distribution {expected_engine.distribution!r}; "
                "not restartable"
            )
    else:
        constant_dir = src_t / "constant"
        has_foundation_marker = any(
            (constant_dir / name).is_file() for name in foundation_dictionaries
        )
        required_dictionaries = (
            foundation_dictionaries if has_foundation_marker else open_cfd_dictionaries
        )
    missing_dictionaries = [
        name for name in required_dictionaries if not (src_t / "constant" / name).is_file()
    ]
    if missing_dictionaries:
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} is missing required "
            f"constant dictionaries {', '.join(missing_dictionaries)}; not restartable"
        )
    if source_solver is not None:
        missing_system = [
            name for name in ("fvSchemes", "fvSolution")
            if not (src_t / "system" / name).is_file()
        ]
        if missing_system:
            raise OpenFOAMError(
                f"saved transient {src_case.name}/{transient_subdir} is missing required "
                f"system dictionaries {', '.join(missing_system)}; not restartable"
            )
        control_key = (
            "solver" if expected_engine is not None
            and expected_engine.distribution == "foundation" else "application"
        )
        expected_application = (
            "rhoCentralFoam" if family == "rhoCentralFoam"
            else "rhoPimpleFoam" if compressible
            else "incompressibleFluid" if control_key == "solver"
            else "pimpleFoam"
        )
        if _continuation_control_entry(control_path.read_text(), control_key) != expected_application:
            raise OpenFOAMError(
                f"saved transient {src_case.name}/{transient_subdir} {control_key} "
                f"does not match source request solver {expected_application}; not restartable"
            )
        execution_path = src_t / "constant" / "numericalExecution.json"
        if compressible and execution_path.exists():
            execution = _read_continuation_metadata_file(
                execution_path, label="saved numerical execution"
            )
            if (
                execution is None
                or execution.get("solver_family") != expected_application
                or execution.get("physical_time_history") is not True
                or execution.get("time_coordinate") != "physical_time_seconds"
                or execution.get("compressible_energy_form") != source_solver.compressible_energy_form
            ):
                raise OpenFOAMError(
                    "saved numerical execution does not match the original physical-time "
                    "compressible request; not restartable"
                )
    mesh_files = (
        ("points", "faces", "owner", "neighbour", "boundary")
        if source_solver is not None else ("points",)
    )
    if any(
        not any((src_t / "constant" / "polyMesh" / suffix).is_file()
                for suffix in (name, f"{name}.gz"))
        for name in mesh_files
    ):
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} mesh is missing "
            f"(constant/polyMesh cleaned or its shared-mesh symlink dangles); not restartable"
        )
    if not _coeff_files(src_t):
        raise OpenFOAMError(
            f"saved transient {src_case.name}/{transient_subdir} has no force "
            "coefficient history; continuation cannot preserve the measured trajectory"
        )
    return transient_subdir


def _materialize_archived_continuation_case(
    restored_evidence: Path,
    staged_case: Path,
    source_transient_subdir: str | None = None,
) -> None:
    """Map immutable evidence layout back to one restartable OpenFOAM case."""

    if source_transient_subdir is not None and (
        not source_transient_subdir.startswith("transient")
        or Path(source_transient_subdir).name != source_transient_subdir
    ):
        raise _continuation_permanent("source records an unsafe transient trajectory")
    openfoam = restored_evidence / "openfoam"
    archived_transient = openfoam / "transient"
    staged_transient = staged_case / "transient"
    staged_case.mkdir(parents=True, exist_ok=True)

    def copy_tree(source: Path, destination: Path) -> bool:
        if not source.is_dir():
            return False
        shutil.copytree(source, destination, dirs_exist_ok=True, copy_function=shutil.copy2)
        return True

    # Preserve the outer case dictionaries when present, then reconstruct the
    # actual transient from its archived immutable dictionaries and fields.
    copy_tree(openfoam / "system", staged_case / "system")
    copy_tree(openfoam / "constant", staged_case / "constant")
    if not copy_tree(archived_transient / "system", staged_transient / "system"):
        copy_tree(openfoam / "system", staged_transient / "system")
    if not copy_tree(archived_transient / "constant", staged_transient / "constant"):
        copy_tree(openfoam / "constant", staged_transient / "constant")
    for marker_name in (
        TRANSIENT_START_MARKER,
        URANS_EARLY_STOP_MARKER,
        URANS_IMPULSE_RECOVERY_MARKER,
        URANS_FULL_OBSERVATION_MARKER,
    ):
        archived_marker = archived_transient / marker_name
        if archived_marker.is_file():
            staged_transient.mkdir(parents=True, exist_ok=True)
            shutil.copy2(archived_marker, staged_transient / marker_name)
    copy_tree(openfoam / "postProcessing", staged_transient / "postProcessing")
    copy_tree(restored_evidence / "time_directories", staged_transient)
    # This is immutable failed-pass provenance AND a scheduling exclusion.
    # Dropping it would renew the trajectory's FULL observation opportunity.
    copy_tree(
        archived_transient / URANS_NUMERICAL_RECOVERY_DIR,
        staged_transient / URANS_NUMERICAL_RECOVERY_DIR,
    )
    if source_transient_subdir is not None:
        solver_log = openfoam / "logs" / source_transient_subdir / "log.pimpleFoam"
        if solver_log.is_file():
            shutil.copy2(solver_log, staged_transient / solver_log.name)

    # Logs are not required to restart, but the transient initialization log
    # disambiguates the original coefficient-history start for old evidence
    # created before the explicit marker existed.
    logs = openfoam / "logs"
    if logs.is_dir():
        for log in sorted(logs.rglob("log.simpleFoam.init")):
            if log.is_file():
                shutil.copy2(log, staged_transient / log.name)
                break


def _safe_continuation_evidence_base(src_case: Path, value: str) -> Path:
    if not value or "\\" in value:
        raise InfrastructureError(f"unsafe continuation evidence path: {value!r}")
    relative = PurePosixPath(value)
    if relative.is_absolute() or any(
        part in {"", ".", ".."} for part in relative.parts
    ):
        raise InfrastructureError(f"unsafe continuation evidence path: {value!r}")
    candidate = src_case.joinpath(*relative.parts)
    try:
        candidate.resolve(strict=False).relative_to(src_case.resolve(strict=False))
    except ValueError as exc:
        raise InfrastructureError(
            f"continuation evidence path escapes its case: {value!r}"
        ) from exc
    return candidate


def _result_continuation_evidence_dir(
    src_case: Path,
    aoa_deg: float | None,
) -> ContinuationEvidenceLocation | None:
    """Resolve the exact point archive recorded in the source job result."""

    cases_root = next(
        (parent for parent in (src_case, *src_case.parents) if parent.name == "cases"),
        None,
    )
    if cases_root is None:
        return None
    try:
        case_slug = src_case.relative_to(cases_root).as_posix()
    except ValueError:
        return None
    result_path = cases_root.parent / "result.json"
    if not result_path.is_file() or result_path.is_symlink():
        return None
    payload = _read_case_continuation_result(cases_root.parent, case_slug)
    if payload is None:
        try:
            payload = _read_continuation_metadata_file(
                result_path,
                label="result.json",
            )
        except ContinuationTransientError:
            return None
    if payload is None:
        return None
    polars = payload.get("polars") if isinstance(payload, dict) else None
    if not isinstance(polars, list):
        return None

    candidates: set[ContinuationEvidenceLocation] = set()
    for polar in polars:
        if not isinstance(polar, dict):
            continue
        for collection_name in ("points", "attempts"):
            points = polar.get(collection_name)
            if not isinstance(points, list):
                continue
            for point in points:
                if not isinstance(point, dict) or point.get("case_slug") != case_slug:
                    continue
                point_aoa = point.get("aoa_deg")
                if (
                    aoa_deg is not None
                    and (
                        not isinstance(point_aoa, (int, float))
                        or not math.isclose(
                            float(point_aoa),
                            float(aoa_deg),
                            rel_tol=0.0,
                            abs_tol=1e-9,
                        )
                    )
                ):
                    continue
                artifacts = point.get("evidence_artifacts")
                if not isinstance(artifacts, list):
                    continue
                for artifact in artifacts:
                    if (
                        not isinstance(artifact, dict)
                        or artifact.get("kind")
                        not in {"engine_bundle", "openfoam_bundle"}
                    ):
                        continue
                    artifact_path = artifact.get("path")
                    metadata = artifact.get("metadata")
                    evidence_base = (
                        metadata.get("evidenceBase")
                        if isinstance(metadata, dict)
                        else None
                    )
                    archive_name: str | None = None
                    if isinstance(artifact_path, str):
                        archived_file = _safe_continuation_evidence_base(
                            src_case,
                            artifact_path,
                        )
                        archive_name = archived_file.name
                        resolved_evidence_dir = archived_file.parent
                    elif isinstance(evidence_base, str):
                        resolved_evidence_dir = _safe_continuation_evidence_base(
                            src_case,
                            evidence_base,
                        )
                    else:
                        continue
                    raw_sha256 = artifact.get("sha256")
                    if raw_sha256 is None:
                        archive_sha256 = None
                    elif isinstance(raw_sha256, str) and re.fullmatch(
                        r"[0-9a-fA-F]{64}",
                        raw_sha256,
                    ):
                        archive_sha256 = raw_sha256
                    else:
                        raise _continuation_permanent(
                            "source result records an invalid evidence archive "
                            f"SHA-256 for {case_slug} at AoA {point_aoa!r}"
                        )
                    raw_size = artifact.get("byte_size")
                    if raw_size is None:
                        archive_size = None
                    elif type(raw_size) is int and raw_size >= 0:
                        archive_size = raw_size
                    else:
                        raise _continuation_permanent(
                            "source result records an invalid evidence archive "
                            f"byte size for {case_slug} at AoA {point_aoa!r}"
                        )
                    candidates.add(
                        ContinuationEvidenceLocation(
                            evidence_dir=resolved_evidence_dir,
                            archive_name=archive_name,
                            archive_sha256=archive_sha256,
                            archive_size=archive_size,
                        )
                    )
    if len(candidates) > 1:
        raise InfrastructureError(
            "source result identifies multiple evidence archives for the exact "
            f"continuation point {case_slug} at AoA {aoa_deg!r}"
        )
    return next(iter(candidates), None)


def _manifest_aoa(evidence_dir: Path) -> float | None:
    manifest = evidence_dir / "evidence_manifest.json"
    if not manifest.is_file() or manifest.is_symlink():
        return None
    try:
        payload = json.loads(manifest.read_text(encoding="utf-8"))
        value = payload.get("aoaDeg") if isinstance(payload, dict) else None
        return float(value) if isinstance(value, (int, float)) else None
    except (OSError, ValueError):
        return None


def _continuation_evidence_dir(
    src_case: Path,
    aoa_deg: float | None,
) -> ContinuationEvidenceLocation:
    recorded = _result_continuation_evidence_dir(src_case, aoa_deg)
    if recorded is not None:
        return recorded
    direct = src_case / "evidence"
    if direct.is_dir():
        return ContinuationEvidenceLocation(evidence_dir=direct)
    if src_case.is_dir() and aoa_deg is not None:
        matches = [
            child / "evidence"
            for child in sorted(src_case.iterdir())
            if child.is_dir()
            and (child / "evidence").is_dir()
            and (
                (manifest_aoa := _manifest_aoa(child / "evidence")) is not None
                and math.isclose(
                    manifest_aoa,
                    float(aoa_deg),
                    rel_tol=0.0,
                    abs_tol=1e-9,
                )
            )
        ]
        if len(matches) > 1:
            raise InfrastructureError(
                "multiple archived evidence directories match the requested "
                f"continuation AoA {aoa_deg:g}"
            )
        if matches:
            return ContinuationEvidenceLocation(evidence_dir=matches[0])
    return ContinuationEvidenceLocation(evidence_dir=direct)


def _finish_staged_continuation(
    src_case: Path,
    dst_case: Path,
    transient_subdir: str,
    *,
    source_description: str,
    corrective_tail_periods: float = 1.0,
    budget_stopped: bool = False,
    source_refined: bool = False,
) -> ContinuationSource:
    dst_t = dst_case / transient_subdir
    transient_start = read_transient_start_marker(dst_t)
    if transient_start is None:
        transient_start = _infer_transient_start(dst_t)
        write_transient_start_marker(dst_t, transient_start)
        logger.warning(
            "continuation: %s has no %s marker; inferred transient start t=%g from the "
            "exact coefficient segment layout",
            dst_t,
            TRANSIENT_START_MARKER,
            transient_start,
        )
    resume_from = _latest_time(dst_t)
    logger.warning(
        "continuation: staged %s %s -> %s (transient %s, start t=%g, resume from "
        "latestTime t=%g)",
        source_description,
        src_case,
        dst_case,
        transient_subdir,
        transient_start,
        resume_from,
    )
    return ContinuationSource(
        transient_subdir=transient_subdir,
        transient_start=transient_start,
        resume_from=resume_from,
        corrective_tail_periods=corrective_tail_periods,
        budget_stopped=budget_stopped,
        source_refined=source_refined or transient_subdir.endswith("_refined"),
    )


def stage_continuation_case(
    src_case: Path,
    dst_case: Path,
    *,
    settings: Settings | None = None,
    aoa_deg: float | None = None,
    expected_engine: EngineIdentity | None = None,
    corrective_tail_periods: int | None = None,
    staged_archive: Path | None = None,
) -> ContinuationSource:
    """Stage a prior trajectory from live state or exact immutable evidence.

    Retention is allowed to remove the mutable OpenFOAM case after publishing
    its authenticated evidence archive.  A stripped case is therefore rebuilt
    only from that archive (local canonical tar.zst, pinned remote generation,
    or legacy tar.gz).  Capacity and provider reachability are retryable;
    missing, corrupt, or incompatible immutable evidence is permanent.
    Continuation never falls back to meshing or a fresh solve.  A caller that
    will execute CFD must pass ``expected_engine`` so source-job, archive, and
    runtime identities are proven equal before any trajectory is copied or
    merged.
    """

    src_case = Path(src_case)
    dst_case = Path(dst_case)
    metadata = _load_continuation_job_metadata(src_case)
    if expected_engine is not None:
        if metadata.engine is not None:
            _require_same_continuation_engine(
                metadata.engine,
                expected_engine,
                source_label="source job",
            )
        elif src_case.exists() or metadata.has_canonical_metadata:
            raise _continuation_permanent(
                "source job has no exact engine identity; continuation cannot "
                "inherit the current runtime implicitly"
            )
        if (
            aoa_deg is not None
            and metadata.case_slug is not None
            and metadata.result is None
            and (src_case.exists() or metadata.has_canonical_metadata)
        ):
            raise _continuation_permanent(
                "source job has no result.json proving the exact continuation "
                f"case and AoA {aoa_deg:g}"
            )
    source_result = _require_exact_source_result_point(metadata, aoa_deg)
    budget_stopped = bool(source_result is not None and any(
        URANS_BUDGET_STOP_MARKER in str(source_result.get(key, "")).lower()
        for key in ("error", "quality_warnings")
    ))
    if expected_engine is not None and metadata.solver is None:
        raise _continuation_permanent(
            "source job has no resolved solver request; continuation cannot infer "
            "a solver from saved case dictionaries"
        )
    source_engine = expected_engine or metadata.engine
    corrective_tail_periods = _continuation_corrective_tail_periods(
        source_result,
        corrective_tail_periods,
    )
    selected_transient_subdir = None
    if source_result is not None:
        recorded_subdir = source_result.get("continuation_transient_subdir")
        if recorded_subdir is not None and not isinstance(recorded_subdir, str):
            raise _continuation_permanent(
                "source result continuation trajectory is not a string"
            )
        selected_transient_subdir = recorded_subdir

    live_error: OpenFOAMError
    if src_case.is_dir():
        try:
            transient_subdir = _validate_restartable_continuation_case(
                src_case,
                selected_transient_subdir,
                source_engine,
                metadata.solver,
            )
        except OpenFOAMError as exc:
            live_error = exc
        else:
            try:
                _copy_case_tree(src_case, dst_case)
            except OSError as exc:
                raise _continuation_transient(
                    f"cannot stage live saved case {src_case}: {exc}"
                ) from exc
            return _finish_staged_continuation(
                src_case,
                dst_case,
                transient_subdir,
                source_description="live saved case",
                corrective_tail_periods=corrective_tail_periods,
                budget_stopped=budget_stopped,
            )
    else:
        live_error = InfrastructureError(
            f"continuation source case directory not found: {src_case} "
            f"(job files cleaned from the engine volume, or wrong job id/slug)"
        )

    stage_root = dst_case.parent / f".{dst_case.name}.continuation-{uuid.uuid4().hex}"
    restored_evidence = stage_root / "evidence"
    staged_case = stage_root / "case"
    transient_subdir: str | None = None

    def validate_restored_evidence(restored: Path) -> None:
        nonlocal transient_subdir
        shutil.rmtree(staged_case, ignore_errors=True)
        _validate_restored_continuation_identity(
            restored,
            aoa_deg=aoa_deg,
            source_engine=metadata.engine,
            expected_engine=expected_engine,
        )
        _materialize_archived_continuation_case(
            restored, staged_case, selected_transient_subdir,
        )
        transient_subdir = _validate_restartable_continuation_case(
            staged_case,
            expected_engine=source_engine,
            source_solver=metadata.solver,
        )

    try:
        evidence_location = _continuation_evidence_dir(src_case, aoa_deg)
        source_description = restore_verified_continuation_evidence(
            evidence_location.evidence_dir,
            restored_evidence,
            settings or get_settings(),
            validate=validate_restored_evidence,
            expected_archive_name=evidence_location.archive_name,
            expected_archive_sha256=evidence_location.archive_sha256,
            expected_archive_size=evidence_location.archive_size,
            staged_archive=staged_archive,
        )
        if transient_subdir is None:  # pragma: no cover - validation contract
            raise InfrastructureError(
                "restored evidence validation did not identify a transient"
            )
        if dst_case.exists() or dst_case.is_symlink():
            if dst_case.is_dir() and not dst_case.is_symlink():
                shutil.rmtree(dst_case)
            else:
                dst_case.unlink()
        dst_case.parent.mkdir(parents=True, exist_ok=True)
        os.replace(staged_case, dst_case)
    except (ContinuationPermanentError, ContinuationTransientError):
        raise
    except (EvidenceCapacityError, EvidenceUnavailableError, OSError) as exc:
        raise _continuation_transient(
            f"continuation source is not restartable ({live_error}); "
            f"immutable evidence restore failed: {exc}"
        ) from exc
    except (EvidenceIntegrityError, EvidenceStoreError, OpenFOAMError) as exc:
        raise _continuation_permanent(
            f"continuation source is not restartable ({live_error}); "
            f"immutable evidence restore failed: {exc}"
        ) from exc
    finally:
        shutil.rmtree(stage_root, ignore_errors=True)

    return _finish_staged_continuation(
        src_case,
        dst_case,
        transient_subdir,
        source_description=source_description,
        corrective_tail_periods=corrective_tail_periods,
        budget_stopped=budget_stopped,
        source_refined=bool(selected_transient_subdir and selected_transient_subdir.endswith("_refined")),
    )


def _make_urans_monitor(
    tcase: Path,
    spec: CaseSpec,
    coeff_start_time: Optional[float] = None,
    *,
    solver_params: Optional[SolverParams] = None,
    settled_max_courant: Optional[float] = None,
    startup_max_delta_t: Optional[float] = None,
    allow_quiet_startup_release: bool = False,
    solver_active_seconds: Callable[[], float | None] | None = None,
    preserve_recovery_numerics: bool = False,
    allow_target_extension: bool = True,
) -> Callable[[], None]:
    configured_max_courant = (
        solver_params.transient_max_courant
        if solver_params is not None
        else settled_max_courant
    )
    impulse_recovery_armed = (
        tcase / URANS_IMPULSE_RECOVERY_MARKER
    ).is_file()
    if impulse_recovery_armed and not preserve_recovery_numerics:
        _restore_urans_impulse_recovery(
            tcase,
            fallback_max_delta_t=startup_max_delta_t,
            configured_max_courant=configured_max_courant,
        )
    state: dict[str, object] = {
        "cadence_period": None,
        "target_period": None,
        "stop_requested": False,
        "impulse_recovery_armed": impulse_recovery_armed,
    }

    live_reader = None

    def monitor() -> None:
        nonlocal live_reader
        coeff_files = _transient_coeff_selection(tcase, coeff_start_time)
        if not coeff_files:
            return
        if live_reader is None and solver_active_seconds is not None:
            try:
                active = solver_active_seconds()
                eligible = (
                    active is not None
                    and math.isfinite(active)
                    and active >= URANS_FORCE_HISTORY_REUSE_MIN_ACTIVE_SECONDS
                )
            except Exception:  # Timing must never disable the ordinary monitor.
                eligible = False
            if eligible:
                from .postprocess.live_coefficients import LiveCoefficientReader

                live_reader = LiveCoefficientReader()
        window = stable_two_period_window
        if live_reader is not None:
            window = partial(window, live_reader=live_reader)
        result = window(
            coeff_files,
            speed=spec.speed,
            chord=spec.chord,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
            frame_times=_numeric_time_dirs(tcase),
            discard_fraction=0.0,
            min_frames_per_cycle=URANS_MIN_FRAMES_PER_CYCLE,
        )
        period = result.period_s
        if (
            allow_quiet_startup_release
            and solver_params is not None
            and solver_params.force_transient
            and solver_params.urans_fidelity == UransFidelity.full
            and not state.get("courant_released")
            and not state.get("impulse_recovery_armed")
            and settled_max_courant is not None
            and URANS_STARTUP_MAX_COURANT < float(settled_max_courant) <= 4.0
            and startup_max_delta_t is not None
            and math.isfinite(startup_max_delta_t)
            and startup_max_delta_t > 0
            and coefficient_invalid_value_times(coeff_files).size == 0
        ):
            quiet_history = compute_force_history(
                coeff_files,
                spec.speed,
                spec.chord,
                solver_params.transient_discard_fraction,
                alpha_deg=spec.aoa_deg,
                section_thickness_ratio=spec.section_thickness_ratio,
            )
            initial_period = physics.shedding_period(
                spec.speed, spec.chord, strouhal=TRANSIENT_INITIAL_STROUHAL
            )
            startup_observation = 2.0 * initial_period
            if (
                is_no_shedding(quiet_history)
                and quiet_history.t[-1] - quiet_history.t[0] >= startup_observation
            ):
                _set_control_dict_entries(
                    tcase / "system" / "controlDict",
                    {
                        "maxCo": float(settled_max_courant),
                        "maxDeltaT": min(
                            startup_max_delta_t,
                            STARTUP_MAX_DELTA_T_FACTOR * initial_period / 5000.0,
                        ) * (
                            float(settled_max_courant) / URANS_STARTUP_MAX_COURANT
                        ),
                        "runTimeModifiable": True,
                    },
                )
                state["courant_released"] = True
        if period is not None and period > 0 and math.isfinite(period):
            previous = state.get("cadence_period")
            if previous is None or abs(float(previous) - period) / max(period, 1e-12) > 0.15:
                write_interval = period / URANS_FRAME_WRITE_PER_CYCLE
                cadence_entries: dict[str, object] = {
                    "writeInterval": write_interval,
                    "runTimeModifiable": True,
                }
                # A tentative force cadence is enough to request denser field
                # writes, but not enough to relax the conservative physical
                # timestep.  Keep the startup maxDeltaT until the same two
                # periods also carry the required publishable field frames.
                if result.ok and not state.get("impulse_recovery_armed") and not preserve_recovery_numerics:
                    cadence_entries["maxDeltaT"] = write_interval
                _set_control_dict_entries(
                    tcase / "system" / "controlDict",
                    cadence_entries,
                )
                state["cadence_period"] = period
        quality_recovery_candidate = any(
            marker in result.reason.lower()
            for marker in (
                "impulsive discontinuity",
                "high-frequency burst",
                "numerically noisy",
            )
        )
        if quality_recovery_candidate and not state.get("impulse_recovery_armed"):
            _arm_urans_impulse_recovery(
                tcase,
                result,
                startup_max_delta_t=startup_max_delta_t,
                configured_max_courant=configured_max_courant,
            )
            # Changing live dictionaries can itself contaminate a few boundary
            # samples.  Forget all earlier certification and require a fresh,
            # clean suffix under the tighter numerics.  Once this rung is
            # armed, never release the conservative Courant ceiling again in
            # the same physical chunk.
            state["impulse_recovery_armed"] = True
            state["courant_released"] = False
            state["stable_since"] = None
        if result.ok and result.stable and period is not None and period > 0:
            # Every physical chunk starts conservatively.  Only a measured,
            # repeatable tail may release the configured production Courant
            # ceiling; startup bursts therefore cannot be amplified by a
            # large adaptive timestep, while an already-settled continuation
            # returns to normal throughput at its first monitor poll.
            if (
                settled_max_courant is not None
                and math.isfinite(float(settled_max_courant))
                and float(settled_max_courant) > 0
                and not state.get("courant_released")
                and not state.get("impulse_recovery_armed")
            ):
                _set_control_dict_entries(
                    tcase / "system" / "controlDict",
                    {
                        "maxCo": float(settled_max_courant),
                        "runTimeModifiable": True,
                    },
                )
                state["courant_released"] = True
            # Certification clock: retention is measured from the START of the
            # first stable two-period window. The stop only fires once both the
            # tier target (+ margin) and the period estimator's independent-half
            # evidence floor are present — never at bare detection, which kept
            # startup-adjacent periods and was rejected downstream.
            stable_since = state.get("stable_since")
            if stable_since is None and result.window_start is not None:
                stable_since = float(result.window_start)
                state["stable_since"] = stable_since
            if stable_since is not None:
                required_end = float(stable_since) + (
                    _early_stop_certification_cycles(solver_params) * period
                )
                latest = _latest_time(tcase)
                if result.ok and latest + 1e-9 >= required_end and not state.get("stop_requested"):
                    _write_early_stop_marker(tcase, result, retain_from=float(stable_since))
                    _set_control_dict_entries(
                        tcase / "system" / "controlDict",
                        {"stopAt": "writeNow", "runTimeModifiable": True},
                    )
                    state["stop_requested"] = True
                elif allow_target_extension:
                    target_period = state.get("target_period")
                    if target_period is None or abs(float(target_period) - period) / max(period, 1e-12) > 0.15:
                        extended_end = max(required_end, latest + period)
                        _set_control_dict_entries(
                            tcase / "system" / "controlDict",
                            {
                                "endTime": extended_end,
                                "runTimeModifiable": True,
                            },
                        )
                        update_march_budget_target(tcase, extended_end)
                        state["target_period"] = period
        else:
            # Stability lost (or never established): restart the certification
            # clock so a transient wobble cannot count toward retention.
            state["stable_since"] = None

    return monitor


def evaluate_urans_quality(
    case_dir: Path,
    history: Optional[ForceHistory],
    speed: float,
    chord: float,
    min_cycles: float = URANS_MIN_RETAINED_CYCLES,
    min_frames_per_cycle: float = URANS_MIN_FRAMES_PER_CYCLE,
    min_no_shedding_observation_s: Optional[float] = None,
    no_shedding_history: Optional[ForceHistory] = None,
    no_shedding_history_authoritative: bool = False,
) -> UransQuality:
    # No-shedding first: a symmetric airfoil at alpha~0 (or any weakly-loaded
    # point) escalated to URANS runs a physically steady transient. Its force
    # history exists and its time-average IS the physical answer, so accept the
    # steady-equivalent mean and never auto-refine (auto-refining a non-shedding
    # case is pointless and copies a degenerate retained window). This must be
    # decided from the fluctuation amplitude, not from the presence of a
    # (possibly spurious) FFT peak on numerical noise.
    # ``history`` may be the compact trailing integer-period publication
    # window.  A locally quiet phase of a real, slowly modulated wake can look
    # amplitude-flat there even though the complete physical slow-period tail
    # is not.  When the caller supplies that byte-backed tail, it exclusively
    # owns the steady-vs-shedding decision; the compact history continues to
    # own periodic coefficient/period grading.
    # A live caller that has parsed raw coefficient evidence supplies an
    # authoritative terminal no-shedding witness.  `None` in that mode means
    # the raw source was corrupt/incomplete, not "fall back to a shorter
    # display history".  Direct/unit callers keep the legacy fallback unless
    # they explicitly opt into the raw-evidence contract.
    steady_decision_history = (
        no_shedding_history
        if no_shedding_history_authoritative
        else (no_shedding_history if no_shedding_history is not None else history)
    )
    if (
        steady_decision_history is not None
        and len(steady_decision_history.t) >= 2
        and is_no_shedding(steady_decision_history)
    ):
        retained_start = float(steady_decision_history.t[0])
        retained_end = float(steady_decision_history.t[-1])
        retained_span = max(0.0, retained_end - retained_start)
        if min_no_shedding_observation_s is None:
            required_span = _no_shedding_min_observation_s(speed, chord)
        else:
            try:
                required_span = float(min_no_shedding_observation_s)
            except (TypeError, ValueError):
                required_span = math.inf
        if (
            not math.isfinite(required_span)
            or required_span < 0
            or retained_span + 1e-9 < required_span
        ):
            return UransQuality(
                ok=False,
                can_refine=False,
                no_shedding=False,
                reason=(
                    "URANS quality could not be measured: "
                    f"{URANS_APPARENT_FLAT_OBSERVATION_MARKER} "
                    f"{retained_span:.6g}s, below the physical "
                    f"slow-shedding observation horizon {required_span:.6g}s."
                ),
                measured_period_s=None,
                retained_cycles=0.0,
                retained_frame_count=_field_frame_count(
                    case_dir, retained_start, retained_end
                ),
                frames_per_cycle=0.0,
                retained_start_time=retained_start,
                retained_end_time=retained_end,
            )
        return UransQuality(
            ok=True,
            can_refine=False,
            no_shedding=True,
            reason=(
                "URANS steady (no vortex shedding): time-averaged coefficients "
                "are the physical answer."
            ),
            measured_period_s=None,
            retained_cycles=0.0,
            retained_frame_count=_field_frame_count(case_dir, retained_start, retained_end),
            frames_per_cycle=0.0,
            retained_start_time=retained_start,
            retained_end_time=retained_end,
        )
    if history is None or history.strouhal <= 0 or speed <= 0 or chord <= 0 or len(history.t) < 2:
        return UransQuality(
            ok=False,
            can_refine=False,
            reason="URANS quality could not be measured: missing or flat shedding history.",
        )
    measured_period = chord / (history.strouhal * speed)
    retained_start = float(history.t[0])
    retained_end = float(history.t[-1])
    retained_span = max(0.0, retained_end - retained_start)
    retained_cycles = retained_span / measured_period if measured_period > 0 else 0.0
    frame_count = _field_frame_count(case_dir, retained_start, retained_end)
    frames_per_cycle = frame_count / retained_cycles if retained_cycles > 0 else 0.0
    eps = 1e-9
    too_short = retained_cycles + eps < min_cycles
    too_sparse = frames_per_cycle + eps < min_frames_per_cycle
    if not too_short and not too_sparse:
        return UransQuality(
            ok=True,
            can_refine=False,
            reason="URANS quality target met.",
            measured_period_s=measured_period,
            retained_cycles=retained_cycles,
            retained_frame_count=frame_count,
            frames_per_cycle=frames_per_cycle,
            retained_start_time=retained_start,
            retained_end_time=retained_end,
        )
    parts = []
    if too_short:
        parts.append(f"retained cycles {retained_cycles:.2f} < {min_cycles:.2f}")
    if too_sparse:
        parts.append(f"frames/cycle {frames_per_cycle:.2f} < {min_frames_per_cycle:.2f}")
    return UransQuality(
        ok=False,
        can_refine=True,
        reason="; ".join(parts),
        measured_period_s=measured_period,
        retained_cycles=retained_cycles,
        retained_frame_count=frame_count,
        frames_per_cycle=frames_per_cycle,
        retained_start_time=retained_start,
        retained_end_time=retained_end,
    )


def _precalc_stationarity_unavailable(
    quality: UransQuality,
    detail: str,
    *,
    period_s: Optional[float] = None,
    allow_continuation: bool = True,
    clean_cycle_audit: Optional[CleanCycleAudit] = None,
) -> UransQuality:
    """Fail a mandatory precalc stationarity grade closed.

    Preserve the force-history measurements, but authorize a corrective
    same-case chunk only when a real measured period can size its cadence.
    Full fidelity never reaches this helper.
    """
    valid_period = next(
        (
            float(candidate)
            for candidate in (period_s, quality.measured_period_s)
            if candidate is not None
            and math.isfinite(candidate)
            and candidate > 0
        ),
        None,
    )
    reason = (
        "URANS established-oscillation stationarity verdict unavailable: "
        f"{detail}"
    )
    if quality.reason:
        reason = f"{reason}; prior force-history grade: {quality.reason}"
    return UransQuality(
        ok=False,
        can_refine=allow_continuation and valid_period is not None,
        reason=reason,
        measured_period_s=valid_period,
        retained_cycles=quality.retained_cycles,
        retained_frame_count=quality.retained_frame_count,
        frames_per_cycle=quality.frames_per_cycle,
        retained_start_time=quality.retained_start_time,
        retained_end_time=quality.retained_end_time,
        no_shedding=quality.no_shedding,
        clean_cycle_audit=clean_cycle_audit or quality.clean_cycle_audit,
    )


@dataclass(frozen=True)
class _PrecalcCertifiedWindow:
    """One byte-backed preliminary-URANS certification view.

    ``source_series`` retains the complete merged coefficient trajectory for
    evidence/frame interpolation.  ``certified_series`` is the exact trailing
    window that owns the published coefficient means.  ``stationarity_stats``
    normally aliases those certified-tail statistics; only a monotonic short
    slice uses the longer retained trajectory to distinguish persistent
    relaxation from a bounded slow modulation.  Keeping both byte-backed
    views in one object prevents live grading and finalization from silently
    choosing different evidence.
    """

    source_series: tuple
    certified_series: tuple
    source_estimate: PeriodEstimate
    certified_estimate: PeriodEstimate
    stats: PeriodWindowStats
    stationarity_stats: PeriodWindowStats
    total_retained_cycles: float
    clean_cycle_audit: Optional[CleanCycleAudit]


class _PrecalcCertifiedWindowUnavailable(RuntimeError):
    """Structured fail-closed result from preliminary window selection."""

    def __init__(
        self,
        detail: str,
        *,
        period_s: Optional[float] = None,
        allow_continuation: bool = True,
        clean_cycle_audit: Optional[CleanCycleAudit] = None,
    ) -> None:
        super().__init__(detail)
        self.detail = detail
        self.period_s = period_s
        self.allow_continuation = allow_continuation
        self.clean_cycle_audit = clean_cycle_audit


def _cycle_certificate_disposition(
    cycle,
    *,
    selected_start: float | None,
) -> UransCycleDisposition:
    """Map reducer-local cycle evidence into the stable engine contract.

    A terminal clean suffix is the only selected data.  Earlier clean cycles
    are explicitly marked ``startup`` rather than silently disappearing, so a
    later reducer/UI can show why the published mean starts where it does.
    """
    if cycle.clean and selected_start is not None and cycle.start + 1e-10 >= selected_start:
        return UransCycleDisposition.selected
    if cycle.clean:
        return UransCycleDisposition.startup
    reasons = (*cycle.hard_reasons, *cycle.soft_reasons)
    lowered = " ".join(reasons).lower()
    if "frame" in lowered or "phase gap" in lowered or "sample" in lowered:
        return UransCycleDisposition.insufficient_frames
    if "high-frequency" in lowered or "noise" in lowered:
        return UransCycleDisposition.numerically_noisy
    if cycle.hard_reasons:
        return UransCycleDisposition.hard_corrupt
    return UransCycleDisposition.settling_outlier


def _urans_cycle_certificate(
    audit: CleanCycleAudit,
    *,
    publishable: bool | None = None,
) -> UransCycleCertificate:
    """Build the transport certificate without mutating raw solver evidence."""
    certified = audit.certified and publishable is not False
    selected_start = audit.selected_start if certified else None
    selected_cycles = [
        cycle
        for cycle in audit.cycles
        if cycle.clean
        and selected_start is not None
        and cycle.start + 1e-10 >= selected_start
    ]
    return UransCycleCertificate(
        reducer_version=CLEAN_CYCLE_CERTIFICATION_VERSION,
        period_s=audit.period_s,
        phase_samples=audit.phase_samples,
        required_clean_cycles=audit.required_clean_cycles,
        terminal_clean_cycles=audit.terminal_clean_cycles,
        selected_cycle_start_index=(
            selected_cycles[0].index if selected_cycles else None
        ),
        certified=certified,
        cadence_adjusted=audit.cadence_adjusted,
        cycles=[
            UransCycleCertificateCycle(
                index=cycle.index,
                t_start=cycle.start,
                t_end=cycle.end,
                coefficient_samples=cycle.samples,
                field_frames=cycle.frames or 0,
                phase_max_gap=cycle.phase_gap,
                phase_shift_bins=abs(cycle.phase_shift_bins),
                cl_mean=cycle.cl_mean,
                cd_mean=cycle.cd_mean,
                cm_mean=cycle.cm_mean,
                cl_shape_error=cycle.cl_shape_error,
                cd_shape_error=cycle.cd_shape_error,
                cm_shape_error=cycle.cm_shape_error,
                cl_amplitude_deviation=cycle.cl_amplitude_deviation,
                cd_amplitude_deviation=cycle.cd_amplitude_deviation,
                cm_amplitude_deviation=cycle.cm_amplitude_deviation,
                cl_high_frequency=cycle.cl_high_frequency,
                cd_high_frequency=cycle.cd_high_frequency,
                cm_high_frequency=cycle.cm_high_frequency,
                disposition=_cycle_certificate_disposition(
                    cycle,
                    selected_start=selected_start,
                ),
                reasons=[*cycle.hard_reasons, *cycle.soft_reasons],
            )
            for cycle in audit.cycles
        ],
    )


def _evidence_backed_cycle_certificate(
    audit: CleanCycleAudit | None,
    *,
    publishable: bool | None = None,
) -> UransCycleCertificate | None:
    """Return a transport certificate only when actual field times were seen.

    Coefficient-only unit fixtures are intentionally a separate synthetic
    mode.  They can exercise period math but must not serialize a deceptive
    `field_frames=0` production certificate.  Real case/archive inputs carry
    an OpenFOAM control dictionary and therefore produce integer frame counts
    (including an honest zero when the field recorder failed).
    """
    if audit is None or any(cycle.frames is None for cycle in audit.cycles):
        return None
    return _urans_cycle_certificate(audit, publishable=publishable)


def _clean_cycle_tail_for_case(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    *,
    early_stopped: bool,
):
    """Return the exact clean tail plus a diagnostic audit when available.

    The engine never promotes a periodic result from a whole-history average.
    This helper gives live grading and finalization the identical source
    selection: the current retained trajectory, actual written field times,
    and the fidelity-specific 3/5 clean-cycle floor.
    """
    if not coeff_paths:
        return None, None, None
    source = coefficient_series(coeff_paths)
    t_all, cl_all, cd_all, cm_all = source
    invalid_coefficient_times = coefficient_invalid_value_times(coeff_paths)
    candidate = (
        _early_stop_retained_series(case_dir, t_all, cl_all, cd_all, cm_all)
        if early_stopped
        else discard_startup(
            t_all,
            cl_all,
            cd_all,
            cm_all,
            fraction=solver_params.transient_discard_fraction,
        )
    )
    t_c, cl_c, cd_c, cm_c = candidate
    fidelity = solver_params.urans_fidelity.value
    required_cycles = clean_cycle_minimum(fidelity)
    if not _has_openfoam_case_evidence(case_dir):
        # Unit-level coefficient fixtures deliberately have no OpenFOAM case or
        # field-state source.  Preserve that explicit synthetic-test mode as
        # "frame evidence unavailable" rather than pretending coefficient
        # samples are field frames.  Every real/live/archive case contains its
        # frozen controlDict, so a real empty numeric-time set remains a hard
        # missing-frame failure below.
        return None, None, source
    frame_times = _numeric_time_dirs(case_dir)
    transient_origin = read_transient_start_marker(case_dir)
    physical_latest = max(
        float(t_all[-1]),
        max(frame_times) if frame_times else float("-inf"),
    )
    tail = clean_periodic_tail(
        t_c,
        cl_c,
        cd_c,
        cm_c,
        speed=spec.speed,
        chord=spec.chord,
        required_cycles=required_cycles,
        fidelity=fidelity,
        frame_times=frame_times,
        min_frames_per_cycle=URANS_MIN_FRAMES_PER_CYCLE,
        alpha_deg=spec.aoa_deg,
        section_thickness_ratio=spec.section_thickness_ratio,
        recovery_origin_time=transient_origin,
        recovery_latest_time=physical_latest,
        invalid_coefficient_times=invalid_coefficient_times,
    )
    if tail is not None:
        return tail, tail.audit, source
    # A failed tail still needs a visible, immutable audit.  Do not make up a
    # cadence if it cannot be measured; explicit null then fails closed at the
    # control plane rather than looking like a certificate.
    estimate = estimate_period(
        t_c,
        cl_c,
        speed=spec.speed,
        chord=spec.chord,
        alpha_deg=spec.aoa_deg,
        section_thickness_ratio=spec.section_thickness_ratio,
    )
    if estimate is None or estimate.ambiguous:
        estimate = terminal_period_estimate(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            speed=spec.speed,
            chord=spec.chord,
            required_cycles=required_cycles,
            fidelity=fidelity,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
        )
    if estimate is None or estimate.period_s <= 0 or not math.isfinite(estimate.period_s):
        return None, None, source
    audit = audit_period_cycles(
        t_c,
        cl_c,
        cd_c,
        cm_c,
        estimate.period_s,
        fidelity=fidelity,
        required_cycles=required_cycles,
        frame_times=frame_times,
        min_frames_per_cycle=URANS_MIN_FRAMES_PER_CYCLE,
        invalid_coefficient_times=invalid_coefficient_times,
    )
    audit = with_clean_cycle_recovery_progress(
        audit,
        origin_time=transient_origin,
        latest_time=physical_latest,
    )
    return None, audit, source


def _has_openfoam_case_evidence(case_dir: Path) -> bool:
    """Whether this is a real/archive case rather than a coefficient fixture."""
    return (case_dir / "system" / "controlDict").is_file()


def _precalc_certified_window(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    *,
    early_stopped: bool,
) -> _PrecalcCertifiedWindow:
    """Select and grade the exact preliminary-URANS certification window.

    A same-case continuation keeps startup in immutable evidence.  Once a
    stable tail exists, only the trailing 4.5-cycle certification horizon owns
    the published means.  A short horizon can, however, reverse the established
    verdict in both directions: one monotonic phase of a bounded modulation
    looks like drift, while the late part of an exponential relaxation can
    slip below the absolute trend floor.  For only those monotonic-tail cases,
    the complete retained byte-backed trajectory adjudicates whether the
    motion is bounded or persistently relaxing; it never replaces the tail's
    coefficient statistics.  Early-stopped cases already carry a monitor-
    pinned stable interval and need no such offline adjudication.  Both the
    live controller and finalizer call this function.
    """

    if not coeff_paths:
        raise _PrecalcCertifiedWindowUnavailable(
            "coefficient evidence is missing",
            allow_continuation=False,
        )

    source_series = coefficient_series(coeff_paths)
    t_all, cl_all, cd_all, cm_all = source_series
    if early_stopped:
        selected = _early_stop_retained_series(
            case_dir, t_all, cl_all, cd_all, cm_all
        )
    else:
        selected = discard_startup(
            t_all,
            cl_all,
            cd_all,
            cm_all,
            fraction=solver_params.transient_discard_fraction,
        )
    t_c, cl_c, cd_c, cm_c = selected
    source_estimate = estimate_period(
        t_c,
        cl_c,
        speed=spec.speed,
        chord=spec.chord,
        alpha_deg=spec.aoa_deg,
        section_thickness_ratio=spec.section_thickness_ratio,
    )
    if (
        not early_stopped
        and (source_estimate is None or source_estimate.ambiguous)
    ):
        clean_tail = clean_periodic_tail(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            speed=spec.speed,
            chord=spec.chord,
            required_cycles=_early_stop_certification_cycles(solver_params),
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
        )
        if clean_tail is not None:
            selected = clean_tail.series
            t_c, cl_c, cd_c, cm_c = selected
            # Re-run through the pipeline-owned estimator so live grading,
            # monkeypatched failure guards, and finalization share one verdict.
            source_estimate = estimate_period(
                t_c,
                cl_c,
                speed=spec.speed,
                chord=spec.chord,
                alpha_deg=spec.aoa_deg,
                section_thickness_ratio=spec.section_thickness_ratio,
            )
    strict_cycle_evidence = _has_openfoam_case_evidence(case_dir)
    clean_tail, clean_audit, _clean_source = _clean_cycle_tail_for_case(
        case_dir,
        coeff_paths,
        spec,
        solver_params,
        early_stopped=early_stopped,
    )
    if strict_cycle_evidence and (clean_tail is None or clean_audit is None):
        raise _PrecalcCertifiedWindowUnavailable(
            "no terminal clean-cycle suffix with 20 coefficient samples and 20 field frames per cycle",
            period_s=(
                source_estimate.period_s
                if source_estimate is not None
                and source_estimate.period_s is not None
                and math.isfinite(source_estimate.period_s)
                else None
            ),
            clean_cycle_audit=clean_audit,
        )
    if clean_tail is not None and (source_estimate is None or source_estimate.ambiguous):
        source_estimate = clean_tail.estimate
    if source_estimate is None:
        raise _PrecalcCertifiedWindowUnavailable(
            "no corroborated shedding period"
        )
    source_period = source_estimate.period_s
    if (
        source_period is None
        or not math.isfinite(source_period)
        or source_period <= 0
    ):
        raise _PrecalcCertifiedWindowUnavailable(
            "no valid shedding period",
            period_s=source_period,
            allow_continuation=False,
        )

    certified_estimate = clean_tail.estimate if clean_tail is not None else source_estimate
    certified_series = clean_tail.series if clean_tail is not None else selected
    total_retained_cycles = (
        float(clean_audit.terminal_clean_cycles)
        if clean_audit is not None
        else 0.0
    )
    # Legacy pre-v2 trailing-window code remains below only as a compatibility
    # reference for older diagnostic tests.  New evidence always owns the
    # exact 3-cycle terminal clean suffix selected above; it must never be
    # replaced by a longer whole-history or arbitrary 4.5-cycle window.
    if not early_stopped and clean_tail is None:
        certification_cycles = _early_stop_certification_cycles(solver_params)
        available_span = float(t_c[-1]) - float(t_c[0])
        positive_steps = sorted(
            step
            for left, right in zip(t_c, t_c[1:])
            if math.isfinite(step := float(right) - float(left)) and step > 0
        )
        # The clean-tail selector and the finalizer independently corroborate
        # period length.  Their sub-sample estimates may differ by less than
        # one stored coefficient interval even though the interpolated window
        # contains the requested physical horizon.  Treat one median sample as
        # boundary resolution, never as an extra physical period.
        sample_resolution = (
            positive_steps[len(positive_steps) // 2]
            if positive_steps
            else 0.0
        )
        span_epsilon = max(
            1e-9,
            abs(float(t_c[-1])) * 1e-9,
            sample_resolution,
        )
        required_span = certification_cycles * float(source_period)
        if available_span + span_epsilon < required_span:
            raise _PrecalcCertifiedWindowUnavailable(
                (
                    "trailing certification window spans "
                    f"{available_span / float(source_period):.2f} measured periods; "
                    f"need >= {certification_cycles:g}"
                ),
                period_s=float(source_period),
            )
        provisional = trailing_period_series(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            float(source_period),
            certification_cycles,
        )
        trailing_estimate = estimate_period(
            provisional[0],
            provisional[1],
            speed=spec.speed,
            chord=spec.chord,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
        )
        if trailing_estimate is None:
            raise _PrecalcCertifiedWindowUnavailable(
                "no corroborated shedding period in the trailing certification window",
                period_s=float(source_period),
            )
        trailing_period = trailing_estimate.period_s
        if (
            trailing_period is None
            or not math.isfinite(trailing_period)
            or trailing_period <= 0
        ):
            raise _PrecalcCertifiedWindowUnavailable(
                "no valid shedding period in the trailing certification window",
                period_s=trailing_period,
                allow_continuation=False,
            )
        required_span = certification_cycles * float(trailing_period)
        if available_span + span_epsilon < required_span:
            raise _PrecalcCertifiedWindowUnavailable(
                (
                    "trailing certification window spans "
                    f"{available_span / float(trailing_period):.2f} measured periods; "
                    f"need >= {certification_cycles:g}"
                ),
                period_s=float(trailing_period),
            )
        certified_series = trailing_period_series(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            float(trailing_period),
            certification_cycles,
        )
        certified_estimate = trailing_estimate
        total_retained_cycles = float(
            math.floor(available_span / float(trailing_period) + 1e-9)
        )

    t_cert, cl_cert, cd_cert, cm_cert = certified_series
    stats = period_window_stats(
        t_cert,
        cl_cert,
        cd_cert,
        cm_cert,
        certified_estimate.period_s,
        drift_tolerance=solver_params.urans_drift_tolerance,
        established_oscillation=True,
        period_stable=not certified_estimate.ambiguous,
    )
    if stats is None:
        raise _PrecalcCertifiedWindowUnavailable(
            "no whole-period statistics",
            period_s=certified_estimate.period_s,
        )

    stationarity_stats = stats
    if not early_stopped and clean_tail is None:
        cycle_mean_net_fraction = 0.0
        if len(stats.cycle_means) >= 2:
            drift_scale = max(
                abs(stats.cl.mean),
                abs(stats.cl.std),
                DRIFT_ABS_FLOOR,
            )
            cycle_mean_net_fraction = (
                abs(stats.cycle_means[-1] - stats.cycle_means[0])
                / drift_scale
            )
        tail_reason = stats.stationary_reason.lower()
        tail_is_cycle_mean_trend = (
            not stats.stationary
            and (
                "cycle means trend" in tail_reason
                or "cycle means drift" in tail_reason
            )
        )
        tail_has_resolved_subfloor_drift = (
            stats.stationary
            and len(stats.cycle_means) >= ESTABLISHED_MIN_CYCLES
            and (
                all(
                    b > a
                    for a, b in zip(
                        stats.cycle_means,
                        stats.cycle_means[1:],
                    )
                )
                or all(
                    b < a
                    for a, b in zip(
                        stats.cycle_means,
                        stats.cycle_means[1:],
                    )
                )
            )
            and cycle_mean_net_fraction
            >= PRECALC_SHORT_TAIL_CONTEXT_FRACTION
        )
        if tail_is_cycle_mean_trend or tail_has_resolved_subfloor_drift:
            source_stats = period_window_stats(
                t_c,
                cl_c,
                cd_c,
                cm_c,
                source_estimate.period_s,
                drift_tolerance=solver_params.urans_drift_tolerance,
                established_oscillation=True,
                period_stable=not source_estimate.ambiguous,
            )
            if source_stats is None:
                raise _PrecalcCertifiedWindowUnavailable(
                    "retained-context stationarity statistics unavailable",
                    period_s=source_estimate.period_s,
                )
            # A longer trajectory may rescue a short monotonic slice only by
            # proving bounded trendless modulation through the unchanged
            # established-oscillation gate.  Conversely, it rejects a tail
            # whose finite monotone relaxation was merely hidden by the 2%
            # numerical trend floor.  Amplitude growth and period ambiguity
            # never enter this override path.
            stationarity_stats = source_stats
    return _PrecalcCertifiedWindow(
        source_series=source_series,
        certified_series=certified_series,
        source_estimate=source_estimate,
        certified_estimate=certified_estimate,
        stats=stats,
        stationarity_stats=stationarity_stats,
        total_retained_cycles=total_retained_cycles,
        clean_cycle_audit=clean_audit,
    )


def _grade_precalc_established_oscillation(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    quality: UransQuality,
    *,
    early_stopped: bool,
) -> UransQuality:
    """Apply the final precalc stationarity contract while continuation is live.

    Previously ``_run_transient_attempt`` accepted any dense three-period
    signal, and the established-oscillation verdict was discovered only during
    ``_finalize_outcome`` — after the controller had lost its opportunity to
    keep integrating the same case.  Reuse the exact ``period_window_stats``
    gate here so sparse or still-relaxing windows feed the continuation loop.
    """
    if (
        solver_params.urans_fidelity != UransFidelity.precalc
        or quality.no_shedding
    ):
        return quality
    apparent_flat = (
        URANS_APPARENT_FLAT_OBSERVATION_MARKER in quality.reason.lower()
    )
    # An amplitude-flat trace below the physical observation floor ordinarily
    # belongs to guessed-period acquisition.  A restart-local ForceHistory can,
    # however, carry that marker while ``coeff_paths`` already owns a much
    # longer merged same-case trajectory.  That local verdict may be replaced
    # only by strong merged evidence below; missing evidence keeps the original
    # acquisition state byte-for-byte.
    if apparent_flat and not coeff_paths:
        return quality
    period: Optional[float] = quality.measured_period_s
    try:
        certified = _precalc_certified_window(
            case_dir,
            coeff_paths,
            spec,
            solver_params,
            early_stopped=early_stopped,
        )
        period = certified.certified_estimate.period_s
        if apparent_flat:
            # Spectral repeatability alone is not enough: a tiny numerical
            # ripple can have an impeccable autocorrelation peak.  Require both
            # independent merged halves to agree AND the complete retained
            # merged signal to exceed the existing physical no-shedding
            # amplitude floor before the local marker may be overridden.
            if certified.source_estimate.ambiguous:
                return quality
            try:
                merged_history = compute_force_history(
                    coeff_paths,
                    spec.speed,
                    spec.chord,
                    (
                        0.0
                        if early_stopped
                        else solver_params.transient_discard_fraction
                    ),
                    target_cycles=int(
                        _early_stop_retained_cycles(solver_params)
                        if early_stopped
                        else solver_params.urans_min_periods
                    ),
                    alpha_deg=spec.aoa_deg,
                    section_thickness_ratio=spec.section_thickness_ratio,
                )
            except Exception:  # noqa: BLE001
                # In-flight restart evidence may be partial; keep acquisition.
                return quality
            if is_no_shedding(merged_history):
                return quality
        stats = certified.stats
        stationarity_stats = certified.stationarity_stats
    except _PrecalcCertifiedWindowUnavailable as exc:
        if apparent_flat:
            return quality
        return _precalc_stationarity_unavailable(
            quality,
            exc.detail,
            period_s=(
                exc.period_s
                if exc.period_s is not None
                else quality.measured_period_s
            ),
            allow_continuation=exc.allow_continuation,
            clean_cycle_audit=exc.clean_cycle_audit,
        )
    except Exception as exc:  # noqa: BLE001 - fail closed; log retains the diagnostic
        logger.warning(
            "precalc established-oscillation grading failed for %s",
            case_dir,
            exc_info=True,
        )
        return _precalc_stationarity_unavailable(
            quality,
            f"grading error ({type(exc).__name__})",
            period_s=period,
        )

    retained_cycles = max(
        float(stats.whole_periods),
        certified.total_retained_cycles,
    )
    # Media is published from exactly the last min(3, K) whole periods (see
    # frame_target_times in _finalize_outcome). Grade that same real-evidence
    # window: sparse startup states outside the published player must not
    # permanently dilute a dense, usable tail.
    frame_cycles = float(min(URANS_FRAME_SPAN_PERIODS, stats.whole_periods))
    frame_start = stats.window_end - frame_cycles * stats.period_s
    frame_count = _field_frame_count(case_dir, frame_start, stats.window_end)
    frames_per_cycle = frame_count / frame_cycles if frame_cycles > 0 else 0.0
    target = float(apply_urans_fidelity(solver_params).urans_min_periods)
    eps = 1e-9
    too_short = retained_cycles + eps < target
    too_sparse = frames_per_cycle + eps < URANS_MIN_FRAMES_PER_CYCLE
    parts: list[str] = []
    if too_short:
        parts.append(f"retained cycles {retained_cycles:.2f} < {target:.2f}")
    if too_sparse:
        parts.append(
            f"frames/cycle {frames_per_cycle:.2f} < {URANS_MIN_FRAMES_PER_CYCLE:.2f}"
        )
    if not stationarity_stats.stationary:
        parts.append(
            "URANS window not stationary (precalc established-oscillation test): "
            f"{stationarity_stats.stationary_reason}"
        )
    ok = not parts
    return UransQuality(
        ok=ok,
        can_refine=not ok,
        reason="URANS quality target met." if ok else "; ".join(parts),
        measured_period_s=stats.period_s,
        retained_cycles=retained_cycles,
        retained_frame_count=frame_count,
        frames_per_cycle=frames_per_cycle,
        retained_start_time=stats.window_start,
        retained_end_time=stats.window_end,
        clean_cycle_audit=certified.clean_cycle_audit,
    )


APERIODIC_MEAN_RECOVERY_MARKER = "aperiodic-mean-v1"


def _aperiodic_periodicity_assessment(
    audit: Optional[CleanCycleAudit],
) -> tuple[Optional[float], int, int, bool]:
    """Prove that a candidate period was observed but did not repeat cleanly."""

    if audit is None:
        return None, 0, 0, False
    numerical_markers = (
        "high-frequency",
        "impulsive",
        "non-finite",
    )
    contaminated = any(
        any(marker in reason.lower() for marker in numerical_markers)
        for cycle in audit.cycles
        for reason in cycle.hard_reasons
    )
    structurally_valid = [cycle for cycle in audit.cycles if not cycle.hard_reasons]
    nonrepeatable = [cycle for cycle in structurally_valid if cycle.soft_reasons]
    return (
        audit.period_s,
        len(structurally_valid),
        len(nonrepeatable),
        contaminated,
    )


def _grade_precalc_aperiodic_mean(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    quality: UransQuality,
    *,
    early_stopped: bool,
) -> UransQuality:
    """Certify a non-periodic FAST mean or retain typed continuation reasons."""

    if (
        solver_params.urans_fidelity != UransFidelity.precalc
        or quality.ok
        or quality.no_shedding
        or not coeff_paths
    ):
        return quality
    try:
        t_all, cl_all, cd_all, cm_all = coefficient_series(coeff_paths)
        if early_stopped:
            t, cl, cd, cm = _early_stop_retained_series(
                case_dir,
                t_all,
                cl_all,
                cd_all,
                cm_all,
            )
        else:
            t, cl, cd, cm = discard_startup(
                t_all,
                cl_all,
                cd_all,
                cm_all,
                fraction=solver_params.transient_discard_fraction,
            )
        frame_count = _field_frame_count(case_dir, float(t[0]), float(t[-1]))
        (
            candidate_period_s,
            periodicity_cycles_observed,
            periodicity_nonrepeatable_cycles,
            periodicity_contaminated,
        ) = _aperiodic_periodicity_assessment(quality.clean_cycle_audit)
        reduction = reduce_aperiodic_mean(
            t=t,
            cl=cl,
            cd=cd,
            cm=cm,
            speed=spec.speed,
            chord=spec.chord,
            field_frame_count=frame_count,
            prior_diagnostic=quality.reason,
            candidate_period_s=candidate_period_s,
            periodicity_cycles_observed=periodicity_cycles_observed,
            periodicity_nonrepeatable_cycles=periodicity_nonrepeatable_cycles,
            periodicity_contaminated=periodicity_contaminated,
        )
    except Exception as exc:  # noqa: BLE001 - retain periodic failure evidence
        logger.warning(
            "aperiodic mean grading failed for %s",
            case_dir,
            exc_info=True,
        )
        return _quality_with(
            quality,
            aperiodic_reasons=("reducer-error",),
            aperiodic_additional_convective_times=None,
            reason=(
                f"{quality.reason}; {APERIODIC_MEAN_RECOVERY_MARKER} reducer "
                f"error ({type(exc).__name__})"
            ),
        )

    if reduction.certificate is not None:
        certificate = reduction.certificate
        return _quality_with(
            quality,
            ok=True,
            can_refine=False,
            reason=(
                "URANS aperiodic statistical-mean target met; phase-periodic "
                "clean-cycle certification was not claimed"
            ),
            retained_frame_count=certificate.field_frame_count,
            retained_start_time=certificate.observation_start_time,
            retained_end_time=certificate.observation_end_time,
            aperiodic_mean_certificate=certificate,
            aperiodic_reasons=(),
            aperiodic_additional_convective_times=0.0,
        )

    fatal_reasons = {
        "invalid-input-shape",
        "mismatched-channel-lengths",
        "non-finite-evidence",
        "non-monotonic-time",
        "invalid-speed",
        "invalid-chord",
        "non-positive-instantaneous-drag",
        "non-physical-coefficients",
        "invalid-nonrepeatable-cycle-count",
        "periodicity-assessment-contaminated",
        "reducer-error",
    }
    can_refine = not any(reason in fatal_reasons for reason in reduction.reasons)
    detail = ",".join(reduction.reasons) if reduction.reasons else "uncertified"
    return _quality_with(
        quality,
        can_refine=quality.can_refine or can_refine,
        reason=f"{quality.reason}; {APERIODIC_MEAN_RECOVERY_MARKER}: {detail}",
        aperiodic_reasons=reduction.reasons,
        aperiodic_additional_convective_times=(
            reduction.additional_convective_times
        ),
    )


def _full_strict_stationarity_reason(
    stats: PeriodWindowStats,
    drift_tolerance: float,
) -> str:
    """Canonical full-tier stationarity rejection shared by live/final grades."""

    return (
        f"URANS window not stationary: Cl drift {stats.drift_frac:.3f} "
        f"exceeds tolerance {drift_tolerance:g} over "
        f"{stats.whole_periods} whole periods"
    )


def _grade_full_strict_stationarity(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    quality: UransQuality,
    *,
    early_stopped: bool,
) -> UransQuality:
    """Apply the final full-tier mean-drift gate while the case is live.

    The finalizer has always published the strict integer-period verdict, but
    discovering a drift there is too late for the same-case controller to add
    evidence.  Grade the byte-identical signal/window here.  Unlike precalc,
    full fidelity deliberately keeps the historical strict two-half mean gate
    and may use the force-history period when the corroborated estimator is
    unavailable, matching the final frame-track path exactly.
    """

    if (
        solver_params.urans_fidelity != UransFidelity.full
        or quality.no_shedding
        or URANS_APPARENT_FLAT_OBSERVATION_MARKER in quality.reason.lower()
    ):
        return quality
    if not _has_openfoam_case_evidence(case_dir):
        # Coefficient-only unit fixtures exercise the historical frame-track
        # arithmetic, not a physical evidence archive.  Keep that narrow test
        # compatibility path separate from live/archive cases, where missing
        # numeric field directories are a hard certification failure.
        return _grade_full_strict_stationarity_coefficient_fixture(
            case_dir,
            coeff_paths,
            spec,
            solver_params,
            quality,
            early_stopped=early_stopped,
        )

    period: Optional[float] = quality.measured_period_s
    if not coeff_paths:
        return _quality_with(
            quality,
            ok=False,
            can_refine=False,
            reason=(
                "URANS strict stationarity verdict unavailable: coefficient "
                f"evidence is missing; prior force-history grade: {quality.reason}"
            ),
        )
    try:
        clean_tail, clean_audit, _clean_source = _clean_cycle_tail_for_case(
            case_dir,
            coeff_paths,
            spec,
            solver_params,
            early_stopped=early_stopped,
        )
        if clean_tail is None or clean_audit is None:
            audit_period = (
                clean_audit.period_s
                if clean_audit is not None
                and clean_audit.period_s > 0
                and math.isfinite(clean_audit.period_s)
                else period
            )
            return _quality_with(
                quality,
                ok=False,
                can_refine=audit_period is not None,
                measured_period_s=audit_period,
                clean_cycle_audit=clean_audit,
                reason=(
                    "URANS clean-cycle certification unavailable: need a contiguous "
                    "terminal suffix of 5 clean cycles with 20 coefficient samples "
                    "and 20 field frames per cycle; prior force-history grade: "
                    f"{quality.reason}"
                ),
            )
        period = clean_tail.estimate.period_s
        if period is None or not math.isfinite(period) or period <= 0:
            return _quality_with(
                quality,
                ok=False,
                can_refine=False,
                clean_cycle_audit=clean_audit,
                reason=(
                    "URANS strict stationarity verdict unavailable: no valid "
                    f"shedding period; prior force-history grade: {quality.reason}"
                ),
            )
        t_c, cl_c, cd_c, cm_c = clean_tail.series
        stats = period_window_stats(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            period,
            drift_tolerance=solver_params.urans_drift_tolerance,
            established_oscillation=False,
            period_stable=True,
        )
    except Exception as exc:  # noqa: BLE001 - fail closed before finalization
        logger.warning(
            "full strict stationarity grading failed for %s",
            case_dir,
            exc_info=True,
        )
        valid_period = (
            period
            if period is not None and math.isfinite(period) and period > 0
            else None
        )
        return _quality_with(
            quality,
            ok=False,
            can_refine=valid_period is not None,
            measured_period_s=valid_period,
            reason=(
                "URANS strict stationarity verdict unavailable: grading error "
                f"({type(exc).__name__}); prior force-history grade: {quality.reason}"
            ),
        )
    if stats is None:
        return _quality_with(
            quality,
            ok=False,
            can_refine=True,
            measured_period_s=period,
            clean_cycle_audit=clean_audit,
            reason=(
                "URANS strict stationarity verdict unavailable: no whole-period "
                f"statistics; prior force-history grade: {quality.reason}"
            ),
        )
    if stats.stationary:
        return _quality_with(
            quality,
            measured_period_s=stats.period_s,
            retained_cycles=max(
                quality.retained_cycles,
                float(clean_audit.terminal_clean_cycles),
            ),
            retained_start_time=stats.window_start,
            retained_end_time=stats.window_end,
            clean_cycle_audit=clean_audit,
        )

    strict_reason = _full_strict_stationarity_reason(
        stats,
        solver_params.urans_drift_tolerance,
    )
    prior_reason = "" if quality.ok else quality.reason.strip()
    return _quality_with(
        quality,
        ok=False,
        can_refine=True,
        reason=(f"{prior_reason}; {strict_reason}" if prior_reason else strict_reason),
        measured_period_s=stats.period_s,
        retained_cycles=float(stats.whole_periods),
        retained_start_time=stats.window_start,
        retained_end_time=stats.window_end,
        clean_cycle_audit=clean_audit,
    )


def _grade_full_strict_stationarity_coefficient_fixture(
    case_dir: Path,
    coeff_paths: list[Path],
    spec: CaseSpec,
    solver_params: SolverParams,
    quality: UransQuality,
    *,
    early_stopped: bool,
) -> UransQuality:
    """Legacy arithmetic retained only for non-OpenFOAM unit fixtures.

    This code is deliberately unreachable for a real or archived CFD case;
    it lets existing coefficient-only tests continue to validate the prior
    frame-track contract without pretending their samples are field frames.
    """
    period: Optional[float] = quality.measured_period_s
    if not coeff_paths:
        return _quality_with(
            quality,
            ok=False,
            can_refine=False,
            reason=(
                "URANS strict stationarity verdict unavailable: coefficient "
                f"evidence is missing; prior force-history grade: {quality.reason}"
            ),
        )
    try:
        t_all, cl_all, cd_all, cm_all = coefficient_series(coeff_paths)
        if early_stopped:
            t_c, cl_c, cd_c, cm_c = _early_stop_retained_series(
                case_dir, t_all, cl_all, cd_all, cm_all
            )
        else:
            t_c, cl_c, cd_c, cm_c = discard_startup(
                t_all,
                cl_all,
                cd_all,
                cm_all,
                fraction=solver_params.transient_discard_fraction,
            )
        estimate = estimate_period(
            t_c,
            cl_c,
            speed=spec.speed,
            chord=spec.chord,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
        )
        if estimate is not None:
            period = estimate.period_s
        if period is None or not math.isfinite(period) or period <= 0:
            return _quality_with(
                quality,
                ok=False,
                can_refine=False,
                reason=(
                    "URANS strict stationarity verdict unavailable: no valid "
                    f"shedding period; prior force-history grade: {quality.reason}"
                ),
            )
        stats = period_window_stats(
            t_c,
            cl_c,
            cd_c,
            cm_c,
            period,
            drift_tolerance=solver_params.urans_drift_tolerance,
            established_oscillation=False,
            period_stable=(estimate is not None and not estimate.ambiguous),
        )
    except Exception as exc:  # noqa: BLE001 - fixture path stays fail closed
        logger.warning(
            "full strict stationarity fixture grading failed for %s",
            case_dir,
            exc_info=True,
        )
        valid_period = (
            period
            if period is not None and math.isfinite(period) and period > 0
            else None
        )
        return _quality_with(
            quality,
            ok=False,
            can_refine=valid_period is not None,
            measured_period_s=valid_period,
            reason=(
                "URANS strict stationarity verdict unavailable: grading error "
                f"({type(exc).__name__}); prior force-history grade: {quality.reason}"
            ),
        )
    if stats is None:
        return _quality_with(
            quality,
            ok=False,
            can_refine=True,
            measured_period_s=period,
            reason=(
                "URANS strict stationarity verdict unavailable: no whole-period "
                f"statistics; prior force-history grade: {quality.reason}"
            ),
        )
    if stats.stationary:
        return quality
    strict_reason = _full_strict_stationarity_reason(
        stats,
        solver_params.urans_drift_tolerance,
    )
    prior_reason = "" if quality.ok else quality.reason.strip()
    return _quality_with(
        quality,
        ok=False,
        can_refine=True,
        reason=(f"{prior_reason}; {strict_reason}" if prior_reason else strict_reason),
        measured_period_s=stats.period_s,
        retained_cycles=float(stats.whole_periods),
        retained_start_time=stats.window_start,
        retained_end_time=stats.window_end,
    )


def refined_transient_timing(
    measured_period_s: float,
    original_run_time_s: float,
    original_delta_t: float,
    discard_fraction: float,
    cadence_period_s: float | None = None,
    min_cycles: float = URANS_MIN_RETAINED_CYCLES,
    frame_write_per_cycle: float = URANS_FRAME_WRITE_PER_CYCLE,
) -> RefinedTransientTiming:
    retained_cycles = max(1, math.ceil(min_cycles))
    retained_fraction = max(1e-6, 1.0 - discard_fraction)
    write_interval = measured_period_s / frame_write_per_cycle
    min_total_cycles = retained_cycles / retained_fraction
    original_cycles = original_run_time_s / measured_period_s
    requested_total_cycles = max(original_cycles, min_total_cycles)
    # Align endTime to the field-write cadence so the final retained window has
    # exactly N whole periods with start/end on saved phases.
    write_steps = max(1, math.ceil(requested_total_cycles * frame_write_per_cycle - 1e-9))
    run_time = (write_steps / frame_write_per_cycle) * measured_period_s
    delta_t = min(original_delta_t, measured_period_s / 5000.0)
    max_delta_t = min(write_interval, run_time / 50.0)
    return RefinedTransientTiming(
        measured_period_s=measured_period_s,
        run_time_s=run_time,
        delta_t=delta_t,
        write_interval=write_interval,
        max_delta_t=max_delta_t,
    )


def _copy_initialized_transient_case(src: Path, dst: Path, start_time: float) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for name in ("0", "constant", "system"):
        src_path = src / name
        if src_path.exists():
            shutil.copytree(src_path, dst / name, symlinks=True)
    start_dir = None
    for d in src.iterdir():
        if not d.is_dir():
            continue
        try:
            if abs(float(d.name) - start_time) < 1e-9:
                start_dir = d
                break
        except ValueError:
            continue
    # start_time == 0.0 resolves to the "0" directory already copied above
    # (seen in production: symmetric airfoil at alpha=0 -> no shedding ->
    # auto-refine with a degenerate retained window -> FileExistsError).
    if start_dir is not None and not (dst / start_dir.name).exists():
        shutil.copytree(start_dir, dst / start_dir.name, symlinks=True)
    # The copied trajectory starts at the exact same coefficient-history
    # boundary as its source.  Persist it immediately so both live and archived
    # continuation paths remain byte-for-byte deterministic.
    write_transient_start_marker(dst, start_time)


def _seed_transient_from_steady(steady_time_dir: Path, tcase: Path) -> bool:
    """Warm-start a transient case from the in-job steady RANS field: replace the
    CaseBuilder's uniform ``0/`` fields with the developed steady fields. Only
    valid when both cases share the same mesh (shared job mesh). Returns False
    (leaving the case pristine for the potentialFoam path) if the essential
    fields are missing."""
    field_names = [f.name for f in steady_time_dir.iterdir() if f.is_file()]
    if "U" not in field_names or "p" not in field_names:
        return False
    zero = tcase / "0"
    zero.mkdir(parents=True, exist_ok=True)
    for name in field_names:
        shutil.copy2(steady_time_dir / name, zero / name)
    return True


def _prepare_transient_case(
    tcase: Path,
    airfoil,
    resolved,
    spec,
    fluid,
    roughness,
    solver_params,
    runner,
    n_proc,
    timeout,
    shared_mesh_dir: Optional[Path] = None,
    steady_field_dir: Optional[Path] = None,
    freestream_fallback: bool = False,
    cancel_check: CancelCheck = None,
    quality_warnings: Optional[list[str]] = None,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
    fresh_precalc_march: bool = False,
) -> tuple[MeshParams, object]:
    _check_cancel(cancel_check)
    dialect = dialect_for_runner(runner)
    if (fresh_precalc_march or solver_params.force_transient) and (
        tcase.exists() or tcase.is_symlink()
    ):
        raise InfrastructureError(
            "forced URANS initialization requires a fresh transient directory; "
            "refusing to overwrite an earlier generation"
        )
    if tcase.exists():
        shutil.rmtree(tcase)
    tcase.mkdir(parents=True, exist_ok=True)
    mesher = get_mesher(resolved.mesher)

    if shared_mesh_dir is not None:
        tmesh = resolved
    else:
        # Fallback for standalone single cases without a shared job mesh.
        tmesh, mesh_warnings = _standalone_transient_mesh_params(
            resolved,
            airfoil,
            spec,
            fluid,
            solver_params,
            urans_mesh=urans_mesh,
            urans_precalc_mesh=urans_precalc_mesh,
        )
        if quality_warnings is not None:
            quality_warnings.extend(mesh_warnings)
    patches = mesher.patches(tmesh)

    # A short steady initialisation gives the transient a developed,
    # already-separated field to continue from.
    init_solver = solver_params.model_copy(
        update={
            "n_iterations": (
                solver_params.urans_initialization_iterations
                if solver_params.urans_initialization_iterations is not None
                else min(solver_params.n_iterations, TRANSIENT_INIT_ITERS)
            )
        }
    )
    _case_builder(
        runner,
        airfoil,
        patches,
        tmesh,
        spec,
        fluid,
        roughness,
        init_solver,
        n_proc=n_proc,
        dialect=dialect,
    ).write(tcase)
    if shared_mesh_dir is None:
        mesher.write_inputs(tcase, airfoil, tmesh, spec.chord)
        mesher.run_mesh(tcase, tmesh, runner)
    else:
        _link_mesh(tcase, shared_mesh_dir, runner)
    _check_cancel(cancel_check)
    if shared_mesh_dir is None or not shared_mesh_qa_verified(shared_mesh_dir):
        _run_transient_mesh_qa_gate(tcase, runner, quality_warnings)
    _check_cancel(cancel_check)
    if is_density_based(runner):
        return tmesh, patches
    if not _uses_potential_compressible_startup(runner, solver_params):
        return tmesh, patches
    # Preferred warm start: continue from an ACCEPTED in-job steady RANS field
    # solved on the SAME shared mesh (URANS-only jobs run that stage first).
    # Non-converged/non-accepted full steady fields are filtered by
    # _run_transient before this prep step; they can carry oscillating garbage
    # that is worse than the fresh no-seed initialisation path.
    if (
        steady_field_dir is not None
        and shared_mesh_dir is not None
        and steady_field_dir.is_dir()
        and _seed_transient_from_steady(steady_field_dir, tcase)
    ):
        logger.info("transient %s warm-started from steady field %s", tcase, steady_field_dir)
        return tmesh, patches
    if freestream_fallback:
        # A rejected full-steady field means this condition is hostile to
        # SIMPLE initialisation — skip the in-case short simpleFoam init (its
        # own field is garbage at exactly these cells). But PURE uniform
        # freestream is singular too: prod s1223 c=1 u=50 detonated on the
        # first 1-2 pimpleFoam steps (t~4e-5, |Cl| 1e53..1e110) from the
        # impulsive no-slip start around the high-camber section. The classic
        # cure is a smooth POTENTIAL-flow initial field: irrotational, no
        # SIMPLE iterations, nothing to oscillate — keep exactly that stage.
        logger.warning(
            "transient %s starts from potential-flow initialised freestream; "
            "skipping the in-case short simpleFoam init",
            tcase,
        )
        potential = _potential_initialization(tcase, runner, patches, dialect, solver_params)
        _checked_initialization_result(
            tcase, potential, stage="potentialFoam"
        )
        _check_cancel(cancel_check)
        return tmesh, patches
    potential = _potential_initialization(tcase, runner, patches, dialect, solver_params)
    _checked_initialization_result(tcase, potential, stage="potentialFoam")
    _check_cancel(cancel_check)
    if _is_forced_physical_compressible_transient(runner, solver_params):
        return tmesh, patches
    # Unconditional steady (RANS) initialisation stage, for the URANS-only path
    # too: even a short, non-converged SIMPLE field gives the transient a
    # developed, already-separated start instead of violent uniform flow.
    # Keep the potential-flow fields available for a numerical SIMPLE failure.
    # The steady stage is only a transient seed; a condemned seed must never be
    # allowed to become the starting state for pimpleFoam.
    potential_seed = tcase / ".compressible-potential-seed"
    shutil.copytree(tcase / "0", potential_seed)
    try:
        init = runner.solver(tcase, dialect.steady_solver_command, n_proc, timeout=timeout)
        _check_cancel(cancel_check)
        (tcase / "log.simpleFoam.init").write_text(init.stdout)
        check_material_domain(tcase, init)
        if not bool(getattr(init, "ok", False)):
            _checked_solver_result(tcase, init)
        _isolate_steady_initialization_postprocessing(tcase)
    except MaterialDomainError:
        if not is_compressible(runner) or potential_seed is None:
            raise
        _isolate_failed_steady_initialization(tcase)
        zero = tcase / "0"
        shutil.rmtree(zero)
        shutil.copytree(potential_seed, zero)
        if quality_warnings is not None:
            quality_warnings.append(
                "compressible steady initialization exceeded the material domain; "
                "transient fallback restarted from the potential-flow seed"
            )
    except HardSolverError as error:
        _isolate_failed_steady_initialization(tcase)
        zero = tcase / "0"
        shutil.rmtree(zero)
        shutil.copytree(potential_seed, zero)
        if quality_warnings is not None:
            quality_warnings.append(
                "steady numerical initialization failed; transient fallback "
                f"restarted from the potential-flow seed: {error}"
            )
    finally:
        shutil.rmtree(potential_seed, ignore_errors=True)
    # The steady initialisation is only a convenience seed for pimpleFoam. When
    # the whole polar has already been promoted because RANS is fragile, failing
    # here with the same SIMPLE problem should not prevent the transient attempt.
    return tmesh, patches


def _isolate_steady_initialization_postprocessing(tcase: Path) -> None:
    """Retain SIMPLE seed output without exposing it as live URANS history.

    The short in-case steady initialization writes pseudo-time force
    coefficients below ``postProcessing``.  pimpleFoam subsequently uses the
    same case directory, so a live watchdog or an unbounded coefficient scan
    cannot distinguish those iteration rows from physical transient time.
    Move the complete initialization tree out of the live function-object path
    before pimpleFoam starts.  The immutable evidence archiver copies this
    retained tree separately.
    """

    source = tcase / "postProcessing"
    if not source.is_dir():
        return
    destination = tcase / STEADY_INITIALIZATION_EVIDENCE_DIR / "postProcessing"
    if destination.exists():
        raise InfrastructureError(
            "steady initialization evidence destination already exists; "
            "refusing to overwrite retained solver evidence"
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    os.replace(source, destination)


def _isolate_failed_steady_initialization(tcase: Path) -> None:
    """Retain a failed seed before any serial or MPI potential-flow restart."""
    evidence_dir = tcase / STEADY_INITIALIZATION_EVIDENCE_DIR
    # A failed MPI initializer can leave newer decomposed fields than its
    # reconstructed potential seed, including collated processor containers.
    # Both fidelity paths must retain and remove these from the live case
    # before decomposePar can overwrite them or latestTime can select them.
    processors = [
        path for path in tcase.iterdir()
        if re.fullmatch(r"processors?\d+(?:_\d+-\d+)?", path.name)
    ]
    times = [tcase / name for name in _numeric_time_names(tcase)]
    snapshots = [
        tcase / name for name in (
            "system", "log.simpleFoam.init", DIVERGENCE_MARKER_FILENAME,
            "material-domain-diagnostic.json",
        )
        if (tcase / name).exists() or (tcase / name).is_symlink()
    ]
    destinations = [evidence_dir / path.name for path in processors + snapshots]
    destinations.extend(evidence_dir / "time" / path.name for path in times)
    destinations.append(evidence_dir / "postProcessing")
    postprocessing = tcase / "postProcessing"
    if (
        any(path.is_symlink() or (path.exists() and not path.is_dir())
            for path in (evidence_dir, evidence_dir / "time"))
        or any(path.is_symlink() or not path.is_dir() for path in processors)
        or any(path.is_symlink() for path in times + snapshots)
        or postprocessing.is_symlink()
        or (postprocessing.exists() and not postprocessing.is_dir())
        or any(path.exists() or path.is_symlink() for path in destinations)
    ):
        raise InfrastructureError(
            "failed steady initialization isolation refused: unsafe processor state "
            "or retained evidence destination already exists"
        )
    evidence_dir.mkdir(parents=True, exist_ok=True)
    for source in snapshots:
        if source.is_dir():
            shutil.copytree(source, evidence_dir / source.name, symlinks=True)
        else:
            shutil.copy2(source, evidence_dir / source.name)
    _isolate_steady_initialization_postprocessing(tcase)
    times_dir = evidence_dir / "time"
    # The caller restores 0/ from potential flow after this handoff. Keep the
    # failed serial seed too, alongside its exact processor copies.
    shutil.copytree(tcase / "0", times_dir / "0", symlinks=True)
    for name in _numeric_time_names(tcase):
        if name == "0":
            continue
        source = tcase / name
        times_dir.mkdir(parents=True, exist_ok=True)
        os.replace(source, times_dir / name)
    for source in processors:
        evidence_dir.mkdir(parents=True, exist_ok=True)
        os.replace(source, evidence_dir / source.name)


def _complete_march_field(path: Path, name: str) -> bool:
    """Require a whole native field write, including gzip EOF/CRC when compressed."""
    try:
        with (gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb")) as stream:
            header = stream.read(4096)
            tail = header[-256:]
            while chunk := stream.read(1024 * 1024):
                tail = (tail + chunk)[-256:]
        return (
            b"FoamFile" in header
            and re.search(rb"\bclass\s+\w*Field\s*;", header) is not None
            and re.search(rb'\bobject\s+"?' + re.escape(name.encode()) + rb'"?\s*;', header) is not None
            and tail.rstrip().endswith(b"// ************************************************************************* //")
        )
    except (OSError, EOFError, zlib.error):
        # BadGzipFile is an OSError; a damaged DEFLATE stream can instead
        # raise zlib.error while streaming, including after a valid member.
        return False


def _march_checkpoint_fields(
    directory: Path, fields: tuple[str, ...], *, complete: bool = False,
    check: Callable[[], None] | None = None,
) -> bool:
    for name in fields:
        if check is not None:
            check()
        candidates = [
            directory / suffix for suffix in (name, f"{name}.gz")
            if (directory / suffix).exists() or (directory / suffix).is_symlink()
        ]
        # Neither representation may hide a partial or corrupt sibling.
        if not candidates or not all(
            path.is_file() and path.stat().st_size > 0
            and (not complete or _complete_march_field(path, name))
            for path in candidates
        ):
            return False
    return True


def _march_checkpoint_times(
    case_dir: Path, start_t: float, fields: tuple[str, ...], *, complete: bool = False,
) -> set[float]:
    """Prove the evolved checkpoint that latestTime would actually select.

    Never fall back to an older complete time below a newer partial write.
    Discover times cheaply, then stream every required field of only the
    selected restart to EOF. Earlier evidence stays untouched, but is not
    relied on to authorize this continuation.
    """
    try:
        latest = _latest_time_dir(case_dir) if case_dir.is_dir() else None
        if latest is None:
            return set()
        value = float(latest.name)
        if not math.isfinite(value) or value <= start_t:
            return set()
        if not _march_checkpoint_fields(latest, fields, complete=complete):
            return set()
        if _latest_time_dir(case_dir) != latest:
            return set()  # A newer write appeared during proof; do not certify the old one.
        return {value}
    except (OSError, ValueError):
        return set()


#: Publication is not physical integration (docs/progressive-polars.md).
#: Keep one reconstructPar call finite and within the existing task hard limit;
#: never add this allowance to a solver command or reset the tier solver clock.
URANS_MPI_RECONSTRUCTION_TIMEOUT_S = 300.0
URANS_MPI_RECONSTRUCTION_MAX_TIMEOUT_S = 1800.0


def _stopped_precise_mpi_reconstruction_timeout(
    roots: list[Path], start_t: float, fields: tuple[str, ...],
    checkpoint_times: set[float], *, deadline: float | None = None,
    cancel_check: CancelCheck = None,
) -> float:
    """Size publication from complete common writes, never from force rows.

    Small cases retain the fixed allowance and only stream their selected
    restart. Larger cases must prove every time used to increase the allowance;
    stop counting once the cap is earned. Counting consumes that same bounded
    publication window, without adding physical solver time.
    """
    started = time.monotonic()
    proof_deadline = started + URANS_MPI_RECONSTRUCTION_MAX_TIMEOUT_S
    if deadline is not None:
        proof_deadline = min(proof_deadline, float(deadline))

    def check() -> None:
        _check_cancel(cancel_check)
        if time.monotonic() >= proof_deadline:
            raise InfrastructureError(
                "URANS MPI reconstruction checkpoint proof exceeded its publication deadline; "
                "decomposed processor field state is not safely continuable"
            )

    check()
    # A shorter explicit outer deadline cannot benefit from output scaling.
    if proof_deadline - started <= URANS_MPI_RECONSTRUCTION_TIMEOUT_S:
        return URANS_MPI_RECONSTRUCTION_TIMEOUT_S
    common: set[str] | None = None
    try:
        for root in roots:
            names = set()
            for path in root.iterdir():
                check()
                try:
                    value = float(path.name)
                except ValueError:
                    continue
                if math.isfinite(value) and value > start_t and path.is_dir():
                    names.add(path.name)
            common = names if common is None else common.intersection(names)
        if not common or 60 + len({float(name) for name in common}) <= URANS_MPI_RECONSTRUCTION_TIMEOUT_S:
            return URANS_MPI_RECONSTRUCTION_TIMEOUT_S
        proven = set(checkpoint_times)  # The latest common restart was already streamed on every rank.
        for name in sorted(common, key=float):
            check()
            value = float(name)
            if value in proven:
                continue
            try:
                complete = all(
                    _march_checkpoint_fields(root / name, fields, complete=True, check=check)
                    for root in roots
                )
            except OSError:
                complete = False
            if complete:
                proven.add(value)
                if 60 + len(proven) >= URANS_MPI_RECONSTRUCTION_MAX_TIMEOUT_S:
                    break
    except OSError:
        # An unreadable history cannot justify more time; latestTime proof is independent.
        return max(0.0, URANS_MPI_RECONSTRUCTION_TIMEOUT_S - (time.monotonic() - started))
    allowance = max(
        URANS_MPI_RECONSTRUCTION_TIMEOUT_S,
        min(URANS_MPI_RECONSTRUCTION_MAX_TIMEOUT_S, 60 + math.ceil(1.0 * len(proven))),
    )
    check()
    return max(0.0, allowance - (time.monotonic() - started))


def _precise_mpi_reconstruction_timeout(runner, spec, solver_params, n_proc) -> float | None:
    if (
        n_proc > 1
        and solver_params.urans_fidelity == UransFidelity.full
        and case_solver_remaining_seconds(runner, spec) is not None
    ):
        return URANS_MPI_RECONSTRUCTION_TIMEOUT_S
    return None


def _transient_attempt_deadlines(runner, spec, solver_params, n_proc, tier_deadline):
    # This caller-created clock bounds solver integration across every chunk.
    # An explicit whole-operation deadline on _run_transient_attempt remains
    # independent and continues to cap reconstruction as well.
    key = (
        "solver_deadline"
        if _precise_mpi_reconstruction_timeout(runner, spec, solver_params, n_proc) is not None
        else "deadline"
    )
    return {key: tier_deadline}


def _saved_recovery_numerics(tcase: Path) -> tuple[dict[str, bytes], dict[str, float]] | None:
    """Keep the active recorded rung, not the failed pass's earlier settings."""
    if not (tcase / URANS_NUMERICAL_RECOVERY_DIR).exists():
        return None
    try:
        dictionaries = {}
        for name in ("fvSchemes", "fvSolution", "controlDict"):
            path = tcase / "system" / name
            if not path.is_file() or not 0 < path.stat().st_size <= _CONTINUATION_METADATA_MAX_BYTES:
                raise ValueError(f"missing or oversized {name}")
            dictionaries[name] = path.read_bytes()
        control = dictionaries.pop("controlDict").decode("utf-8")
        ceilings = {key: float(_continuation_control_entry(control, key)) for key in ("maxCo", "maxDeltaT")}
        if not all(math.isfinite(value) and value > 0 for value in ceilings.values()):
            raise ValueError("invalid numerical ceilings")
        return dictionaries, ceilings
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise InfrastructureError("Saved numerical-recovery rung cannot be continued without its recorded controls") from exc


def _run_transient_attempt(
    tcase: Path,
    airfoil,
    tmesh,
    patches,
    spec,
    fluid,
    roughness,
    solver_params,
    runner,
    n_proc,
    timeout,
    run_time: float,
    delta_t: float,
    write_interval: float | None = None,
    max_delta_t: float | None = None,
    refined: bool = False,
    coeff_start_time: float | None = None,
    cancel_check: CancelCheck = None,
    deadline: float | None = None,
    solver_deadline: float | None = None,
    allow_target_extension: bool = True,
) -> Optional[TransientResult]:
    _check_cancel(cancel_check)
    reconstruction_timeout = _precise_mpi_reconstruction_timeout(
        runner, spec, solver_params, n_proc
    )
    dialect = dialect_for_runner(runner)
    if is_compressible(runner):
        if write_interval is None:
            write_interval = _period_acquisition_write_interval(
                physics.shedding_period(spec.speed, spec.chord, strouhal=TRANSIENT_INITIAL_STROUHAL)
            )
        if max_delta_t is None:
            max_delta_t = STARTUP_MAX_DELTA_T_FACTOR * delta_t
    recovery_numerics = _saved_recovery_numerics(tcase)
    if recovery_numerics is not None:
        recorded_step = recovery_numerics[1]["maxDeltaT"]
        max_delta_t = min(max_delta_t or recorded_step, recorded_step)
        delta_t = min(delta_t, max_delta_t)
    # Fresh attempt = fresh verdict: a marker left by a condemned earlier stage
    # (e.g. the steady init) must not poison this pimpleFoam pass.
    clear_divergence_condemnation(tcase)
    clear_march_markers(tcase)
    if solver_params.urans_quality_recovery:
        _arm_controller_urans_quality_recovery(
            tcase,
            startup_max_delta_t=max_delta_t,
            configured_max_courant=solver_params.transient_max_courant,
        )
    start_t = _latest_time(tcase)
    end_t = start_t + run_time
    initial_remaining_timeout = float(timeout)
    for limit in (deadline, solver_deadline):
        if limit is not None:
            initial_remaining_timeout = min(
                initial_remaining_timeout,
                max(0.0, float(limit) - time.monotonic()),
            )
    if initial_remaining_timeout <= 0.0:
        raise TransientTimeoutError(
            "URANS integration stopped by the wall-clock budget guard before "
            "the next same-case chunk could start"
        )
    checkpoint = _create_transient_recovery_checkpoint(tcase)
    launch_time_dir = _latest_time_dir(tcase)
    launch_fields = {
        path.name.removesuffix(".gz")
        for path in launch_time_dir.iterdir()
        if path.is_file() and not path.name.startswith(".")
    } if launch_time_dir is not None else set()
    wall_seconds = 0.0

    def run_solver_pass(
        pass_params: SolverParams,
        *,
        pass_delta_t: float,
        pass_max_delta_t: float | None,
        settled_max_courant: float | None,
        preserve_recovery_numerics: bool = False,
    ) -> tuple[object, float, str | None, bool, OpenFOAMError | None]:
        nonlocal wall_seconds
        remaining = float(timeout)
        for limit in (deadline, solver_deadline):
            if limit is not None:
                remaining = min(
                    remaining,
                    max(0.0, float(limit) - time.monotonic()),
                )
        if remaining <= 0.0:
            raise TransientTimeoutError(
                "URANS integration stopped by the wall-clock budget guard before "
                "the numerical recovery pass could start"
            )
        _case_builder(
            runner,
            airfoil,
            patches,
            tmesh,
            spec,
            fluid,
            roughness,
            pass_params,
            n_proc=n_proc,
            dialect=dialect,
        ).write_transient(
            tcase,
            start_t,
            end_t,
            pass_delta_t,
            write_interval=write_interval,
            max_delta_t=pass_max_delta_t,
        )
        if preserve_recovery_numerics and recovery_numerics is not None:
            dictionaries, ceilings = recovery_numerics
            for name, content in dictionaries.items():
                (tcase / "system" / name).write_bytes(content)
            step_ceiling = min(ceilings["maxDeltaT"], pass_max_delta_t or ceilings["maxDeltaT"])
            _set_control_dict_entries(tcase / "system" / "controlDict", {
                "maxCo": min(ceilings["maxCo"], pass_params.transient_max_courant),
                "maxDeltaT": step_ceiling, "deltaT": min(pass_delta_t, step_ceiling),
            })
        # write_transient refreshes generated dictionaries for every same-case
        # continuation chunk.  Reapply a previously armed recovery rung before
        # the solver starts so a clean suffix cannot silently fall back to the
        # looser numerics that produced its condemned prefix.
        if (tcase / URANS_IMPULSE_RECOVERY_MARKER).is_file() and not preserve_recovery_numerics:
            _restore_urans_impulse_recovery(
                tcase,
                fallback_max_delta_t=pass_max_delta_t,
                configured_max_courant=pass_params.transient_max_courant,
            )
        if is_density_based(runner):
            startup_delta_t = acoustic_startup_step(tcase, runner, pass_params.transient_max_courant)
            if preserve_recovery_numerics and recovery_numerics is not None:
                startup_delta_t = min(startup_delta_t, recovery_numerics[1]["maxDeltaT"])
            _set_control_dict_entries(tcase / "system" / "controlDict", {"deltaT": startup_delta_t})
        # Arm the heartbeat march-rate watchdog for this chunk: it projects
        # trailing simulated-time progress against the bounded tier budget.
        physical_budget = case_solver_remaining_seconds(runner, spec)
        march_budget = (
            remaining
            if physical_budget is None
            else min(remaining, physical_budget)
        )
        native_write_stop = (
            n_proc > 1
            and physical_budget is not None
            and pass_params.urans_fidelity == UransFidelity.precalc
            and dialect.identity.distribution == "opencfd"
            and dialect.identity.version == "2606"
            and dialect.transient_solver_command == "rhoPimpleFoam"
        )
        write_march_budget_marker(
            tcase,
            end_t=end_t,
            budget_s=march_budget,
            wall_start=time.time(),
            native_write_stop=native_write_stop,
        )
        solver_command = dialect.transient_solver_command
        if native_write_stop:
            solver_command += f" -opt-switch stopAtWriteNowSignal={MARCH_WRITE_STOP_SIGNAL}"
        solve_started = time.monotonic()
        pass_result = runner.solver(
            tcase,
            solver_command,
            n_proc,
            timeout=remaining,
            restart=True,
            monitor=_make_urans_monitor(
                tcase,
                spec,
                coeff_start_time,
                solver_params=pass_params,
                settled_max_courant=settled_max_courant,
                startup_max_delta_t=pass_max_delta_t,
                solver_active_seconds=lambda: case_solver_active_seconds(runner, spec),
                preserve_recovery_numerics=preserve_recovery_numerics,
                allow_target_extension=allow_target_extension,
            ),
        )
        wall_seconds += max(0.0, time.monotonic() - solve_started)
        _check_cancel(cancel_check)
        (tcase / "log.pimpleFoam").write_text(
            str(getattr(pass_result, "stdout", "")), encoding="utf-8"
        )
        pass_march_stop = read_march_stop(tcase)
        pass_timed_out = (
            bool(getattr(pass_result, "timed_out", False))
            or (
                not bool(getattr(pass_result, "ok", False))
                and getattr(pass_result, "returncode", None) == 124
            )
            or pass_march_stop is not None
        )
        pass_failure = _transient_process_failure(
            tcase, pass_result, march_stop=pass_march_stop
        )
        return (
            pass_result,
            remaining,
            pass_march_stop,
            pass_timed_out,
            pass_failure,
        )

    startup_max_courant = _urans_startup_max_courant(solver_params, runner, spec)
    if recovery_numerics is not None:
        startup_max_courant = min(startup_max_courant, recovery_numerics[1]["maxCo"])
    startup_params = solver_params.model_copy(
        update={
            "transient_max_courant": startup_max_courant
        }
    )
    try:
        res, remaining_timeout, march_stop, timed_out, failure = run_solver_pass(
            startup_params,
            pass_delta_t=delta_t,
            pass_max_delta_t=max_delta_t,
            settled_max_courant=None if recovery_numerics is not None else float(solver_params.transient_max_courant),
            preserve_recovery_numerics=recovery_numerics is not None,
        )
    except BaseException:
        _remove_transient_recovery_checkpoint(checkpoint)
        raise

    if failure is not None:
        event_dir = _next_transient_recovery_event(tcase)
        classification = (
            "material_domain" if isinstance(failure, MaterialDomainError)
            else "numerical" if isinstance(failure, HardSolverError) else "infrastructure"
        )
        _preserve_transient_failure_evidence(
            tcase,
            event_dir,
            pass_number=1,
            classification=classification,
            result=res,
            failure=failure,
            start_time=start_t,
            target_end_time=end_t,
        )
        try:
            _restore_transient_recovery_checkpoint(tcase, checkpoint)
        except BaseException:
            # The checkpoint is the only last-known-good state if restoration
            # itself fails. Keep it for immutable failure archival/repair.
            raise
        if not isinstance(failure, HardSolverError):
            _remove_transient_recovery_checkpoint(checkpoint)
            raise failure

        recovery_params = solver_params.model_copy(
            update={
                "momentum_scheme": "upwind",
                "transient_max_courant": min(
                    startup_max_courant,
                    URANS_NUMERICAL_RECOVERY_MAX_COURANT,
                ),
            }
        )
        recovery_delta_t = max(
            1e-12, float(delta_t) * URANS_NUMERICAL_RECOVERY_DELTA_T_FACTOR
        )
        recovery_max_delta_t = recovery_delta_t * STARTUP_MAX_DELTA_T_FACTOR
        if max_delta_t is not None:
            recovery_max_delta_t = min(
                recovery_max_delta_t, float(max_delta_t)
            )
        try:
            clear_divergence_condemnation(tcase)
            clear_march_markers(tcase)
            (
                res,
                remaining_timeout,
                march_stop,
                timed_out,
                retry_failure,
            ) = run_solver_pass(
                recovery_params,
                pass_delta_t=recovery_delta_t,
                pass_max_delta_t=recovery_max_delta_t,
                settled_max_courant=None,
            )
        except BaseException:
            _remove_transient_recovery_checkpoint(checkpoint)
            raise
        if retry_failure is not None:
            retry_classification = (
                "numerical"
                if isinstance(retry_failure, HardSolverError)
                else "infrastructure"
            )
            _preserve_transient_failure_evidence(
                tcase,
                event_dir,
                pass_number=2,
                classification=retry_classification,
                result=res,
                failure=retry_failure,
                start_time=start_t,
                target_end_time=end_t,
            )
            _restore_transient_recovery_checkpoint(tcase, checkpoint)
            _remove_transient_recovery_checkpoint(checkpoint)
            if isinstance(retry_failure, HardSolverError):
                raise HardSolverError(
                    "URANS numerical recovery v2 exhausted after the "
                    f"conservative same-case retry: {retry_failure}"
                ) from retry_failure
            raise retry_failure

    checkpoint_times: set[float] = set()
    checkpoint_fields = ("U", "p", "T") if is_compressible(runner) else ("U", "p")
    marker = read_march_budget_marker(tcase)
    native_checkpoint = bool(marker and marker.get("write_stop_signal") == MARCH_WRITE_STOP_SIGNAL)
    precise_budget_stop = reconstruction_timeout is not None and timed_out
    complete_checkpoint = native_checkpoint or precise_budget_stop
    if complete_checkpoint:
        # The independent publication window cannot turn initial or incomplete
        # rank data into a continuation. Preserve every launch field, turbulence
        # state and AUTO_WRITE flux/density field on every rank and at the root.
        required_fields = launch_fields | {"U", "p", "phi"}
        if native_checkpoint or is_compressible(runner):
            required_fields |= {"T", "rho"}
        checkpoint_fields = tuple(sorted(required_fields))
    checkpoint_stop = march_stop or "solver timeout"
    if march_stop or precise_budget_stop:
        roots = [tcase / f"processor{i}" for i in range(n_proc)] if n_proc > 1 else [tcase]
        checkpoint_times = set.intersection(*(
            _march_checkpoint_times(root, start_t, checkpoint_fields, complete=complete_checkpoint) for root in roots
        ))
        if not checkpoint_times:
            _remove_transient_recovery_checkpoint(checkpoint)
            raise TransientTimeoutError(
                f"URANS {checkpoint_stop}; no evolved checkpoint was saved on every solver rank; "
                "continuation is unavailable (initial fields are not a restart of this trajectory)",
                restartable=False,
            )

    if n_proc > 1:
        reconstruct_timeout = (
            reconstruction_timeout if precise_budget_stop else remaining_timeout
        )
        if precise_budget_stop:
            try:
                reconstruct_timeout = _stopped_precise_mpi_reconstruction_timeout(
                    roots, start_t, checkpoint_fields, checkpoint_times,
                    deadline=deadline, cancel_check=cancel_check,
                )
            except BaseException:
                _remove_transient_recovery_checkpoint(checkpoint)
                raise
        # Only a stopped, registered precise MPI solve gets an independent
        # publication window. Healthy, FAST and unbudgeted calls retain their
        # previous shared timing. An outer deadline always caps publication.
        limits = (deadline,) if precise_budget_stop else (deadline, solver_deadline)
        for limit in limits:
            if limit is not None:
                reconstruct_timeout = min(
                    reconstruct_timeout,
                    max(0.0, float(limit) - time.monotonic()),
                )
        if reconstruct_timeout <= 0.0:
            _check_cancel(cancel_check)
            _remove_transient_recovery_checkpoint(checkpoint)
            raise InfrastructureError(
                "URANS MPI reconstruction could not start before the shared "
                "tier deadline; decomposed processor field state was not "
                "reconstructed and is not safely continuable"
            )
        else:
            if precise_budget_stop:
                _check_cancel(cancel_check)  # Integrity streaming may outlast a cancellation request.
            reconstruction = runner.application(
                tcase,
                "reconstructPar -newTimes",
                timeout=reconstruct_timeout,
            )
            # Keep the native command output even on failure. A generic exception
            # must not replace the evidence needed to distinguish a parse error,
            # a timeout and an absent checkpoint.
            with (tcase / "log.reconstructPar").open("a", encoding="utf-8") as log:
                log.write(
                    f"\ncommand: reconstructPar -newTimes\n"
                    f"returncode: {getattr(reconstruction, 'returncode', None)}\n"
                    + str(getattr(reconstruction, "stdout", "")) + "\n"
                )
            reconstruction_timed_out = (
                bool(getattr(reconstruction, "timed_out", False))
                or (
                    not reconstruction.ok
                    and getattr(reconstruction, "returncode", None) == 124
                )
            )
            if reconstruction_timed_out:
                _check_cancel(cancel_check)
                _remove_transient_recovery_checkpoint(checkpoint)
                raise InfrastructureError(
                    "URANS MPI reconstruction timed out before decomposed "
                    "processor field state could be published; the result is "
                    "not safely continuable"
                )
            elif not reconstruction.ok:
                # A deterministic reconstruction failure is not a wall-budget
                # outcome, even when pimpleFoam itself had already timed out.
                _remove_transient_recovery_checkpoint(checkpoint)
                raise InfrastructureError(
                    "URANS MPI reconstruction failed; decomposed processor "
                    "field state was not published and is not safely continuable"
                )
        _check_cancel(cancel_check)
    if (march_stop or precise_budget_stop) and not checkpoint_times.intersection(
        _march_checkpoint_times(tcase, start_t, checkpoint_fields, complete=complete_checkpoint)
    ):
        _remove_transient_recovery_checkpoint(checkpoint)
        raise TransientTimeoutError(
            f"URANS {checkpoint_stop}; no evolved reconstructed checkpoint was verified; "
            "continuation is unavailable", restartable=False,
        )
    _remove_transient_recovery_checkpoint(checkpoint)

    def _timeout_error() -> OpenFOAMError:
        files_now = _coeff_files(tcase)
        reached = _coeff_last_time(files_now[-1]) if files_now else None
        if reached is None:
            reached = _latest_time(tcase) or None
        return TransientTimeoutError(
            _transient_timeout_message(
                remaining_timeout,
                reached,
                end_t,
                _last_log_delta_t(res.stdout),
            )
        )

    files = _coeff_files(tcase)
    if not files:
        if timed_out:
            # Truthful failure: the transient ran out of wall-clock budget and
            # left nothing gradable — never "produced no coefficient.dat".
            raise _timeout_error()
        return None
    coeff_paths = _transient_coeff_selection(tcase, coeff_start_time)
    early_stop = _read_early_stop_marker(tcase)
    history: Optional[ForceHistory] = None
    history_discard = 0.0 if early_stop else solver_params.transient_discard_fraction
    early_stop_cycles = _early_stop_retained_cycles(solver_params)
    target_cycles = int(early_stop_cycles if early_stop else solver_params.urans_min_periods)
    try:
        history = compute_force_history(
            coeff_paths,
            spec.speed,
            spec.chord,
            history_discard,
            target_cycles=target_cycles,
            alpha_deg=spec.aoa_deg,
            section_thickness_ratio=spec.section_thickness_ratio,
        )
        no_shedding_tail = _force_history_for_no_shedding_horizon(
            list(coeff_paths),
            spec,
            target_cycles=target_cycles,
        )
        if is_no_shedding(no_shedding_tail):
            # This tail owns both the physical verdict and the accepted mean.
            # In particular, do not let a periodic early-stop marker re-include
            # startup forces in an otherwise steady-equivalent result.
            history = no_shedding_tail
    except Exception:  # noqa: BLE001 - quality/history is non-fatal
        history = None
    try:
        if history is not None:
            avg = AveragedCoefficients(
                cl=history.cl_mean,
                cd=history.cd_mean,
                cm=history.cm_mean,
                cl_std=history.cl_rms,
                cd_std=history.cd_rms,
                cm_std=history.cm_rms,
                samples=history.samples,
            )
        else:
            avg = time_averaged_coefficients(coeff_paths[-1], solver_params.transient_discard_fraction)
    except Exception:  # noqa: BLE001 - no usable force rows
        if timed_out:
            raise _timeout_error() from None
        return None
    quality = evaluate_urans_quality(
        tcase,
        history,
        spec.speed,
        spec.chord,
        min_cycles=early_stop_cycles if early_stop else float(solver_params.urans_min_periods),
        min_no_shedding_observation_s=_no_shedding_min_observation_s(
            spec.speed, spec.chord
        ),
        no_shedding_history=no_shedding_tail,
        no_shedding_history_authoritative=True,
    )
    quality = _grade_precalc_established_oscillation(
        tcase,
        list(coeff_paths),
        spec,
        solver_params,
        quality,
        early_stopped=bool(early_stop),
    )
    quality = _grade_precalc_aperiodic_mean(
        tcase,
        list(coeff_paths),
        spec,
        solver_params,
        quality,
        early_stopped=bool(early_stop),
    )
    quality = _grade_full_strict_stationarity(
        tcase,
        list(coeff_paths),
        spec,
        solver_params,
        quality,
        early_stopped=bool(early_stop),
    )
    if early_stop and quality.ok and not quality.no_shedding:
        quality = UransQuality(
            ok=True,
            can_refine=False,
            reason=(
                "URANS early-stop target met: "
                f"{early_stop.get('reason', 'certified stable retained window')}"
            ),
            measured_period_s=quality.measured_period_s,
            retained_cycles=quality.retained_cycles,
            retained_frame_count=quality.retained_frame_count,
            frames_per_cycle=quality.frames_per_cycle,
            retained_start_time=quality.retained_start_time,
            retained_end_time=quality.retained_end_time,
            clean_cycle_audit=quality.clean_cycle_audit,
            aperiodic_mean_certificate=quality.aperiodic_mean_certificate,
            aperiodic_reasons=quality.aperiodic_reasons,
            aperiodic_additional_convective_times=(
                quality.aperiodic_additional_convective_times
            ),
        )
    if timed_out:
        # Honest partial grade: the requested span was NOT simulated, so the
        # point can never claim full quality, and refining a run that already
        # exhausted its wall-clock budget would deterministically time out too.
        reached = _coeff_last_time(files[-1])
        if reached is None:
            reached = _latest_time(tcase)
        stop_clause = (
            f"stopped early at t={reached:.6g}s of {end_t:.6g}s — {march_stop}"
            if march_stop
            else (
                f"timed out at t={reached:.6g}s of {end_t:.6g}s "
                f"(solver timeout {remaining_timeout:g}s)"
            )
        )
        quality = UransQuality(
            ok=False,
            can_refine=False,
            reason=(
                f"{'refined' if refined else 'base'} transient {stop_clause}; "
                f"graded partial window; "
                f"URANS integration {URANS_BUDGET_STOP_MARKER} mid-chunk — the saved "
                f"case state resumes from the last written time step with a bigger "
                f"budget; {quality.reason}"
            ),
            measured_period_s=quality.measured_period_s,
            retained_cycles=quality.retained_cycles,
            retained_frame_count=quality.retained_frame_count,
            frames_per_cycle=quality.frames_per_cycle,
            retained_start_time=quality.retained_start_time,
            retained_end_time=quality.retained_end_time,
            no_shedding=quality.no_shedding,
            clean_cycle_audit=quality.clean_cycle_audit,
            aperiodic_mean_certificate=quality.aperiodic_mean_certificate,
            aperiodic_reasons=quality.aperiodic_reasons,
            aperiodic_additional_convective_times=(
                quality.aperiodic_additional_convective_times
            ),
        )
    return TransientResult(
        avg=avg,
        case_dir=tcase,
        force_history=history,
        quality=quality,
        start_time=start_t,
        end_time=end_t,
        run_time=run_time,
        refined=refined,
        early_stopped=bool(early_stop),
        wall_seconds=wall_seconds,
        coeff_paths=list(coeff_paths),
    )


#: Emergency guard only. Real runs are bounded first by one monotonic tier
#: deadline and the measured wall-rate projection below. The former 24-chunk
#: guard still preempted healthy slow relaxation in production (A63A108C,
#: alpha=18): its latest certification tail was stable after chunk 24, while
#: the longer retained context still needed more same-case time to clear the
#: intentional monotonic-trend guard and most of the wall budget remained.
#: Ninety-six three-period chunks leave that budget controller in charge while
#: retaining a finite last-resort bound for pathological zero-cost test/fake
#: runners; real no-progress chunks are stopped independently after one call.
URANS_CONTINUATION_MAX_CHUNKS = 96

#: A nonstationary preliminary window is not remediated by repeatedly adding a
#: single period. Add a meaningful measured tail so a relaxing signal can
#: actually expose stable, phase-repeatable cycles on the next grade.
URANS_NONSTATIONARY_EXTENSION_PERIODS = 3.0

#: Period acquisition is staged rather than declaring a short slow-shedding
#: URANS run terminal. The first two horizons preserve the legacy/default search
#: points; the final horizon is derived from the slow edge of the physical
#: shedding band and the request's startup discard.
URANS_PERIOD_ACQUISITION_GUESSED_CYCLES = (10.0, 20.0)

#: OpenFOAM may stop its final adaptive time step just below a requested
#: cumulative horizon.  A fractional clean-up chunk can then request the same
#: boundary repeatedly without producing a new saved step or force sample.
#: Every acquisition continuation therefore owns at least one whole initial
#: guess of forward simulated time.  Once that crosses the current boundary,
#: the next grade can select the later physical slow-shedding horizon.
URANS_PERIOD_ACQUISITION_MIN_CHUNK_GUESSES = 1.0


def _period_acquisition_write_interval(guessed_period_s: float) -> float:
    """Sparse field cadence while no shedding period is measurable yet.

    The slow edge of the accepted physical band spans ten St=0.5 guesses.  A
    ``guessed_period / 30`` cadence therefore wrote roughly 300 full OpenFOAM
    states per real slow cycle (about 1,100 through the default acquisition
    horizon), even for truly steady/no-shedding cases that publish no frame
    track.  Record 30 states per *slow-edge* period instead; the live monitor
    switches immediately to ``measured_period / 30`` after a credible lock.
    """
    slow_st = float(SHEDDING_STROUHAL_BAND[0])
    slow_period_in_guesses = TRANSIENT_INITIAL_STROUHAL / slow_st
    return (
        float(guessed_period_s)
        * slow_period_in_guesses
        / URANS_FRAME_WRITE_PER_CYCLE
    )


def _quality_with(quality: UransQuality, **updates) -> UransQuality:
    """Copy a UransQuality with the given fields replaced (measurements kept)."""
    base = dict(
        ok=quality.ok,
        can_refine=quality.can_refine,
        reason=quality.reason,
        measured_period_s=quality.measured_period_s,
        retained_cycles=quality.retained_cycles,
        retained_frame_count=quality.retained_frame_count,
        frames_per_cycle=quality.frames_per_cycle,
        retained_start_time=quality.retained_start_time,
        retained_end_time=quality.retained_end_time,
        no_shedding=quality.no_shedding,
        clean_cycle_audit=quality.clean_cycle_audit,
        aperiodic_mean_certificate=quality.aperiodic_mean_certificate,
        aperiodic_reasons=quality.aperiodic_reasons,
        aperiodic_additional_convective_times=(
            quality.aperiodic_additional_convective_times
        ),
    )
    base.update(updates)
    return UransQuality(**base)


def _quality_allows_more_integration(quality: UransQuality, target_cycles: float) -> bool:
    if quality.ok or quality.no_shedding:
        return False
    if quality.can_refine and quality.aperiodic_reasons:
        return True
    period = quality.measured_period_s
    if period is None or not math.isfinite(period) or period <= 0:
        return False
    if quality.can_refine:
        return True
    reason = quality.reason.lower()
    if any(
        marker in reason
        for marker in (
            URANS_BUDGET_STOP_MARKER,
            "timed out",
            "stopped early",
            "failed",
            "crashed",
            "diverged",
            "could not be measured",
            "missing or flat",
        )
    ):
        return False
    eps = 1e-9
    too_short = quality.retained_cycles + eps < target_cycles
    too_sparse = (
        quality.frames_per_cycle > 0.0
        and quality.frames_per_cycle + eps < URANS_MIN_FRAMES_PER_CYCLE
    )
    not_stationary = (
        "not stationary" in reason
        or "established-oscillation" in reason
        or "clean-cycle certification" in reason
    )
    return too_short or too_sparse or not_stationary


def _transient_physical_progress_time(
    case_dir: Path,
    result: TransientResult | None = None,
) -> float:
    """Strongest measured same-case progress token (never a requested endTime)."""

    values = [_latest_time(case_dir)]
    if result is not None and result.force_history is not None:
        history = result.force_history
        if history.t:
            values.append(float(history.t[-1]))
        if history.window_end is not None:
            values.append(float(history.window_end))
    files = _coeff_files(case_dir)
    if files:
        coefficient_end = _coeff_last_time(files[-1])
        if coefficient_end is not None:
            values.append(float(coefficient_end))
    return max(value for value in values if math.isfinite(value))


def _quality_needs_period_acquisition(
    quality: UransQuality, solver_params: SolverParams
) -> bool:
    """Whether a short URANS run needs more guessed-period data before grading.

    This is deliberately narrower than generic refinement: only a non-terminal
    run with real-but-yet-unmeasurable shedding reaches it. No-shedding,
    wall-budget, timeout, crash and divergence outcomes remain terminal here.
    """
    if (
        quality.ok
        or quality.no_shedding
        or quality.measured_period_s is not None
    ):
        return False
    reason = quality.reason.lower()
    if any(
        marker in reason
        for marker in (
            URANS_BUDGET_STOP_MARKER,
            "timed out",
            "stopped early",
            "failed",
            "crashed",
            "diverged",
        )
    ):
        return False
    return "could not be measured" in reason or "missing or flat" in reason


def _period_acquisition_horizons(solver_params: SolverParams) -> tuple[float, ...]:
    """Cumulative initial-period horizons that cover the physical slow edge."""
    discard = min(max(solver_params.transient_discard_fraction, 0.0), 0.95)
    retained_fraction = max(1e-6, 1.0 - discard)
    slow_st = float(SHEDDING_STROUHAL_BAND[0])
    slow_period_in_guesses = TRANSIENT_INITIAL_STROUHAL / slow_st
    # ``estimate_period`` requires two cycles. A small numerical overshoot keeps
    # the retained span on the safe side of its exact >= comparison.
    slow_edge_horizon = math.ceil(
        URANS_PERIOD_ACQUISITION_SLOW_PERIODS
        * slow_period_in_guesses
        / retained_fraction
    )
    profile_horizon = min(
        20.0,
        max(URANS_PERIOD_ACQUISITION_GUESSED_CYCLES[0], float(solver_params.transient_cycles)),
    )
    return tuple(
        sorted(
            {
                profile_horizon,
                URANS_PERIOD_ACQUISITION_GUESSED_CYCLES[1],
                float(slow_edge_horizon),
            }
        )
    )


def _continuation_period_estimate(
    tcase: Path,
    result: TransientResult,
    spec: CaseSpec,
    solver_params: SolverParams,
) -> Optional[PeriodEstimate]:
    """Measure continuation cadence from the same evidence window as grading.

    ``ForceHistory`` is a deliberately compact publication object: preliminary
    fidelity keeps only its final three periods.  Splitting that object into
    independent halves can therefore never satisfy the period estimator's
    two-cycle-per-half floor, even when the underlying merged restart history
    contains many settled cycles.  Prefer the full coefficient segments owned
    by this transient and apply the same retained-window rule as the live
    quality grader.  The compact history remains a safe sizing fallback when
    the in-flight files cannot be read.
    """

    if result.coeff_paths:
        try:
            t_all, cl_all, cd_all, cm_all = coefficient_series(
                result.coeff_paths
            )
            if result.early_stopped:
                t_c, cl_c, _cd_c, _cm_c = _early_stop_retained_series(
                    tcase, t_all, cl_all, cd_all, cm_all
                )
            else:
                t_c, cl_c, _cd_c, _cm_c = discard_startup(
                    t_all,
                    cl_all,
                    cd_all,
                    cm_all,
                    fraction=solver_params.transient_discard_fraction,
                )
            estimate = estimate_period(
                t_c,
                cl_c,
                speed=spec.speed,
                chord=spec.chord,
                alpha_deg=spec.aoa_deg,
                section_thickness_ratio=spec.section_thickness_ratio,
            )
            if (
                not result.early_stopped
                and (estimate is None or estimate.ambiguous)
            ):
                clean_tail = clean_periodic_tail(
                    t_c,
                    cl_c,
                    _cd_c,
                    _cm_c,
                    speed=spec.speed,
                    chord=spec.chord,
                    required_cycles=_early_stop_certification_cycles(
                        solver_params
                    ),
                    alpha_deg=spec.aoa_deg,
                    section_thickness_ratio=spec.section_thickness_ratio,
                )
                if clean_tail is not None:
                    t_c, cl_c, _cd_c, _cm_c = clean_tail.series
                    estimate = estimate_period(
                        t_c,
                        cl_c,
                        speed=spec.speed,
                        chord=spec.chord,
                        alpha_deg=spec.aoa_deg,
                        section_thickness_ratio=spec.section_thickness_ratio,
                    )
            if estimate is not None:
                return estimate
        except Exception:  # noqa: BLE001 - in-flight evidence may be partial
            pass

    history = result.force_history
    if history is None or len(history.t) < 8:
        return None
    return estimate_period(
        history.t,
        history.cl,
        speed=spec.speed,
        chord=spec.chord,
        alpha_deg=spec.aoa_deg,
        section_thickness_ratio=spec.section_thickness_ratio,
    )


def _period_ambiguity_detail(estimate: PeriodEstimate) -> str:
    """Human-readable half-window diagnostic that is safe for missing halves."""

    first = (
        f"{estimate.first_half_s:.4g}s"
        if estimate.first_half_s is not None
        else "unavailable"
    )
    second = (
        f"{estimate.second_half_s:.4g}s"
        if estimate.second_half_s is not None
        else "unavailable"
    )
    if estimate.first_half_s is None or estimate.second_half_s is None:
        verdict = "were not both measurable"
        usage = (
            f"using full-window period {estimate.period_s:.4g}s "
            "for continuation only"
        )
    else:
        verdict = f"differ by >{PERIOD_AMBIGUITY_TOLERANCE:.0%}"
        usage = f"using conservative shorter period {estimate.period_s:.4g}s"
    return (
        f"half-window estimates {first} / {second} {verdict}; "
        f"{usage}"
    )


def _full_observation_chunk(
    tcase: Path,
    result: TransientResult,
    spec: CaseSpec,
    solver_params: SolverParams,
    *,
    estimate: Optional[PeriodEstimate],
    transient_start: float,
    span: float,
    proposed_chunk: float,
    rate: float,
    total_wall: float,
    timeout: float,
    remaining_seconds: float,
) -> Optional[float]:
    """One useful raw-horizon observation, never a periodic repair or a grade.

    This is considered only after the ordinary chunk fails its wall projection.
    Keep its numerical/output controls; shorten only its next decision boundary.
    Unknown cost and a sub-guess residual cannot justify another solver call.
    One existing acquisition guess pads the checkpoint for discrete force
    endpoints; the independent raw certificate horizon remains unchanged.
    """
    quality = result.quality
    if (
        solver_params.urans_fidelity != UransFidelity.full
        or result.refined
        or result.early_stopped
        or quality.ok
        or quality.no_shedding
        or quality.clean_cycle_audit is not None
        or quality.retained_cycles + 1e-9 >= float(solver_params.urans_min_periods)
        or (estimate is not None and not estimate.ambiguous)
        or result.force_history is None
        or len(result.force_history.t) < 8
        or (tcase / URANS_FULL_OBSERVATION_MARKER).exists()
        or (tcase / URANS_IMPULSE_RECOVERY_MARKER).exists()
        or (tcase / URANS_NUMERICAL_RECOVERY_DIR).exists()
    ):
        return None
    if any(
        marker in quality.reason.lower()
        for marker in (
            URANS_BUDGET_STOP_MARKER, "timed out", "stopped early",
            "failed", "crashed", "diverged", "grading error", "reducer-error",
            "evidence is missing", "recovery exhausted",
            URANS_CONTINUATION_REQUIRED_MARKER,
        )
    ):
        return None
    horizon = _no_shedding_min_observation_s(spec.speed, spec.chord)
    minimum_chunk = physics.shedding_period(
        spec.speed, spec.chord, strouhal=TRANSIENT_INITIAL_STROUHAL
    )
    checkpoint = horizon + minimum_chunk * URANS_PERIOD_ACQUISITION_MIN_CHUNK_GUESSES
    restart_time = _latest_time(tcase)
    chunk = transient_start + checkpoint - restart_time
    if not all(
        math.isfinite(value)
        for value in (
            horizon, minimum_chunk, span, chunk, rate, total_wall, timeout,
            remaining_seconds,
        )
    ):
        return None
    if (
        rate <= 0.0 or total_wall < 0.0 or timeout <= 0.0
        or horizon - span < minimum_chunk
        or chunk <= 0.0 or chunk >= proposed_chunk
    ):
        return None
    projected = chunk / rate
    if (
        total_wall + projected > URANS_REFINE_BUDGET_FRACTION * timeout
        or projected > remaining_seconds
    ):
        return None
    return chunk


def _claim_full_observation(
    tcase: Path, spec: CaseSpec, *, transient_start: float, chunk: float,
    cost_origin: float, measured_wall: float, rate: float,
    cost_basis: str = "current_job",
) -> bool:
    """Consume the same trajectory opportunity before any solver invocation."""
    try:
        with (tcase / URANS_FULL_OBSERVATION_MARKER).open("x") as marker:
            json.dump({
                "transient_start": transient_start,
                "horizon_s": _no_shedding_min_observation_s(spec.speed, spec.chord),
                "checkpoint_time": _latest_time(tcase) + chunk,
                "requested_chunk_s": chunk,
                "cost_origin": cost_origin,
                "measured_wall_s": measured_wall,
                "projected_wall_s": chunk / rate,
                "cost_basis": cost_basis,
            }, marker, sort_keys=True)
            marker.write("\n")
    except FileExistsError:
        return False
    except OSError as exc:
        raise InfrastructureError("Cannot retain FULL observation scheduling state") from exc
    return True


def _saved_transient_solve_cost(
    tcase: Path, resume: TransientResume, coeff_paths: list[Path],
) -> tuple[float, float, float] | None:
    """Read an actual stopped solver's clock, never infer cost from history age.

    A log can cover only the last restart, while force history covers many jobs.
    Require its own mesh-time origin and a completed Time/ClockTime record at
    the selected saved field, corroborated by the coefficient bytes. ClockTime
    is the elapsed wall clock of that process, including its startup; using it
    rather than CPU ExecutionTime also remains conservative for MPI. Missing,
    reset, oversized, partial or mismatched records do not authorize a rate.
    """
    path = tcase / "log.pimpleFoam"
    try:
        before = path.stat()
        if not path.is_file() or not 0 < before.st_size <= _CONTINUATION_SOLVER_LOG_MAX_BYTES:
            return None
        control = tcase / "system" / "controlDict"
        if not control.is_file() or control.stat().st_size > _CONTINUATION_METADATA_MAX_BYTES:
            return None
        application = _continuation_control_entry(control.read_text(), "application")
        if application not in {"pimpleFoam", "rhoPimpleFoam", "rhoCentralFoam"}:
            return None
        active = seen_solver = False
        origin = pending = None
        previous_time = previous_clock = None
        measured = None
        tolerance = 1e-9 * max(1.0, resume.resume_from - resume.transient_start)
        with path.open("rb", buffering=1024**2) as log:
            consumed = 0
            while raw := log.readline(_CONTINUATION_SOLVER_LOG_MAX_LINE_BYTES + 1):
                consumed += len(raw)
                if len(raw) > _CONTINUATION_SOLVER_LOG_MAX_LINE_BYTES or consumed > before.st_size:
                    return None
                raw = raw.lstrip()
                if not raw.startswith((b"Exec", b"Create mesh", b"Time")):
                    continue
                line = raw.decode("utf-8")
                command = re.fullmatch(r"\s*Exec\s*:\s*(.*?)\s*", line)
                if command:
                    active = re.search(r"(?:^|\s)" + re.escape(application) + r"(?:\s|$)", command[1]) is not None
                    if active:
                        if seen_solver:
                            return None
                        seen_solver = True
                    continue
                if not active:
                    continue  # MPI preparation/reconstruction clocks are not solver cost.
                mesh = re.fullmatch(r"\s*Create mesh for time = (\S+)\s*", line)
                step = re.fullmatch(r"\s*Time = (\S+)\s*", line)
                clock = re.fullmatch(r"\s*ExecutionTime = \S+ s\s+ClockTime = (\S+) s\s*", line)
                if mesh:
                    if origin is not None:
                        return None
                    origin = float(mesh[1])
                    if not math.isfinite(origin) or not resume.transient_start <= origin < resume.resume_from:
                        return None
                elif step:
                    if pending is not None:
                        return None
                    pending = float(step[1])
                    if not math.isfinite(pending):
                        return None
                elif clock and pending is not None:
                    wall = float(clock[1])
                    if (
                        origin is None or not math.isfinite(wall) or wall < 0.0
                        or pending <= origin
                        or (previous_time is not None and pending <= previous_time)
                        or (previous_clock is not None and wall < previous_clock)
                    ):
                        return None
                    previous_time, previous_clock = pending, wall
                    if wall > 0.0 and abs(pending - resume.resume_from) <= tolerance:
                        measured = (origin, pending, wall)
                    pending = None
        after = path.stat()
        if (
            consumed != before.st_size or measured is None
            or (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
            != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
        ):
            return None
        times, _cl, _cd, _cm = coefficient_series(coeff_paths)
        invalid = coefficient_invalid_value_times(coeff_paths)
        start, end, wall = measured
        rate = (end - start) / wall
        if (
            not math.isfinite(rate) or rate <= 0.0
            or not any(abs(_time_of(path) - start) <= tolerance for path in coeff_paths)
            or ((times >= start - tolerance) & (times <= end + tolerance)).sum() < 8
            or not (abs(times - end) <= tolerance).any()
            or any(start - tolerance <= float(t) <= end + tolerance for t in invalid)
        ):
            return None
        return measured
    except (OSError, UnicodeError, ValueError, IndexError):
        return None


def _saved_full_resume_result(
    tcase: Path, resume: TransientResume, spec: CaseSpec,
    solver_params: SolverParams, coeff_paths: list[Path],
) -> TransientResult:
    """Reassess saved raw bytes for scheduling; never edit the failed source row."""
    history = compute_force_history(
        coeff_paths, spec.speed, spec.chord, solver_params.transient_discard_fraction,
        target_cycles=int(solver_params.urans_min_periods),
        alpha_deg=spec.aoa_deg, section_thickness_ratio=spec.section_thickness_ratio,
    )
    quiet = _force_history_for_no_shedding_horizon(
        coeff_paths, spec, target_cycles=int(solver_params.urans_min_periods),
    )
    if is_no_shedding(quiet):
        history = quiet
    quality = evaluate_urans_quality(
        tcase, history, spec.speed, spec.chord,
        min_cycles=float(solver_params.urans_min_periods),
        no_shedding_history=quiet, no_shedding_history_authoritative=True,
    )
    early_stopped = bool(_read_early_stop_marker(tcase))
    quality = _grade_full_strict_stationarity(
        tcase, coeff_paths, spec, solver_params, quality,
        early_stopped=early_stopped,
    )
    return TransientResult(
        avg=AveragedCoefficients(
            cl=history.cl_mean, cd=history.cd_mean, cm=history.cm_mean,
            cl_std=history.cl_rms, cd_std=history.cd_rms, cm_std=history.cm_rms,
            samples=history.samples,
        ),
        case_dir=tcase, force_history=history, quality=quality,
        start_time=resume.transient_start, end_time=resume.resume_from,
        run_time=resume.resume_from - resume.transient_start,
        refined=resume.source_refined or resume.transient_subdir.endswith("_refined"),
        early_stopped=early_stopped, coeff_paths=coeff_paths,
    )


def _initial_full_resume_chunk(
    tcase: Path, resume: TransientResume, spec: CaseSpec,
    solver_params: SolverParams, runner, *, proposed_chunk: float,
    initial_period: float, period: float | None, timeout: float,
    started: float, deadline: float,
) -> tuple[float, TransientResult | None]:
    """Apply the existing FULL observation gate before a budget-stop restart.

    Historical solver cost is an estimate for this one decision, not elapsed
    time or measured progress of the new job. Subsequent chunks use only the
    new job's measured rate. Ordinary affordable chunks retain their controls.
    """
    paths = _transient_coeff_selection(tcase, resume.transient_start)
    if (
        not paths or not math.isfinite(resume.transient_start)
        or not math.isfinite(resume.resume_from) or resume.resume_from <= resume.transient_start
        or _latest_time(tcase) != resume.resume_from
        or read_transient_start_marker(tcase) != resume.transient_start
        or any(_time_of(path) < resume.transient_start - 1e-9 for path in paths)
    ):
        raise InfrastructureError("Saved FULL continuation does not match the staged time lineage")
    try:
        saved = _saved_full_resume_result(tcase, resume, spec, solver_params, paths)
    except (OSError, ValueError, IndexError, ZeroDivisionError) as exc:
        raise InfrastructureError("Saved FULL continuation has unreadable force history") from exc
    audit = saved.quality.clean_cycle_audit
    exhausted = clean_cycle_recovery_exhausted(audit, fidelity="full")
    if audit is not None and not exhausted:
        # A three-period corrective tail cannot reset the original trajectory's
        # physical cap. Count whole periods just as the live recovery loop does.
        available_periods = clean_cycle_max_periods("full") - audit.physical_periods
        proposed_chunk = min(proposed_chunk, available_periods * audit.period_s)

    def current_budget() -> tuple[float, float]:
        now = time.monotonic()
        elapsed = max(0.0, now - started)
        remaining = max(0.0, min(timeout - elapsed, deadline - now))
        case_remaining = case_solver_remaining_seconds(runner, spec)
        if case_remaining is not None:
            remaining = min(remaining, case_remaining)
        return elapsed, remaining

    cost = None if exhausted else _saved_transient_solve_cost(tcase, resume, paths)
    elapsed, remaining = current_budget()
    if cost is not None:
        cost_origin, cost_end, measured_wall = cost
        rate = (cost_end - cost_origin) / measured_wall
        projected = proposed_chunk / rate
        if elapsed + projected <= URANS_REFINE_BUDGET_FRACTION * timeout and projected <= remaining:
            return proposed_chunk, None
        estimate = _continuation_period_estimate(tcase, saved, spec, solver_params)
        span = max(0.0, _transient_physical_progress_time(tcase, saved) - resume.transient_start)
        elapsed, remaining = current_budget()
        observation = _full_observation_chunk(
            tcase, saved, spec, solver_params, estimate=estimate,
            transient_start=resume.transient_start, span=span,
            proposed_chunk=proposed_chunk, rate=rate, total_wall=elapsed,
            timeout=timeout, remaining_seconds=remaining,
        )
        if observation is not None and _claim_full_observation(
            tcase, spec, transient_start=resume.transient_start, chunk=observation,
            cost_origin=cost_origin, measured_wall=measured_wall, rate=rate,
            cost_basis="saved_solver_log",
        ):
            return observation, None
        detail = "the first chunk and eligible FULL observation cannot fit the remaining budget"
    elif (
        not exhausted and period is None and proposed_chunk <= 2.0 * initial_period
        and remaining > 0.0 and elapsed < URANS_REFINE_BUDGET_FRACTION * timeout
    ):
        # Preserve the existing small no-period acquisition fallback. Do not
        # turn unknown cost into a guessed rate for a large retained deficit.
        return proposed_chunk, None
    else:
        detail = "saved solver timing is unavailable" if not exhausted else "the cumulative FULL clean-cycle recovery limit is exhausted"
    saved.quality = _quality_with(
        saved.quality, ok=False, can_refine=False,
        reason=f"URANS integration {URANS_BUDGET_STOP_MARKER}: {detail}; {saved.quality.reason}",
    )
    return proposed_chunk, saved


def _extend_transient_until_periods(
    tcase: Path,
    first: TransientResult,
    transient_start: float,
    airfoil,
    tmesh,
    patches,
    spec,
    fluid,
    roughness,
    solver_params,
    runner,
    n_proc,
    timeout,
    initial_delta_t: float,
    cancel_check: CancelCheck = None,
    rate_origin: Optional[float] = None,
    deadline: Optional[float] = None,
) -> TransientResult:
    """Integrate until ``urans_min_periods`` WHOLE shedding periods are retained
    after startup discard, extending the SAME transient case in continuation
    chunks (the existing restart mechanics: ``write_transient`` from latestTime
    + solver restart — no second continuation path). The period is tracked on
    the fly from the Cl signal by band-constrained autocorrelation
    (``estimate_period`` with the flow's plausible Strouhal window); an
    ambiguous period remains usable only to size another continuation chunk;
    it cannot certify established oscillation until both half-windows agree.

    Stops early — grading honestly — when the wall-clock budget guard projects
    (from the measured solve rate) that the next chunk cannot fit the solver
    timeout budget: quality then carries "retained M.x of N periods (budget)".
    FULL may shorten one unaffordable tentative-period extension to the
    existing independent raw steady horizon when measured cost permits it.
    This scheduling opportunity survives continuation and never certifies data.
    A physically long-enough no-shedding observation and a tier-certified
    stable early stop break the loop immediately.
    """
    target = float(solver_params.urans_min_periods)
    discard = min(max(solver_params.transient_discard_fraction, 0.0), 0.95)
    result = first
    total_wall = max(0.0, first.wall_seconds)
    end_time = first.end_time
    chunks = 0
    while chunks < URANS_CONTINUATION_MAX_CHUNKS:
        history = result.force_history
        estimate = None
        acquiring_period = _quality_needs_period_acquisition(
            result.quality, solver_params
        )
        can_continue = _quality_allows_more_integration(result.quality, target)
        if (
            result.quality.no_shedding
            or (not can_continue and not acquiring_period)
        ):
            break
        # Field-write cadence is intentionally sparse during period
        # acquisition, while force coefficients are sampled every solver step.
        # Select the next cumulative horizon from the strongest physical
        # progress token. Using only the latest restartable time directory can
        # leave the controller just below an already-observed horizon and
        # schedule a tiny chunk whose force history cannot advance (production
        # angle 12: field t=0.0661364, force t=0.0666674, 20-period boundary).
        span = max(
            0.0,
            _transient_physical_progress_time(tcase, result) - transient_start,
        )
        if span <= 0.0:
            break
        if acquiring_period:
            guessed_period = initial_delta_t * 5000.0
            guessed_cycles = span / guessed_period
            next_horizon = next(
                (
                    horizon
                    for horizon in _period_acquisition_horizons(solver_params)
                    if horizon > guessed_cycles + 1e-6
                ),
                None,
            )
            if next_horizon is None:
                result.quality = _quality_with(
                    result.quality,
                    can_refine=False,
                    reason=(
                        "URANS period acquisition exhausted the physical slow-shedding "
                        f"horizon ({guessed_cycles:.1f} initial guesses); "
                        f"{result.quality.reason}"
                    ),
                )
                break
            next_horizon = max(
                next_horizon,
                guessed_cycles + URANS_PERIOD_ACQUISITION_MIN_CHUNK_GUESSES,
            )
            period = guessed_period
            retained = result.quality.retained_cycles
            chunk_sim = (next_horizon - guessed_cycles) * guessed_period
            write_interval = _period_acquisition_write_interval(guessed_period)
            period_note = (
                f" (period acquisition: extending from {guessed_cycles:.1f} to "
                f"{next_horizon:g} initial guesses)"
            )
            logger.warning("URANS continuation%s", period_note)
        else:
            if history is None or len(history.t) < 8:
                break
            estimate = _continuation_period_estimate(
                tcase,
                result,
                spec,
                solver_params,
            )
            period = estimate.period_s if estimate is not None else None
            period_note = ""
            if estimate is not None and estimate.ambiguous:
                period_note = f" (period ambiguous: {_period_ambiguity_detail(estimate)})"
                logger.warning("URANS continuation period tracking%s", period_note)
            if period is None:
                period = history.period_s or result.quality.measured_period_s
            if period is None or not math.isfinite(period) or period <= 0:
                break
            retained = span * (1.0 - discard) / period
            # Quality counts WHOLE retained cycles (integer sub-windows), so a
            # span-retention of ~2.9 still grades as 2 whole cycles. Overshoot
            # past the integer boundary so the loop and the gate agree.
            target_deficit = target + RETENTION_SAFETY_CYCLES - retained
            reason = result.quality.reason.lower()
            precalc = solver_params.urans_fidelity == UransFidelity.precalc
            sparse = precalc and (
                result.quality.frames_per_cycle + 1e-9 < URANS_MIN_FRAMES_PER_CYCLE
                or "frames/cycle" in reason
            )
            # Both tiers own a live stationarity verdict.  Precalc uses the
            # established-oscillation test; full uses the strict mean-drift
            # gate.  Either needs a meaningful measured same-case tail before
            # the attempt can become terminal.
            not_stationary = (
                "not stationary" in reason
                or "established-oscillation" in reason
                or "clean-cycle certification" in reason
                or (
                    solver_params.urans_fidelity == UransFidelity.full
                    and "strict stationarity verdict unavailable" in reason
                )
            )
            audit = with_clean_cycle_recovery_progress(
                result.quality.clean_cycle_audit,
                origin_time=transient_start,
                latest_time=_transient_physical_progress_time(tcase, result),
            )
            if audit is not result.quality.clean_cycle_audit:
                result.quality = _quality_with(
                    result.quality,
                    clean_cycle_audit=audit,
                )
            fidelity = solver_params.urans_fidelity.value
            required_clean_cycles = clean_cycle_minimum(fidelity)
            clean_extension = (
                additional_periods_for_clean_suffix(
                    audit,
                    fidelity=fidelity,
                    required_cycles=required_clean_cycles,
                    borderline=not_stationary and audit.certified,
                    maximum_chunk_periods=(
                        1
                        if audit.terminal_clean_cycles >= required_clean_cycles
                        else 3
                    ),
                )
                if audit is not None
                else 0
            )
            if audit is not None and not result.quality.ok:
                # A terminal interpretation cannot be abandoned merely
                # because it already has a long clean suffix: the explicit
                # tier ceilings are FAST=9 and FINAL=12 physical periods. This
                # lets the controller collect the approved additional clean
                # physical cycles after a corrupt terminal period.
                if clean_cycle_recovery_exhausted(audit, fidelity=fidelity):
                    result.quality = _quality_with(
                        result.quality,
                        ok=False,
                        can_refine=False,
                        clean_cycle_audit=audit,
                        reason=(
                            "URANS clean-cycle recovery exhausted: "
                            f"{audit.terminal_clean_cycles} terminal clean cycles across "
                            f"{audit.physical_periods} measured periods; automatic publication is "
                            "withheld for solver recovery. "
                            + result.quality.reason
                        ),
                    )
                    break
            if target_deficit <= 1e-6 and not (sparse or not_stationary or clean_extension):
                break
            sparse_tail_only = sparse and target_deficit <= 1e-6 and not not_stationary
            if sparse_tail_only:
                # The aerodynamic retained-period target is already satisfied;
                # only the published last-three-period FIELD tail is sparse.
                # Three newly written measured periods replace that tail in
                # full. Applying the global startup-retention fraction here
                # turned this into 3/(1-discard)=5 periods at the default 40%
                # discard, adding 67% solver/I/O work without adding evidence.
                chunk_sim = float(URANS_FRAME_SPAN_PERIODS) * period
            else:
                chunk_sim = target_deficit * period / max(
                    1e-6, 1.0 - discard
                )
                if sparse:
                    # Replace the full published last-three-period field tail
                    # in one measured-cadence chunk.
                    chunk_sim = max(
                        chunk_sim,
                        float(URANS_FRAME_SPAN_PERIODS) * period,
                    )
                if not_stationary:
                    # Relaxation/trend diagnostics need several newly measured
                    # periods, not another one-period sample of the same tail.
                    chunk_sim = max(
                        chunk_sim,
                        URANS_NONSTATIONARY_EXTENSION_PERIODS * period,
                    )
            if clean_extension:
                # Clean-cycle repair starts only after the normal retained
                # horizon exists.  It must append actual physical periods to
                # the terminal suffix, never re-apply startup discard and
                # overrun the requested three-then-one recovery sequence.
                repair_span = clean_extension * period
                if target_deficit <= 1e-6:
                    chunk_sim = repair_span
                else:
                    chunk_sim = max(chunk_sim, repair_span)
            write_interval = period / URANS_FRAME_WRITE_PER_CYCLE
        # Prod naca-4412 -15deg precalc retained 2.00/3.00 cycles at 19.5
        # frames/cycle and was not yet stationary, but still had a measurable
        # period and hours of budget. Those blockers are solved by more
        # integration; the next chunk writes at the dedicated frame cadence
        # while the budget guard below remains the honest stop condition.
        if timeout and total_wall > 0.0:
            # Rate = THIS job's simulated progress per wall second. For a
            # cross-job continuation the retained window spans prior jobs'
            # simulated time too, so the rate must measure from the resume
            # point (rate_origin), never from the transient start.
            rate_span = max(
                0.0,
                _latest_time(tcase) - (rate_origin if rate_origin is not None else transient_start),
            )
            rate = rate_span / total_wall  # simulated seconds per wall second
            projected_wall_s = chunk_sim / rate if rate > 0.0 else math.inf
            if total_wall + projected_wall_s > URANS_REFINE_BUDGET_FRACTION * timeout:
                remaining = max(0.0, float(timeout) - total_wall)
                if deadline is not None:
                    remaining = min(remaining, max(0.0, deadline - time.monotonic()))
                case_remaining = case_solver_remaining_seconds(runner, spec)
                if case_remaining is not None:
                    remaining = min(remaining, case_remaining)
                observation_chunk = _full_observation_chunk(
                    tcase, result, spec, solver_params,
                    estimate=estimate, transient_start=transient_start, span=span,
                    proposed_chunk=chunk_sim, rate=rate, total_wall=total_wall,
                    timeout=float(timeout), remaining_seconds=remaining,
                )
                if observation_chunk is not None:
                    # Exclusive creation consumes the opportunity before launch.
                    # Even a partial/failed/interrupted call must not earn it again.
                    if not _claim_full_observation(
                        tcase, spec, transient_start=transient_start, chunk=observation_chunk,
                        cost_origin=rate_origin if rate_origin is not None else transient_start,
                        measured_wall=total_wall, rate=rate,
                    ):
                        observation_chunk = None
                if observation_chunk is not None:
                    chunk_sim = observation_chunk
                    period_note += " (one bounded FULL raw-horizon observation)"
                    logger.warning(
                        "URANS continuation%s: %.6gs in projected %.0fs",
                        period_note, chunk_sim, chunk_sim / rate,
                    )
            projected_wall_s = chunk_sim / rate if rate > 0.0 else math.inf
            if total_wall + projected_wall_s > URANS_REFINE_BUDGET_FRACTION * timeout:
                if (tcase / URANS_FULL_OBSERVATION_MARKER).exists():
                    period_note += " (bounded FULL observation already requested; no repeat)"
                reason = (
                    f"URANS integration {URANS_BUDGET_STOP_MARKER}: "
                    f"retained {retained:.1f} of {target:g} periods (budget); "
                    f"{total_wall / 3600.0:.2f}h elapsed plus "
                    f"{projected_wall_s / 3600.0:.2f}h estimated for the next chunk. "
                    f"The projected total of {(total_wall + projected_wall_s) / 3600.0:.2f}h "
                    f"exceeds the {URANS_REFINE_BUDGET_FRACTION * timeout / 3600.0:.2f}h "
                    f"continuation limit ({URANS_REFINE_BUDGET_FRACTION:.0%} of the "
                    f"{timeout / 3600.0:.2f}h solver timeout){period_note}. {result.quality.reason}"
                )
                logger.warning(reason)
                result.quality = _quality_with(
                    result.quality,
                    ok=False,
                    can_refine=False,
                    reason=reason,
                    measured_period_s=(
                        result.quality.measured_period_s
                        if acquiring_period
                        else result.quality.measured_period_s or period
                    ),
                )
                break
        if result.early_stopped:
            # A rejected early-stop marker belongs to the just-graded chunk.
            # Remove it before continuing so the next attempt cannot mistake
            # stale certification evidence for a new early stop.
            (tcase / URANS_EARLY_STOP_MARKER).unlink(missing_ok=True)
            result.early_stopped = False
        remaining_timeout = float(timeout)
        if deadline is not None:
            remaining_timeout = min(
                remaining_timeout,
                max(0.0, float(deadline) - time.monotonic()),
            )
        if remaining_timeout <= 0.0:
            reason = (
                f"URANS integration {URANS_BUDGET_STOP_MARKER}: exhausted the "
                f"{timeout / 3600.0:.1f}h tier budget before the next same-case "
                f"chunk; {result.quality.reason}"
            )
            result.quality = _quality_with(
                result.quality,
                ok=False,
                can_refine=False,
                reason=reason,
            )
            break
        progress_before = _transient_physical_progress_time(tcase, result)
        try:
            nxt = _run_transient_attempt(
                tcase, airfoil, tmesh, patches, spec, fluid, roughness, solver_params,
                runner, n_proc, remaining_timeout,
                run_time=chunk_sim,
                delta_t=min(initial_delta_t, period / 5000.0),
                write_interval=write_interval,
                max_delta_t=write_interval,
                refined=result.refined,
                coeff_start_time=transient_start,
                cancel_check=cancel_check,
                **_transient_attempt_deadlines(runner, spec, solver_params, n_proc, deadline),
            )
        except TransientTimeoutError as exc:
            if not exc.restartable:
                raise
            # A chunk that timed out without gradable data must not discard the
            # already-graded window; the point keeps its honest partial grade.
            # A TIMEOUT (unlike a crash/divergence) leaves the previous chunk's
            # fields saved and restartable, so the grade carries the pinned
            # continuable marker.
            budget_note = (
                f" URANS integration {URANS_BUDGET_STOP_MARKER} mid-continuation — "
                f"the saved case state resumes from the last written time step;"
            )
            result.quality = _quality_with(
                result.quality,
                ok=False,
                can_refine=False,
                reason=(
                    f"URANS continuation chunk failed after retaining {retained:.1f} of "
                    f"{target:g} periods: {exc};{budget_note} {result.quality.reason}"
                ),
            )
            break
        except (InfrastructureError, MaterialDomainError, DeterministicMeshError):
            # Mesh and execution failures keep their original disposition
            # even if a previous chunk already has a graded window.
            raise
        except OpenFOAMError as exc:
            result.quality = _quality_with(
                result.quality,
                ok=False,
                can_refine=False,
                reason=(
                    f"URANS continuation numerical recovery failed after retaining "
                    f"{retained:.1f} of {target:g} periods: {exc}; "
                    f"{result.quality.reason}"
                ),
            )
            break
        if nxt is None:
            result.quality = _quality_with(
                result.quality,
                ok=False,
                can_refine=False,
                reason=(
                    f"URANS continuation chunk crashed after retaining {retained:.1f} of "
                    f"{target:g} periods; {result.quality.reason}"
                ),
            )
            break
        chunks += 1
        total_wall += max(0.0, nxt.wall_seconds)
        end_time = nxt.end_time
        result = nxt
        progress_after = _transient_physical_progress_time(tcase, nxt)
        progress_tolerance = max(1e-12, abs(progress_before) * 1e-9)
        if progress_after <= progress_before + progress_tolerance:
            end_time = progress_after
            result.quality = _quality_with(
                result.quality,
                ok=False,
                can_refine=False,
                reason=(
                    f"URANS {URANS_CONTINUATION_REQUIRED_MARKER}: the same-case "
                    "chunk produced no measurable simulated-time or force-history "
                    f"advance (t={progress_before:.9g}); {result.quality.reason}"
                ),
            )
            break
    if (
        chunks >= URANS_CONTINUATION_MAX_CHUNKS
        and _quality_allows_more_integration(result.quality, target)
    ):
        if result.early_stopped:
            (tcase / URANS_EARLY_STOP_MARKER).unlink(missing_ok=True)
            result.early_stopped = False
        reason_lower = result.quality.reason.lower()
        needs_more_aerodynamic_evidence = (
            result.quality.retained_cycles + 1e-9 < target
            or "not stationary" in reason_lower
            or "established-oscillation" in reason_lower
            or "clean-cycle certification" in reason_lower
        )
        if needs_more_aerodynamic_evidence:
            reason = (
                f"URANS continuation {URANS_CONTINUATION_REQUIRED_MARKER}: reached the "
                f"{URANS_CONTINUATION_MAX_CHUNKS}-chunk emergency safety cap with "
                f"restartable saved case state; {result.quality.reason}"
            )
        else:
            # Frame density is media-remediation metadata, not an aerodynamic
            # acceptance gate in the public Node classifier.  Do not offer a
            # human continuation merely because the recorder could not replace
            # the full dense tail inside this run's safety cap.
            reason = (
                "URANS frame-recorder remediation reached the "
                f"{URANS_CONTINUATION_MAX_CHUNKS}-chunk emergency safety cap; "
                "coefficients remain graded from force history; "
                f"{result.quality.reason}"
            )
        result.quality = _quality_with(
            result.quality,
            ok=False,
            can_refine=False,
            reason=reason,
        )
    if chunks > 0:
        # The returned result grades the WHOLE merged transient window.
        result.start_time = transient_start
        result.end_time = end_time
        result.run_time = max(0.0, end_time - transient_start)
        result.wall_seconds = total_wall
    return result


def _run_transient(
    case_dir, airfoil, resolved, spec, fluid, roughness, solver_params, runner, n_proc, timeout,
    subdir="transient", shared_mesh_dir: Optional[Path] = None,
    steady_field_dir: Optional[Path] = None, steady_field_accepted: bool = True,
    cancel_check: CancelCheck = None,
    resume: Optional[TransientResume] = None,
    quality_warnings: Optional[list[str]] = None,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
    fresh_precalc_march: bool = False,
    freestream_fallback: bool = False,
):
    """Run URANS and extend it until the tier's quality target is retained.

    Precalc correctable-quality failures continue the same case in bounded,
    measured-cadence chunks; full fidelity preserves its separate refinement
    fallback.

    With ``resume`` the case dir already holds STAGED saved state from a prior
    job (cross-job continuation): mesh/steady/prepare stages are skipped, the
    transient restarts from latestTime, and grading/media run over the history
    merged from the transient's ORIGINAL start."""
    if resume is not None:
        subdir = _find_continuable_transient(case_dir, resume.transient_subdir)
        resume.active_transient_subdir = subdir
    tcase = case_dir / subdir
    initial_period = physics.shedding_period(spec.speed, spec.chord, strouhal=TRANSIENT_INITIAL_STROUHAL)
    initial_delta_t = initial_period / 5000.0
    tier_deadline: Optional[float] = None
    if resume is not None:
        resume_started = time.monotonic()
        # Staged continuation: the saved state IS the case — never wipe or
        # re-prepare it. The shared mesh already sits in constant/polyMesh.
        tmesh = resolved
        patches = get_mesher(resolved.mesher).patches(tmesh)
        transient_start = resume.transient_start
        target = float(solver_params.urans_min_periods)
        discard = min(max(solver_params.transient_discard_fraction, 0.0), 0.95)
        # Size the first continuation chunk from the SAVED merged history
        # (same math as the in-run extension loop); fall back to the Strouhal
        # guess horizon when no period is measurable yet.
        period: Optional[float] = None
        span = max(0.0, resume.resume_from - transient_start)
        try:
            saved_paths = _transient_coeff_selection(tcase, transient_start)
            if saved_paths:
                t_all, cl_all, _cd_all, _cm_all = coefficient_series(saved_paths)
                estimate = estimate_period(
                    t_all,
                    cl_all,
                    speed=spec.speed,
                    chord=spec.chord,
                    alpha_deg=spec.aoa_deg,
                    section_thickness_ratio=spec.section_thickness_ratio,
                )
                if estimate is not None:
                    period = estimate.period_s
        except Exception:  # noqa: BLE001 - chunk sizing must never block the resume
            period = None
        requested_corrective_periods = float(resume.corrective_tail_periods)
        evidence_corrective_periods = (
            max(1.0, requested_corrective_periods)
            if math.isfinite(requested_corrective_periods)
            else 1.0
        )
        if period is not None and math.isfinite(period) and period > 0:
            retained = span * (1.0 - discard) / period
            # K < target makes the stationarity model report false even for an
            # otherwise healthy short window.  The ordinary retained deficit
            # owns that case.  The evidence-backed three-period replacement is
            # applied only after the target exists and the source still needs a
            # stationary/dense corrective tail.
            minimum_corrective_periods = (
                evidence_corrective_periods
                if retained + 1e-9 >= target
                else 1.0
            )
            chunk_sim = max(
                minimum_corrective_periods * period,
                (target - retained) * period / max(1e-6, 1.0 - discard),
            )
            write_interval: Optional[float] = period / URANS_FRAME_WRITE_PER_CYCLE
            delta_t = min(initial_delta_t, period / 5000.0)
        else:
            chunk_sim = max(
                2.0 * initial_period,
                solver_params.transient_cycles * initial_period - span,
            )
            write_interval = None
            delta_t = initial_delta_t
        tier_deadline = time.monotonic() + float(timeout)
        guarded_resume = resume.budget_stopped and solver_params.urans_fidelity == UransFidelity.full
        if guarded_resume:
            tier_deadline = resume_started + float(timeout)
            chunk_sim, blocked = _initial_full_resume_chunk(
                tcase, resume, spec, solver_params, runner,
                proposed_chunk=chunk_sim, initial_period=initial_period, period=period,
                timeout=float(timeout), started=resume_started, deadline=tier_deadline,
            )
            if blocked is not None:
                return blocked
        logger.warning(
            "continuation: resuming transient %s from t=%g (merged history start t=%g) "
            "with wall budget %gs",
            tcase, resume.resume_from, transient_start, timeout,
        )
        first = _run_transient_attempt(
            tcase, airfoil, tmesh, patches, spec, fluid, roughness, solver_params,
            runner, n_proc, timeout,
            run_time=chunk_sim, delta_t=delta_t,
            write_interval=write_interval,
            max_delta_t=write_interval,
            refined=resume.source_refined or subdir.endswith("_refined"),
            # A stable monitor may stop early, but must not enlarge the
            # first budget-checked chunk before the controller regrades.
            allow_target_extension=not guarded_resume,
            coeff_start_time=transient_start,
            cancel_check=cancel_check,
            **_transient_attempt_deadlines(runner, spec, solver_params, n_proc, tier_deadline),
        )
    else:
        effective_steady_field_dir = None if freestream_fallback else steady_field_dir
        if steady_field_dir is not None and not steady_field_accepted:
            logger.warning(
                "steady init not converged; transient starts from freestream instead "
                "of the non-converged field (%s); skipping in-case short "
                "simpleFoam init",
                steady_field_dir,
            )
            effective_steady_field_dir = None
            freestream_fallback = True
        tmesh, patches = _prepare_transient_case(
            tcase, airfoil, resolved, spec, fluid, roughness, solver_params, runner, n_proc, timeout,
            shared_mesh_dir=shared_mesh_dir,
            steady_field_dir=effective_steady_field_dir,
            freestream_fallback=freestream_fallback,
            cancel_check=cancel_check,
            quality_warnings=quality_warnings,
            urans_mesh=urans_mesh,
            urans_precalc_mesh=urans_precalc_mesh,
            **({"fresh_precalc_march": True} if fresh_precalc_march else {}),
        )
        if solver_params.quiescent_initial_velocity:
            if resume is not None or not is_compressible(runner) or solver_params.flow_solver_family != "rhoPimpleFoam":
                raise InfrastructureError(
                    "Quiescent initial velocity is only valid for a fresh compressible rhoPimpleFoam case"
                )
            initialize_quiescent_velocity(tcase)

        initial_run_time = _fresh_transient_cycles(solver_params) * initial_period
        transient_start = _latest_time(tcase)
        _sanitize_freestream_init_time_state(tcase, initial_delta_t)
        # Persist the merge boundary so a cross-job continuation can keep
        # merging coefficient segments after this job is gone.
        write_transient_start_marker(tcase, transient_start)
        tier_deadline = time.monotonic() + float(timeout)
        initial_write_interval = (
            _period_acquisition_write_interval(initial_period)
            if solver_params.urans_fidelity == UransFidelity.precalc
            else None
        )
        first = _run_transient_attempt(
            tcase, airfoil, tmesh, patches, spec, fluid, roughness, solver_params, runner, n_proc, timeout,
            run_time=initial_run_time, delta_t=initial_delta_t,
            write_interval=initial_write_interval,
            max_delta_t=STARTUP_MAX_DELTA_T_FACTOR * initial_delta_t,
            coeff_start_time=transient_start,
            cancel_check=cancel_check,
            **_transient_attempt_deadlines(runner, spec, solver_params, n_proc, tier_deadline),
        )
    if first is None:
        return None
    rate_origin = resume.resume_from if resume is not None else None
    first = _extend_transient_until_periods(
        tcase, first, transient_start, airfoil, tmesh, patches, spec, fluid, roughness,
        solver_params, runner, n_proc, timeout, initial_delta_t, cancel_check=cancel_check,
        rate_origin=rate_origin,
        deadline=tier_deadline,
    )
    if resume is not None:
        # The result grades the WHOLE merged transient window across jobs.
        first.start_time = transient_start
        first.end_time = max(first.end_time, _latest_time(tcase))
        first.run_time = max(0.0, first.end_time - transient_start)
    if (
        URANS_CONTINUATION_REQUIRED_MARKER in first.quality.reason
        or (
            solver_params.urans_fidelity == UransFidelity.precalc
            and _quality_allows_more_integration(
                first.quality, float(solver_params.urans_min_periods)
            )
        )
    ):
        # Stationarity/retention work is handled by bounded same-case
        # continuation above. A separate copied rerun wastes the already-built
        # trajectory; a cap-marked full-tier result must remain restartable too.
        return first
    if (
        first.quality.ok
        or not solver_params.transient_auto_refine
        or not first.quality.can_refine
        or first.quality.measured_period_s is None
    ):
        if not first.quality.ok and not solver_params.transient_auto_refine:
            first.quality = UransQuality(
                ok=False,
                can_refine=False,
                reason=f"URANS auto-refinement skipped for batch sweep: {first.quality.reason}",
                measured_period_s=first.quality.measured_period_s,
                retained_cycles=first.quality.retained_cycles,
                retained_frame_count=first.quality.retained_frame_count,
                frames_per_cycle=first.quality.frames_per_cycle,
                retained_start_time=first.quality.retained_start_time,
                retained_end_time=first.quality.retained_end_time,
            )
        return first

    refined_timing = refined_transient_timing(
        first.quality.measured_period_s,
        original_run_time_s=first.run_time,
        original_delta_t=initial_delta_t,
        discard_fraction=solver_params.transient_discard_fraction,
        cadence_period_s=physics.shedding_period(
            spec.speed, spec.chord, strouhal=URANS_REFINED_CADENCE_STROUHAL
        ),
        min_cycles=float(solver_params.urans_min_periods),
    )
    # Feasibility guard: weak-shedding points can need a refined window whose
    # Courant-limited timestep makes the pass deterministically exceed the
    # solver timeout (seen in prod: ~6h projected vs a 2h budget, burning the
    # whole budget for nothing). Project the refined wall time from the
    # measured base-pass solve rate (simulated seconds per wall second); if it
    # cannot fit the same per-attempt timeout budget, skip the refinement and
    # grade the base window honestly instead.
    # Rate projection origin: for a resumed case, only THIS job's simulated
    # span corresponds to first.wall_seconds (the merged window includes prior
    # jobs' integration time).
    base_span = max(
        0.0, _latest_time(tcase) - (rate_origin if rate_origin is not None else first.start_time)
    )
    if base_span <= 0.0:
        base_span = first.run_time
    if timeout and first.wall_seconds > 0.0 and base_span > 0.0:
        rate = base_span / first.wall_seconds  # simulated seconds per wall second
        projected_wall_s = refined_timing.run_time_s / rate if rate > 0.0 else math.inf
        if projected_wall_s > URANS_REFINE_BUDGET_FRACTION * timeout:
            reason = (
                f"URANS refinement skipped: projected {projected_wall_s / 3600.0:.1f}h wall time "
                f"exceeds {URANS_REFINE_BUDGET_FRACTION:.0%} of the {timeout / 3600.0:.1f}h solver "
                f"timeout budget; {first.quality.reason}"
            )
            logger.warning(
                "%s (base pass: %.3g simulated s in %.0f wall s; refined window: %.3g simulated s)",
                reason,
                base_span,
                first.wall_seconds,
                refined_timing.run_time_s,
            )
            first.quality = UransQuality(
                ok=False,
                can_refine=False,
                reason=reason,
                measured_period_s=first.quality.measured_period_s,
                retained_cycles=first.quality.retained_cycles,
                retained_frame_count=first.quality.retained_frame_count,
                frames_per_cycle=first.quality.frames_per_cycle,
                retained_start_time=first.quality.retained_start_time,
                retained_end_time=first.quality.retained_end_time,
            )
            return first

    refined_case = case_dir / f"{subdir}_refined"
    if fresh_precalc_march and (refined_case.exists() or refined_case.is_symlink()):
        raise InfrastructureError(
            "preliminary URANS march refuses to overwrite an earlier refined generation"
        )
    _copy_initialized_transient_case(tcase, refined_case, first.start_time)
    remaining_timeout = float(timeout)
    if tier_deadline is not None:
        remaining_timeout = min(
            remaining_timeout,
            max(0.0, tier_deadline - time.monotonic()),
        )
    if remaining_timeout <= 0.0:
        first.quality = _quality_with(
            first.quality,
            ok=False,
            can_refine=False,
            reason=(
                f"URANS refinement not started: integration {URANS_BUDGET_STOP_MARKER}; "
                f"the {timeout / 3600.0:.1f}h tier budget is exhausted; "
                f"{first.quality.reason}"
            ),
        )
        return first
    try:
        if resume is not None:
            resume.active_transient_subdir = refined_case.name
        refined = _run_transient_attempt(
            refined_case,
            airfoil,
            tmesh,
            patches,
            spec,
            fluid,
            roughness,
            solver_params,
            runner,
            n_proc,
            remaining_timeout,
            run_time=refined_timing.run_time_s,
            delta_t=refined_timing.delta_t,
            write_interval=refined_timing.write_interval,
            max_delta_t=refined_timing.max_delta_t,
            refined=True,
            coeff_start_time=first.start_time,
            cancel_check=cancel_check,
            **_transient_attempt_deadlines(runner, spec, solver_params, n_proc, tier_deadline),
        )
    except TransientTimeoutError as exc:
        if not exc.restartable:
            raise
        # A refined pass that timed out without gradable data must not discard
        # the completed base pass — fall back to the base result below.
        refined = None
    except (InfrastructureError, MaterialDomainError, DeterministicMeshError):
        raise
    except HardSolverError:
        # Both failed numerical passes are a critical exhausted-recovery
        # outcome. Propagate so the finalizer archives the refined trajectory's
        # immutable pass evidence instead of hiding it behind the older base.
        raise
    except OpenFOAMError as exc:
        # Every internal pimple/reconstruction path should already be typed.
        # Fail closed if a new ambiguous OpenFOAM path appears.
        raise InfrastructureError(
            f"URANS refined trajectory failed without typed numerical evidence: {exc}"
        ) from exc
    if refined is None:
        first.quality = UransQuality(
            ok=False,
            can_refine=False,
            reason=f"URANS auto-refinement failed after first pass: {first.quality.reason}",
            measured_period_s=first.quality.measured_period_s,
            retained_cycles=first.quality.retained_cycles,
            retained_frame_count=first.quality.retained_frame_count,
            frames_per_cycle=first.quality.frames_per_cycle,
            retained_start_time=first.quality.retained_start_time,
            retained_end_time=first.quality.retained_end_time,
        )
        return first
    refined = _extend_transient_until_periods(
        refined_case,
        refined,
        first.start_time,
        airfoil,
        tmesh,
        patches,
        spec,
        fluid,
        roughness,
        solver_params,
        runner,
        n_proc,
        timeout,
        refined_timing.delta_t,
        cancel_check=cancel_check,
        deadline=tier_deadline,
    )
    return refined


def _sha256_file(path: Path, *, on_hashed_bytes: Callable[[int], None] | None = None) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
            if on_hashed_bytes is not None:
                on_hashed_bytes(fh.tell())
    return h.hexdigest()


def _file_entry(base: Path, path: Path, role: str) -> dict[str, object]:
    st = path.stat()
    return {
        "path": str(path.relative_to(base)),
        "role": role,
        "byteSize": st.st_size,
        "sha256": _sha256_file(path),
    }


def _copy_file_preserving_rel(
    src_base: Path,
    src: Path,
    dst_base: Path,
    entries: list[dict[str, object]],
    role: str,
    manifest_base: Path | None = None,
) -> None:
    try:
        rel = src.relative_to(src_base)
    except ValueError:
        rel = Path(src.name)
    dst = dst_base / rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst, follow_symlinks=True)
    entries.append(_file_entry(manifest_base or dst_base, dst, role))


def _copy_tree_files(
    src_base: Path,
    dst_base: Path,
    entries: list[dict[str, object]],
    role: str,
    manifest_base: Path | None = None,
) -> None:
    if not src_base.exists():
        return
    for root, _dirs, files in os.walk(src_base, followlinks=True):
        for name in sorted(files):
            src = Path(root) / name
            if not src.is_file():
                continue
            _copy_file_preserving_rel(src_base, src, dst_base, entries, role, manifest_base=manifest_base)


def _copy_tree_files_classified(
    src_base: Path,
    dst_base: Path,
    entries: list[dict[str, object]],
    role_for_path: Callable[[Path], str],
    manifest_base: Path | None = None,
) -> None:
    """Copy a tree while deriving each file's evidence role from its path."""
    if not src_base.exists():
        return
    for root, _dirs, files in os.walk(src_base, followlinks=True):
        for name in sorted(files):
            src = Path(root) / name
            if not src.is_file():
                continue
            relative_path = src.relative_to(src_base)
            _copy_file_preserving_rel(
                src_base,
                src,
                dst_base,
                entries,
                role_for_path(relative_path),
                manifest_base=manifest_base,
            )


def _constant_evidence_role(relative_path: Path) -> str:
    """Only the resolved polyMesh is mesh; other constant files are dictionaries."""
    return (
        "mesh"
        if relative_path.parts and relative_path.parts[0] == "polyMesh"
        else "dictionary"
    )


def _initialization_evidence_role(relative_path: Path) -> str:
    if relative_path.name.startswith("log."):
        return "log"
    return "quality_evidence" if relative_path.suffix == ".json" else "dictionary"


def _post_processing_evidence_role(relative_path: Path) -> str:
    """Keep force coefficients, y+ output, and other function data distinct."""
    function_name = relative_path.parts[0] if relative_path.parts else ""
    if function_name.startswith("forceCoeffs"):
        return "force_coefficients"
    if function_name == "yPlus":
        return "y_plus"
    return "field_data"


def _numerical_recovery_evidence_role(relative_path: Path) -> str:
    """Classify the immutable failed-pass bundle without inventing new kinds."""

    if relative_path.name.startswith("log."):
        return "log"
    if "postProcessing" in relative_path.parts:
        index = relative_path.parts.index("postProcessing")
        function_name = (
            relative_path.parts[index + 1]
            if index + 1 < len(relative_path.parts)
            else ""
        )
        if function_name.startswith("forceCoeffs"):
            return "force_coefficients"
        return "field_data"
    if "last_time" in relative_path.parts or "latest_time" in relative_path.parts:
        return "time_directory"
    if relative_path.suffix == ".json" or "system" in relative_path.parts:
        return "dictionary"
    return "field_data"


def _evidence_mime(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix == ".json":
        return "application/json"
    if suffix == ".gz":
        return "application/gzip"
    if suffix == ".zst":
        return "application/zstd"
    if suffix in {".vtu", ".vtk", ".vtp"}:
        return "application/vnd.vtk"
    if suffix in {".dat", ".log", ".txt"}:
        return "text/plain"
    if suffix == ".png":
        return "image/png"
    return "application/octet-stream"


def _artifact_kind_for_role(role: str) -> str:
    # `continuation_state` is the semantic manifest role of
    # transient_start.json.  Keep its persisted artifact kind inside the
    # existing cross-runtime enum/member contract: remote-only cleanup must
    # register this bundled member before local evidence can be acknowledged.
    if role == "continuation_state":
        return "dictionary"
    return role if role in {
        "vtk_window",
        "time_directory",
        "log",
        "force_coefficients",
        "mesh",
        "mesh_evidence",
        "dictionary",
        FRAME_IMAGE_ARTIFACT_KIND,
    } else "field_data"


def _numeric_dirs_in_window(case_dir: Path, start_time: float | None, end_time: float | None) -> list[Path]:
    # A missing exact averaging window is not permission to retain the whole
    # transient history.  Failed, RANS, and otherwise windowless attempts keep
    # the latest real field as diagnostic/restart evidence; copying every
    # saved timestep made one failed FAST-URANS attempt create thousands of
    # artifact rows and an unbounded local archive.  Periodic/aperiodic URANS
    # callers pass their independently certified evidence window below.
    if start_time is None or end_time is None:
        latest = _latest_time_dir(case_dir)
        return [latest] if latest is not None else []
    dirs: list[tuple[float, Path]] = []
    for child in case_dir.iterdir() if case_dir.exists() else []:
        if not child.is_dir():
            continue
        try:
            t = float(child.name)
        except ValueError:
            continue
        if start_time is not None and t < start_time:
            continue
        if end_time is not None and t > end_time:
            continue
        dirs.append((t, child))
    if not dirs:
        latest = _latest_time_dir(case_dir)
        return [latest] if latest is not None else []
    return [path for _, path in sorted(dirs)]


def _retained_field_evidence_window(
    outcome: CaseOutcome,
    frame_stats: PeriodWindowStats | None,
) -> tuple[float | None, float | None]:
    """Return the scientific field window independently of media rendering.

    Media can be disabled or a periodic animation can degrade without changing
    which real OpenFOAM fields support the result.  Prefer the exact
    integer-period reduction, then the exact aperiodic observation window,
    then the stored force-history window (including certified no-shedding
    URANS).  A missing complete pair deliberately falls back to the latest
    field through ``_numeric_dirs_in_window``.
    """

    if frame_stats is not None:
        return frame_stats.window_start, frame_stats.window_end
    if outcome.aperiodic_mean_certificate is not None:
        certificate = outcome.aperiodic_mean_certificate
        return (
            certificate.observation_start_time,
            certificate.observation_end_time,
        )
    history = outcome.force_history
    if history is None:
        return None, None
    start = history.window_start
    end = history.window_end
    if start is None and history.t:
        start = history.t[0]
    if end is None and history.t:
        end = history.t[-1]
    return start, end


_LARGE_URANS_ARCHIVE_INPUT_BYTES = 256 * 1024**2
_MAX_LARGE_URANS_ZSTD_THREADS = 3


def _manifest_authenticated_archive_bytes(
    entries: list[dict[str, object]], manifest_bytes: bytes
) -> int:
    """Count the bytes declared by the manifest that enter the tar bundle."""
    total = len(manifest_bytes)
    for entry in entries:
        relative = str(entry["path"])
        if relative.split("/", 1)[0] == "frames":
            continue
        byte_size = entry["byteSize"]
        if type(byte_size) is not int or byte_size < 0:
            raise ValueError(f"manifest entry has an invalid byte size: {relative}")
        total += byte_size
    return total


def _zstd_threads_for_large_urans_archive(
    *,
    method_key: str | None,
    start_time: float | None,
    end_time: float | None,
    manifest_authenticated_bytes: int,
    cpu_tokens_held: int | None,
    first_write: bool,
) -> int | None:
    """Select bounded compression workers only from proven current authority."""
    if not first_write or method_key != "openfoam.urans":
        return None
    if manifest_authenticated_bytes < _LARGE_URANS_ARCHIVE_INPUT_BYTES:
        return None
    try:
        if (
            start_time is None
            or end_time is None
            or not math.isfinite(float(start_time))
            or not math.isfinite(float(end_time))
            or float(end_time) <= float(start_time)
        ):
            return None
    except (TypeError, ValueError):
        return None
    if (
        type(cpu_tokens_held) is not int
        or cpu_tokens_held < _MAX_LARGE_URANS_ZSTD_THREADS + 1
    ):
        return None
    return min(_MAX_LARGE_URANS_ZSTD_THREADS, cpu_tokens_held - 1)


def _archive_case_evidence(
    case_dir: Path,
    post_dir: Path,
    outcome: CaseOutcome,
    *,
    image_subdir: str = "",
    start_time: float | None = None,
    end_time: float | None = None,
    requested_fields: list[str] | None = None,
    cpu_tokens_held: int | None = None,
    optimize_large_urans: bool = False,
    progress: Callable[[str], None] | None = None,
) -> None:
    """Copy immutable raw evidence for this AoA and write manifest + bundle."""
    evidence_rel = Path(image_subdir) / "evidence" if image_subdir else Path("evidence")
    evidence_dir = case_dir / evidence_rel
    existing_archive = evidence_archive_path(evidence_dir).is_file()
    settings = get_settings()
    # Finish an interrupted authenticated handoff before replacing its outer
    # archive, then retain existing diagnostic payloads across finalizer retries.
    recover_steady_retry_transfers(case_dir)
    restage_published_steady_retry_evidence(case_dir, evidence_dir, settings.evidence_zstd_level)
    if evidence_dir.exists():
        shutil.rmtree(evidence_dir)
    evidence_dir.mkdir(parents=True, exist_ok=True)

    entries: list[dict[str, object]] = []
    raw_dir = evidence_dir / "openfoam"
    retry_entries, retry_transfers = stage_steady_retry_evidence(
        case_dir, evidence_dir, outcome.spec, settings.evidence_zstd_level,
    )
    entries.extend(retry_entries)
    if getattr(outcome, "gas_selection", None) is not None:
        outcome.gas_selection.stage(evidence_dir, entries)
    if getattr(outcome, "finite_d_run", None) is not None:
        outcome.finite_d_run.stage(evidence_dir, entries)
    _copy_tree_files(case_dir / "system", raw_dir / "system", entries, "dictionary", manifest_base=evidence_dir)
    if outcome._steady_schemes_sha256 is not None:
        schemes = [entry["sha256"] for entry in entries
                   if entry["role"] == "dictionary" and entry["path"] == "openfoam/system/fvSchemes"]
        if schemes != [outcome._steady_schemes_sha256]:
            raise InfrastructureError("Archived fvSchemes differs from the steady march launch")
    _copy_tree_files_classified(
        case_dir / "constant",
        raw_dir / "constant",
        entries,
        _constant_evidence_role,
        manifest_base=evidence_dir,
    )
    _copy_tree_files(
        case_dir / SHARED_MESH_EVIDENCE_DIR,
        raw_dir / "mesh_evidence",
        entries,
        "mesh_evidence",
        manifest_base=evidence_dir,
    )
    if post_dir != case_dir:
        _copy_tree_files(post_dir / "system", raw_dir / "transient" / "system", entries, "dictionary", manifest_base=evidence_dir)
        _copy_tree_files_classified(
            post_dir / "constant",
            raw_dir / "transient" / "constant",
            entries,
            _constant_evidence_role,
            manifest_base=evidence_dir,
        )
        marker = post_dir / TRANSIENT_START_MARKER
        if marker.is_file():
            _copy_file_preserving_rel(
                post_dir,
                marker,
                raw_dir / "transient",
                entries,
                "continuation_state",
                manifest_base=evidence_dir,
            )
        observation_marker = post_dir / URANS_FULL_OBSERVATION_MARKER
        if observation_marker.is_file():
            _copy_file_preserving_rel(
                post_dir, observation_marker, raw_dir / "transient", entries,
                "continuation_state", manifest_base=evidence_dir,
            )
        early_stop_marker = post_dir / URANS_EARLY_STOP_MARKER
        if early_stop_marker.is_file():
            # This is not mutable process arming.  It is the controller's
            # immutable certification of the exact retained averaging window
            # (period, phase window, similarity, drift, and retain_from), and
            # directly determines the coefficients and quality verdict.
            _copy_file_preserving_rel(
                post_dir,
                early_stop_marker,
                raw_dir / "transient",
                entries,
                "quality_evidence",
                manifest_base=evidence_dir,
            )
        impulse_recovery_marker = post_dir / URANS_IMPULSE_RECOVERY_MARKER
        if impulse_recovery_marker.is_file():
            _copy_file_preserving_rel(
                post_dir,
                impulse_recovery_marker,
                raw_dir / "transient",
                entries,
                "quality_evidence",
                manifest_base=evidence_dir,
            )
        _copy_tree_files_classified(
            post_dir / URANS_NUMERICAL_RECOVERY_DIR,
            raw_dir / "transient" / URANS_NUMERICAL_RECOVERY_DIR,
            entries,
            _numerical_recovery_evidence_role,
            manifest_base=evidence_dir,
        )
        _copy_tree_files_classified(
            post_dir / URANS_RECOVERY_CHECKPOINT_DIR,
            raw_dir / "transient" / "recovery_checkpoint",
            entries,
            _numerical_recovery_evidence_role,
            manifest_base=evidence_dir,
        )
        _copy_tree_files_classified(
            post_dir / STEADY_INITIALIZATION_EVIDENCE_DIR,
            raw_dir / "transient" / STEADY_INITIALIZATION_EVIDENCE_DIR,
            entries,
            _numerical_recovery_evidence_role,
            manifest_base=evidence_dir,
        )
        if not outcome.converged:
            # A refused initializer or reconstruction may still have its
            # original rank-local output in the live case. Preserve it in the
            # failed attempt bundle even when no numerical restart was allowed.
            for processor in sorted(post_dir.glob("processor*")):
                if processor.is_dir():
                    _copy_tree_files_classified(
                        processor, raw_dir / "transient" / processor.name,
                        entries, _numerical_recovery_evidence_role,
                        manifest_base=evidence_dir,
                    )

    for log in sorted(set(case_dir.glob("log*")) | set(post_dir.glob("log*"))):
        if log.is_file():
            _copy_file_preserving_rel(log.parent, log, raw_dir / "logs" / log.parent.name, entries, "log", manifest_base=evidence_dir)

    for diagnostic in {
        directory / filename
        for directory in (case_dir, post_dir)
        for filename in ("material-domain-diagnostic.json", "acoustic-startup.json", "pressure-initialization.json")
    }:
        if diagnostic.is_file():
            _copy_file_preserving_rel(diagnostic.parent, diagnostic, raw_dir / "logs" / diagnostic.parent.name, entries, "quality_evidence", manifest_base=evidence_dir)

    for directory in {case_dir, post_dir}:
        _copy_tree_files_classified(
            directory / PRESSURE_INITIALIZATION_DIR,
            raw_dir / PRESSURE_INITIALIZATION_DIR / directory.name,
            entries,
            _initialization_evidence_role,
            manifest_base=evidence_dir,
        )

    _copy_tree_files_classified(
        post_dir / "postProcessing",
        raw_dir / "postProcessing",
        entries,
        _post_processing_evidence_role,
        manifest_base=evidence_dir,
    )

    # Keep exact field evidence separately so future custom renders never depend
    # on mutable warm-start case directories.
    vtk_dir = evidence_dir / "VTK"
    try:
        selected_vtus = select_vtus(find_all_vtus(post_dir), start_time, end_time, None)
    except Exception:  # noqa: BLE001
        selected_vtus = []
    for vtu in selected_vtus:
        rel_parent = vtu.parent.name if vtu.parent.name != "VTK" else ""
        dst_parent = vtk_dir / rel_parent if rel_parent else vtk_dir
        dst_parent.mkdir(parents=True, exist_ok=True)
        dst = dst_parent / vtu.name
        shutil.copy2(vtu, dst)
        entries.append(_file_entry(evidence_dir, dst, "vtk_window"))
    if selected_vtus:
        # foamToVTK names frame dirs by timestep index; the .series file is the
        # name -> physical-time map, so archive it with the frames it describes.
        first_vtu = selected_vtus[0]
        vtk_src_root = first_vtu.parent if first_vtu.parent.name == "VTK" else first_vtu.parent.parent
        for series in sorted(vtk_src_root.glob("*.series")):
            vtk_dir.mkdir(parents=True, exist_ok=True)
            dst = vtk_dir / series.name
            shutil.copy2(series, dst)
            entries.append(_file_entry(evidence_dir, dst, "vtk_window"))

    time_dir_root = evidence_dir / "time_directories"
    for time_dir in _numeric_dirs_in_window(post_dir, start_time, end_time):
        _copy_tree_files(time_dir, time_dir_root / time_dir.name, entries, "time_directory", manifest_base=evidence_dir)

    # frame_track PNG sequence (contract: frames/{field}/f{i04}.png under the
    # case dir) is registered with its pinned artifact kind. The manifest below
    # excludes these PNGs from the tar: its receipt alone cannot authorize
    # removing their original files or retiring their worker directory.
    frames_src = (case_dir / image_subdir / "frames") if image_subdir else (case_dir / "frames")
    _copy_tree_files(frames_src, evidence_dir / "frames", entries, FRAME_IMAGE_ARTIFACT_KIND, manifest_base=evidence_dir)

    expected_roles = ["instantaneous", "mean", "video"] if outcome.unsteady else ["instantaneous"]
    unavailable: dict[str, list[str]] = {}
    if requested_fields:
        role_maps = {
            "instantaneous": outcome.images,
            "mean": outcome.mean_images,
            "video": outcome.video,
        }
        for role in expected_roles:
            missing = sorted(set(requested_fields) - set(role_maps[role].keys()))
            if missing:
                unavailable[role] = missing

    entries.sort(key=lambda entry: str(entry["path"]))
    manifest = {
        "schemaVersion": 2,
        "engine": (
            outcome.engine.model_dump(mode="json") if outcome.engine is not None else None
        ),
        "engineNamespace": (
            outcome.engine.compatibility_key if outcome.engine is not None else None
        ),
        "methodKey": outcome.method_key,
        "casePath": str(case_dir),
        "postPath": str(post_dir),
        "aoaDeg": outcome.spec.aoa_deg,
        "speedMps": outcome.spec.speed,
        "chordM": outcome.spec.chord,
        "unsteady": outcome.unsteady,
        "uransRecoveryVersion": (
            URANS_RECOVERY_VERSION if outcome.method_key == "openfoam.urans" else None
        ),
        "windowStart": start_time,
        "windowEnd": end_time,
        "media": {
            "requestedFields": requested_fields or [],
            "expectedRoles": expected_roles,
            "instantaneous": outcome.images,
            "mean": outcome.mean_images,
            "video": outcome.video,
            "unavailable": unavailable,
        },
        # frames/ ships as individual frame_image artifacts (below) but is
        # EXCLUDED from the tar bundle: PNGs are incompressible, and bundling
        # them tripled the ~36-72MB per-point frame volume on the engine
        # volume. Consumers of the bundle get everything else; frame PNGs are
        # fetched through their own registered artifacts.
        "bundleExcludes": ["frames"],
        "files": entries,
    }
    manifest_path = evidence_dir / "evidence_manifest.json"
    manifest_bytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)

    zstd_threads = _zstd_threads_for_large_urans_archive(
        method_key=outcome.method_key,
        start_time=start_time,
        end_time=end_time,
        manifest_authenticated_bytes=_manifest_authenticated_archive_bytes(
            entries, manifest_bytes
        ),
        cpu_tokens_held=cpu_tokens_held,
        first_write=optimize_large_urans and not existing_archive,
    )
    # Synchronous callbacks from this attempt's writer and final SHA-256 pass.
    # A heartbeat, a touched archive or a blocked write cannot advance either.
    last_report = time.monotonic()

    def report_bytes(stage: str, count: int) -> None:
        nonlocal last_report
        now = time.monotonic()
        if progress is not None and now - last_report >= 30.0:
            last_report = now
            progress(f"postprocessing: {stage} {count} evidence archive bytes")

    try:
        publication = create_local_evidence_archive(
            evidence_dir,
            settings,
            zstd_threads=zstd_threads,
            on_stored_bytes=partial(report_bytes, "wrote") if progress else None,
        )
    except EvidenceArchiveError as exc:
        # A status update also checks cancellation. Preserve the typed stop
        # after the standalone codec has cleaned up the partial archive.
        if isinstance(exc.__cause__, JobCancelled):
            raise exc.__cause__ from None
        raise
    try:
        publication = publish_evidence_archive(publication, settings)
    except EvidenceStoreError as exc:
        # A transient object-store failure must not discard a completed CFD
        # solve or force the expensive physical attempt to run again. Keep a
        # complete local tar.zst plus its raw render source; the migration pass
        # can publish it later. The result remains truthful and visibly warns
        # that remote archival is pending.
        logger.error("evidence object upload failed for %s: %s", evidence_dir, exc, exc_info=True)
        outcome.quality_warnings.append(
            f"remote evidence archival pending; complete local tar.zst retained: {exc}"
        )
        # ``publication`` still refers to the exact archive whose upload
        # failed; do not spend another full compression pass recreating it.

    artifacts = []
    for kind, path, mime in (
        ("manifest", manifest_path, "application/json"),
        ("engine_bundle", publication.archive_path, ARCHIVE_MIME_TYPE),
    ):
        storage_metadata = publication.artifact_metadata() if kind == "engine_bundle" else {}
        if kind == "engine_bundle":
            if not publication.remote:
                storage_metadata["localEvidenceDisposition"] = "volume"
            elif settings.evidence_remote_only:
                # Upload alone is not deletion authorization.  The sweeper
                # must first register the exact archive and every member, then
                # obtain an authenticated fresh-restore acknowledgement.
                storage_metadata["localEvidenceDisposition"] = (
                    "remote-copy-plus-local-archive-pending-database-ack"
                )
            else:
                storage_metadata["localEvidenceDisposition"] = (
                    "remote-copy-plus-local-retained"
                )
        artifacts.append(
            EvidenceArtifact(
                kind=kind,
                path=str(path.relative_to(case_dir)),
                mime_type=mime,
                sha256=_sha256_file(
                    path,
                    on_hashed_bytes=partial(report_bytes, "hashed")
                    if progress and kind == "engine_bundle" else None,
                ),
                byte_size=path.stat().st_size,
                role="evidence",
                metadata={
                    "evidenceBase": str(evidence_rel),
                    "engineNamespace": (
                        outcome.engine.compatibility_key
                        if outcome.engine is not None
                        else None
                    ),
                    "methodKey": outcome.method_key,
                    "fileCount": len(entries),
                    "bundledFileCount": sum(
                        1
                        for entry in entries
                        if str(entry.get("path", "")).split("/", 1)[0]
                        not in {"frames"}
                    ),
                    "windowStart": start_time,
                    "windowEnd": end_time,
                    **storage_metadata,
                },
            )
        )
    for entry in entries:
        path = evidence_dir / str(entry["path"])
        if not path.is_file():
            continue
        role = str(entry["role"])
        kind = _artifact_kind_for_role(role)
        metadata: dict[str, object] = {
            "evidenceBase": str(evidence_rel),
            "manifestPath": str(manifest_path.relative_to(case_dir)),
            "engineNamespace": (
                outcome.engine.compatibility_key if outcome.engine is not None else None
            ),
            "methodKey": outcome.method_key,
            "windowStart": start_time,
            "windowEnd": end_time,
        }
        field_name: str | None = None
        if kind == FRAME_IMAGE_ARTIFACT_KIND:
            # The frame writer (render_frame_track_images) owns the
            # frames/{field}/f{i04}.png naming; stamp field + frameIndex
            # explicitly on the artifact so downstream URL resolution never
            # has to re-parse filenames (the filename coupling stays engine-
            # internal, pinned by tests on both runtimes).
            frame_match = re.match(r"^frames/([^/]+)/f(\d+)\.\w+$", str(entry["path"]))
            if frame_match:
                field_name = frame_match.group(1)
                metadata["frameIndex"] = int(frame_match.group(2))
        artifacts.append(
            EvidenceArtifact(
                kind=kind,
                path=str(path.relative_to(case_dir)),
                mime_type=_evidence_mime(path),
                sha256=str(entry["sha256"]),
                byte_size=int(entry["byteSize"]),
                role=role,
                field=field_name,
                metadata=metadata,
            )
        )
    outcome.evidence_artifacts = artifacts
    complete_steady_retry_transfer(case_dir, evidence_dir, publication, manifest_bytes, retry_transfers)
    if outcome._warm_clock is not None and outcome.converged:
        # Check the immutable angle copy before any remote-only cleanup.
        # A plateau with a stale field remains a diagnostic attempt and
        # must never seed a later angle or trigger numerical escalation.
        require_warm_terminal(evidence_dir, Path(case_dir.name) / f"log.{image_subdir}", *outcome._warm_clock)
    if publication.remote and settings.evidence_remote_only:
        bundle_artifact = next(
            artifact for artifact in artifacts if artifact.kind == "engine_bundle"
        )
        try:
            restore_verification = verify_remote_evidence_restore(
                evidence_dir, publication, settings
            )
            raw_bytes_removed = remove_verified_local_raw_evidence(
                evidence_dir, publication
            )
            bundle_artifact.metadata["remoteRestoreVerification"] = (
                restore_verification
            )
            bundle_artifact.metadata["rawLocalEvidenceDisposition"] = "removed"
            bundle_artifact.metadata["rawLocalBytesRemoved"] = raw_bytes_removed
            bundle_artifact.metadata["localArchiveRetainedUntilDatabaseAck"] = True
        except Exception as exc:  # noqa: BLE001 - full local archive/raw stay safe
            bundle_artifact.metadata["rawLocalEvidenceDisposition"] = "retained"
            bundle_artifact.metadata["localArchiveRetainedUntilDatabaseAck"] = True
            logger.error(
                "remote evidence raw cleanup deferred for %s: %s",
                evidence_dir,
                exc,
                exc_info=True,
            )
            outcome.quality_warnings.append(
                f"remote evidence raw cleanup pending; complete local archive retained: {exc}"
            )


def _gas_selector_scope_valid(solver_params, resolved, outcome, runner, spec) -> bool:
    """Same registered cold selection and accounting for a stop or a completed hold."""
    version = solver_params.fast_gas_selector_version
    selection = outcome.gas_selection
    return (type(version) is int and version in (1, 2) and solver_params.fast_rho_tail_version is None
            and isinstance(selection, GasSelection) and selection.request.solver.fast_gas_selector_version == version
            and solver_params.flow_solver_family == "rhoSimpleFoam" and solver_params.n_iterations == 2300
            and resolved.mesher != FAST_WAKE_MESHER and isinstance(runner, BudgetedRunner)
            and runner.limit(spec) == 900 and 0 < runner.consumed(spec) < 900
            and (version == 1 or 0 < selection.startup_seconds < runner.consumed(spec)))


def _finalize_outcome(
    case_dir, outcome, airfoil, resolved, spec, fluid, roughness, solver_params,
    runner, n_proc, render_images, solver_timeout, transient_subdir="transient", image_subdir="",
    shared_mesh_dir: Optional[Path] = None, steady_field_dir: Optional[Path] = None,
    cancel_check: CancelCheck = None,
    phase_progress=None, case_slug: Optional[str] = None,
    media_budget_s: Optional[float] = None,
    resume: Optional[TransientResume] = None,
    urans_budget_s: Optional[int] = None,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
    fresh_precalc_march: bool = False,
    freestream_fallback: bool = False,
    cpu_tokens_held: int | None = None,
    fast_wake_stdout: str | None = None,
    fast_rho_tail_stdout: str | None = None,
):
    """Parse forces, run the transient fallback if needed, compute y+ and images.

    ``image_subdir`` namespaces the output under the case dir (used to keep each
    marched AoA's artefacts separate within one polar directory).

    ``phase_progress(phase, aoa, slug, solver, message=None, archive_progress=False)`` makes
    the post-solve stage TRUTHFUL: the y+/VTK/render/frame block reports
    ``JobPhase.postprocessing`` (2026-07-07 incident: the phase stayed
    ``solving_urans`` through a 3+ hour render grind, so node-side zombie
    detection correctly stayed silent) and render progress bumps the status
    message (an observable progress token for the engine stall detector).

    ``media_budget_s`` is the wall budget for the media/frame stage (default
    ``MEDIA_BUDGET_FRACTION_DEFAULT * solver_timeout``); on breach the job
    completes with partial media and a loud quality warning.
    """
    def archive_progress(message: str) -> None:
        phase_progress(JobPhase.postprocessing, spec.aoa_deg, case_slug, None, message, True)

    if resume is not None:
        transient_subdir = resume.transient_subdir
        outcome.continuation_transient_subdir = transient_subdir
    _check_cancel(cancel_check)
    coeff_files = _coeff_files(case_dir)
    steady_coeff: Optional[Path] = None
    steady_field_accepted = bool(steady_field_dir is not None and outcome.converged)
    if coeff_files:
        steady_coeff = coeff_files[-1]
        try:
            coeffs = parse_force_coefficients(steady_coeff)
        except (ValueError, IndexError, ZeroDivisionError) as exc:
            # A malformed/truncated coefficient artifact proves only that
            # evidence transport or parsing failed. It does not prove an
            # aerodynamic instability and therefore must not widen a polar.
            # Parsed finite-but-nonphysical coefficients are classified below
            # through the ordinary hard RANS verdict.
            raise InfrastructureError(
                f"steady RANS produced unreadable force coefficients in {steady_coeff}: {exc}"
            ) from exc
        outcome.cl, outcome.cd, outcome.cm = coeffs.cl, coeffs.cd, coeffs.cm
        outcome.cl_cd = coeffs.cl_cd
        local_steady = is_density_based(runner) and not solver_params.force_transient
        if not outcome.converged and not local_steady and force_is_steady(steady_coeff):
            outcome.converged = True
        steady_field_accepted = bool(steady_field_dir is not None and outcome.converged)
        # Oscillating-steady averaging (R1): a steady solve that failed both
        # residual convergence and the pointwise force plateau, but oscillates
        # BOUNDEDLY with a stable windowed mean, is accepted with the window
        # average as the point values. The full coefficient history ships as
        # steady_history in BOTH the accepted and the still-failing case (the
        # failing history is analysis evidence on the escalation path);
        # classic converged solves ship steady_history=null.
        if not outcome.converged and (
            not solver_params.force_transient or steady_field_dir is not None
        ):
            try:
                osc = analyze_steady_oscillation(
                    steady_coeff, window=solver_params.steady_oscillation_window
                )
            except Exception as exc:  # noqa: BLE001 - analysis loss must not fail the case
                logger.warning("oscillating-steady analysis failed for %s: %s", case_dir, exc)
                osc = None
            if osc is not None and not solver_params.force_transient:
                history_note = (
                    "bounded coefficient history with a stable mean; field convergence is not certified"
                    if local_steady and osc.mean_stable else osc.note
                )
                outcome.steady_history = SteadyHistory(
                    iterations=osc.iterations,
                    cl=osc.cl,
                    cd=osc.cd,
                    cm=osc.cm,
                    window=SteadyHistoryWindow(
                        start_iter=osc.window_start_iter, end_iter=osc.window_end_iter
                    ),
                    mean_stable=osc.mean_stable,
                    note=history_note,
                )
                if osc.mean_stable and not local_steady:
                    outcome.cl, outcome.cd, outcome.cm = osc.cl_mean, osc.cd_mean, osc.cm_mean
                    outcome.cl_cd = osc.cl_mean / osc.cd_mean if osc.cd_mean else None
                    outcome.converged = True
                    outcome.quality_warnings.append(osc.note)
                    steady_field_accepted = bool(steady_field_dir is not None)
            elif osc is not None and osc.mean_stable:
                # A force_transient request still reports the URANS result, but
                # a bounded full-steady oscillation is an accepted developed
                # field and remains a valid transient seed.
                steady_field_accepted = bool(steady_field_dir is not None)
        if (
            not outcome.converged
            and not solver_params.force_transient
            and not solver_params.transient_fallback
        ):
            # RANS-tier terminal non-convergence (2026-07-07 ladder-gate
            # incident, job a2379532): with no in-engine escalation configured
            # the case has REAL force data and must SHIP as an honest point —
            # converged=false, final-window coefficients (parse_force_
            # coefficients tail average, the pre-ladder convention),
            # steady_history evidence and this loud note. The node-side ladder
            # classifier owns the escalate-to-URANS decision; a case failure
            # here turned a single-point gate campaign into "All cases failed"
            # with zero ingestable points and made escalation unreachable.
            note = (
                "steady RANS did not converge; coefficients are the final-window "
                "(last 50 iterations) values"
            )
            if outcome.steady_history is not None:
                note += f" — {outcome.steady_history.note}"
            outcome.quality_warnings.append(note)
    elif not solver_params.force_transient:
        raise InfrastructureError("forceCoeffs produced no coefficient.dat")

    # transient (URANS) fallback for unsteady (e.g. post-stall) conditions
    post_dir = case_dir
    frame_stats: Optional[PeriodWindowStats] = None
    frame_stationarity_stats: Optional[PeriodWindowStats] = None
    frame_series: Optional[tuple] = None  # merged (t, cl, cd, cm) coefficient arrays
    urans_rejection: Optional[HardSolverError] = None
    # The in-flight grader may stop at its physical recovery ceiling before
    # finalization re-reads the complete last-written coefficient/frame set.
    # Track only that provisional quality rejection so a later authenticated
    # clean-cycle certificate can supersede it without clearing an unrelated
    # no-shedding, evidence-integrity, or frame-finalization failure.
    provisional_quality_rejection: Optional[HardSolverError] = None
    if solver_params.force_transient or (not outcome.converged and solver_params.transient_fallback):
        outcome.method_key = "openfoam.urans"
        # Fidelity tier: the tier owns the retained-period target and the
        # transient wall-clock budget (precalc: 3 periods / 7200 s; full:
        # 7 periods / 43200 s) — contract item 1, pinned cross-runtime.
        urans_params = apply_urans_fidelity(solver_params)
        # A continuation's per-job override (PolarRequest.budget_override_s)
        # replaces the tier budget for this job only (24 h cap).
        urans_timeout = urans_budget_seconds(solver_params, urans_budget_s)
        failure_post_dir = case_dir / transient_subdir
        try:
            transient = _run_transient(
                case_dir, airfoil, resolved, spec, fluid, roughness, urans_params,
                runner, n_proc, urans_timeout, subdir=transient_subdir, shared_mesh_dir=shared_mesh_dir,
                steady_field_dir=steady_field_dir,
                steady_field_accepted=steady_field_accepted,
                cancel_check=cancel_check,
                resume=resume,
                quality_warnings=outcome.quality_warnings,
                urans_mesh=urans_mesh,
                urans_precalc_mesh=urans_precalc_mesh,
                **({"fresh_precalc_march": True} if fresh_precalc_march else {}),
                **({"freestream_fallback": True} if freestream_fallback else {}),
            )
        except JobCancelled:
            raise
        except OpenFOAMError as exc:
            # A failed pimpleFoam pass is still immutable solver evidence.  In
            # particular, the version-2 conservative retry preserves pass 1
            # before restoring its checkpoint; archive that bundle before the
            # outer batch catcher turns this into a typed unavailable result.
            refined_failure_dir = case_dir / f"{transient_subdir}_refined"
            if resume is not None:
                failure_post_dir = case_dir / (resume.active_transient_subdir or transient_subdir)
            elif (
                refined_failure_dir.is_dir()
                and (
                    refined_failure_dir / URANS_NUMERICAL_RECOVERY_DIR
                ).is_dir()
            ):
                failure_post_dir = refined_failure_dir
            outcome.fidelity = urans_point_fidelity(solver_params)
            outcome.unsteady = True
            outcome.converged = False
            outcome.continuation_transient_subdir = failure_post_dir.name
            outcome.quality_warnings.append(
                f"URANS automatic recovery did not produce a publishable result: {exc}"
            )
            if failure_post_dir.is_dir():
                try:
                    _archive_case_evidence(
                        case_dir,
                        failure_post_dir,
                        outcome,
                        image_subdir=image_subdir,
                        requested_fields=[],
                        progress=archive_progress if phase_progress else None,
                    )
                except JobCancelled:
                    raise
                except Exception as archive_exc:  # noqa: BLE001 - retain live bytes
                    logger.exception(
                        "failed to archive URANS failure evidence for %s",
                        failure_post_dir,
                    )
                    outcome.quality_warnings.append(
                        "URANS failure evidence remains on the engine volume; "
                        f"immutable archival failed: {archive_exc}"
                    )
            raise
        _check_cancel(cancel_check)
        if transient is not None:
            avg = transient.avg
            outcome.cl, outcome.cd, outcome.cm = avg.cl, avg.cd, avg.cm
            outcome.cl_cd = avg.cl_cd
            outcome.cl_std, outcome.cd_std, outcome.cm_std = avg.cl_std, avg.cd_std, avg.cm_std
            # A non-shedding transient is physically steady: report it as a
            # converged steady point (mean coefficients), not as unsteady, so it
            # gets steady single-frame media rather than a periodic animation.
            outcome.unsteady = not transient.quality.no_shedding
            outcome.converged = transient.quality.ok
            # Truthful tier echo: these values came from the URANS transient
            # of this request's fidelity tier (a no-shedding steady-equivalent
            # mean is STILL a URANS-produced value, so it echoes urans_*).
            outcome.fidelity = urans_point_fidelity(solver_params)
            post_dir = transient.case_dir
            outcome.continuation_transient_subdir = transient.case_dir.name
            outcome.force_history = transient.force_history
            if transient.force_history is not None and not transient.quality.no_shedding:
                outcome.strouhal = transient.force_history.strouhal
            if transient.quality.no_shedding:
                no_shedding_certificate, certificate_reason = (
                    _no_shedding_observation_certificate(
                        transient.force_history,
                        transient.quality,
                        spec,
                        raw_coefficient_paths=transient.coeff_paths,
                    )
                )
                if no_shedding_certificate is None:
                    # Do not let an internal amplitude flag turn a missing,
                    # shortened, or corrupt force trajectory into a canonical
                    # steady point.  Preserve/archive the attempt, then route
                    # it through the ordinary URANS recovery path.
                    outcome.converged = False
                    message = (
                        "URANS no-shedding evidence rejected: "
                        f"{certificate_reason or 'physical observation proof unavailable'}"
                    )
                    outcome.quality_warnings.append(message)
                    urans_rejection = HardSolverError(message)
                else:
                    outcome.no_shedding_certificate = no_shedding_certificate
            if transient.quality.clean_cycle_audit is not None:
                # Keep the full audit beside the immutable raw evidence.  It
                # is an interpretation record, not a replacement for the
                # original coefficient or field artifacts.
                outcome.urans_cycle_certificate = _evidence_backed_cycle_certificate(
                    transient.quality.clean_cycle_audit,
                    publishable=transient.quality.ok,
                )
            outcome.aperiodic_mean_certificate = (
                transient.quality.aperiodic_mean_certificate
            )
            aperiodic_certified = outcome.aperiodic_mean_certificate is not None
            if not transient.quality.ok:
                outcome.quality_warnings.append(transient.quality.reason)
                if urans_rejection is None:
                    provisional_quality_rejection = HardSolverError(
                        "URANS evidence rejected: " + transient.quality.reason
                    )
                    urans_rejection = provisional_quality_rejection
            # Frame-track recording contract: integer-period time-weighted stats
            # become the SINGLE SOURCE OF TRUTH for the point coefficients and
            # the measured Strouhal number. No-shedding points stay on the plain
            # time-average path (frame_track stays None).
            if not transient.quality.no_shedding and transient.coeff_paths:
                try:
                    precalc_tier = (
                        solver_params.urans_fidelity == UransFidelity.precalc
                    )
                    frame_estimate: Optional[PeriodEstimate] = None
                    strict_cycle_evidence = _has_openfoam_case_evidence(
                        transient.case_dir
                    )
                    clean_tail, clean_audit, clean_source = _clean_cycle_tail_for_case(
                        transient.case_dir,
                        list(transient.coeff_paths),
                        spec,
                        solver_params,
                        early_stopped=transient.early_stopped,
                    )
                    if clean_audit is not None:
                        outcome.urans_cycle_certificate = _evidence_backed_cycle_certificate(
                            clean_audit,
                            publishable=clean_tail is not None,
                        )
                    if (
                        precalc_tier
                        and clean_tail is not None
                        and clean_audit is not None
                        and clean_audit.certified
                        and provisional_quality_rejection is not None
                        and urans_rejection is provisional_quality_rejection
                    ):
                        # Finalization owns the last immutable raw bytes.  A
                        # complete FAST clean-cycle suffix is therefore newer,
                        # stronger evidence than the provisional in-flight
                        # exhaustion verdict.  Clear only that exact provisional
                        # rejection; every independent evidence failure remains
                        # fail-closed below.
                        outcome.converged = True
                        outcome.quality_warnings = [
                            warning
                            for warning in outcome.quality_warnings
                            if warning != transient.quality.reason
                        ]
                        transient.quality = _quality_with(
                            transient.quality,
                            ok=True,
                            can_refine=False,
                            reason="URANS quality target met.",
                            clean_cycle_audit=clean_audit,
                        )
                        urans_rejection = None
                    if clean_tail is None:
                        if strict_cycle_evidence and not aperiodic_certified:
                            certification_warning = (
                                "URANS clean-cycle certification window unavailable "
                                "during finalization"
                            )
                            outcome.quality_warnings.append(certification_warning)
                            if urans_rejection is None:
                                outcome.converged = False
                                urans_rejection = HardSolverError(
                                    "URANS evidence rejected: " + certification_warning
                                )
                    else:
                        frame_estimate = clean_tail.estimate
                        frame_series = clean_source
                        frame_stats = period_window_stats(
                            *clean_tail.series,
                            clean_tail.estimate.period_s,
                            drift_tolerance=solver_params.urans_drift_tolerance,
                            established_oscillation=precalc_tier,
                            period_stable=True,
                        )
                        frame_stationarity_stats = frame_stats
                    if precalc_tier and frame_stats is None:
                        try:
                            certified = _precalc_certified_window(
                                transient.case_dir,
                                list(transient.coeff_paths),
                                spec,
                                solver_params,
                                early_stopped=transient.early_stopped,
                            )
                        except _PrecalcCertifiedWindowUnavailable as exc:
                            # Preserve a diagnostic frame track below when a
                            # rejected live attempt lacks a certifiable window.
                            # An accepted live attempt cannot reach this branch
                            # without a byte-level evidence inconsistency, and
                            # will therefore fail closed instead of publishing
                            # startup-biased coefficients.
                            certification_warning = (
                                "preliminary URANS certification window unavailable "
                                f"during finalization: {exc.detail}"
                            )
                            outcome.quality_warnings.append(certification_warning)
                            if transient.quality.ok and not aperiodic_certified:
                                # Live acceptance and finalization read the same
                                # immutable coefficient bytes.  If the exact
                                # certified view can no longer be reproduced,
                                # retain diagnostic stats below but do not
                                # publish a different whole-history answer.
                                outcome.converged = False
                                urans_rejection = HardSolverError(
                                    "URANS evidence rejected: "
                                    + certification_warning
                                )
                        else:
                            frame_series = certified.source_series
                            frame_estimate = certified.certified_estimate
                            frame_stats = certified.stats
                            frame_stationarity_stats = certified.stationarity_stats

                    if frame_stats is None and (
                        urans_rejection is None or not strict_cycle_evidence
                    ):
                        t_all, cl_all, cd_all, cm_all = coefficient_series(
                            transient.coeff_paths
                        )
                        if transient.early_stopped:
                            # Certified-stable tail only (marker retain_from):
                            # a zero discard windowed the startup transient into
                            # the means (+~9% Cl bias) and tripped the drift check.
                            t_c, cl_c, cd_c, cm_c = _early_stop_retained_series(
                                transient.case_dir, t_all, cl_all, cd_all, cm_all
                            )
                        else:
                            t_c, cl_c, cd_c, cm_c = discard_startup(
                                t_all,
                                cl_all,
                                cd_all,
                                cm_all,
                                fraction=solver_params.transient_discard_fraction,
                            )
                        frame_estimate = estimate_period(
                            t_c,
                            cl_c,
                            speed=spec.speed,
                            chord=spec.chord,
                            alpha_deg=spec.aoa_deg,
                            section_thickness_ratio=spec.section_thickness_ratio,
                        )
                        frame_period = (
                            frame_estimate.period_s
                            if frame_estimate is not None
                            else None
                        )
                        if (
                            frame_period is None
                            and transient.force_history is not None
                        ):
                            frame_period = transient.force_history.period_s
                        if frame_period is not None and frame_period > 0:
                            # A failed certification still gets a diagnostic
                            # frame track, but ``period_stable=False`` prevents
                            # it from becoming accepted evidence. FULL keeps
                            # the strict mean-drift contract.
                            frame_stats = period_window_stats(
                                t_c,
                                cl_c,
                                cd_c,
                                cm_c,
                                frame_period,
                                drift_tolerance=solver_params.urans_drift_tolerance,
                                established_oscillation=precalc_tier,
                                period_stable=(
                                    frame_estimate is not None
                                    and not frame_estimate.ambiguous
                                ),
                            )
                            frame_stationarity_stats = frame_stats
                            frame_series = (t_all, cl_all, cd_all, cm_all)
                    if frame_estimate is not None and frame_estimate.ambiguous:
                        outcome.quality_warnings.append(
                            "URANS period ambiguous: "
                            f"{_period_ambiguity_detail(frame_estimate)}"
                        )
                except Exception as exc:  # noqa: BLE001 - stats loss is loud degradation
                    logger.warning("frame-track stats failed for %s: %s", case_dir, exc, exc_info=True)
                    outcome.quality_warnings.append(f"frame-track stats failed: {exc}")
            if frame_stats is not None:
                stationarity_stats = frame_stationarity_stats or frame_stats
                outcome.cl = frame_stats.cl.mean
                outcome.cd = frame_stats.cd.mean
                outcome.cm = frame_stats.cm.mean
                outcome.cl_cd = (
                    frame_stats.cl.mean / frame_stats.cd.mean if frame_stats.cd.mean else None
                )
                outcome.cl_std, outcome.cd_std, outcome.cm_std = (
                    frame_stats.cl.std, frame_stats.cd.std, frame_stats.cm.std,
                )
                if spec.speed > 0 and frame_stats.period_s > 0:
                    outcome.strouhal = spec.chord / (frame_stats.period_s * spec.speed)
                precalc_tier = solver_params.urans_fidelity == UransFidelity.precalc
                if not stationarity_stats.stationary:
                    if precalc_tier and stationarity_stats.stationary_reason:
                        outcome.quality_warnings.append(
                            "URANS window not stationary (precalc established-oscillation "
                            f"test): {stationarity_stats.stationary_reason}"
                        )
                    else:
                        outcome.quality_warnings.append(
                            _full_strict_stationarity_reason(
                                frame_stats,
                                solver_params.urans_drift_tolerance,
                            )
                        )
                elif precalc_tier:
                    # Acceptance under the established-oscillation gate is a
                    # looser bar than the full-tier converged mean: DISCLOSE
                    # the cycle-mean uncertainty on the accepted point.
                    outcome.quality_warnings.append(
                        f"cycle means scatter ±{stationarity_stats.cycle_mean_std:.3g} over "
                        f"{stationarity_stats.whole_periods} cycles (precalc)"
                    )
            if outcome.aperiodic_mean_certificate is not None:
                certificate = outcome.aperiodic_mean_certificate
                outcome.cl = certificate.cl.mean
                outcome.cd = certificate.cd.mean
                outcome.cm = certificate.cm.mean
                outcome.cl_cd = (
                    certificate.cl.mean / certificate.cd.mean
                    if certificate.cd.mean
                    else None
                )
                outcome.cl_std = certificate.cl.standard_deviation
                outcome.cd_std = certificate.cd.standard_deviation
                outcome.cm_std = certificate.cm.standard_deviation
                outcome.quality_warnings.append(
                    "aperiodic statistical mean certified; no phase-periodic "
                    "clean-cycle claim"
                )
            if not transient.quality.no_shedding and urans_rejection is None:
                if frame_stats is None and not aperiodic_certified:
                    urans_rejection = HardSolverError(
                        "URANS evidence rejected: no integer-period frame track "
                        "could be measured from the retained force history"
                    )
                if urans_rejection is not None:
                    outcome.converged = False
                    outcome.quality_warnings.append(str(urans_rejection))
        elif solver_params.force_transient or not coeff_files:
            # A URANS-only case must never silently fall back to the steady
            # coefficients; a fallback case with steady coefficients keeps them.
            transient_coeffs = _coeff_files(case_dir / transient_subdir)
            if transient_coeffs:
                # The file EXISTS — never claim it was not produced (prod
                # incident: timed-out clarky URANS runs had healthy
                # coefficient.dat rows but were reported as "produced no
                # coefficient.dat"). Timeouts raise their own truthful error
                # inside _run_transient_attempt; this branch covers crashes
                # after partial output.
                reached = _coeff_last_time(transient_coeffs[-1])
                reached_s = f"{reached:.6g}" if reached is not None else "unknown"
                raise HardSolverError(
                    f"URANS transient failed before grading (coefficient.dat has data up to "
                    f"t={reached_s}s); see {transient_subdir}/log.pimpleFoam"
                )
            raise HardSolverError("URANS transient produced no coefficient.dat")

    # A current steady-RANS producer always carries the field (with an
    # explicit null when raw proof is unavailable).  The certificate comes
    # only from the exact final raw `coefficient.dat` window and never from the
    # bounded/downsampled `steady_history` transport payload.  Do not emit it
    # for a forced/no-shedding URANS result: its solver identity and evidence
    # are URANS even when the physical response is steady-equivalent.
    if (
        outcome.method_key == "openfoam.rans"
        and outcome.fidelity == "rans"
        and outcome.converged
        and not outcome.unsteady
        and steady_coeff is not None
    ):
        outcome.rans_hold_certificate = _rans_hold_certificate_from_raw(
            steady_coeff
        )
        # The published RANS point must be the exact window that the new proof
        # certifies.  Leaving the historical 50-row display average beside a
        # 200-row proof would make an accepted coefficient and its provenance
        # disagree, and would bias RANS-vs-URANS comparisons for the same
        # physical cell.  No certificate means no replacement: the point is
        # retained as evidence and routed through the normal URANS ladder.
        if outcome.rans_hold_certificate is not None:
            outcome.cl = outcome.rans_hold_certificate.cl.mean
            outcome.cd = outcome.rans_hold_certificate.cd.mean
            outcome.cm = outcome.rans_hold_certificate.cm.mean
            outcome.cl_cd = (
                outcome.cl / outcome.cd if outcome.cd else None
            )

    # Truthful stage transition: everything below (y+ / foamToVTK / renders /
    # frame export) is post-processing, not solving. The phase change also
    # bumps status phase_started_at + last_progress_at (storage.write_status).
    def media_progress(message: str) -> None:
        if phase_progress:
            phase_progress(JobPhase.postprocessing, spec.aoa_deg, case_slug, None, message)

    media_progress("postprocessing: y+ / VTK conversion / media rendering")

    # y+
    _check_cancel(cancel_check)
    dialect = dialect_for_runner(runner)
    y_plus_result = runner.application(post_dir, dialect.y_plus_command)
    _check_cancel(cancel_check)
    yplus_files = sorted(post_dir.glob("postProcessing/yPlus/*/yPlus.dat"))
    if yplus_files:
        outcome.y_plus_avg, outcome.y_plus_max = parse_y_plus(yplus_files[-1])

    # contour images
    media_start_time = None
    media_end_time = None
    frame_times: list[float] = []
    frame_fields_rendered: list[str] = []
    requested_fields = [
        field.value if hasattr(field, "value") else str(field)
        for field in solver_params.write_images
    ]
    if urans_rejection is not None:
        # A rejected transient still retains raw fields, logs, dictionaries,
        # force history, y+ and VTK as immutable attempt evidence.  It must not
        # publish derived contours/means/video that look like accepted result
        # media, and the manifest must not claim those fields were requested
        # for publication.
        requested_fields = []
    budget = MediaBudget(
        media_budget_s if media_budget_s is not None else MEDIA_BUDGET_FRACTION_DEFAULT * solver_timeout
    )
    expected_artifacts = 0
    rans_media_rejection: Optional[HardSolverError] = None
    if ((getattr(solver_params, "fast_rho_tail_version", None) == 2
         or getattr(solver_params, "fast_finite_d_version", None) is not None)
            and not (render_images and solver_params.write_images)):
        # A compact hold needs an independent final field export even when
        # the caller requested no PNGs. The ordinary render path exports once.
        runner.application(post_dir, dialect.vtk_latest_time_command).check()
        _check_cancel(cancel_check)
    if render_images and solver_params.write_images and urans_rejection is None:
        img_out = (case_dir / image_subdir / "images") if image_subdir else (case_dir / "images")
        prefix = f"{image_subdir}/" if image_subdir else ""
        suffix = f"{airfoil.name} a={spec.aoa_deg:g}deg U={spec.speed:g}"
        fields = solver_params.write_images
        if outcome.unsteady:
            if outcome.force_history is not None:
                media_start_time = outcome.force_history.window_start
                media_end_time = outcome.force_history.window_end
                if media_start_time is None and outcome.force_history.t:
                    media_start_time = outcome.force_history.t[0]
                if media_end_time is None and outcome.force_history.t:
                    media_end_time = outcome.force_history.t[-1]
            anim_start_time = media_start_time
            anim_end_time = media_end_time
            if frame_stats is not None:
                # The integer-period stats window is the media window, and the
                # video is rendered FROM the frame-export window (last
                # min(3, K) periods) so video and frames agree.
                media_start_time = frame_stats.window_start
                media_end_time = frame_stats.window_end
                frame_span = (
                    min(URANS_FRAME_SPAN_PERIODS, frame_stats.whole_periods)
                    * frame_stats.period_s
                )
                anim_start_time = frame_stats.window_end - frame_span
                anim_end_time = frame_stats.window_end
            expected_artifacts = 3 * len(fields) + len(solver_params.frame_fields if frame_stats is not None else [])
            # Convert the transient fields; mean/animation use the retained measured
            # shedding window so dense refined runs become readable media.
            # foamToVTK is never budget-skipped: the VTU frames are the raw
            # EVIDENCE (archived below) — only derived media renders degrade.
            runner.application(post_dir, dialect.vtk_all_times_command).check()
            _check_cancel(cancel_check)
            if not budget.exceeded():
                media_progress("rendering instantaneous contours")
                inst = render_contours(
                    post_dir, img_out, airfoil.contour, spec.chord, fields,
                    zoom_chords=solver_params.image_zoom_chords,
                    title_suffix=suffix + " (URANS instant)", freestream_speed=spec.speed,
                )
                outcome.images = {k: f"{prefix}images/{v}" for k, v in inst.items()}
            # Media loss is degradation, not failure: the job keeps its
            # coefficients, but every render failure must be LOUD (logged and
            # recorded as a quality warning) so the evidence manifest and the
            # classifier see the gap instead of a silent empty map.
            if not budget.exceeded():
                media_progress("rendering mean contours")
                try:
                    means = render_mean_contours(
                        post_dir, img_out, airfoil.contour, spec.chord, fields,
                        zoom_chords=solver_params.image_zoom_chords, title_suffix=suffix,
                        freestream_speed=spec.speed,
                        max_frames=URANS_ANIMATION_FRAMES,
                        start_time=media_start_time,
                        end_time=media_end_time,
                    )
                    outcome.mean_images = {k: f"{prefix}images/{v}" for k, v in means.items()}
                except Exception as exc:  # noqa: BLE001 - media is degradation, not failure
                    logger.warning("URANS mean-image render failed for %s: %s", case_dir, exc, exc_info=True)
                    outcome.quality_warnings.append(f"mean-image render failed: {exc}")
            vids: dict[str, str] = {}
            if not budget.exceeded():
                try:
                    batch = render_animations(
                        post_dir, img_out, airfoil.contour, spec.chord, fields,
                        freestream_speed=spec.speed, zoom_chords=solver_params.image_zoom_chords,
                        max_frames=min(URANS_ANIMATION_FRAMES, URANS_MAX_ANIMATION_FRAMES),
                        start_time=anim_start_time,
                        end_time=anim_end_time,
                        title_suffix=suffix,
                        deadline=budget.deadline(),
                        progress=media_progress,
                    )
                except Exception as exc:  # noqa: BLE001 - media is degradation, not failure
                    logger.warning("URANS animation render failed for %s: %s", case_dir, exc, exc_info=True)
                    outcome.quality_warnings.append(f"animation render failed: {exc}")
                else:
                    for field_name, err in batch.errors.items():
                        logger.warning(
                            "URANS animation render failed for %s field %s: %s", case_dir, field_name, err
                        )
                        outcome.quality_warnings.append(f"animation render failed ({field_name}): {err}")
                    vids = {k: f"{prefix}images/{v}" for k, v in batch.videos.items()}
            outcome.video = vids
            # Frame-track PNG export: every written state in the last
            # min(3, K) periods up to the 120-frame cap, rendered at the
            # contract's 640px width.
            if frame_stats is not None and solver_params.frame_fields:
                frames_out = (
                    (case_dir / image_subdir / "frames") if image_subdir else (case_dir / "frames")
                )
                if not budget.exceeded():
                    try:
                        try:
                            written_times = available_vtu_times(post_dir)
                        except (FileNotFoundError, OSError):
                            written_times = None
                        targets = frame_target_times(
                            frame_stats.window_end, frame_stats.period_s, frame_stats.whole_periods,
                            span_periods=URANS_FRAME_SPAN_PERIODS,
                            written_times=written_times,
                        )
                        frame_times, frame_fields_rendered = render_frame_track_images(
                            post_dir, frames_out, airfoil.contour, spec.chord,
                            solver_params.frame_fields, targets,
                            freestream_speed=spec.speed,
                            zoom_chords=solver_params.image_zoom_chords,
                            deadline=budget.deadline(),
                            progress=media_progress,
                        )
                    except Exception as exc:  # noqa: BLE001 - media is degradation, not failure
                        logger.warning(
                            "URANS frame-track image export failed for %s: %s", case_dir, exc, exc_info=True
                        )
                        outcome.quality_warnings.append(f"frame image export failed: {exc}")
                        frame_times, frame_fields_rendered = [], []
                missing_frame_fields = sorted(
                    {f.value for f in solver_params.frame_fields} - set(frame_fields_rendered)
                )
                if missing_frame_fields:
                    outcome.quality_warnings.append(
                        "frame images unavailable for fields: " + ", ".join(missing_frame_fields)
                    )
        else:
            expected_artifacts = len(fields)
            runner.application(post_dir, dialect.vtk_latest_time_command).check()
            _check_cancel(cancel_check)
            if not budget.exceeded():
                # Only a final, independently nonconvergent steady RANS may
                # retain diagnostic media when a field is genuinely non-finite.
                # first_order_fallback records a completed upwind RANS retry,
                # not a transient run or a pending retry. Its final convergence
                # and force-history verdict must pass the same rejection guard.
                # Coefficient magnitude and renderer exception text never earn
                # a solver verdict; all other render failures still propagate.
                nonfinite_errors: dict[str, NonFiniteContourDataError] = {}
                rejected_rans = (
                    isinstance(outcome, CaseOutcome)
                    and isinstance(solver_params, SolverParams)
                    and outcome.method_key == "openfoam.rans"
                    and outcome.fidelity == "rans"
                    and not outcome.converged
                    and not outcome.unsteady
                    and outcome.error is None
                    and outcome.failure_disposition in (
                        FailureDisposition.none, FailureDisposition.hard_solver,
                    )
                    and not solver_params.force_transient
                    and not solver_params.transient_fallback
                    and resume is None
                    and steady_coeff is not None
                    and rans_outcome_rejected_for_polar(outcome)
                )
                diagnostic_kwargs = (
                    {"nonfinite_errors": nonfinite_errors} if rejected_rans else {}
                )
                imgs = render_contours(
                    post_dir, img_out, airfoil.contour, spec.chord, fields,
                    zoom_chords=solver_params.image_zoom_chords, title_suffix=suffix,
                    freestream_speed=spec.speed,
                    **diagnostic_kwargs,
                )
                outcome.images = {k: f"{prefix}images/{v}" for k, v in imgs.items()}
                if nonfinite_errors:
                    _check_cancel(cancel_check)
                    for error in nonfinite_errors.values():
                        warning = f"instantaneous contour unavailable: {error}"
                        logger.warning("%s (%s)", warning, case_dir)
                        outcome.quality_warnings.append(warning)
                    rans_media_rejection = HardSolverError(
                        "steady RANS did not converge; instantaneous contours "
                        "contain non-finite field data: "
                        + ", ".join(sorted(nonfinite_errors))
                    )
        rendered_artifacts = (
            len(outcome.images) + len(outcome.mean_images) + len(outcome.video) + len(frame_fields_rendered)
        )
        if budget.exceeded() and rendered_artifacts < expected_artifacts:
            warning = (
                f"media rendering budget exhausted after {budget.elapsed():.0f}s: "
                f"rendered {rendered_artifacts} of {expected_artifacts} artifacts"
            )
            logger.warning("%s (%s)", warning, case_dir)
            outcome.quality_warnings.append(warning)

    # Ship the pinned frame_track contract on every shedding URANS point (the
    # stats are real even when media rendering is disabled/unavailable —
    # missing frames are shipped as an empty list, never invented). Steady and
    # no-shedding points ship frame_track=None.
    if outcome.unsteady and frame_stats is not None:
        samples: list[FrameSample] = []
        if frame_times and frame_series is not None:
            samples = [
                FrameSample(i=i, t=t, cl=cl, cd=cd, cm=cm)
                for i, t, cl, cd, cm in frame_coefficients(frame_times, *frame_series)
            ]

        def channel(stats: ChannelWindowStats) -> FrameChannelStats:
            return FrameChannelStats(mean=stats.mean, std=stats.std, min=stats.min, max=stats.max)

        outcome.frame_track = FrameTrack(
            period_s=frame_stats.period_s,
            periods_retained=frame_stats.periods_retained,
            stationary=(frame_stationarity_stats or frame_stats).stationary,
            drift_frac=frame_stats.drift_frac,
            window=FrameTrackWindow(t_start=frame_stats.window_start, t_end=frame_stats.window_end),
            stats=FrameTrackStats(
                cl=channel(frame_stats.cl), cd=channel(frame_stats.cd), cm=channel(frame_stats.cm)
            ),
            fields=frame_fields_rendered,
            frames=samples,
            image_pattern=(
                f"{image_subdir}/frames/{{field}}/f{{i04}}.png"
                if image_subdir
                else "frames/{field}/f{i04}.png"
            ),
        )

    evidence_start_time, evidence_end_time = _retained_field_evidence_window(
        outcome,
        frame_stats,
    )
    _archive_case_evidence(
        case_dir,
        post_dir,
        outcome,
        image_subdir=image_subdir,
        start_time=evidence_start_time,
        end_time=evidence_end_time,
        requested_fields=requested_fields if render_images else [],
        cpu_tokens_held=cpu_tokens_held,
        optimize_large_urans=resume is None,
        progress=archive_progress if phase_progress else None,
    )
    if urans_rejection is not None:
        # Raise only after archiving the rejected attempt.  ``run_case`` turns
        # this typed solver rejection into error/failure_disposition metadata,
        # so the job cannot count it as an accepted point while every raw byte
        # needed for diagnosis or continuation remains reachable.
        raise urans_rejection
    if rans_media_rejection is not None:
        # Preserve the exact rejected force/history and all raw/VTK evidence
        # first. An archive failure must escape instead of being reclassified.
        # The typed post-archive rejection keeps this attempt out of shippable
        # polar points even when its diagnostic coefficients happen to be finite.
        raise rans_media_rejection
    tail_version = getattr(solver_params, "fast_rho_tail_version", None)
    selector_version = getattr(solver_params, "fast_gas_selector_version", None)
    if getattr(solver_params, "fast_finite_d_version", None) is not None:
        if (tail_version is not None or selector_version is not None or resolved.mesher != FAST_RHO_COMPACT_MESHER
                or y_plus_result.returncode != 0 or y_plus_result.timed_out):
            raise InfrastructureError("Invalid FAST finite D scope or yPlus")
        guard_finite_d_hold(case_dir, outcome, fast_rho_tail_stdout, steady_coeff, runner)
    elif selector_version is not None:
        if (not _gas_selector_scope_valid(solver_params, resolved, outcome, runner, spec)
                or y_plus_result.returncode != 0 or y_plus_result.timed_out):
            raise InfrastructureError("Invalid FAST gas selector hold scope, budget or yPlus")
        guard_fast_gas_selector_hold(case_dir, outcome, fast_rho_tail_stdout, steady_coeff)
    elif tail_version is not None:
        if (type(tail_version) is not int or tail_version not in (1, 2)
                or (resolved.mesher == FAST_RHO_COMPACT_MESHER) != (tail_version == 2)
                or (tail_version == 2 and (not isinstance(runner, BudgetedRunner)
                    or runner.limit(spec) != 900 or not 0 < runner.consumed(spec) < 900))
                or solver_params.flow_solver_family != "rhoSimpleFoam"
                or solver_params.n_iterations != 2300 or resolved.mesher == FAST_WAKE_MESHER):
            raise InfrastructureError("Invalid FAST rho tail hold scope")
        if y_plus_result.returncode != 0 or y_plus_result.timed_out:
            raise InfrastructureError("FAST rho tail requires successful yPlus")
        guard_fast_rho_tail_hold(case_dir, outcome, fast_rho_tail_stdout, steady_coeff, version=tail_version)
    elif resolved.mesher == FAST_WAKE_MESHER:
        guard_fast_wake_hold(case_dir, outcome, fast_wake_stdout, steady_coeff)


def run_case(
    case_dir: Path,
    airfoil: Airfoil,
    spec: CaseSpec,
    fluid: FluidProperties,
    roughness: RoughnessParams,
    mesh_params: MeshParams,
    solver_params: SolverParams,
    mesher: Mesher,
    runner: Runner,
    n_proc: int = 1,
    render_images: bool = True,
    solver_timeout: int = 7200,
    rans_solver_timeout: Optional[int] = None,
    rans_max_iterations: Optional[int] = None,
    mesh_dir: Optional[Path] = None,
    cancel_check: CancelCheck = None,
    cache: Optional[EngineCache] = None,
    phase_progress=None,
    case_slug: Optional[str] = None,
    media_budget_s: Optional[float] = None,
    resume: Optional[TransientResume] = None,
    urans_budget_s: Optional[int] = None,
    mesh_quality_warnings: Optional[list[str]] = None,
    urans_mesh: Optional[MeshParams] = None,
    urans_precalc_mesh: Optional[MeshParams] = None,
    cpu_tokens_held: int | None = None,
) -> CaseOutcome:
    """Run one self-contained case. If ``mesh_dir`` is given, reuse that prebuilt
    mesh (skip blockMesh) instead of meshing in the case directory. With a
    ``cache``, the steady start seeds from the nearest previously solved angle
    at the same mesh/fluid/speed, and accepted steady fields are published back.

    With ``resume`` the case dir holds STAGED saved state from a prior job
    (see ``stage_continuation_case``): meshing and the steady stage are
    skipped entirely and the URANS transient restarts from latestTime with
    ``urans_budget_s`` (when given) replacing the tier wall budget."""
    if getattr(solver_params, "fast_finite_d_version", None) is not None:
        raise InfrastructureError("FAST finite D requires the registered singleton march")
    if getattr(solver_params, "fast_gas_selector_version", None) is not None:
        raise InfrastructureError("FAST gas selection requires the registered singleton march")
    spec = _spec_with_airfoil_geometry(spec, airfoil)
    begin_case_budget(runner, spec)
    case_dir.mkdir(parents=True, exist_ok=True)
    re = physics.reynolds(spec.speed, spec.chord, fluid.nu)
    runtime = (
        runner.settings.engine_runtime_identity()
        if getattr(runner, "settings", None) is not None
        else None
    )
    outcome = CaseOutcome(
        spec=spec,
        reynolds=re,
        engine=runtime,
        method_key="openfoam.urans" if solver_params.force_transient else "openfoam.rans",
    )
    dialect = dialect_for_runner(runner)
    if mesh_quality_warnings:
        outcome.quality_warnings.extend(mesh_quality_warnings)
    steady_timeout = min(solver_timeout, rans_solver_timeout or solver_timeout)
    steady_solver_params = _steady_rans_params(solver_params, rans_max_iterations)

    if resume is not None:
        # Cross-job continuation: state exists — no mesh build, no steady
        # stage; the transient path in _finalize_outcome resumes from
        # latestTime and grades the merged history.
        outcome.continuation_transient_subdir = resume.transient_subdir
        try:
            _check_cancel(cancel_check)
            effective, derived_warnings = effective_mesh_params_for_airfoil(
                mesh_params,
                solver_params,
                airfoil,
                urans_mesh=urans_mesh,
                urans_precalc_mesh=urans_precalc_mesh,
            )
            outcome.quality_warnings.extend(derived_warnings)
            resolved = resolve_mesh_params(effective, spec, fluid)
            outcome.n_cells = mesher.cell_count(resolved) if hasattr(mesher, "cell_count") else 0
            _finalize_outcome(
                case_dir, outcome, airfoil, resolved, spec, fluid, roughness, solver_params,
                runner, n_proc, render_images, solver_timeout,
                cancel_check=cancel_check,
                phase_progress=phase_progress,
                case_slug=case_slug,
                media_budget_s=media_budget_s,
                resume=resume,
                transient_subdir=resume.transient_subdir,
                urans_budget_s=urans_budget_s,
                urans_mesh=urans_mesh,
                urans_precalc_mesh=urans_precalc_mesh,
                cpu_tokens_held=cpu_tokens_held,
            )
        except JobCancelled:
            raise
        except (OpenFOAMError, Exception) as exc:  # noqa: BLE001 - report, don't crash the batch
            _record_outcome_failure(outcome, exc)
        outcome.solver_active_seconds = case_solver_seconds(runner, spec)
        outcome.solver_budget = case_solver_budget(runner, spec)
        return outcome

    try:
        _check_cancel(cancel_check)
        if mesh_dir is None:
            # Standalone case builds its own mesh: a precalc URANS request
            # meshes the derived half-resolution grid (contract item 1). With
            # a prebuilt mesh_dir the caller already derived before building.
            mesh_params, derived_warnings = effective_mesh_params_for_airfoil(
                mesh_params,
                solver_params,
                airfoil,
                urans_mesh=urans_mesh,
                urans_precalc_mesh=urans_precalc_mesh,
            )
            outcome.quality_warnings.extend(derived_warnings)
        resolved = resolve_mesh_params(mesh_params, spec, fluid)
        patches = mesher.patches(resolved)
        if mesh_dir is None:
            # controlDict (written by the case builder) must exist before blockMesh
            mesher.write_inputs(case_dir, airfoil, resolved, spec.chord)

        def write_case(sp):
            _case_builder(
                runner,
                airfoil,
                patches,
                resolved,
                spec,
                fluid,
                roughness,
                sp,
                n_proc=n_proc,
                dialect=dialect,
            ).write(case_dir)
            if mesh_dir is not None:
                _link_mesh(case_dir, mesh_dir, runner)

        require_steady_retry_custody(case_dir)
        write_case(steady_solver_params)

        if mesh_dir is None:
            outcome.n_cells = mesher.run_mesh(case_dir, resolved, runner).n_cells
        else:
            outcome.n_cells = mesher.cell_count(resolved) if hasattr(mesher, "cell_count") else 0
        _check_cancel(cancel_check)

        native_steady_result: Optional[RunResult] = None

        def solve_once(sp) -> "RunResult":
            nonlocal native_steady_result
            _check_cancel(cancel_check)
            write_case(sp)
            # Each steady attempt earns its own divergence verdict (the upwind
            # fallback retry must not inherit the 2nd-order condemnation).
            clear_divergence_condemnation(case_dir)
            seeded = _try_seed_initial_field(
                case_dir, airfoil, spec.chord, resolved, spec, fluid, roughness, sp,
                runner, cache, cancel_check=cancel_check,
            )
            if not seeded and not is_density_based(runner):
                # Potential-flow initialisation greatly stabilises the cold RANS start.
                try:
                    potential = _potential_initialization(case_dir, runner, patches, dialect, sp)
                    _checked_initialization_result(
                        case_dir, potential, stage="potentialFoam"
                    )
                except MaterialDomainError as error:
                    logger.warning(
                        "compressible potential initialization left the material domain; "
                        "continuing from uniform freestream: %s",
                        error,
                    )
                    outcome.quality_warnings.append(
                        "potential-flow initialization rejected by material-domain guard; "
                        "steady solve continued from uniform freestream"
                    )
            _check_cancel(cancel_check)
            res = solve_cold_steady(
                case_dir, runner, sp, n_proc, steady_timeout, seeded=seeded,
                cancel_check=lambda: _check_cancel(cancel_check),
            )
            native_steady_result = res
            _check_cancel(cancel_check)
            try:
                check_material_domain(case_dir, res)
            except MaterialDomainError as error:
                logger.warning(
                    "steady initialization left the declared material domain; "
                    "allowing the configured fallback: %s",
                    error,
                )
                return RunResult(
                    command=res.command,
                    returncode=res.returncode or 1,
                    stdout=res.stdout + f"\n{error}\n",
                    timed_out=res.timed_out,
                )
            return res

        # 4/5. solve, with an automatic first-order fallback for fragile cases
        # (e.g. the delicate symmetric AoA=0 state) that diverge with 2nd-order
        # convection. The fallback is more dissipative but reliably stable.
        #
        steady_field_dir: Optional[Path] = None
        if not _is_forced_physical_compressible_transient(runner, solver_params):
            res = solve_once(steady_solver_params)
            if not res.ok and steady_solver_params.momentum_scheme != "upwind":
                preserve_failed_steady_pass(
                    case_dir, native_steady_result, spec=spec, settings=get_settings(), retry_trigger=res,
                )
                outcome.first_order_fallback = True
                res = solve_once(steady_solver_params.model_copy(update={"momentum_scheme": "upwind"}))
            if solver_params.force_transient and not res.ok:
                (case_dir / "log.simpleFoam").write_text(res.stdout)
                outcome.quality_warnings.append(
                    "steady RANS initialisation stage failed; URANS falls back to a short steady init"
                )
            else:
                if not solver_params.force_transient and not is_density_based(runner):
                    res = complete_rans_hold(case_dir, res, runner, steady_solver_params, spec, n_proc,
                                             steady_timeout, lambda: _check_cancel(cancel_check))
                log = _checked_solver_result(case_dir, res).stdout
                (case_dir / "log.simpleFoam").write_text(log)
                conv = parse_local_steady_convergence(log, solver_params.convergence_tolerance) if is_density_based(runner) else parse_convergence(log)
                outcome.converged = conv.converged
                outcome.iterations = (log.count("\nTime = ") or conv.iterations) if HOLD_MARKER in log else conv.iterations
                outcome.final_residual = conv.final_residual
                if solver_params.force_transient:
                    lt_dir = _latest_time_dir(case_dir)
                    if lt_dir is not None and float(lt_dir.name) > 0:
                        steady_field_dir = lt_dir

        _finalize_outcome(
            case_dir, outcome, airfoil, resolved, spec, fluid, roughness, solver_params,
            runner, n_proc, render_images, solver_timeout, shared_mesh_dir=mesh_dir,
            urans_budget_s=urans_budget_s,
            steady_field_dir=steady_field_dir,
            cancel_check=cancel_check,
            phase_progress=phase_progress,
            case_slug=case_slug,
            media_budget_s=media_budget_s,
            urans_mesh=urans_mesh,
            urans_precalc_mesh=urans_precalc_mesh,
            cpu_tokens_held=cpu_tokens_held,
        )

        if (
            cache is not None
            and not solver_params.force_transient
            and _steady_seed_accepted(outcome)
        ):
            _publish_steady_seed(
                cache, case_dir, airfoil, spec.chord, resolved, spec, fluid,
                roughness, steady_solver_params,
                runner=runner,
            )

    except JobCancelled:
        raise
    except (OpenFOAMError, Exception) as exc:  # noqa: BLE001 - report, don't crash the batch
        _record_outcome_failure(outcome, exc)

    if not solver_params.force_transient:
        _record_unexceptional_rans_rejection(outcome)

    outcome.solver_active_seconds = case_solver_seconds(runner, spec)
    outcome.solver_budget = case_solver_budget(runner, spec)
    return outcome


# --------------------------------------------------------------------------- #
# Mesh-once + warm-start marching (throughput path for batch polars)
# --------------------------------------------------------------------------- #
def _write_minimal_controldict(case_dir: Path) -> None:
    from .openfoam.foam_dict import write_foam_dict

    write_foam_dict(
        case_dir / "system" / "controlDict", "dictionary", "controlDict",
        {
            "application": "blockMesh", "startFrom": "startTime", "startTime": 0,
            "stopAt": "endTime", "endTime": 1, "deltaT": 1,
            "writeControl": "timeStep", "writeInterval": 1,
            "writeFormat": "ascii", "writePrecision": MESH_WRITE_PRECISION,
        },
    )


def write_shared_mesh_qa_marker(mesh_dir: Path, qa: MeshQaResult) -> None:
    """Persist proof that this job's shared mesh passed the real QA gate."""
    payload = {
        "schemaVersion": 1,
        "checkedAt": time.time(),
        "maxNonOrthogonalityDeg": qa.max_non_ortho_deg,
        "failedChecks": qa.failed_checks,
        "negativeVolume": qa.negative_volume,
        "aspectRatioOnlyFailure": qa.aspect_ratio_only_failure,
        "maxAspectRatio": qa.max_aspect_ratio,
        "highAspectCells": qa.high_aspect_cells,
    }
    marker = mesh_dir / SHARED_MESH_QA_MARKER
    tmp = marker.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, marker)


def shared_mesh_qa_verified(mesh_dir: Path) -> bool:
    """Return true only for a complete, current shared-mesh QA marker."""
    try:
        payload = json.loads((mesh_dir / SHARED_MESH_QA_MARKER).read_text())
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict) or payload.get("schemaVersion") != 1:
        return False
    max_non_ortho = payload.get("maxNonOrthogonalityDeg")
    if not isinstance(max_non_ortho, (int, float)) or not math.isfinite(float(max_non_ortho)):
        return False
    failed_checks = payload.get("failedChecks")
    if isinstance(failed_checks, bool) or not isinstance(failed_checks, int):
        return False
    return (
        float(max_non_ortho) <= MESH_MAX_NON_ORTHO_DEG
        and payload.get("negativeVolume") is False
        and failed_checks >= 0
    )


def _bounded_mesh_text(value: str, max_chars: int = MESH_ATTEMPT_TEXT_MAX_CHARS) -> str:
    text = str(value)
    if len(text) <= max_chars:
        return text
    omitted = len(text) - max_chars
    return f"[... {omitted} earlier characters omitted ...]\n{text[-max_chars:]}"


def _mesh_file_record(base: Path, path: Path) -> dict[str, object]:
    return {
        "path": str(path.relative_to(base)),
        "sha256": _sha256_file(path),
        "byteSize": path.stat().st_size,
    }


def _mesh_attempt_file_diagnostic(path: Path) -> Optional[dict[str, object]]:
    try:
        record: dict[str, object] = {
            "sha256": _sha256_file(path),
            "byteSize": path.stat().st_size,
        }
        if path.name.startswith("log."):
            lines = path.read_text(errors="replace").splitlines()
            tail = "\n".join(lines[-MESH_ATTEMPT_LOG_TAIL_LINES:])
            record["tail"] = _bounded_mesh_text(tail)
        return record
    except OSError:
        return None


def capture_mesh_attempt_diagnostic(
    mesh_dir: Path,
    attempt_number: int,
    actual: MeshParams,
    actual_mesher: Mesher,
    exc: DeterministicMeshError,
) -> dict[str, object]:
    """Capture bounded, checksummed evidence before a failed candidate is removed."""

    files: dict[str, dict[str, object]] = {}
    for label, path in (
        ("blockMeshDict", mesh_dir / "system" / "blockMeshDict"),
        ("meshDict", mesh_dir / "system" / "meshDict"),
        ("surfaceGeometry", mesh_dir / "airfoil-external.fms"),
        ("blockMeshLog", mesh_dir / "log.blockMesh"),
        ("cartesian2DMeshLog", mesh_dir / "log.cartesian2DMesh"),
        ("checkMeshLog", mesh_dir / "log.checkMesh"),
    ):
        diagnostic = _mesh_attempt_file_diagnostic(path)
        if diagnostic is not None:
            files[label] = diagnostic
    return {
        "attemptNumber": int(attempt_number),
        "disposition": "deterministic_mesh",
        "mesher": {
            "name": actual_mesher.name,
            "cacheVersion": actual_mesher.cache_version,
        },
        "firstCellHeightChords": actual.first_cell_height_chords,
        "error": {
            "type": type(exc).__name__,
            "message": _bounded_mesh_text(str(exc)),
        },
        "files": files,
    }


def format_mesh_attempt_diagnostic(diagnostic: dict[str, object]) -> str:
    mesher = diagnostic.get("mesher") or {}
    error = diagnostic.get("error") or {}
    height = diagnostic.get("firstCellHeightChords")
    height_text = "unresolved" if height is None else f"{float(height):.12g}"
    parts = [
        f"attempt {diagnostic.get('attemptNumber')}: "
        f"mesher={mesher.get('name')}; cache_version={mesher.get('cacheVersion')}; "
        f"first_cell_height_chords={height_text}; error={error.get('message', '')}"
    ]
    for label, filename in (
        ("blockMeshLog", "log.blockMesh"),
        ("cartesian2DMeshLog", "log.cartesian2DMesh"),
        ("checkMeshLog", "log.checkMesh"),
    ):
        file_record = (diagnostic.get("files") or {}).get(label) or {}
        tail = file_record.get("tail")
        if tail:
            parts.append(f"{filename} tail (real attempt output):\n{tail}")
    return "\n".join(parts)


def _read_current_shared_mesh_qa(mesh_dir: Path) -> Optional[dict[str, object]]:
    if not shared_mesh_qa_verified(mesh_dir):
        return None
    try:
        payload = json.loads((mesh_dir / SHARED_MESH_QA_MARKER).read_text())
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def _mesh_evidence_dir_verified(evidence_dir: Path) -> bool:
    manifest_path = evidence_dir / SHARED_MESH_EVIDENCE_MANIFEST
    checksum_path = evidence_dir / SHARED_MESH_EVIDENCE_CHECKSUM
    try:
        expected = checksum_path.read_text().split()[0]
        if expected != _sha256_file(manifest_path):
            return False
        payload = json.loads(manifest_path.read_text())
        if (
            not isinstance(payload, dict)
            or payload.get("schemaVersion") != SHARED_MESH_EVIDENCE_SCHEMA_VERSION
        ):
            return False
        artifacts = payload.get("artifacts")
        if not isinstance(artifacts, dict):
            return False
        root = evidence_dir.resolve()
        for record in artifacts.values():
            if record is None:
                continue
            if not isinstance(record, dict):
                return False
            path = (evidence_dir / str(record.get("path", ""))).resolve()
            if root not in path.parents or not path.is_file():
                return False
            if path.stat().st_size != int(record.get("byteSize", -1)):
                return False
            if _sha256_file(path) != str(record.get("sha256", "")):
                return False
        return True
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        return False


def shared_mesh_evidence_verified(mesh_dir: Path) -> bool:
    return _mesh_evidence_dir_verified(mesh_dir / SHARED_MESH_EVIDENCE_DIR)


def write_shared_mesh_evidence(
    mesh_dir: Path,
    resolved: MeshParams,
    actual_mesher: Mesher,
    chord: float,
    mesh_result: MeshResult,
    attempt_diagnostics: list[dict[str, object]],
    engine: Optional[EngineRuntimeIdentity] = None,
) -> Path:
    """Persist the exact accepted mesh setup and bounded recovery history.

    The evidence directory is small enough to copy into every point archive.
    It contains the actual mesher dictionary/logs and QA verdict, while failed
    candidates remain bounded structured diagnostics with full-file hashes and
    real log tails. No failed candidate is represented as a solved result.
    """

    evidence_dir = mesh_dir / SHARED_MESH_EVIDENCE_DIR
    stage = mesh_dir / f".{SHARED_MESH_EVIDENCE_DIR}.{uuid.uuid4().hex}.tmp"
    previous = evidence_dir if evidence_dir.is_dir() else None
    if engine is None and previous is not None:
        try:
            previous_payload = json.loads(
                (previous / SHARED_MESH_EVIDENCE_MANIFEST).read_text()
            )
            previous_engine = previous_payload.get("engine")
            if isinstance(previous_engine, dict):
                engine = EngineRuntimeIdentity.model_validate(previous_engine)
        except (OSError, ValueError, TypeError):
            pass
    stage.mkdir(parents=True, exist_ok=False)
    qa_payload = _read_current_shared_mesh_qa(mesh_dir)
    artifacts: dict[str, Optional[dict[str, object]]] = {}

    sources: tuple[tuple[str, Path, tuple[Path, ...]], ...] = (
        (
            "blockMeshDict",
            Path("system") / "blockMeshDict",
            (
                mesh_dir / "system" / "blockMeshDict",
                *((previous / "system" / "blockMeshDict",) if previous else ()),
            ),
        ),
        (
            "blockMeshLog",
            Path("logs") / "log.blockMesh",
            (
                mesh_dir / "log.blockMesh",
                *((previous / "logs" / "log.blockMesh",) if previous else ()),
            ),
        ),
        (
            "meshDict",
            Path("system") / "meshDict",
            (
                mesh_dir / "system" / "meshDict",
                *((previous / "system" / "meshDict",) if previous else ()),
            ),
        ),
        (
            "surfaceGeometry",
            Path("geometry") / "airfoil-external.fms",
            (
                mesh_dir / "airfoil-external.fms",
                *(
                    (previous / "geometry" / "airfoil-external.fms",)
                    if previous
                    else ()
                ),
            ),
        ),
        (
            "cartesian2DMeshLog",
            Path("logs") / "log.cartesian2DMesh",
            (
                mesh_dir / "log.cartesian2DMesh",
                *(
                    (previous / "logs" / "log.cartesian2DMesh",)
                    if previous
                    else ()
                ),
            ),
        ),
        (
            "checkMeshLog",
            Path("logs") / "log.checkMesh",
            (
                mesh_dir / "log.checkMesh",
                *((previous / "logs" / "log.checkMesh",) if previous else ()),
            ),
        ),
        (
            "qaMarker",
            Path(SHARED_MESH_QA_MARKER),
            ((mesh_dir / SHARED_MESH_QA_MARKER,) if qa_payload is not None else ()),
        ),
    )

    try:
        for label, rel, candidates in sources:
            source = next((candidate for candidate in candidates if candidate.is_file()), None)
            if source is None:
                artifacts[label] = None
                continue
            destination = stage / rel
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
            artifacts[label] = _mesh_file_record(stage, destination)

        if actual_mesher.name.startswith("blockmesh"):
            missing = [
                label
                for label in ("blockMeshDict", "blockMeshLog")
                if artifacts.get(label) is None
            ]
            if missing:
                raise InfrastructureError(
                    "accepted blockMesh evidence is incomplete: " + ", ".join(missing)
                )
        if actual_mesher.name.startswith("cartesian2d"):
            missing = [
                label
                for label in ("meshDict", "surfaceGeometry", "cartesian2DMeshLog")
                if artifacts.get(label) is None
            ]
            if missing:
                raise InfrastructureError(
                    "accepted cartesian2DMesh evidence is incomplete: "
                    + ", ".join(missing)
                )
        if qa_payload is not None and (
            artifacts.get("checkMeshLog") is None or artifacts.get("qaMarker") is None
        ):
            raise InfrastructureError(
                "verified shared mesh is missing its checkMesh log or QA marker"
            )

        # ``MeshResult.extra`` is a dict by model contract, but keep this
        # evidence writer defensive for legacy/custom mesh adapters.
        if not isinstance(mesh_result.extra, dict):
            mesh_result.extra = {}
        extra = mesh_result.extra
        cache_hit = bool(extra.get("meshCacheHit", False))
        identity = resolved_mesh_identity(
            mesh_dir,
            resolved,
            actual_mesher,
            chord,
        )
        # ``MeshResult`` is the only in-process carrier that survives from
        # preparation into cache publication.  Keep the immutable identity on
        # it as well as in the signed evidence manifest; never infer it later
        # from request-level mesh settings.
        mesh_result.extra["resolvedMeshIdentity"] = identity
        accepted_attempt = {
            "attemptNumber": len(attempt_diagnostics) + 1,
            "disposition": "accepted" if qa_payload is not None else "prepared_unverified",
            "mesher": {
                "name": actual_mesher.name,
                "cacheVersion": actual_mesher.cache_version,
            },
            "firstCellHeightChords": resolved.first_cell_height_chords,
            "cacheHit": cache_hit,
            "qaVerified": qa_payload is not None,
        }
        payload = {
            "schemaVersion": SHARED_MESH_EVIDENCE_SCHEMA_VERSION,
            "engine": engine.model_dump(mode="json") if engine is not None else None,
            "engineNamespace": engine.compatibility_key if engine is not None else None,
            "meshRecoveryVersion": MESH_RECOVERY_VERSION,
            "meshIdentityVersion": MESH_IDENTITY_VERSION,
            "createdAtEpochS": time.time(),
            "status": "verified" if qa_payload is not None else "prepared_unverified",
            "actualMesh": {
                "chordM": float(chord),
                "params": resolved.model_dump(mode="json"),
                "mesher": {
                    "name": actual_mesher.name,
                    "cacheVersion": actual_mesher.cache_version,
                },
                "nCells": int(mesh_result.n_cells),
                "spanChords": float(mesh_result.span_chords),
            },
            "source": {
                "meshCacheKey": extra.get("meshCacheKey"),
                "cacheHit": cache_hit,
            },
            "resolvedMeshIdentity": identity,
            "qaVerdict": qa_payload,
            "attempts": [*attempt_diagnostics, accepted_attempt],
            "artifacts": artifacts,
        }
        manifest_path = stage / SHARED_MESH_EVIDENCE_MANIFEST
        manifest_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        digest = _sha256_file(manifest_path)
        (stage / SHARED_MESH_EVIDENCE_CHECKSUM).write_text(
            f"{digest}  {SHARED_MESH_EVIDENCE_MANIFEST}\n"
        )
        if not _mesh_evidence_dir_verified(stage):
            raise InfrastructureError("shared mesh evidence failed checksum verification")

        old_dir: Optional[Path] = None
        if evidence_dir.exists():
            old_dir = mesh_dir / f".{SHARED_MESH_EVIDENCE_DIR}.{uuid.uuid4().hex}.old"
            os.replace(evidence_dir, old_dir)
        try:
            os.replace(stage, evidence_dir)
        except Exception:
            if old_dir is not None and old_dir.exists() and not evidence_dir.exists():
                os.replace(old_dir, evidence_dir)
            raise
        if old_dir is not None:
            shutil.rmtree(old_dir, ignore_errors=True)
        return evidence_dir
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def validate_shared_mesh(
    mesh_dir: Path,
    airfoil,
    resolved: MeshParams,
    spec: CaseSpec,
    fluid: FluidProperties,
    roughness: RoughnessParams,
    solver_params: SolverParams,
    runner: Runner,
    n_proc: int,
    quality_warnings: Optional[list[str]] = None,
) -> bool:
    """Run checkMesh once on a fully-described case before AoA fan-out.

    ``checkMesh`` needs the case dictionaries written by :class:`CaseBuilder`,
    not only ``constant/polyMesh``. The temporary QA case is discarded after
    its log is copied beside the shared mesh. An unavailable/malformed probe
    returns false: callers may solve with the existing per-case advisory gate,
    but must not publish a fresh unverified cache entry.
    """
    marker = mesh_dir / SHARED_MESH_QA_MARKER
    marker.unlink(missing_ok=True)
    qa_dir = mesh_dir / "_mesh_qa"
    if qa_dir.exists():
        shutil.rmtree(qa_dir)
    qa_dir.mkdir(parents=True, exist_ok=True)
    qa: Optional[MeshQaResult] = None
    try:
        _case_builder(
            runner,
            airfoil,
            get_mesher(resolved.mesher).patches(resolved),
            resolved,
            spec,
            fluid,
            roughness,
            # Method D changes the physical solve only. Preserve the stock
            # temporary checkMesh case used in both matched studies.
            (solver_params.model_copy(update={"fast_finite_d_version": None})
             if getattr(solver_params, "fast_finite_d_version", None) is not None else solver_params),
            n_proc=n_proc,
            dialect=dialect_for_runner(runner),
        ).write(qa_dir)
        _link_mesh(qa_dir, mesh_dir, runner)
        qa = _run_transient_mesh_qa_gate(qa_dir, runner, quality_warnings)
    finally:
        qa_log = qa_dir / "log.checkMesh"
        copy_error: Optional[OSError] = None
        if qa_log.is_file():
            try:
                shutil.copy2(qa_log, mesh_dir / "log.checkMesh")
            except OSError as exc:
                copy_error = exc
        shutil.rmtree(qa_dir, ignore_errors=True)
        if copy_error is not None:
            raise InfrastructureError(
                "checkMesh evidence could not be retained beside the shared mesh: "
                f"{copy_error}"
            ) from copy_error
    if qa is None:
        return False
    write_shared_mesh_qa_marker(mesh_dir, qa)
    return True


def _steady_rans_params(solver_params: SolverParams, rans_max_iterations: Optional[int]) -> SolverParams:
    """Worker-side steady-iteration cap, scoped to the URANS-INIT steady stage.

    When a force_transient (URANS-only) case uses an outer steady RANS stage,
    it runs purely as a transient initialisation + evidence pass, so the worker cap
    (settings.rans_max_iterations, default 600) keeps that warm-up from
    monopolising CPU — the warm-start fix this cap was built for.

    A PRIMARY steady RANS solve must honor the profile's n_iterations budget.
    2026-07-07 ladder-gate incident: the solver profile shipped
    n_iterations=3000 but the steady controlDict got endTime=600 because this
    cap was applied unconditionally (jobs.py passes
    settings.rans_max_iterations to every job; CaseBuilder writes
    endTime=self.solver.n_iterations), starving moderate-AoA convergence."""
    if not solver_params.force_transient:
        return solver_params
    if solver_params.urans_initialization_iterations is not None:
        return solver_params.model_copy(
            update={"n_iterations": solver_params.urans_initialization_iterations}
        )
    if rans_max_iterations is None:
        return solver_params
    cap = max(50, int(rans_max_iterations))
    if solver_params.n_iterations <= cap:
        return solver_params
    return solver_params.model_copy(update={"n_iterations": cap})


def prepare_mesh(
    mesh_dir: Path, airfoil, resolved, chord, mesher, runner,
    cancel_check: CancelCheck = None, cache: Optional[EngineCache] = None,
    validate: Optional[Callable[[Path, MeshParams], bool]] = None,
):
    """Build the mesh once into ``mesh_dir`` for reuse across a polar set.

    With a ``cache``, a mesh whose (airfoil geometry, chord, resolved params) was
    built by a previous job is copied from the persistent cache instead of
    re-running the registered mesher; fresh builds are published back for
    future jobs."""
    _check_cancel(cancel_check)
    mesh_dir.mkdir(parents=True, exist_ok=True)
    for stale_attempt_file in (
        mesh_dir / SHARED_MESH_QA_MARKER,
        mesh_dir / "log.blockMesh",
        mesh_dir / "log.cartesian2DMesh",
        mesh_dir / "log.checkMesh",
        mesh_dir / "system" / "blockMeshDict",
        mesh_dir / "system" / "meshDict",
        mesh_dir / "airfoil-external.fms",
    ):
        stale_attempt_file.unlink(missing_ok=True)
    shutil.rmtree(mesh_dir / SHARED_MESH_EVIDENCE_DIR, ignore_errors=True)
    mesher.write_inputs(mesh_dir, airfoil, resolved, chord)
    _write_minimal_controldict(mesh_dir)
    mesh_key = (
        cache.mesh_key(airfoil, chord, resolved, mesher=mesher)
        if cache is not None
        else None
    )
    if resolved.mesher == FAST_RHO_COMPACT_MESHER:
        # A fresh v2 mesh still records its independently reproducible key.
        if cache is not None:
            raise InfrastructureError("Compact FAST gas requires a fresh mesh")
        mesh_key = EngineCache.mesh_key(airfoil, chord, resolved, mesher=mesher)
    if cache is not None and mesh_key is not None:
        manifest = cache.fetch_mesh(
            mesh_key,
            mesh_dir / "constant" / "polyMesh",
            mesh_dir / SHARED_MESH_EVIDENCE_DIR,
        )
        if manifest is not None:
            _check_cancel(cancel_check)
            try:
                # Cache hashes prove identity, not a simple airfoil outline.
                verify_airfoil_wall(mesh_dir)
                if validate is not None:
                    validate(mesh_dir, resolved)
            except DeterministicMeshError as exc:
                cache.invalidate_mesh(mesh_key, reason=str(exc))
                raise
            n_cells = int(manifest.get("nCells") or 0)
            if n_cells <= 0 and hasattr(mesher, "cell_count"):
                n_cells = mesher.cell_count(resolved)
            result = MeshResult(
                patches=mesher.patches(resolved),
                span_chords=resolved.span_chords,
                n_cells=n_cells,
                log=f"reused cached mesh (key {mesh_key})",
                extra={"meshCacheKey": mesh_key, "meshCacheHit": True},
            )
            write_shared_mesh_evidence(
                mesh_dir,
                resolved,
                mesher,
                chord,
                result,
                [],
                engine=(
                    runner.settings.engine_runtime_identity()
                    if getattr(runner, "settings", None) is not None
                    else None
                ),
            )
            return result
    result = mesher.run_mesh(mesh_dir, resolved, runner)
    if mesher.name.startswith("blockmesh") and not (mesh_dir / "log.blockMesh").is_file():
        try:
            (mesh_dir / "log.blockMesh").write_text(result.log or "")
        except OSError as exc:
            raise InfrastructureError(
                f"blockMesh output could not be preserved as evidence: {exc}"
            ) from exc
    _check_cancel(cancel_check)
    verify_airfoil_wall(mesh_dir)
    verified = validate(mesh_dir, resolved) if validate is not None else True
    _check_cancel(cancel_check)
    result.extra.update({"meshCacheKey": mesh_key, "meshCacheHit": False})
    evidence_dir = write_shared_mesh_evidence(
        mesh_dir,
        resolved,
        mesher,
        chord,
        result,
        [],
        engine=(
            runner.settings.engine_runtime_identity()
            if getattr(runner, "settings", None) is not None
            else None
        ),
    )
    if cache is not None and mesh_key is not None and verified:
        cache.publish_mesh(
            mesh_key,
            mesh_dir / "constant" / "polyMesh",
            n_cells=result.n_cells,
            evidence_dir=evidence_dir,
            resolved_mesh_identity=(
                result.extra.get("resolvedMeshIdentity")
                if isinstance(result.extra, dict)
                else None
            ),
        )
    return result


def prepare_mesh_with_recovery(
    mesh_dir: Path,
    airfoil,
    resolved: MeshParams,
    chord: float,
    mesher,
    runner,
    cancel_check: CancelCheck = None,
    cache: Optional[EngineCache] = None,
    validate: Optional[Callable[[Path, MeshParams], bool]] = None,
    quality_warnings: Optional[list[str]] = None,
) -> tuple[MeshResult, MeshParams, bool]:
    """Prepare one shared mesh through a bounded, fingerprinted repair ladder.

    The public/default topology is always attempted first with the exact
    resolved request.  Only :class:`DeterministicMeshError` advances through
    the fingerprinted recovery candidates: the version-1 leading-edge-centred
    segmented C-grids, then the version-2 trailing-edge-centred and camber-aware
    candidates that repair thick-profile TE/wake and strongly cambered
    leading-edge passages. A final source-preserving ``cartesian2DMesh`` rung
    handles valid sharp-concave and extreme-thickness contours that cannot map
    cleanly onto a structured C-grid. Each candidate first keeps the resolved
    wall height. All candidates may retry at the evidence-backed 0.006c cap;
    the high-segmentation camber and cartesian fallbacks may additionally retry
    at 0.003c. Infrastructure errors, unavailable QA (``validate`` returns
    false), cancellation, and untyped errors stop the ladder immediately.

    Returned params name the topology and wall height that actually produced
    the accepted mesh; downstream case dictionaries, seed keys, and immutable
    evidence therefore cannot masquerade as the public/default topology.
    """
    deterministic_failures: list[dict[str, object]] = []

    def run_attempt(actual: MeshParams, actual_mesher: Mesher) -> MeshResult:
        return prepare_mesh(
            mesh_dir,
            airfoil,
            actual,
            chord,
            actual_mesher,
            runner,
            cancel_check=cancel_check,
            cache=cache,
            validate=validate,
        )

    try:
        result = run_attempt(resolved, mesher)
        write_shared_mesh_evidence(
            mesh_dir, resolved, mesher, chord, result, deterministic_failures
        )
        return result, resolved, False
    except DeterministicMeshError as exc:
        if resolved.mesher == FAST_WAKE_MESHER:
            # One explicit attempt, with the same bounded diagnostic as the
            # native recovery ladder. No alternate topology or height.
            diagnostic = capture_mesh_attempt_diagnostic(mesh_dir, 1, resolved, mesher, exc)
            raise DeterministicMeshError(format_mesh_attempt_diagnostic(diagnostic)) from exc
        if resolved.mesher != MESH_RECOVERY_PUBLIC_MESHER:
            raise
        deterministic_failures.append(
            capture_mesh_attempt_diagnostic(mesh_dir, 1, resolved, mesher, exc)
        )

    original_height = resolved.first_cell_height_chords
    last_error: Optional[DeterministicMeshError] = None
    if airfoil.has_finite_trailing_edge:
        candidates_for_geometry = (
            ("blockmesh-cgrid-finite-edge", BlockMeshCGrid(topology=FINITE_EDGE_TOPOLOGY)),
            ("cartesian2d-external-boundary-layer", get_mesher("cartesian2d-external-boundary-layer")),
        )
    else:
        candidates_for_geometry = tuple(
            (name, get_mesher(name)) for name in MESH_RECOVERY_MESHER_CANDIDATES
        )
    for candidate_name, candidate_mesher in candidates_for_geometry:
        heights: list[float | None] = [original_height]
        caps = [MESH_RECOVERY_MAX_FIRST_CELL_HEIGHT_CHORDS]
        if candidate_name in MESH_RECOVERY_FINE_WALL_MESHERS:
            caps.append(MESH_RECOVERY_FINE_FIRST_CELL_HEIGHT_CHORDS)
        for cap in caps:
            if (
                original_height is not None
                and original_height > cap + 1e-12
                and all(
                    height is None or abs(height - cap) > 1e-12
                    for height in heights
                )
            ):
                heights.append(cap)
        candidates = [
            resolved.model_copy(
                update={
                    "mesher": candidate_name,
                    "first_cell_height_chords": height,
                }
            )
            for height in heights
        ]

        for candidate in candidates:
            shutil.rmtree(mesh_dir, ignore_errors=True)
            _check_cancel(cancel_check)
            try:
                result = run_attempt(candidate, candidate_mesher)
            except DeterministicMeshError as exc:
                last_error = exc
                deterministic_failures.append(
                    capture_mesh_attempt_diagnostic(
                        mesh_dir,
                        len(deterministic_failures) + 1,
                        candidate,
                        candidate_mesher,
                        exc,
                    )
                )
                logger.warning(
                    "%s: automatic mesh recovery candidate %s at first-cell height %s "
                    "failed deterministically: %s",
                    mesh_dir,
                    candidate_name,
                    candidate.first_cell_height_chords,
                    exc,
                )
                continue

            height = candidate.first_cell_height_chords
            wall_note = (
                "unresolved wall height"
                if height is None
                else f"first wall cell {height:.6g} chord"
            )
            warning = (
                "automatic mesh repair: deterministic shared-mesh quality evidence "
                f"rejected {len(deterministic_failures)} earlier attempt(s); accepted "
                f"{candidate_name} with {wall_note}"
            )
            logger.warning("%s: %s", mesh_dir, warning)
            if quality_warnings is not None:
                quality_warnings.append(warning)
            write_shared_mesh_evidence(
                mesh_dir,
                candidate,
                candidate_mesher,
                chord,
                result,
                deterministic_failures,
            )
            return result, candidate, True

    # Every route here is backed by a typed deterministic verdict.  Keep every
    # attempt's exception and available real log tail in the final failure so
    # the last candidate cannot erase the diagnostic chain.
    detail = "\n\n".join(
        format_mesh_attempt_diagnostic(item) for item in deterministic_failures
    )
    exhausted = DeterministicMeshError(
        "automatic mesh recovery exhausted after "
        f"{len(deterministic_failures)} deterministic attempts:\n{detail}"
    )
    if last_error is not None:
        raise exhausted from last_error
    raise exhausted


def _link_mesh(case_dir: Path, mesh_dir: Path, runner: Runner) -> None:
    """Make the shared mesh available in the case: symlink when the solver can see
    host paths (LocalRunner), otherwise copy it in (DockerRunner mounts only /case)."""
    (case_dir / "constant").mkdir(parents=True, exist_ok=True)
    dst = case_dir / "constant" / "polyMesh"
    # idempotent: a valid mesh already in place is reused as-is
    if not (dst / "points").exists():
        if dst.is_symlink() or dst.exists():
            if dst.is_dir() and not dst.is_symlink():
                shutil.rmtree(dst)
            else:
                dst.unlink()
        src = (mesh_dir / "constant" / "polyMesh").resolve()
        if runner.external_paths_visible:
            dst.symlink_to(src, target_is_directory=True)
        else:
            shutil.copytree(src, dst)

    # Mesh provenance is deliberately copied, never symlinked: each point's
    # evidence bundle must remain immutable after shared job/cache cleanup.
    source_evidence = mesh_dir / SHARED_MESH_EVIDENCE_DIR
    if source_evidence.is_dir():
        if not _mesh_evidence_dir_verified(source_evidence):
            raise InfrastructureError(
                f"shared mesh evidence is corrupt or incomplete: {source_evidence}"
            )
        destination_evidence = case_dir / SHARED_MESH_EVIDENCE_DIR
        if destination_evidence.is_symlink() or destination_evidence.is_file():
            destination_evidence.unlink()
        elif destination_evidence.is_dir():
            shutil.rmtree(destination_evidence)
        shutil.copytree(source_evidence, destination_evidence)
        if not _mesh_evidence_dir_verified(destination_evidence):
            raise InfrastructureError(
                f"copied shared mesh evidence failed verification: {destination_evidence}"
            )


def _rewrite_carried_inlet_velocity(
    case_dir: Path, spec: CaseSpec, field_dir: str, runner: Runner, cancel_check: CancelCheck = None
) -> None:
    """Point a carried (previously converged) field at a new angle of attack by
    rewriting only the freestream velocity BC values in ``<field_dir>/U``.

    This is the single field-carry mechanism shared by the in-polar warm-start
    march and cross-job solution seeding; the case dictionaries written by the
    CaseBuilder stay authoritative for everything else."""
    fv = physics.freestream_vector(spec.speed, spec.aoa_deg)
    uval = f'"uniform ({fv.ux:.10g} {fv.uy:.10g} 0)"'
    entries = []
    for patch in ("inlet", "outlet"):
        _check_cancel(cancel_check)
        inspected = runner.application(
            case_dir, f"foamDictionary -entry boundaryField.{patch}.type -value {field_dir}/U"
        )
        inspected.check()
        boundary_type = inspected.stdout.strip().rstrip(";").strip()
        if boundary_type not in {"fixedValue", "zeroGradient", "inletOutlet", "freestream", "freestreamVelocity"}:
            raise InfrastructureError(f"Unsupported carried velocity boundary type on {patch}: {boundary_type!r}")
        entries.append(f"boundaryField.{patch}.value")
        if boundary_type in {"freestream", "freestreamVelocity"}:
            entries.append(f"boundaryField.{patch}.freestreamValue")
    for entry in entries:
        _check_cancel(cancel_check)
        runner.application(case_dir, f"foamDictionary -entry {entry} -set {uval} {field_dir}/U").check()


def _try_seed_initial_field(
    case_dir: Path, airfoil, chord, resolved, spec, fluid, roughness, solver_params,
    runner: Runner, cache: Optional[EngineCache], cancel_check: CancelCheck = None,
) -> bool:
    """Seed a fresh steady case's ``0/`` fields from the nearest previously
    accepted angle at the same (mesh, fluid, speed) instead of a potentialFoam
    cold start. The donor fields are staged inside the case, the inlet velocity
    is rewritten for this angle exactly like the warm-start march does, and only
    then do they replace the CaseBuilder's ``0/`` files — any earlier failure
    leaves the case pristine for the normal potentialFoam path."""
    # A single-angle FAST wake march has no predecessor. It must remain a
    # cold potentialFoam start even when an exact mesh was cached previously.
    if cache is None or resolved.mesher == FAST_WAKE_MESHER or solver_params.fast_rho_tail_version is not None:
        return False
    stage = case_dir / "_seed_stage"
    try:
        mesh_key = cache.mesh_key(airfoil, chord, resolved)
        context = getattr(runner, "flow_execution", None)
        seed_key = cache.seed_key(mesh_key, fluid, spec.speed, flow_state=context.state if is_compressible(runner) else None)
        signature = cache.solver_signature(solver_params, roughness)
        hit: Optional[SeedHit] = cache.find_seed(
            seed_key, spec.aoa_deg, signature, max_delta_deg=SEED_MAX_ANGLE_DELTA_DEG
        )
        if hit is None:
            return False
        if hit.aoa_deg < 0:
            # A negative steady point can sit on an alternate branch even when
            # it passed a local residual gate.  Only the in-polar zero-anchored
            # marcher may carry fields toward negative AoA; shared cache seeds
            # deliberately start from 0/positive attached-flow evidence.
            logger.info(
                "seed cache skip key=%s aoa=%g negative donor=%g",
                seed_key,
                spec.aoa_deg,
                hit.aoa_deg,
            )
            return False
        if stage.exists():
            shutil.rmtree(stage)
        copied = cache.materialize_seed(hit, stage)
        if "U" not in copied:
            shutil.rmtree(stage, ignore_errors=True)
            return False
        _rewrite_carried_inlet_velocity(case_dir, spec, stage.name, runner, cancel_check=cancel_check)
        zero = case_dir / "0"
        zero.mkdir(parents=True, exist_ok=True)
        for name in copied:
            os.replace(stage / name, zero / name)
        shutil.rmtree(stage, ignore_errors=True)
        logger.info(
            "seeded %s (aoa %g) from cached solution at aoa %g (fields: %s)",
            case_dir.name, spec.aoa_deg, hit.aoa_deg, ", ".join(copied),
        )
        return True
    except JobCancelled:
        raise
    except Exception as exc:  # noqa: BLE001 - seeding must never fail the solve
        logger.warning("solution seeding failed for %s: %s", case_dir, exc)
        shutil.rmtree(stage, ignore_errors=True)
        return False


def _publish_steady_seed(
    cache: Optional[EngineCache], case_dir: Path, airfoil, chord, resolved, spec, fluid,
    roughness, solver_params, solver: Optional[str] = None, runner=None,
) -> None:
    """Publish the latest-time fields of an ACCEPTED steady solve so later jobs
    at the same (mesh, fluid, speed) can seed nearby angles from them."""
    if cache is None or solver_params.fast_rho_tail_version is not None:
        return
    if solver is None:
        from .openfoam.dialects import get_openfoam_dialect

        solver = (dialect_for_runner(runner) if runner is not None else get_openfoam_dialect(cache.engine_identity)).steady_solver_command
    if spec.aoa_deg < 0:
        # Never make an unverified negative branch a cross-job initial state.
        # The primary polar marcher has its own retained 0-degree anchor for
        # negative AoA continuation; direct/single-angle work starts cold or
        # from a non-negative cache donor instead.
        return
    try:
        lt_dir = _latest_time_dir(case_dir)
        if lt_dir is None or float(lt_dir.name) <= 0:
            return
        mesh_key = cache.mesh_key(airfoil, chord, resolved)
        context = getattr(runner, "flow_execution", None)
        seed_key = cache.seed_key(mesh_key, fluid, spec.speed, flow_state=context.state if is_compressible(runner) else None)
        signature = cache.solver_signature(solver_params, roughness)
        cache.publish_seed(
            seed_key, spec.aoa_deg, signature, lt_dir,
            solver=solver, speed=spec.speed, fluid=fluid,
        )
    except Exception as exc:  # noqa: BLE001 - publishing is best-effort
        logger.warning("seed publish failed for %s: %s", case_dir, exc)


def _read_march_schemes(path: Path) -> bytes:
    if path.parent.is_symlink() or path.is_symlink() or not path.is_file():
        raise InfrastructureError("Missing or indirect fvSchemes in steady march")
    return path.read_bytes()


def _pin_march_schemes(polar_dir: Path, outcome: CaseOutcome, expected: str) -> None:
    """Bind the SIMPLE launch to the angle's eventual dictionary archive."""
    executed = _read_march_schemes(polar_dir / "system/fvSchemes")
    if executed != expected.encode():
        raise InfrastructureError("Steady march fvSchemes differs from its generated recipe")
    # A forced URANS initializer can be retired to its own failed-pass
    # archive. Only a primary steady result uses this launch as its proof.
    if outcome.method_key == "openfoam.rans":
        outcome._steady_schemes_sha256 = hashlib.sha256(executed).hexdigest()


def _solve_cold_marched(
    polar_dir, mesh_dir, airfoil, patches, resolved, spec, fluid, roughness,
    solver_params, runner, solver_timeout, outcome, n_proc=1, cancel_check: CancelCheck = None,
    cache: Optional[EngineCache] = None,
):
    """Cold-start the first AoA of a polar (build case, reuse mesh, potentialFoam,
    or a cached-solution seed from a previous job when one is close enough)."""
    require_steady_retry_custody(polar_dir)
    dialect = dialect_for_runner(runner)

    def write_case(sp):
        _check_cancel(cancel_check)
        builder = _case_builder(
            runner,
            airfoil,
            patches,
            resolved,
            spec,
            fluid,
            roughness,
            sp,
            n_proc=n_proc,
            dialect=dialect,
        )
        builder.write(polar_dir)
        _link_mesh(polar_dir, mesh_dir, runner)
        # keep only a few time dirs (warm-starts need just the latest as a seed)
        finite_d = sp.fast_finite_d_version is not None
        if finite_d:
            generated = (polar_dir / "system/controlDict").read_bytes()
        purge = runner.application(polar_dir, "foamDictionary -entry purgeWrite -set 3 system/controlDict")
        if (sp.fast_rho_tail_version == 2 or finite_d) and (not purge.ok or purge.timed_out):
            raise InfrastructureError("Compact FAST gas requires verified purgeWrite setup")
        if finite_d:
            outcome.finite_d_run = FiniteDRun.prepare(
                runner, polar_dir, mesh_dir, airfoil, resolved, outcome, sp, generated,
            )
        return builder

    def solve_once(sp):
        _check_cancel(cancel_check)
        builder = write_case(sp)
        compact_pin = None
        if sp.fast_rho_tail_version == 2:
            from .openfoam.fast_gas_selector import check_compact_start

            compact_pin = check_compact_start(polar_dir, mesh_dir, airfoil, resolved, outcome, fluid, sp, runner)
        clear_divergence_condemnation(polar_dir)
        seeded = _try_seed_initial_field(
            polar_dir, airfoil, spec.chord, resolved, spec, fluid, roughness, sp,
            runner, cache, cancel_check=cancel_check,
        )
        potential = None
        if (
            not seeded
            and not is_density_based(runner)
            and _uses_potential_compressible_startup(runner, solver_params)
        ):
            potential = _potential_initialization(polar_dir, runner, patches, dialect, solver_params)
            _checked_initialization_result(
                polar_dir, potential, stage="potentialFoam"
            )
        if solver_params.fast_rho_tail_version is not None:
            if seeded or potential is None or n_proc != 1 or outcome.rho_tail_projection is not None:
                raise InfrastructureError("FAST rho tail requires one cold potential projection")
            outcome.rho_tail_projection = prepare_rho_tail_projection(
                polar_dir, runner, outcome, potential, compact_pin=compact_pin,
            )
        _check_cancel(cancel_check)
        if not is_density_based(runner):
            _pin_march_schemes(polar_dir, outcome, builder.render_fv_schemes())
        res = solve_cold_steady(
            polar_dir, runner, sp, n_proc, solver_timeout, seeded=seeded,
            cancel_check=lambda: _check_cancel(cancel_check),
        )
        _check_cancel(cancel_check)
        try:
            check_material_domain(polar_dir, res)
        except MaterialDomainError:
            if solver_params.force_transient and dialect.steady_solver_command == "simpleFoam":
                preserve_failed_steady_pass(
                    polar_dir, res, spec=spec, settings=get_settings()
                )
            raise
        return res

    res = solve_once(solver_params)
    # A second cold start at zero would spend the iteration ceiling twice.
    # Return the original result to the normal guarded failure/archive path.
    if solver_params.fast_rho_tail_version is not None or solver_params.fast_finite_d_version is not None:
        return res
    if not res.ok and solver_params.momentum_scheme != "upwind":
        if solver_params.force_transient and dialect.steady_solver_command == "simpleFoam":
            # Keep the existing single upwind retry for proven numerical
            # failure only. A timeout or launcher failure cannot consume it.
            try:
                _checked_solver_result(polar_dir, res)
            except HardSolverError:
                pass
            except OpenFOAMError:
                return res
        preserve_failed_steady_pass(polar_dir, res, spec=spec, settings=get_settings())
        outcome.first_order_fallback = True
        res = solve_once(solver_params.model_copy(update={"momentum_scheme": "upwind"}))
    return res


def _solve_warm(
    polar_dir, spec, solver_params, runner, solver_timeout, n_proc=1, cancel_check: CancelCheck = None,
    *, outcome: CaseOutcome, build_case: Callable[[SolverParams], CaseBuilder],
):
    """Carry the accepted field into a fresh angle with its own requested schemes."""
    _check_cancel(cancel_check)
    require_steady_retry_custody(polar_dir)
    # Either the live state or an accepted checkpoint can contain a previous
    # angle's upwind retry. Only replace that known generated dictionary, while
    # the solver is stopped. The same generator also selects h/e, K and Ekp.
    requested = build_case(solver_params).render_fv_schemes()
    path = polar_dir / "system/fvSchemes"
    carried = _read_march_schemes(path)
    if carried != requested.encode():
        fallback = solver_params.model_copy(update={"momentum_scheme": "upwind"})
        if carried != build_case(fallback).render_fv_schemes().encode():
            raise InfrastructureError("Unrecognized fvSchemes in steady march")
        _check_cancel(cancel_check)
        atomic_dictionary(path, requested)
    fv = physics.freestream_vector(spec.speed, spec.aoa_deg)
    clear_divergence_condemnation(polar_dir)
    lt_dir = _latest_time_dir(polar_dir)
    lt = lt_dir.name
    lt_v = int(float(lt))
    steady = outcome.method_key == "openfoam.rans"
    control_path = polar_dir / "system/controlDict"
    if steady and (lt_v <= 0 or float(lt) != lt_v or lt_dir.is_symlink()
                   or control_path.is_symlink() or not control_path.is_file()):
        raise InfrastructureError("Invalid warm RANS restart clock")
    _rewrite_carried_inlet_velocity(polar_dir, spec, lt, runner, cancel_check=cancel_check)
    ld = f'"({fv.lift_dir[0]:.10g} {fv.lift_dir[1]:.10g} 0)"'
    dd = f'"({fv.drag_dir[0]:.10g} {fv.drag_dir[1]:.10g} 0)"'
    end = lt_v + solver_params.n_iterations
    commands = (
        f"foamDictionary -entry functions.forceCoeffs1.liftDir -set {ld} system/controlDict",
        f"foamDictionary -entry functions.forceCoeffs1.dragDir -set {dd} system/controlDict",
    )
    if not steady:
        # The outer initializer for explicitly requested URANS is unchanged.
        commands += (
            f"foamDictionary -entry endTime -set {end} system/controlDict",
            "foamDictionary -entry startFrom -set latestTime system/controlDict",
        )
    for cmd in commands:
        _check_cancel(cancel_check)
        runner.application(polar_dir, cmd).check()
    _check_cancel(cancel_check)
    if steady:
        control = control_path.read_text()
        if root_entry(control, "deltaT") != "1":
            raise InfrastructureError("Warm RANS requires a unit iteration clock")
        atomic_dictionary(control_path, restart_control(control, end, solver_params.n_iterations))
        outcome._warm_clock = (lt_v, end, is_compressible(runner))
    _pin_march_schemes(polar_dir, outcome, requested)
    res = runner.solver(
        polar_dir,
        dialect_for_runner(runner).steady_solver_command,
        n_proc,
        timeout=solver_timeout,
    )
    _check_cancel(cancel_check)
    return res


_STEADY_MARCH_STATE_DIR = ".steady-march-state"


def _primary_rans_march_plan(sorted_aoas: list[float]) -> list[tuple[int, float]]:
    """Return the execution order for a primary steady polar.

    A polar containing 0° starts on the attached-flow anchor, moves upward,
    then restores that anchor before moving down through negative angles.  The
    tuple retains the *sorted-request* index, so output/evidence names remain
    stable even though execution is intentionally not monotonic in AoA.

    Sweeps without an exact 0° retain their requested ascending order: there
    is no physical anchor from which to safely split the branches.
    """
    indexed = list(enumerate(sorted_aoas))
    zeroes = [(i, aoa) for i, aoa in indexed if aoa == 0.0]
    if not zeroes:
        return indexed
    positive = [(i, aoa) for i, aoa in indexed if aoa > 0.0]
    negative = [(i, aoa) for i, aoa in indexed if aoa < 0.0]
    return [*zeroes, *positive, *reversed(negative)]


def _clear_steady_march_working_state(polar_dir: Path) -> None:
    """Drop mutable solver state before a safe cold restart of one march.

    Per-AoA evidence lives under ``a*/`` and has already been archived before
    this is called.  Only numeric time directories, decomposed processor
    directories, and mutable post-processing output are removed.
    """
    require_steady_retry_custody(polar_dir)
    if not polar_dir.exists():
        return
    for child in polar_dir.iterdir():
        numeric = False
        try:
            float(child.name)
            numeric = True
        except ValueError:
            pass
        if numeric or (child.is_dir() and re.fullmatch(r"processor\d+", child.name)):
            shutil.rmtree(child, ignore_errors=True)
    for name in ("postProcessing", "VTK", "_seed_stage"):
        path = polar_dir / name
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=True)
        elif path.exists():
            path.unlink(missing_ok=True)
    clear_march_markers(polar_dir)


def _snapshot_steady_march_state(polar_dir: Path, name: str) -> Optional[Path]:
    """Copy the latest accepted field for safe continuation or branch reset.

    The copy is ephemeral and removed when the polar exits.  If it cannot be
    retained, the caller cold-starts rather than carrying a rejected or
    opposite-branch field into the next solve.
    """
    latest = _latest_time_dir(polar_dir)
    if latest is None or float(latest.name) <= 0:
        logger.warning("cannot checkpoint steady march state in %s: no solved field", polar_dir)
        return None
    root = polar_dir / _STEADY_MARCH_STATE_DIR
    checkpoint = root / name
    stage = root / f".{name}.{uuid.uuid4().hex}.tmp"
    try:
        root.mkdir(parents=True, exist_ok=True)
        shutil.rmtree(stage, ignore_errors=True)
        shutil.copytree(latest, stage / latest.name)
        # A cold retry may have switched the mutable dictionaries to its
        # first-order fallback.  Keep the accepted dictionaries with the
        # fields so a later warm continuation cannot inherit that rejected
        # numerical branch.  The shared mesh lives under constant/polyMesh and
        # is deliberately not copied here.
        system = polar_dir / "system"
        if system.is_dir():
            shutil.copytree(system, stage / "system")
        if checkpoint.exists():
            shutil.rmtree(checkpoint)
        os.replace(stage, checkpoint)
        return checkpoint
    except OSError as exc:
        logger.warning("failed to checkpoint steady march state in %s: %s", polar_dir, exc)
        shutil.rmtree(stage, ignore_errors=True)
        return None


def _restore_steady_march_state(polar_dir: Path, checkpoint: Path) -> bool:
    """Restore an ephemeral accepted-field checkpoint for the next branch."""
    try:
        fields = [
            child
            for child in checkpoint.iterdir()
            if child.is_dir() and _is_numeric_time_dir(child)
        ]
        checkpoint_system = checkpoint / "system"
        if not fields or not checkpoint_system.is_dir():
            return False
        _clear_steady_march_working_state(polar_dir)
        destination_system = polar_dir / "system"
        if destination_system.is_dir():
            shutil.rmtree(destination_system)
        elif destination_system.exists():
            destination_system.unlink()
        shutil.copytree(checkpoint_system, destination_system)
        for source in fields:
            shutil.copytree(source, polar_dir / source.name)
        return True
    except OSError as exc:
        logger.warning("failed to restore steady march checkpoint %s: %s", checkpoint, exc)
        return False


def _is_numeric_time_dir(path: Path) -> bool:
    try:
        float(path.name)
        return path.is_dir()
    except ValueError:
        return False


def _unattempted_march_aoas(sorted_aoas: list[float], attempts: list[StoredCaseOutcome]) -> list[float]:
    """Original requested values that were not attempted, preserving duplicates."""
    remaining = list(sorted_aoas)
    for item in attempts:
        try:
            remaining.remove(item.outcome.spec.aoa_deg)
        except ValueError:
            # Defensive only: attempts are constructed from this exact plan.
            logger.warning("march attempt AoA %g was not in requested scope", item.outcome.spec.aoa_deg)
    return remaining


RANS_CORE_ABORT_AOA_MIN = 0.0
RANS_CORE_ABORT_AOA_MAX = 5.0


def rans_outcome_rejected_for_polar(outcome: CaseOutcome) -> bool:
    """True when a steady RANS point is evidence, but not a valid polar point."""
    if outcome.error:
        return True
    if outcome.unsteady:
        return True
    if not outcome.converged:
        return True
    if outcome.cl is None or outcome.cd is None:
        return True
    if not math.isfinite(outcome.cl) or not math.isfinite(outcome.cd):
        return True
    return outcome.cd <= 0


def _steady_seed_accepted(outcome: CaseOutcome) -> bool:
    return (
        not rans_outcome_rejected_for_polar(outcome)
        and outcome.method_key == "openfoam.rans"
        and outcome.fidelity == "rans"
        and outcome.rans_hold_certificate is not None
        and outcome.rans_hold_certificate.certified
    )


def steady_outcome_shippable(outcome: CaseOutcome) -> bool:
    """True when a REJECTED steady RANS outcome still carries real force data
    and therefore ships as an honest point (converged=false, final-window
    coefficients, steady_history, quality note) instead of vanishing into the
    attempts-only bucket. Case/point failure stays reserved for true crashes:
    an error set, or no finite coefficient data at all.

    2026-07-07 ladder-gate incident (job a2379532): a non-converged,
    non-oscillating steady at alpha=15 was dropped from final_points, the job
    shipped points=[] and failed with "All cases failed", and the node side
    (ingestFailedEngineJob short-circuits at points==0) could never submit the
    gated URANS escalation for single-point campaigns."""
    if outcome.error:
        return False
    if outcome.cl is None or outcome.cd is None:
        return False
    return math.isfinite(outcome.cl) and math.isfinite(outcome.cd)


def should_abort_rans_sweep_for_urans(aoa_deg: float, outcome: CaseOutcome) -> bool:
    return (
        RANS_CORE_ABORT_AOA_MIN <= aoa_deg <= RANS_CORE_ABORT_AOA_MAX
        and outcome.failure_disposition == FailureDisposition.hard_solver
        and rans_outcome_rejected_for_polar(outcome)
    )


def _run_full_urans_replacement(
    polar_dir: Path,
    mesh_dir: Path,
    airfoil,
    chord,
    speed,
    fluid,
    roughness,
    resolved,
    solver_params,
    mesher,
    runner,
    aoas,
    n_cells=0,
    n_proc=1,
    render_images=True,
    solver_timeout=7200,
    progress=None,
    phase_progress=None,
    outcome_progress=None,
    progress_budget: Optional[int] = None,
    cancel_check: CancelCheck = None,
    media_budget_s: Optional[float] = None,
    mesh_quality_warnings: Optional[list[str]] = None,
) -> list[StoredCaseOutcome]:
    urans_solver = apply_urans_fidelity(solver_params.model_copy(
        update={
            "transient_fallback": True,
            "force_transient": True,
            "transient_auto_refine": True,
            "urans_fidelity": UransFidelity.precalc,
        }
    ))
    points: list[StoredCaseOutcome] = []
    for j, aoa in enumerate(sorted(aoas)):
        _check_cancel(cancel_check)
        spec = _spec_with_airfoil_geometry(
            CaseSpec(chord=chord, speed=speed, aoa_deg=aoa),
            airfoil,
        )
        case_slug = f"{polar_dir.name}/urans_a{j}"
        case_dir = polar_dir / f"urans_a{j}"
        if phase_progress:
            phase_progress(
                JobPhase.solving_urans,
                aoa,
                case_slug,
                dialect_for_runner(runner).transient_solver_command,
            )
        extra_run_case_kwargs = {}
        if mesh_quality_warnings:
            extra_run_case_kwargs["mesh_quality_warnings"] = mesh_quality_warnings
        outcome = run_case(
            case_dir,
            airfoil,
            spec,
            fluid,
            roughness,
            resolved,
            urans_solver,
            mesher,
            runner,
            n_proc=n_proc,
            render_images=render_images,
            solver_timeout=solver_timeout,
            mesh_dir=mesh_dir,
            cancel_check=cancel_check,
            phase_progress=phase_progress,
            case_slug=case_slug,
            media_budget_s=media_budget_s,
            **extra_run_case_kwargs,
        )
        _check_cancel(cancel_check)
        outcome.n_cells = outcome.n_cells or n_cells
        stored = StoredCaseOutcome(slug=case_slug, outcome=outcome)
        points.append(stored)
        if outcome_progress:
            outcome_progress(stored, True)
        if progress and (progress_budget is None or j < progress_budget):
            progress()
    return points


def solve_polar_marched(
    polar_dir: Path, mesh_dir: Path, airfoil, chord, speed, fluid, roughness, resolved,
    solver_params, mesher, runner, aoas, n_cells=0, n_proc=1, render_images=True,
    solver_timeout=7200, rans_solver_timeout: Optional[int] = None,
    rans_max_iterations: Optional[int] = None, progress=None,
    phase_progress=None, outcome_progress=None,
    precalc_promotion_progress=None, cancel_check: CancelCheck = None,
    cache: Optional[EngineCache] = None, media_budget_s: Optional[float] = None,
    mesh_quality_warnings: Optional[list[str]] = None,
    cpu_tokens_held: int | None = None,
    gas_request: PolarRequest | None = None,
) -> PolarMarchResult:
    """Run one polar (fixed chord+speed) over the AoA sweep, reusing ``mesh_dir``
    and warm-starting each AoA from an accepted field (marching).

    Primary steady RANS sweeps that include 0° are deliberately zero-anchored:
    they solve 0° upward, then restore the accepted 0° field before proceeding
    outward through negative AoA.  That prevents a cold low-negative solution
    branch from becoming the initial state for the entire attached range.
    Default forced preliminary incompressible multi-angle work instead starts
    each transient independently on the shared mesh with its existing inner
    potential/SIMPLE initialization; no unused outer steady march is run.
    Returns final accepted points plus any rejected RANS attempts."""
    polar_dir.mkdir(parents=True, exist_ok=True)
    patches = mesher.patches(resolved)
    sorted_aoas = sorted(aoas)
    selector = getattr(solver_params, "fast_gas_selector_version", None) is not None
    finite_d = getattr(solver_params, "fast_finite_d_version", None) is not None
    if finite_d or isinstance(runner, FiniteDRunner):
        if (not finite_d or not isinstance(runner, FiniteDRunner) or selector or gas_request is not None
                or runner.request.solver != solver_params or runner.request.fluid != fluid
                or runner.request.roughness != roughness or runner.request.chord_lengths != [chord]
                or sorted_aoas != [0.] or speed != 166 or resolved.mesher != FAST_RHO_COMPACT_MESHER
                or cache is not None or n_proc != 1 or cpu_tokens_held != 1
                or polar_dir.is_symlink() or any(polar_dir.iterdir())):
            raise InfrastructureError("FAST finite D requires one fresh registered cold case")
    if selector or gas_request is not None:
        if (not selector or gas_request is None or gas_request.solver != solver_params
                or gas_request.fluid != fluid or gas_request.roughness != roughness
                or gas_request.aoa.angles != sorted_aoas or len(sorted_aoas) != 1
                or cache is not None or n_proc != 1 or cpu_tokens_held != 1
                or polar_dir.is_symlink() or any(polar_dir.iterdir())):
            raise InfrastructureError("FAST gas selection requires one fresh registered cold case")
    # This preliminary-only path never hands an outer steady field to the
    # transient. Each angle already runs its own potential/SIMPLE initializer
    # on the shared mesh, so an unused outer SIMPLE failure must not gate it.
    fresh_precalc_march = (
        solver_params.force_transient
        and solver_params.urans_fidelity == UransFidelity.precalc
        and solver_params.urans_initialization_iterations is None
        and solver_params.n_iterations == 3000
        and solver_params.rans_failure_policy == RansFailurePolicy.continue_rans
        and len(set(sorted_aoas)) > 1
        and not is_compressible(runner)
        and not is_density_based(runner)
        and solver_params.flow_solver_family in (None, "pimpleFoam")
        and dialect_for_runner(runner).steady_solver_command == "simpleFoam"
        and dialect_for_runner(runner).transient_solver_command == "pimpleFoam"
    )
    forced_simple_march = (
        solver_params.force_transient
        and dialect_for_runner(runner).steady_solver_command == "simpleFoam"
    )
    if (fresh_precalc_march or forced_simple_march) and (
        polar_dir.is_symlink() or any(polar_dir.iterdir())
    ):
        raise InfrastructureError(
            "forced URANS march requires a fresh polar directory; "
            "refusing to reuse or overwrite existing solver state or evidence"
        )
    final_points: list[StoredCaseOutcome] = []
    attempts: list[StoredCaseOutcome] = []
    rans_solver = solver_params
    if not solver_params.force_transient:
        rans_solver = solver_params.model_copy(
            update={"transient_fallback": False, "force_transient": False}
        )
        # PRIMARY steady RANS honors the profile's n_iterations budget; the
        # worker-side rans_max_iterations cap is scoped to URANS-init steady
        # stages only (see _steady_rans_params — 2026-07-07 gate incident:
        # profile n_iterations=3000 ran with controlDict endTime 600).
    # Scope the worker/explicit initializer limit to the outer incompressible
    # URANS warm-up, including later warm angles. Transient finalization keeps
    # rans_solver unchanged, along with its deployed inner initialization.
    steady_solver_params = (
        _steady_rans_params(rans_solver, rans_max_iterations)
        if solver_params.force_transient and not is_compressible(runner) and not is_density_based(runner)
        else rans_solver
    )
    steady_timeout = solver_timeout if solver_params.force_transient else min(solver_timeout, rans_solver_timeout or solver_timeout)
    primary_steady_rans = not solver_params.force_transient
    execution_plan = (
        _primary_rans_march_plan(sorted_aoas)
        if primary_steady_rans
        else list(enumerate(sorted_aoas))
    )
    zero_anchored = primary_steady_rans and any(aoa == 0.0 for aoa in sorted_aoas)
    zero_checkpoint: Optional[Path] = None
    last_accepted_checkpoint: Optional[Path] = None
    live_steady_state_accepted = False
    previous_execution_aoa: Optional[float] = None

    try:
        for execution_index, (case_index, aoa) in enumerate(execution_plan):
            _check_cancel(cancel_check)
            spec = _spec_with_airfoil_geometry(
                CaseSpec(chord=chord, speed=speed, aoa_deg=aoa),
                airfoil,
            )
            begin_case_budget(runner, spec)
            if phase_progress:
                phase_progress(
                    JobPhase.solving_urans if solver_params.force_transient else JobPhase.solving_rans,
                    aoa,
                    f"{polar_dir.name}/a{case_index}",
                    (
                        dialect_for_runner(runner).transient_solver_command
                        if solver_params.force_transient
                        else dialect_for_runner(runner).steady_solver_command
                    ),
                )
            outcome = CaseOutcome(
                spec=spec,
                reynolds=physics.reynolds(speed, chord, fluid.nu),
                n_cells=n_cells,
                engine=(
                    runner.settings.engine_runtime_identity()
                    if getattr(runner, "settings", None) is not None
                    else None
                ),
                method_key=(
                    "openfoam.urans" if solver_params.force_transient else "openfoam.rans"
                ),
            )
            if mesh_quality_warnings:
                outcome.quality_warnings.extend(mesh_quality_warnings)

            # A rejected steady solve leaves its mutable latestTime unsuitable
            # for the next angle.  Restore only a private copy of the most
            # recent accepted fields (or cold-start if that copy is unavailable)
            # instead of ever calling _solve_warm on rejected state.
            use_cold_start = execution_index == 0 or (
                forced_simple_march and _latest_time_dir(polar_dir) is None
            )
            if primary_steady_rans and not selector:
                entering_negative_branch = (
                    zero_anchored
                    and aoa < 0.0
                    and (previous_execution_aoa is None or previous_execution_aoa >= 0.0)
                )
                if entering_negative_branch:
                    restored = (
                        zero_checkpoint is not None
                        and _restore_steady_march_state(polar_dir, zero_checkpoint)
                    )
                    if restored:
                        live_steady_state_accepted = True
                        last_accepted_checkpoint = zero_checkpoint
                    else:
                        _clear_steady_march_working_state(polar_dir)
                        live_steady_state_accepted = False
                elif not live_steady_state_accepted:
                    restored = (
                        last_accepted_checkpoint is not None
                        and _restore_steady_march_state(polar_dir, last_accepted_checkpoint)
                    )
                    if restored:
                        live_steady_state_accepted = True
                    else:
                        _clear_steady_march_working_state(polar_dir)
                use_cold_start = not live_steady_state_accepted

            freestream_fallback = False
            finalizing = False
            try:
                if forced_simple_march and any(
                    path.exists() or path.is_symlink()
                    for path in (
                        polar_dir / f"transient_a{case_index}",
                        polar_dir / f"a{case_index}",
                    )
                ):
                    raise InfrastructureError(
                        "forced URANS march refused an existing angle evidence generation"
                    )
                if _is_forced_physical_compressible_transient(runner, solver_params):
                    _case_builder(
                        runner, airfoil, patches, resolved, spec, fluid, roughness, rans_solver,
                        n_proc=n_proc, dialect=dialect_for_runner(runner),
                    ).write(polar_dir)
                    _link_mesh(polar_dir, mesh_dir, runner)
                elif not fresh_precalc_march:
                    if selector:
                        mesh_dir, resolved = prepare_gas_startup(
                            polar_dir, mesh_dir, resolved, airfoil, gas_request, runner, outcome, cancel_check,
                        )
                        _check_cancel(cancel_check)
                        res = solve_cold_steady(
                            polar_dir, runner, steady_solver_params, n_proc, steady_timeout, seeded=False,
                            cancel_check=lambda: _check_cancel(cancel_check),
                        )
                        (polar_dir / "log.a0").write_text(res.stdout)
                        _check_cancel(cancel_check)
                    elif use_cold_start or is_density_based(runner):
                        if is_density_based(runner):
                            _clear_steady_march_working_state(polar_dir)
                        res = _solve_cold_marched(
                            polar_dir, mesh_dir, airfoil, patches, resolved, spec, fluid, roughness,
                            steady_solver_params, runner, steady_timeout, outcome, n_proc=n_proc,
                            cancel_check=cancel_check, cache=cache,
                        )
                    else:
                        res = _solve_warm(
                            polar_dir, spec, steady_solver_params, runner, steady_timeout, n_proc=n_proc,
                            cancel_check=cancel_check, outcome=outcome,
                            build_case=lambda params: _case_builder(
                                runner, airfoil, patches, resolved, spec, fluid, roughness, params,
                                n_proc=n_proc, dialect=dialect_for_runner(runner),
                            ),
                        )
                    if ((selector or rans_solver.fast_rho_tail_version in (1, 2))
                            and isinstance(runner, BudgetedRunner) and isinstance(runner.inner, LocalRunner)
                            and (event := runner.inner.take_pressure_stop(polar_dir, res)) is not None):
                        # The observed step may be incomplete. Preserve all bytes
                        # and billed time, without reducing forces or starting a hold.
                        if not selector:
                            (polar_dir / "log.a0").write_bytes(res.stdout.encode())
                        _check_cancel(cancel_check)
                        check_material_domain(polar_dir, res)
                        finalizing = True
                        _archive_case_evidence(polar_dir, polar_dir, outcome, image_subdir="a0",
                                               cpu_tokens_held=cpu_tokens_held)
                        if selector and not _gas_selector_scope_valid(rans_solver, resolved, outcome, runner, spec):
                            raise InfrastructureError("Invalid FAST gas selector startup scope or budget")
                        reject_startup_pressure(polar_dir, outcome, res, event, selector=selector)
                    if not solver_params.force_transient and not is_density_based(runner):
                        res = complete_rans_hold(polar_dir, res, runner, rans_solver, spec, n_proc,
                                                 steady_timeout, lambda: _check_cancel(cancel_check))
                        if selector:
                            (polar_dir / "log.a0").write_text(res.stdout)
                    try:
                        log = _checked_solver_result(polar_dir, res).stdout
                    except OpenFOAMError as error:
                        if not forced_simple_march:
                            raise
                        # This SIMPLE pass was only a seed for explicitly
                        # requested URANS. Retain all failed serial/collated
                        # fields, histories and dictionaries with the existing
                        # authenticated custody path, then use the existing
                        # clean potential seed without repeating SIMPLE here.
                        (polar_dir / f"log.a{case_index}").write_text(res.stdout)
                        preserve_failed_steady_pass(
                            polar_dir, res, spec=spec, settings=get_settings()
                        )
                        if not isinstance(error, HardSolverError):
                            raise
                        freestream_fallback = True
                        outcome.quality_warnings.append(
                            "steady numerical initialization failed; transient fallback "
                            f"restarted from the potential-flow seed: {error}"
                        )
                    else:
                        (polar_dir / f"log.a{case_index}").write_text(log)
                        conv = parse_local_steady_convergence(log, rans_solver.convergence_tolerance) if is_density_based(runner) else parse_convergence(log)
                        outcome.converged = conv.converged
                        outcome.iterations = conv.iterations if is_density_based(runner) else log.count("\nTime = ") or conv.iterations
                        outcome.final_residual = conv.final_residual
                        if forced_simple_march and outcome.first_order_fallback:
                            # The upwind retry may finish, but the original
                            # SIMPLE recipe already failed on this seed. Do
                            # not run that recipe again in the transient case.
                            freestream_fallback = True
                            outcome.quality_warnings.append(
                                "steady initialization completed its conservative numerical retry; "
                                "transient starts from the potential-flow seed without repeating "
                                "the failed SIMPLE initialization"
                            )
                _check_cancel(cancel_check)
                if fresh_precalc_march and (
                    _numeric_time_names(polar_dir)
                    or (polar_dir / "postProcessing").exists()
                    or (polar_dir / "postProcessing").is_symlink()
                    or (polar_dir / f"a{case_index}").exists()
                    or (polar_dir / f"a{case_index}").is_symlink()
                    or any(
                        re.fullmatch(r"processors?\d+(?:_\d+-\d+)?", path.name)
                        for path in polar_dir.iterdir()
                    )
                ):
                    raise InfrastructureError(
                        "preliminary URANS march refused contaminated outer state "
                        "or an existing angle evidence generation"
                    )
                finalizing = True
                _finalize_outcome(
                    polar_dir, outcome, airfoil, resolved, spec, fluid, roughness, rans_solver,
                    runner, n_proc, render_images, solver_timeout,
                    transient_subdir=f"transient_a{case_index}", image_subdir=f"a{case_index}", shared_mesh_dir=mesh_dir,
                    cancel_check=cancel_check,
                    phase_progress=phase_progress,
                    case_slug=f"{polar_dir.name}/a{case_index}",
                    media_budget_s=media_budget_s,
                    cpu_tokens_held=cpu_tokens_held,
                    **({"fresh_precalc_march": True} if fresh_precalc_march else {}),
                    **({"freestream_fallback": True} if freestream_fallback else {}),
                    **({"fast_wake_stdout": log} if resolved.mesher == FAST_WAKE_MESHER else {}),
                    **({"fast_rho_tail_stdout": log}
                       if finite_d or selector or getattr(rans_solver, "fast_rho_tail_version", None) is not None else {}),
                )
            except JobCancelled:
                raise
            except (OpenFOAMError, Exception) as exc:  # noqa: BLE001
                _record_outcome_failure(outcome, exc)
                if (outcome._warm_clock is not None or finite_d or selector or resolved.mesher == FAST_WAKE_MESHER
                        or getattr(rans_solver, "fast_rho_tail_version", None) is not None):
                    outcome.converged = False
                    outcome.rans_hold_certificate = None
                    outcome.fast_wake_hold_guard = None
                    outcome.fast_rho_tail_hold_guard = None
                    outcome.fast_gas_selector_hold_guard = None
                    outcome.fast_finite_d_hold_guard = None
                if not finalizing and ((finite_d and outcome.finite_d_run is not None) or
                        (selector and outcome.gas_selection is not None) or
                        (rans_solver.fast_rho_tail_version is not None
                         and (polar_dir / "pressure-initialization.json").is_file())):
                    # Preserve a refused startup or failed primary without
                    # manufacturing coefficients or retrying failed archival.
                    _check_cancel(cancel_check)
                    _archive_case_evidence(polar_dir, polar_dir, outcome, image_subdir="a0",
                                           cpu_tokens_held=cpu_tokens_held)
            _record_unexceptional_rans_rejection(outcome)
            outcome.solver_active_seconds = case_solver_seconds(runner, spec)
            outcome.solver_budget = case_solver_budget(runner, spec)
            stored = StoredCaseOutcome(slug=polar_dir.name, outcome=outcome)
            attempts.append(stored)
            # The policy separates the numerical decision from execution ownership:
            # Node-managed production sweeps stop immediately and emit a typed
            # external-PRECALC signal; direct multi-angle API sweeps may replace
            # in-job, but only at preliminary fidelity. Explicit targeted work uses
            # `continue` and never widens. Infrastructure/mesh errors cannot reach
            # this block because the predicate requires hard_solver provenance.
            qualifying_core_failure = (
                primary_steady_rans
                and should_abort_rans_sweep_for_urans(aoa, outcome)
            )
            if (
                qualifying_core_failure
                and solver_params.rans_failure_policy == RansFailurePolicy.abort_for_precalc
            ):
                reason = (
                    f"RANS rejected at {aoa:g} deg inside the {RANS_CORE_ABORT_AOA_MIN:g}-"
                    f"{RANS_CORE_ABORT_AOA_MAX:g} deg attached-range check; remaining RANS stopped "
                    "for external preliminary URANS."
                )
                promotion = RansPrecalcPromotion(
                    trigger_aoa_deg=aoa,
                    attempted_aoas=[
                        item.outcome.spec.aoa_deg for item in attempts
                    ],
                    intentionally_omitted_aoas=_unattempted_march_aoas(
                        sorted_aoas, attempts
                    ),
                )
                # This is one atomic publication boundary for Node-owned
                # escalation.  The hard-RANS attempt and the typed whole-polar
                # promotion must reach the durable running result together,
                # before completed_cases advances.  Otherwise a reconciler can
                # observe the new counter, ingest only the rejected RANS row,
                # and never look again when there is no sibling/terminal event.
                if precalc_promotion_progress:
                    precalc_promotion_progress(stored, promotion)
                elif outcome_progress:
                    # Direct pipeline callers have no durable job snapshot;
                    # preserve their established attempt callback contract.
                    outcome_progress(stored, False)
                if progress:
                    progress()
                _check_cancel(cancel_check)
                return PolarMarchResult(
                    points=sorted(final_points, key=lambda item: item.outcome.spec.aoa_deg),
                    attempts=attempts,
                    promoted_to_urans=False,
                    abort_reason=reason,
                    precalc_promotion=promotion,
                )
            if outcome_progress:
                outcome_progress(stored, False)
            if progress:
                progress()
            _check_cancel(cancel_check)
            previous_execution_aoa = aoa
            if (
                qualifying_core_failure
                and solver_params.rans_failure_policy == RansFailurePolicy.replace_precalc
                and solver_params.transient_fallback
                and len(sorted_aoas) > 1
            ):
                reason = (
                    f"RANS rejected at {aoa:g} deg inside the {RANS_CORE_ABORT_AOA_MIN:g}-"
                    f"{RANS_CORE_ABORT_AOA_MAX:g} deg attached-range check; switching the whole polar to URANS."
                )
                remaining_progress = max(0, len(sorted_aoas) - len(attempts))
                # The transient replacement does not need the private RANS
                # branch checkpoint, and it must not archive it as evidence.
                shutil.rmtree(polar_dir / _STEADY_MARCH_STATE_DIR, ignore_errors=True)
                urans_points = _run_full_urans_replacement(
                    polar_dir,
                    mesh_dir,
                    airfoil,
                    chord,
                    speed,
                    fluid,
                    roughness,
                    resolved,
                    solver_params,
                    mesher,
                    runner,
                    sorted_aoas,
                    n_cells=n_cells,
                    n_proc=n_proc,
                    render_images=render_images,
                    solver_timeout=solver_timeout,
                    progress=progress,
                    phase_progress=phase_progress,
                    outcome_progress=outcome_progress,
                    progress_budget=remaining_progress,
                    cancel_check=cancel_check,
                    media_budget_s=media_budget_s,
                    mesh_quality_warnings=mesh_quality_warnings,
                )
                return PolarMarchResult(
                    points=urans_points,
                    attempts=attempts,
                    promoted_to_urans=True,
                    abort_reason=reason,
                )
            if primary_steady_rans and rans_outcome_rejected_for_polar(outcome):
                live_steady_state_accepted = False
                if not steady_outcome_shippable(outcome):
                    # True crash (error set / no force data at all): evidence-only
                    # attempt; the point is honestly ABSENT from the polar.
                    continue
                # HONEST NON-CONVERGED (or otherwise rejected-with-data) POINT:
                # ship it with converged=false so the node-side ladder classifier
                # can reject + escalate. It never publishes a warm-start seed.
                final_points.append(stored)
                if outcome_progress:
                    outcome_progress(stored, True)
                continue
            if primary_steady_rans and not _steady_seed_accepted(outcome):
                live_steady_state_accepted = False
            elif primary_steady_rans and not selector:
                live_steady_state_accepted = True
                if zero_anchored and aoa == 0.0:
                    zero_checkpoint = _snapshot_steady_march_state(polar_dir, "zero")
                    last_accepted_checkpoint = zero_checkpoint
                else:
                    last_accepted_checkpoint = _snapshot_steady_march_state(polar_dir, "last")
                if aoa >= 0.0:
                    # Accepted non-negative steady points may seed later jobs;
                    # negative points stay in-polar until their branch is
                    # validated by the normal evidence classifier.
                    _publish_steady_seed(
                        cache, polar_dir, airfoil, chord, resolved, spec, fluid, roughness, rans_solver,
                        runner=runner,
                    )
            final_points.append(stored)
            if outcome_progress:
                outcome_progress(stored, True)
        return PolarMarchResult(
            points=sorted(final_points, key=lambda item: item.outcome.spec.aoa_deg),
            attempts=attempts,
        )
    finally:
        shutil.rmtree(polar_dir / _STEADY_MARCH_STATE_DIR, ignore_errors=True)
