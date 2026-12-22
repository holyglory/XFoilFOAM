"""Execute a polar job with speed-resolved meshes and CPU-budgeted AoA scheduling."""
from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from . import physics
from .airfoil import load_airfoil
from .cache import EngineCache
from .cancellation import JobCancelled
from .capabilities import FAST_RHO_COMPACT_MESHER, LOCAL_TIME_STEP_VERSION, MESH_RECOVERY_VERSION, SOLVER_BUDGET_VERSION, URANS_INITIALIZATION_VERSION, URANS_RECOVERY_VERSION
from .config import Settings, get_settings
from .evidence_runtime import staged_continuation_input
from .evidence_store import EvidenceIntegrityError
from .fast_finite_d_admission import finite_d_available, validate_finite_d_request
from .fast_rho_tail_admission import validate_fast_rho_tail_request
from .fast_gas_selector_admission import validate_fast_gas_selector_request
from .fast_wake_admission import validate_fast_wake_request
from .meshing.base import Mesher, get_mesher
from .meshing.fast_wake import verify_wake_boundary
from .models import (
    CaseSpec,
    ContinuationFailureKind,
    FailureDisposition,
    ForceHistory,
    JobPhase,
    JobResult,
    JobState,
    JobStatus,
    MeshParams,
    Polar,
    PolarPoint,
    PolarRequest,
)
from .openfoam.runner import EngineIdentityMismatch, InfrastructureError, LocalRunner, OpenFOAMError, get_runner
from .openfoam.dialects import OPENCFD_2606_IDENTITY, get_openfoam_dialect
from .pipeline import (
    CaseOutcome,
    ContinuationPermanentError,
    ContinuationTransientError,
    PolarMarchResult,
    StoredCaseOutcome,
    TransientResume,
    effective_mesh_params_for_airfoil,
    prepare_mesh,
    prepare_mesh_with_recovery,
    resolve_mesh_params,
    run_case,
    solve_polar_marched,
    stage_continuation_case,
    validate_shared_mesh,
)
from .resources import CpuTokenPool, execution_unit_count, resolve_resources
from .storage import JobStore
from .openfoam.budget import BudgetedRunner, begin_case_budget, register_case_budget

logger = logging.getLogger(__name__)

ProgressCb = Optional[Callable[[JobStatus], None]]


@dataclass(frozen=True)
class PreparedMesh:
    """One physically resolved mesh shared only by compatible AoA cells.

    A request can list multiple speeds for the same chord.  The wall spacing is
    resolved from the actual speed, so the ownership key is the speed-specific
    resolved recipe rather than the chord alone.  Equal recipes intentionally
    share this object; all AoAs for a physical cell reuse it.
    """

    mesh_dir: Path
    resolved: MeshParams
    n_cells: int
    mesher: Mesher
    requested_recipe_key: str


def _slug(text: str) -> str:
    return text.replace(".", "p").replace("-", "m")


def _chord_slug(chord: float) -> str:
    return _slug(f"c{chord:g}")


def _mesh_cpu_tokens_for_mesher(settings: Settings, mesher: Mesher) -> int:
    if mesher.name.startswith("blockmesh-cgrid"):
        return 1
    return settings.resolved_mesh_cpu_budget()


def polar_slug(chord: float, speed: float) -> str:
    return _slug(f"c{chord:g}_u{speed:g}")


def _outcome_to_point(job_id: str, slug: str, outcome: CaseOutcome) -> PolarPoint:
    def url(rel: str) -> str:
        return f"/jobs/{job_id}/files/cases/{slug}/{rel}"

    fh = outcome.force_history
    history = (
        ForceHistory(
            t=fh.t, cl=fh.cl, cd=fh.cd, cm=fh.cm,
            shedding_freq_hz=fh.shedding_freq_hz, samples=fh.samples,
            period_s=fh.period_s, retained_cycles=fh.retained_cycles,
            window_start=fh.window_start, window_end=fh.window_end,
            **({"source_start_time": fh.source_start_time} if fh.source_start_time is not None else {}),
        )
        if fh is not None
        else None
    )
    return PolarPoint(
        case_slug=slug,
        solver_active_seconds=outcome.solver_active_seconds,
        solver_budget=outcome.solver_budget,
        continuation_transient_subdir=outcome.continuation_transient_subdir,
        aoa_deg=outcome.spec.aoa_deg,
        cl=outcome.cl, cd=outcome.cd, cm=outcome.cm, cl_cd=outcome.cl_cd,
        cl_std=outcome.cl_std, cd_std=outcome.cd_std, cm_std=outcome.cm_std,
        unsteady=outcome.unsteady,
        converged=outcome.converged,
        final_residual=outcome.final_residual,
        iterations=outcome.iterations,
        y_plus_avg=outcome.y_plus_avg, y_plus_max=outcome.y_plus_max,
        n_cells=outcome.n_cells or None,
        first_order_fallback=outcome.first_order_fallback,
        images={field: url(rel) for field, rel in outcome.images.items()},
        strouhal=outcome.strouhal,
        video={field: url(rel) for field, rel in outcome.video.items()},
        mean_images={field: url(rel) for field, rel in outcome.mean_images.items()},
        force_history=history,
        frame_track=outcome.frame_track,
        urans_cycle_certificate=outcome.urans_cycle_certificate,
        aperiodic_mean_certificate=outcome.aperiodic_mean_certificate,
        no_shedding_certificate=outcome.no_shedding_certificate,
        rans_hold_certificate=outcome.rans_hold_certificate,
        fast_wake_hold_guard=outcome.fast_wake_hold_guard,
        fast_rho_tail_hold_guard=outcome.fast_rho_tail_hold_guard,
        fast_gas_selector_hold_guard=outcome.fast_gas_selector_hold_guard,
        fast_finite_d_hold_guard=outcome.fast_finite_d_hold_guard,
        fidelity=outcome.fidelity,
        steady_history=outcome.steady_history,
        quality_warnings=outcome.quality_warnings,
        evidence_artifacts=[
            artifact.model_copy(update={"url": url(artifact.path)})
            for artifact in outcome.evidence_artifacts
        ],
        engine=outcome.engine,
        method_key=outcome.method_key,
        failure_disposition=outcome.failure_disposition,
        error=outcome.error,
    )


def execute_job(
    job_id: str,
    request: PolarRequest,
    store: Optional[JobStore] = None,
    settings: Optional[Settings] = None,
    progress: ProgressCb = None,
    budget_started: Optional[Callable] = None,
) -> JobResult:
    settings = settings or get_settings()
    store = store or JobStore(settings)
    runtime_engine = settings.engine_runtime_identity()
    expected_engine = request.expected_engine or OPENCFD_2606_IDENTITY
    if expected_engine != runtime_engine.logical_identity():
        raise EngineIdentityMismatch(
            "engine_identity_mismatch: worker engine identity mismatch: requested "
            f"{expected_engine.compatibility_key} adapter-{expected_engine.adapter_contract_version}, "
            "worker is "
            f"{runtime_engine.compatibility_key} adapter-{runtime_engine.adapter_contract_version}"
        )
    dialect = get_openfoam_dialect(expected_engine)
    if (
        request.expected_execution_pool is not None
        and request.expected_execution_pool != dialect.queue_name
    ):
        raise EngineIdentityMismatch(
            "execution_pool_mismatch: worker adapter routing mismatch: requested "
            f"{request.expected_execution_pool}, engine requires {dialect.queue_name}"
        )
    if settings.celery_queue != dialect.queue_name:
        raise EngineIdentityMismatch(
            "execution_pool_mismatch: worker is consuming "
            f"{settings.celery_queue}, engine requires {dialect.queue_name}"
        )
    if (
        request.expected_mesh_recovery_version is not None
        and request.expected_mesh_recovery_version != MESH_RECOVERY_VERSION
    ):
        raise RuntimeError(
            "worker mesh-recovery capability mismatch: "
            f"requested v{request.expected_mesh_recovery_version}, "
            f"worker is v{MESH_RECOVERY_VERSION}"
        )
    if (
        request.continue_from is not None
        and request.expected_urans_recovery_version is None
    ):
        raise RuntimeError(
            "worker requires expected_urans_recovery_version for continuation "
            "before staging or CFD"
        )
    if (
        request.expected_urans_recovery_version is not None
        and request.expected_urans_recovery_version != URANS_RECOVERY_VERSION
    ):
        raise RuntimeError(
            "worker URANS-recovery capability mismatch: "
            f"requested v{request.expected_urans_recovery_version}, "
            f"worker is v{URANS_RECOVERY_VERSION}"
        )
    if (
        request.solver.urans_initialization_iterations is not None
        and request.expected_urans_initialization_version != URANS_INITIALIZATION_VERSION
    ) or (
        request.expected_urans_initialization_version is not None
        and request.expected_urans_initialization_version != URANS_INITIALIZATION_VERSION
    ):
        raise RuntimeError("worker URANS-initialization capability mismatch before staging or CFD")
    if (
        request.resources.case_solver_allocations is not None
        and request.expected_solver_budget_version != SOLVER_BUDGET_VERSION
    ) or (
        request.expected_solver_budget_version is not None
        and request.expected_solver_budget_version != SOLVER_BUDGET_VERSION
    ):
        raise RuntimeError("worker solver-budget capability mismatch before staging or CFD")
    if (
        request.solver.local_time_step_smoothing is not None
        and request.expected_local_time_step_version != LOCAL_TIME_STEP_VERSION
    ) or (
        request.expected_local_time_step_version is not None
        and request.expected_local_time_step_version != LOCAL_TIME_STEP_VERSION
    ):
        raise RuntimeError("worker local-time-step capability mismatch before staging or CFD")
    airfoil = load_airfoil(
        request.airfoil.name, request.airfoil.coordinates, request.airfoil.points,
        request.airfoil.format,
    )
    fast_wake = validate_fast_wake_request(request, airfoil)
    rho_tail = validate_fast_rho_tail_request(request, airfoil)
    finite_d = validate_finite_d_request(request, airfoil)
    if finite_d and (not finite_d_available(settings) or settings.openfoam_runner != "local"):
        raise InfrastructureError("FAST finite D is unavailable on this worker")
    compact = finite_d or (rho_tail and request.solver.fast_rho_tail_version == 2)
    gas_selector = validate_fast_gas_selector_request(request, airfoil)
    if compact and (job_id != str(request.execution_id) or store.read_request(job_id) != request):
        raise InfrastructureError("Compact FAST gas requires the original registered execution")
    if gas_selector and (job_id != str(request.execution_id)
                         or store.read_request(job_id) != request):
        raise InfrastructureError("FAST gas selection requires the original registered execution")
    if fast_wake or rho_tail or gas_selector or finite_d:
        # A broker redelivery can find a nonterminal job with prior fields.
        # Never clear or resume its local work. Verified cross-job mesh cache
        # entries remain eligible through the normal prepare_mesh path.
        root = store.job_dir(job_id)
        if any(path.is_symlink() or path.exists() for path in (root / "cases", root / "meshes", root / "result.json")):
            if finite_d:
                raise InfrastructureError("FAST finite D requires a fresh job without previous work")
            if gas_selector:
                raise InfrastructureError("FAST gas selection requires a fresh job without previous work")
            if rho_tail:
                raise InfrastructureError("FAST rho tail requires a fresh job without previous mesh, case or result files")
            raise InfrastructureError("FAST wake requires a fresh job without previous mesh, case or result files")
    mesher = get_mesher(request.mesh.mesher)
    runner = get_runner(settings)
    if compact and not isinstance(runner, LocalRunner):
        raise InfrastructureError("Compact FAST gas requires a monitored local solver")
    from .openfoam.execution import configure_flow_execution
    configure_flow_execution(runner, request)
    if request.resources.case_solver_budget_seconds is not None or request.resources.case_solver_allocations is not None:
        if finite_d:
            from .openfoam.fast_finite_d import FiniteDRunner
            runner = FiniteDRunner(runner, request, store)
        else:
            runner = BudgetedRunner(runner, request.resources.case_solver_budget_seconds,
                                    case_allocations=request.resources.case_solver_allocations)
        if budget_started is not None:
            budget_started(runner)
    if isinstance(runner, BudgetedRunner):
        for budget_case in request.cases():
            register_case_budget(runner, budget_case)
    aoas = request.aoa.expand()
    chords, speeds = request.chord_lengths, request.speeds
    total = len(chords) * len(speeds) * len(aoas)
    executable_units = execution_unit_count(
        chord_count=len(chords),
        speed_count=len(speeds),
        aoa_count=len(aoas),
        warm_start=request.solver.warm_start,
    )
    plan = resolve_resources(request.resources, settings, executable_units)
    if gas_selector and plan.solver_processes != 1:
        raise ValueError("FAST gas selection requires a single resolved solver process")
    if finite_d and (plan.solver_processes != 1 or plan.resolved_case_concurrency != 1):
        raise ValueError("FAST finite D requires a single resolved serial process")
    if rho_tail and plan.solver_processes != 1:
        raise ValueError("FAST rho tail requires a single resolved solver process")
    if fast_wake and plan.solver_processes != 1:
        raise ValueError("FAST wake requires a single resolved solver process")
    cpu_tokens = CpuTokenPool(
        settings.cpu_token_state_path,
        plan.worker_cpu_budget,
        foreign_lease_ttl=settings.cpu_token_lease_ttl_seconds,
    )
    # Validate the shared cross-container budget before any meshing/solver
    # work. A conflicting live worker configuration is an operational error,
    # never permission to oversubscribe the host while waiting for acquire().
    cpu_tokens.snapshot()
    mesh_stats = {"count": 0}
    mesh_reuse_mode = "symlink" if runner.external_paths_visible else "copy"
    # Persistent cross-job cache: meshes are copied instead of rebuilt when a
    # previous job already built the same (geometry, chord, resolved params), and
    # steady cases seed from the nearest previously solved angle.
    cache = EngineCache.from_settings(settings)

    lock = threading.Lock()
    # ``results`` publication and status persistence have different lock
    # orders: bump() already owns ``lock`` before it reports status.  Keep a
    # dedicated re-entrant status lock so concurrent cold-case callbacks
    # cannot tear the shared representative phase/case tuple or race two
    # read-modify-write status.json updates.
    status_lock = threading.RLock()
    completed = {"n": 0}
    phase_ctx = {
        "phase": JobPhase.pending,
        "message": None,
        "active_solver": None,
        "active_case_slug": None,
        "active_aoa_deg": None,
        "cpu_tokens_waiting": 0,
        "cpu_tokens_held": 0,
    }

    def ensure_not_cancelled() -> None:
        if store.is_cancelled(job_id):
            raise JobCancelled("cancelled")

    def set_status(
        state: JobState,
        message: Optional[str] = None,
        *,
        phase: Optional[JobPhase] = None,
        active_solver: Optional[str] = None,
        active_case_slug: Optional[str] = None,
        active_aoa_deg: Optional[float] = None,
        cpu_tokens_waiting: Optional[int] = None,
        cpu_tokens_held: Optional[int] = None,
        failure_disposition: Optional[FailureDisposition] = None,
        continuation_failure_kind: Optional[ContinuationFailureKind] = None,
        archive_progress: bool = False,
    ) -> None:
        with status_lock:
            if state == JobState.running:
                ensure_not_cancelled()
            if phase is not None:
                phase_ctx["phase"] = phase
            # Byte counts describe this I/O event only. A case-count bump or
            # terminal status must not replay it as an ongoing archive write.
            if message is not None and not archive_progress:
                phase_ctx["message"] = message
            if active_solver is not None or phase is not None:
                phase_ctx["active_solver"] = active_solver
            if active_case_slug is not None or phase is not None:
                phase_ctx["active_case_slug"] = active_case_slug
            if active_aoa_deg is not None or phase is not None:
                phase_ctx["active_aoa_deg"] = active_aoa_deg
            if cpu_tokens_waiting is not None:
                phase_ctx["cpu_tokens_waiting"] = cpu_tokens_waiting
            if cpu_tokens_held is not None:
                phase_ctx["cpu_tokens_held"] = cpu_tokens_held
            st = JobStatus(
                job_id=job_id, state=state, total_cases=total,
                phase=phase_ctx["phase"],
                completed_cases=completed["n"],
                message=message if message is not None else phase_ctx["message"],
                active_solver=phase_ctx["active_solver"],
                active_case_slug=phase_ctx["active_case_slug"],
                active_aoa_deg=phase_ctx["active_aoa_deg"],
                cpu_tokens_waiting=int(phase_ctx["cpu_tokens_waiting"] or 0),
                cpu_tokens_held=int(phase_ctx["cpu_tokens_held"] or 0),
                scheduling=plan.metadata(
                    mesh_build_count=mesh_stats["count"],
                    aoa_case_count=total,
                    mesh_reuse_mode=mesh_reuse_mode,
                ),
                requested_engine=expected_engine,
                requested_execution_pool=dialect.queue_name,
                engine=runtime_engine,
                execution_pool=settings.celery_queue,
                mesh_recovery_version=MESH_RECOVERY_VERSION,
                failure_disposition=failure_disposition,
                continuation_failure_kind=continuation_failure_kind,
            )
            # Explicit archive I/O also advances runtime.last_progress_at for
            # this case. Same-phase status refreshes alone are not progress.
            if archive_progress and phase == JobPhase.postprocessing:
                st.last_progress_at = st.updated_at
            store.write_status(st)
            if progress:
                progress(st)

    def bump() -> None:
        with lock:
            completed["n"] += 1
            set_status(JobState.running)

    def wait_for_cpu(tokens: int, message: str, *, case: Optional[CaseSpec] = None) -> None:
        set_status(
            JobState.running,
            message,
            phase=JobPhase.waiting_cpu,
            active_solver=None,
            active_case_slug=case.slug if case else None,
            active_aoa_deg=case.aoa_deg if case else None,
            cpu_tokens_waiting=tokens,
            cpu_tokens_held=0,
        )

    def cpu_acquired(
        tokens: int,
        phase: JobPhase,
        message: str,
        *,
        solver: Optional[str] = None,
        case: Optional[CaseSpec] = None,
    ) -> None:
        set_status(
            JobState.running,
            message,
            phase=phase,
            active_solver=solver,
            active_case_slug=case.slug if case else None,
            active_aoa_deg=case.aoa_deg if case else None,
            cpu_tokens_waiting=0,
            cpu_tokens_held=tokens,
        )

    ensure_not_cancelled()
    set_status(JobState.running, "resolving job resources", phase=JobPhase.waiting_cpu)

    # 1. Resolve mesh wall spacing for every physical (chord, speed) cell.
    #    Earlier jobs resolved only at max(speeds), causing lower-speed cases to
    #    inherit a batch-dependent first-cell height.  Dedupe only cells whose
    #    complete resolved recipe is byte-for-byte identical; every AoA of a
    #    cell then reuses that one prepared mesh.  URANS precalc jobs still use
    #    the derived half-resolution profile before this per-speed resolution.
    #    Continuation jobs skip meshing entirely: the staged saved case already
    #    contains the mesh it was solved on.
    job_mesh, mesh_quality_warnings = effective_mesh_params_for_airfoil(
        request.mesh,
        request.solver,
        airfoil,
        urans_mesh=request.urans_mesh,
        urans_precalc_mesh=request.urans_precalc_mesh,
    )
    meshes: dict[tuple[float, float], PreparedMesh] = {}
    prepared_by_recipe: dict[str, PreparedMesh] = {}
    if request.continue_from is None:
        for chord in chords:
            for speed in speeds:
                cell = (chord, speed)
                # Preserve request de-duplication semantics if callers include
                # a repeated speed/chord value.
                if cell in meshes:
                    continue
                ensure_not_cancelled()
                qa_spec = CaseSpec(chord=chord, speed=speed, aoa_deg=0.0)
                resolved = resolve_mesh_params(job_mesh, qa_spec, request.fluid)
                if compact:
                    # Preserve the resolved stock wall spacing. Key the work directory
                    # by the actual compact grid and build it cold without a repair ladder.
                    resolved = resolved.model_copy(update={"mesher": FAST_RHO_COMPACT_MESHER})
                requested_mesher = get_mesher(resolved.mesher)
                # This key includes airfoil bytes, chord, all resolved mesh
                # params, and the selected mesher implementation.  It is a
                # safe in-job dedupe key before any recovery candidate runs.
                requested_recipe_key = cache.mesh_key(
                    airfoil,
                    chord,
                    resolved,
                    mesher=requested_mesher,
                )
                prepared = prepared_by_recipe.get(requested_recipe_key)
                if prepared is None:
                    mesh_dir = (
                        store.job_dir(job_id)
                        / "meshes"
                        / _chord_slug(chord)
                        # Keep the complete content-addressed key in the
                        # worktree too.  A visual prefix is not a safe
                        # ownership identity: a collision must never make
                        # two distinct resolved recipes share a mutable mesh
                        # directory before cache authentication runs.
                        / f"recipe-{requested_recipe_key}"
                    )
                    mesh_cpu_tokens = _mesh_cpu_tokens_for_mesher(
                        settings,
                        requested_mesher,
                    )
                    wait_for_cpu(
                        mesh_cpu_tokens,
                        f"waiting for CPU before meshing c={chord:g} m, U={speed:g} m/s",
                        case=qa_spec,
                    )
                    with cpu_tokens.acquire(
                        mesh_cpu_tokens,
                        on_wait=lambda _snapshot, c=chord, s=speed, case=qa_spec: wait_for_cpu(
                            mesh_cpu_tokens,
                            f"waiting for CPU before meshing c={c:g} m, U={s:g} m/s",
                            case=case,
                        ),
                        on_acquired=lambda _snapshot, c=chord, s=speed, case=qa_spec: cpu_acquired(
                            mesh_cpu_tokens,
                            JobPhase.meshing,
                            f"meshing c={c:g} m, U={s:g} m/s",
                            case=case,
                        ),
                    ):

                        def validate(candidate_dir, candidate_resolved, *, _qa_spec=qa_spec):
                            if fast_wake:
                                # A cache hit skips run_mesh. Recheck the actual
                                # materialized boundary before admitting the case.
                                verify_wake_boundary(candidate_dir)
                            verified = validate_shared_mesh(
                                candidate_dir,
                                airfoil,
                                candidate_resolved,
                                _qa_spec,
                                request.fluid,
                                request.roughness,
                                request.solver,
                                runner,
                                plan.solver_processes,
                                mesh_quality_warnings,
                            )
                            if finite_d and not verified:
                                raise InfrastructureError("FAST finite D requires verified checkMesh")
                            if rho_tail and not verified:
                                raise InfrastructureError("FAST rho tail requires a verified shared checkMesh result")
                            if gas_selector and not verified:
                                raise InfrastructureError("FAST gas selection requires verified checkMesh")
                            if fast_wake and not verified:
                                raise InfrastructureError("FAST wake requires a verified shared checkMesh result")
                            return verified

                        if gas_selector or compact:
                            # No recovery ladder or wall-height substitution.
                            # The selector alone may later change a direct stock
                            # grid after an authenticated projection refusal.
                            actual_resolved = resolved
                            mr = prepare_mesh(
                                mesh_dir, airfoil, resolved, chord, requested_mesher, runner,
                                cancel_check=ensure_not_cancelled, validate=validate,
                            )
                        else:
                            mr, actual_resolved, _recovered = prepare_mesh_with_recovery(
                                mesh_dir,
                                airfoil,
                                resolved,
                                chord,
                                requested_mesher,
                                runner,
                                cancel_check=ensure_not_cancelled,
                                cache=cache,
                                validate=validate,
                                quality_warnings=mesh_quality_warnings,
                            )
                    mesh_stats["count"] += 1
                    set_status(
                        JobState.running,
                        "mesh ready",
                        phase=JobPhase.waiting_cpu,
                        cpu_tokens_waiting=0,
                        cpu_tokens_held=0,
                    )
                    # Recovery can change topology or wall height.  Carry its
                    # exact mesher and resolved params into every point that
                    # shares this recipe; do not fall back to the request-level
                    # mesher after the evidence has named a different one.
                    prepared = PreparedMesh(
                        mesh_dir=mesh_dir,
                        resolved=actual_resolved,
                        n_cells=mr.n_cells,
                        mesher=get_mesher(actual_resolved.mesher),
                        requested_recipe_key=requested_recipe_key,
                    )
                    prepared_by_recipe[requested_recipe_key] = prepared
                meshes[cell] = prepared

    render_images = bool(request.solver.write_images)
    results: dict[tuple, dict[float, tuple[str, CaseOutcome]]] = {}
    attempts: dict[tuple, list[tuple[str, CaseOutcome]]] = {}
    rans_precalc_promotions: dict[tuple, object] = {}

    def scheduling_metadata():
        return plan.metadata(
            mesh_build_count=mesh_stats["count"],
            aoa_case_count=total,
            mesh_reuse_mode=mesh_reuse_mode,
        )

    def build_polars() -> list[Polar]:
        polars: list[Polar] = []
        seen: set[tuple] = set()
        for chord in chords:
            for speed in speeds:
                if (chord, speed) in seen:
                    continue
                seen.add((chord, speed))
                re = physics.reynolds(speed, chord, request.fluid.nu)
                by_aoa = results.get((chord, speed), {})
                points = [
                    _outcome_to_point(job_id, by_aoa[a][0], by_aoa[a][1])
                    for a in aoas if a in by_aoa
                ]
                attempt_points = [
                    _outcome_to_point(job_id, slug, outcome)
                    for slug, outcome in attempts.get((chord, speed), [])
                ]
                polars.append(
                    Polar(
                        speed=speed,
                        chord=chord,
                        reynolds=re,
                        points=points,
                        attempts=attempt_points,
                        rans_precalc_promotion=rans_precalc_promotions.get((chord, speed)),
                    )
                )
        return polars

    def method_keys(polars: list[Polar]) -> list[str]:
        return sorted(
            {
                point.method_key
                for polar in polars
                for point in [*polar.points, *polar.attempts]
                if point.method_key is not None
            }
        )

    def write_partial_result_locked() -> None:
        partial_polars = build_polars()
        store.write_result(
            JobResult(
                job_id=job_id,
                state=JobState.running,
                polars=partial_polars,
                scheduling=scheduling_metadata(),
                requested_engine=expected_engine,
                requested_execution_pool=dialect.queue_name,
                engine=runtime_engine,
                execution_pool=settings.celery_queue,
                method_keys=method_keys(partial_polars),
            )
        )

    def record_outcome(
        chord: float,
        speed: float,
        item: StoredCaseOutcome,
        accepted: bool,
        *,
        precalc_promotion=None,
    ) -> None:
        key = (chord, speed)
        aoa = item.outcome.spec.aoa_deg
        with lock:
            if gas_selector and item.outcome.gas_selection is not None:
                # The same singleton is reported as an attempt and a point.
                mesh_stats["count"] = 1 + int(item.outcome.gas_selection.replacement_built)
            if accepted:
                results.setdefault(key, {})[aoa] = (item.slug, item.outcome)
            else:
                attempts.setdefault(key, []).append((item.slug, item.outcome))
            if precalc_promotion is not None:
                rans_precalc_promotions[key] = precalc_promotion
            write_partial_result_locked()

    # Numerical marching is solver intent, not a resource-policy suggestion.
    # Resource planning may parallelize independent speed polars, but it must
    # not switch an explicitly marched production polar back to case-parallel
    # execution and bypass the low-AoA early-abort contract. The internal
    # direct engine API retains its established cold/case-parallel default;
    # the Node production builders explicitly set warm_start for polar work.
    # The single FAST wake point uses the marcher's first (cold) step. That
    # path carries the measured blockMesh cell count for a finite edge, which
    # cannot be inferred from MeshParams alone. No predecessor or donor exists.
    use_march = request.solver.warm_start or fast_wake

    if request.continue_from is not None:
        # 2c. CROSS-JOB CONTINUATION: resume the saved (budget-stopped) URANS
        #     case of a prior job. Single force_transient case (validated on
        #     the request); no meshing, no steady stage — the staged state
        #     restarts from latestTime with the (overridden) budget and the
        #     coefficient history merges across the job boundary. A missing/
        #     cleaned source case fails the job HONESTLY before any solving.
        cf = request.continue_from
        spec = request.cases()[0]
        src_case = store.cases_dir(cf.engine_job_id) / cf.case_slug
        dst_case = store.case_dir(job_id, spec.slug)
        logger.warning(
            "continuation: job %s resumes job %s case %s (budget_override_s=%s)",
            job_id, cf.engine_job_id, cf.case_slug, request.budget_override_s,
        )
        set_status(
            JobState.running,
            f"staging saved case {cf.case_slug} from job {cf.engine_job_id} for continuation",
            phase=JobPhase.waiting_cpu,
        )
        try:
            try:
                with staged_continuation_input(settings, job_id) as staged_archive:
                    source = stage_continuation_case(
                        src_case,
                        dst_case,
                        settings=settings,
                        aoa_deg=spec.aoa_deg,
                        expected_engine=expected_engine,
                        corrective_tail_periods=request.corrective_tail_periods,
                        **({"staged_archive": staged_archive} if staged_archive is not None else {}),
                    )
            except EvidenceIntegrityError as exc:
                raise ContinuationPermanentError(f"unsafe continuation input: {exc}") from exc
            except OSError as exc:
                raise ContinuationTransientError(f"cannot access continuation input: {exc}") from exc
        except OpenFOAMError as exc:
            permanent = isinstance(exc, ContinuationPermanentError)
            failure_disposition = (
                None if permanent else FailureDisposition.infrastructure
            )
            continuation_failure_kind = (
                ContinuationFailureKind.permanent
                if permanent
                else ContinuationFailureKind.transient
            )
            message = f"continuation failed: {exc}"
            logger.error(
                "continuation: job %s cannot resume %s/%s — %s",
                job_id, cf.engine_job_id, cf.case_slug, exc,
            )
            result = JobResult(
                job_id=job_id,
                state=JobState.failed,
                polars=build_polars(),
                message=message,
                scheduling=scheduling_metadata(),
                requested_engine=expected_engine,
                requested_execution_pool=dialect.queue_name,
                engine=runtime_engine,
                execution_pool=settings.celery_queue,
                method_keys=method_keys(build_polars()),
                failure_disposition=failure_disposition,
                continuation_failure_kind=continuation_failure_kind,
            )
            store.write_result(result)
            set_status(
                JobState.failed,
                message,
                phase=JobPhase.failed,
                cpu_tokens_waiting=0,
                cpu_tokens_held=0,
                failure_disposition=failure_disposition,
                continuation_failure_kind=continuation_failure_kind,
            )
            return result
        resume = TransientResume(
            transient_start=source.transient_start,
            resume_from=source.resume_from,
            corrective_tail_periods=source.corrective_tail_periods,
            transient_subdir=source.transient_subdir,
            budget_stopped=source.budget_stopped,
            source_refined=source.source_refined,
        )

        def continuation_phase_progress(
            phase: JobPhase,
            aoa: Optional[float],
            slug: Optional[str],
            solver: Optional[str],
            message: Optional[str] = None,
            archive_progress: bool = False,
        ) -> None:
            set_status(
                JobState.running,
                message or f"{phase.value.replace('_', ' ')} AoA {spec.aoa_deg:g} (continuation)",
                archive_progress=archive_progress,
                phase=phase,
                active_solver=solver,
                active_case_slug=slug,
                active_aoa_deg=aoa,
            )

        wait_for_cpu(
            plan.solver_processes,
            f"waiting for CPU before continuation AoA {spec.aoa_deg:g}",
            case=spec,
        )
        with cpu_tokens.acquire(
            plan.solver_processes,
            on_wait=lambda _snapshot: wait_for_cpu(
                plan.solver_processes,
                f"waiting for CPU before continuation AoA {spec.aoa_deg:g}",
                case=spec,
            ),
            on_acquired=lambda _snapshot: cpu_acquired(
                plan.solver_processes,
                JobPhase.solving_urans,
                f"URANS continuation AoA {spec.aoa_deg:g} (resume from t={source.resume_from:g})",
                solver=dialect.transient_solver_command,
                case=spec,
            ),
        ) as held_cpu_tokens:
            outcome = run_case(
                dst_case, airfoil, spec, request.fluid, request.roughness,
                request.mesh, request.solver, mesher, runner,
                n_proc=plan.solver_processes,
                render_images=render_images,
                solver_timeout=settings.solver_timeout,
                rans_solver_timeout=settings.rans_solver_timeout,
                rans_max_iterations=settings.rans_max_iterations,
                cancel_check=ensure_not_cancelled,
                phase_progress=continuation_phase_progress,
                case_slug=spec.slug,
                media_budget_s=settings.media_budget_seconds(),
                resume=resume,
                urans_budget_s=request.budget_override_s,
                urans_mesh=request.urans_mesh,
                urans_precalc_mesh=request.urans_precalc_mesh,
                cpu_tokens_held=held_cpu_tokens,
            )
        record_outcome(
            spec.chord,
            spec.speed,
            StoredCaseOutcome(slug=spec.slug, outcome=outcome),
            accepted=outcome.error is None,
        )
        # A continuation is still one physical case publication.  Persist its
        # running result before advancing completed_cases, exactly like the
        # cold case-parallel path, so partial-ingest polling cannot observe a
        # new counter with no corresponding immutable point.
        bump()
    elif use_march:
        # 2a. WARM-START: one polar per (chord, speed), marched serially over AoA,
        #     polars run concurrently. Image URLs are namespaced under the polar dir.
        def run_polar(chord: float, speed: float) -> tuple[float, float, PolarMarchResult]:
            ensure_not_cancelled()
            prepared = meshes[(chord, speed)]
            mesh_dir = prepared.mesh_dir
            resolved = prepared.resolved
            n_cells = prepared.n_cells
            mesh_mesher = prepared.mesher
            polar_dir = store.case_dir(job_id, polar_slug(chord, speed))
            wait_for_cpu(plan.solver_processes, f"waiting for CPU before polar U={speed:g}")

            def phase_progress(
                phase: JobPhase,
                aoa: Optional[float],
                slug: Optional[str],
                solver: Optional[str],
                message: Optional[str] = None,
                archive_progress: bool = False,
            ) -> None:
                set_status(
                    JobState.running,
                    message or f"{phase.value.replace('_', ' ')}",
                    archive_progress=archive_progress,
                    phase=phase,
                    active_solver=solver,
                    active_case_slug=slug,
                    active_aoa_deg=aoa,
                    cpu_tokens_waiting=0,
                    cpu_tokens_held=plan.solver_processes,
                )

            with cpu_tokens.acquire(
                plan.solver_processes,
                on_wait=lambda _snapshot, s=speed: wait_for_cpu(plan.solver_processes, f"waiting for CPU before polar U={s:g}"),
                on_acquired=lambda _snapshot, s=speed: cpu_acquired(
                    plan.solver_processes,
                    JobPhase.solving_rans if not request.solver.force_transient else JobPhase.solving_urans,
                    f"{'URANS' if request.solver.force_transient else 'RANS'} solving polar U={s:g}",
                    solver=(
                        dialect.transient_solver_command
                        if request.solver.force_transient
                        else dialect.steady_solver_command
                    ),
                ),
            ) as held_cpu_tokens:
                # Only the reviewed tail and selector use the early pressure
                # monitor. D checks every step in its own command history.
                screen_pressure = ((rho_tail and request.solver.fast_rho_tail_version in (1, 2))
                                   or (gas_selector and request.solver.fast_gas_selector_version in (1, 2)))
                if (screen_pressure and isinstance(runner, BudgetedRunner)
                        and isinstance(runner.inner, LocalRunner) and held_cpu_tokens == 1
                        and job_id == str(request.execution_id) and store.read_request(job_id) == request):
                    runner.inner.fast_rho_startup_case = polar_dir
                elif finite_d:
                    # D measures its own entire command history. No potential-based early-stop path.
                    if held_cpu_tokens != 1 or store.read_request(job_id) != request:
                        raise InfrastructureError("FAST finite D lost registered serial ownership")
                elif compact:
                    raise InfrastructureError("Compact FAST gas lost its registered serial pressure monitor")
                march = solve_polar_marched(
                    polar_dir, mesh_dir, airfoil, chord, speed, request.fluid, request.roughness,
                    resolved, request.solver, mesh_mesher, runner, aoas, n_cells=n_cells,
                    n_proc=plan.solver_processes, render_images=render_images,
                    solver_timeout=settings.solver_timeout,
                    rans_solver_timeout=settings.rans_solver_timeout,
                    rans_max_iterations=settings.rans_max_iterations,
                    progress=bump,
                    phase_progress=phase_progress,
                    outcome_progress=lambda item, accepted, c=chord, s=speed: record_outcome(c, s, item, accepted),
                    precalc_promotion_progress=(
                        lambda item, promotion, c=chord, s=speed: record_outcome(
                            c,
                            s,
                            item,
                            False,
                            precalc_promotion=promotion,
                        )
                    ),
                    cancel_check=ensure_not_cancelled,
                    cache=None if gas_selector or finite_d else cache,
                    **({"gas_request": request} if gas_selector else {}),
                    media_budget_s=settings.media_budget_seconds(),
                    mesh_quality_warnings=mesh_quality_warnings,
                    cpu_tokens_held=held_cpu_tokens,
                )
            ensure_not_cancelled()
            set_status(JobState.running, "polar complete", phase=JobPhase.ingesting, cpu_tokens_waiting=0, cpu_tokens_held=0)
            return chord, speed, march

        units = [(c, s) for c in chords for s in speeds]
        workers = max(1, min(plan.resolved_case_concurrency, len(units)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for fut in as_completed([pool.submit(run_polar, c, s) for c, s in units]):
                chord, speed, march = fut.result()
                with lock:
                    results[(chord, speed)] = {
                        item.outcome.spec.aoa_deg: (item.slug, item.outcome)
                        for item in march.points
                    }
                    attempts[(chord, speed)] = [
                        (item.slug, item.outcome)
                        for item in march.attempts
                    ]
                    if march.precalc_promotion is not None:
                        rans_precalc_promotions[(chord, speed)] = (
                            march.precalc_promotion
                        )
                    # Promotion metadata is execution progress. Publish it as
                    # soon as this one condition aborts instead of waiting for
                    # every sibling speed future; Node partial ingest can then
                    # persist the full obligation event before generic retry.
                    write_partial_result_locked()
    else:
        # 2b. DEFAULT: every (chord, speed, AoA) is an independent cold case that
        #     reuses the prebuilt mesh; all cases run concurrently (best throughput).
        def run_one(spec: CaseSpec) -> tuple:
            ensure_not_cancelled()
            prepared = meshes[(spec.chord, spec.speed)]
            mesh_dir = prepared.mesh_dir
            resolved = prepared.resolved
            n_cells = prepared.n_cells
            mesh_mesher = prepared.mesher
            solver_phase = JobPhase.solving_urans if request.solver.force_transient else JobPhase.solving_rans
            solver_name = (
                dialect.transient_solver_command
                if request.solver.force_transient
                else dialect.steady_solver_command
            )

            def phase_progress(
                phase: JobPhase,
                aoa: Optional[float],
                slug: Optional[str],
                solver: Optional[str],
                message: Optional[str] = None,
                archive_progress: bool = False,
            ) -> None:
                # Truthful per-case stage reporting for the default (cold,
                # case-parallel) path too: postprocessing must never masquerade
                # as solving (2026-07-07 render-grind incident).
                set_status(
                    JobState.running,
                    message or f"{phase.value.replace('_', ' ')} AoA {spec.aoa_deg:g}",
                    archive_progress=archive_progress,
                    phase=phase,
                    active_solver=solver,
                    active_case_slug=slug,
                    active_aoa_deg=aoa,
                )

            wait_for_cpu(plan.solver_processes, f"waiting for CPU before AoA {spec.aoa_deg:g}", case=spec)
            with cpu_tokens.acquire(
                plan.solver_processes,
                on_wait=lambda _snapshot, case=spec: wait_for_cpu(
                    plan.solver_processes, f"waiting for CPU before AoA {case.aoa_deg:g}", case=case
                ),
                on_acquired=lambda _snapshot, case=spec: cpu_acquired(
                    plan.solver_processes,
                    solver_phase,
                    f"{solver_phase.value.replace('_', ' ')} AoA {case.aoa_deg:g}",
                    solver=solver_name,
                    case=case,
                ),
            ) as held_cpu_tokens:
                # Pass the RESOLVED params of the shared mesh (not the raw request)
                # so the cache keys fields by the mesh geometry actually in use.
                outcome = run_case(
                    store.case_dir(job_id, spec.slug), airfoil, spec, request.fluid, request.roughness,
                    resolved, request.solver, mesh_mesher, runner, n_proc=plan.solver_processes,
                    render_images=render_images,
                    solver_timeout=settings.solver_timeout,
                    rans_solver_timeout=settings.rans_solver_timeout,
                    rans_max_iterations=settings.rans_max_iterations,
                    mesh_dir=mesh_dir,
                    cancel_check=ensure_not_cancelled,
                    cache=cache,
                    phase_progress=phase_progress,
                    case_slug=spec.slug,
                    media_budget_s=settings.media_budget_seconds(),
                    mesh_quality_warnings=mesh_quality_warnings,
                    cpu_tokens_held=held_cpu_tokens,
                )
            return spec, outcome

        specs = request.cases()
        workers = max(1, min(plan.resolved_case_concurrency, len(specs)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for fut in as_completed([pool.submit(run_one, s) for s in specs]):
                spec, outcome = fut.result()
                with lock:
                    results.setdefault((spec.chord, spec.speed), {})[spec.aoa_deg] = (spec.slug, outcome)
                    write_partial_result_locked()
                # Publish the immutable case outcome before advertising a
                # larger completed_cases count.  The sweeper keys running-
                # partial ingestion from that counter; advancing it first
                # leaves a race where GET /result still returns 409 and the
                # persisted counter then suppresses every later partial poll.
                bump()

    # 3. Assemble polars (request order).
    polars = build_polars()

    any_ok = any(p.error is None for pol in polars for p in pol.points)
    has_precalc_promotion = any(
        pol.rans_precalc_promotion is not None for pol in polars
    )
    state = JobState.completed if any_ok or has_precalc_promotion else JobState.failed
    result = JobResult(
        job_id=job_id,
        state=state,
        polars=polars,
        scheduling=scheduling_metadata(),
        requested_engine=expected_engine,
        requested_execution_pool=dialect.queue_name,
        engine=runtime_engine,
        execution_pool=settings.celery_queue,
        method_keys=method_keys(polars),
    )
    store.write_result(result)
    set_status(
        state,
        message=(
            "RANS stopped for external preliminary URANS promotion"
            if has_precalc_promotion
            else None if any_ok else "All cases failed"
        ),
        phase=(
            JobPhase.completed
            if any_ok or has_precalc_promotion
            else JobPhase.failed
        ),
        active_solver=None,
        active_case_slug=None,
        active_aoa_deg=None,
        cpu_tokens_waiting=0,
        cpu_tokens_held=0,
    )
    return result
