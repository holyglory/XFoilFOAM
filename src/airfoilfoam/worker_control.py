from __future__ import annotations

import json

from celery.worker.control import control_command

from .fast_finite_d_admission import FAST_FINITE_D_VERSION, finite_d_available
from .fast_rho_tail_admission import (
    FAST_GAS_PROJECTION_VERSION, FAST_RHO_TAIL_VERSION, FAST_RHO_TAIL_V2_VERSION,
    rho_tail_available, rho_tail_v2_available,
)
from .fast_gas_selector_admission import (
    FAST_GAS_SELECTOR_VERSION, FAST_GAS_SELECTOR_V2_VERSION, gas_selector_available, gas_selector_v2_available,
)
from .capabilities import FAST_WAKE_VERSION, LOCAL_TIME_STEP_VERSION
from .config import get_settings
from .execution_stop import _namespace_identity, execution_stop_proof
from .models import EngineIdentity
from .openfoam.dialects import OPENCFD_2606_IDENTITY
from .storage import JobStore
from .submission import submission_cancellation_engine


def execute_worker_control(action: str, job_id: str, execution_pool: str, expected_engine: dict) -> dict:
    settings = get_settings()
    identity = settings.engine_identity()
    response = {"job_id": job_id, "execution_pool": settings.celery_queue,
                "engine": identity.model_dump(mode="json"), "owner_matched": False}
    requested = EngineIdentity.model_validate(expected_engine)
    if execution_pool != settings.celery_queue or requested.handshake_key != identity.handshake_key:
        return {**response, "error": "Execution control belongs to another engine pool"}
    store = JobStore(settings)
    if not store.exists(job_id):
        try:
            if submission_cancellation_engine(store, job_id) is None:
                return {**response, "error": "Job is unavailable on this worker"}
        except RuntimeError as error:
            return {**response, "error": str(error)}
    owner = store.job_dir(job_id) / ".execution-owner.json"
    if owner.exists() and json.loads(owner.read_text()) != _namespace_identity():
        return {**response, "error": "Job belongs to another process namespace"}
    if action == "inspect":
        receipt = execution_stop_proof(store, job_id)
    elif action == "reap":
        from .tasks import kill_job_processes
        receipt = kill_job_processes.run(job_id)
    else:
        raise ValueError("Unknown worker execution control")
    return {**response, "owner_matched": True, "receipt": receipt}


def register_worker_controls() -> None:
    @control_command(name="airfoilfoam_numerical_capabilities", visible=False)
    def numerical_capabilities(_state, **_kwargs):
        settings = get_settings()
        identity = settings.engine_identity()
        return {"engine": identity.model_dump(mode="json"),
                "fast_gas_projection_version": FAST_GAS_PROJECTION_VERSION if identity == OPENCFD_2606_IDENTITY else None,
                "fast_finite_d_version": FAST_FINITE_D_VERSION if (
                    identity == OPENCFD_2606_IDENTITY and settings.openfoam_runner == "local"
                    and finite_d_available(settings)) else None,
                "fast_rho_tail_version": FAST_RHO_TAIL_VERSION if identity == OPENCFD_2606_IDENTITY and rho_tail_available() else None,
                "fast_rho_tail_v2_version": FAST_RHO_TAIL_V2_VERSION if (
                    identity == OPENCFD_2606_IDENTITY and settings.openfoam_runner == "local"
                    and rho_tail_v2_available()) else None,
                "fast_gas_selector_version": FAST_GAS_SELECTOR_VERSION if identity == OPENCFD_2606_IDENTITY and gas_selector_available() else None,
                "fast_gas_selector_v2_version": FAST_GAS_SELECTOR_V2_VERSION if identity == OPENCFD_2606_IDENTITY and gas_selector_v2_available() else None,
                "fast_wake_version": FAST_WAKE_VERSION if identity == OPENCFD_2606_IDENTITY else None,
                "execution_pool": settings.celery_queue, "local_time_step_version": LOCAL_TIME_STEP_VERSION}

    @control_command(name="airfoilfoam_inspect_execution", visible=False)
    def inspect_execution(_state, job_id, execution_pool, expected_engine, **_kwargs):
        return execute_worker_control("inspect", job_id, execution_pool, expected_engine)

    @control_command(name="airfoilfoam_reap_execution", visible=False)
    def reap_execution(_state, job_id, execution_pool, expected_engine, **_kwargs):
        return execute_worker_control("reap", job_id, execution_pool, expected_engine)


def request_worker_control(action: str, job_id: str, execution_pool: str, expected_engine: EngineIdentity) -> dict:
    from .celery_app import celery_app

    commands = {"inspect": "airfoilfoam_inspect_execution", "reap": "airfoilfoam_reap_execution"}
    if action not in commands:
        raise ValueError("Unknown worker execution control")
    queues = celery_app.control.inspect(timeout=1).active_queues() or {}
    workers = sorted(
        worker for worker, bindings in queues.items()
        if isinstance(bindings, list) and any(isinstance(binding, dict) and binding.get("name") == execution_pool for binding in bindings)
    )
    if not workers:
        raise RuntimeError("No live worker serves the requested execution pool")
    replies = celery_app.control.broadcast(
        commands[action], destination=workers, reply=True, timeout=3, limit=len(workers),
        arguments={"job_id": job_id, "execution_pool": execution_pool, "expected_engine": expected_engine.model_dump(mode="json")},
    )
    receipts = []
    for reply in replies or []:
        if not isinstance(reply, dict):
            continue
        for worker, value in reply.items():
            if worker not in workers or not isinstance(value, dict) or value.get("owner_matched") is not True:
                continue
            if value.get("job_id") != job_id or value.get("execution_pool") != execution_pool:
                continue
            reported_engine = value.get("engine")
            if not isinstance(reported_engine, dict) or not set(expected_engine.model_dump()).issubset(reported_engine):
                continue
            try:
                identity = EngineIdentity.model_validate(reported_engine)
            except ValueError:
                continue
            if identity.handshake_key == expected_engine.handshake_key and isinstance(value.get("receipt"), dict):
                receipts.append(value["receipt"])
    if not receipts:
        raise RuntimeError("No matching worker returned an execution-control receipt")
    def stopped(receipt):
        proof = receipt.get("stop_proof") if action == "reap" else receipt
        return isinstance(proof, dict) and proof.get("job_id") == job_id and proof.get("execution_stopped") is True
    return next((receipt for receipt in receipts if stopped(receipt)), receipts[0])


def require_local_time_step_workers(execution_pool: str, expected_engine: EngineIdentity) -> None:
    _require_numerical_workers(execution_pool, expected_engine, "local_time_step_version",
                               LOCAL_TIME_STEP_VERSION, "local time-step")


def require_fast_gas_selector_workers(execution_pool: str, expected_engine: EngineIdentity, version: int = 1) -> None:
    if type(version) is not int or version not in (1, 2):
        raise RuntimeError("Unknown FAST gas selector version")
    key = "fast_gas_selector_v2_version" if version == 2 else "fast_gas_selector_version"
    _require_numerical_workers(execution_pool, expected_engine, key, version, "FAST gas selector")


def require_fast_rho_tail_workers(execution_pool: str, expected_engine: EngineIdentity, version: int = 1) -> None:
    if type(version) is not int or version not in (FAST_RHO_TAIL_VERSION, FAST_RHO_TAIL_V2_VERSION):
        raise RuntimeError("Unknown FAST rho tail version")
    key = "fast_rho_tail_v2_version" if version == 2 else "fast_rho_tail_version"
    _require_numerical_workers(execution_pool, expected_engine, key, version, "FAST rho tail")


def require_fast_finite_d_workers(execution_pool: str, expected_engine: EngineIdentity) -> None:
    _require_numerical_workers(execution_pool, expected_engine, "fast_finite_d_version",
                               FAST_FINITE_D_VERSION, "FAST finite D")


def require_fast_wake_workers(execution_pool: str, expected_engine: EngineIdentity) -> None:
    _require_numerical_workers(execution_pool, expected_engine, "fast_wake_version",
                               FAST_WAKE_VERSION, "FAST wake")


def _require_numerical_workers(execution_pool: str, expected_engine: EngineIdentity,
                               key: str, version: int, contract: str) -> None:
    from .celery_app import celery_app

    queues = celery_app.control.inspect(timeout=1).active_queues()
    if not isinstance(queues, dict):
        raise RuntimeError("Worker pool bindings are unavailable")
    if any(not isinstance(worker, str) or not worker.strip() or not isinstance(bindings, list)
           or any(not isinstance(binding, dict) or not isinstance(binding.get("name"), str)
                  or not binding["name"].strip() for binding in bindings)
           for worker, bindings in queues.items()):
        raise RuntimeError("Worker pool bindings are malformed")
    workers = sorted(worker for worker, bindings in queues.items()
                     if isinstance(worker, str) and isinstance(bindings, list)
                     and any(isinstance(binding, dict) and binding.get("name") == execution_pool for binding in bindings))
    if not workers:
        raise RuntimeError(f"No live worker serves the requested {contract} pool")
    replies = celery_app.control.broadcast("airfoilfoam_numerical_capabilities", destination=workers,
                                          reply=True, timeout=3, limit=len(workers))
    confirmed = set()
    for reply in replies or []:
        if not isinstance(reply, dict) or len(reply) != 1:
            raise RuntimeError("Malformed worker numerical capability reply")
        worker, value = next(iter(reply.items()))
        if worker not in workers or worker in confirmed or not isinstance(value, dict):
            raise RuntimeError("Unmatched or duplicate worker numerical capability reply")
        if (value.get("execution_pool") != execution_pool
                or type(value.get(key)) is not int
                or value[key] != version
                or (key == "fast_gas_selector_v2_version" and
                    (type(value.get("fast_gas_selector_version")) is not int
                     or value["fast_gas_selector_version"] != FAST_GAS_SELECTOR_VERSION))
                or (key == "fast_rho_tail_v2_version" and
                    (type(value.get("fast_rho_tail_version")) is not int
                     or value["fast_rho_tail_version"] != FAST_RHO_TAIL_VERSION))
                or (key in ("fast_rho_tail_version", "fast_rho_tail_v2_version",
                            "fast_gas_selector_version", "fast_gas_selector_v2_version") and
                    (type(value.get("fast_gas_projection_version")) is not int
                     or value["fast_gas_projection_version"] != FAST_GAS_PROJECTION_VERSION))
                or value.get("engine") != expected_engine.model_dump(mode="json")):
            raise RuntimeError(f"A serving worker has not confirmed the requested {contract} contract")
        confirmed.add(worker)
    if confirmed != set(workers):
        raise RuntimeError(f"Not every serving worker confirmed {contract} support")
