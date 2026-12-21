import json
from types import SimpleNamespace

import pytest

from airfoilfoam import worker_control
from airfoilfoam.celery_app import celery_app
from airfoilfoam.config import Settings
from airfoilfoam.execution_stop import record_execution_owner
from airfoilfoam.models import EngineIdentity, JobState, JobStatus
from airfoilfoam.storage import JobStore
from airfoilfoam.submission import fence_stable_submission


def response(job_id="selected", pool="selected-pool", **changes):
    return {"job_id": job_id, "execution_pool": pool, "engine": EngineIdentity().model_dump(mode="json"),
            "owner_matched": True, "receipt": {"job_id": job_id, "version": 1, "execution_stopped": True}, **changes}


def install_control(monkeypatch, replies, bindings=None):
    calls = []
    queues = bindings if bindings is not None else {
        "selected-worker": [{"name": "selected-pool"}],
        "other-worker": [{"name": "other-pool"}],
    }
    monkeypatch.setattr(celery_app.control, "inspect", lambda **kwargs: SimpleNamespace(active_queues=lambda: queues))

    def broadcast(command, **kwargs):
        calls.append((command, kwargs))
        return replies

    monkeypatch.setattr(celery_app.control, "broadcast", broadcast)
    return calls


def test_execution_inspection_uses_worker_control_not_cfd_task_queue(monkeypatch):
    from airfoilfoam import tasks
    monkeypatch.setattr(tasks.inspect_job_execution_stop, "apply_async", lambda **kwargs: pytest.fail("CFD queue must not be used"))
    calls = install_control(monkeypatch, [{"selected-worker": response()}])
    proof = worker_control.request_worker_control("inspect", "selected", "selected-pool", EngineIdentity())
    assert proof["execution_stopped"] is True
    assert calls[0][0] == "airfoilfoam_inspect_execution"
    assert calls[0][1]["destination"] == ["selected-worker"]
    assert calls[0][1]["limit"] == 1


@pytest.mark.parametrize("reply", [
    {}, {"other-worker": response()}, {"selected-worker": response(job_id="another")},
    {"selected-worker": response(pool="another-pool")},
    {"selected-worker": response(owner_matched=False)},
    {"selected-worker": response(engine={})},
    {"selected-worker": response(receipt=None)},
])
def test_unmatched_or_malformed_control_reply_is_unavailable(monkeypatch, reply):
    install_control(monkeypatch, [reply])
    with pytest.raises(RuntimeError, match="matching worker"):
        worker_control.request_worker_control("inspect", "selected", "selected-pool", EngineIdentity())


def test_no_worker_does_not_broadcast_or_invent_stop_proof(monkeypatch):
    calls = install_control(monkeypatch, [], bindings={})
    with pytest.raises(RuntimeError, match="No live worker"):
        worker_control.request_worker_control("inspect", "selected", "selected-pool", EngineIdentity())
    assert calls == []


def store_fixture(tmp_path, monkeypatch):
    settings = Settings(data_dir=tmp_path, celery_queue="selected-pool")
    monkeypatch.setattr(worker_control, "get_settings", lambda: settings)
    store = JobStore(settings)
    store.write_status(JobStatus(job_id="selected", state=JobState.cancelled))
    store.mark_cancelled("selected")
    record_execution_owner(store, "selected")
    # These tests call the worker boundary, so their same-family request must
    # use the exact identity configured for that worker. EngineIdentity() is
    # the legacy model default and intentionally remains useful in protocol
    # mock tests below.
    return store, settings.engine_identity()


def test_worker_control_preserves_native_namespace_and_fence(tmp_path, monkeypatch):
    store, engine = store_fixture(tmp_path, monkeypatch)
    def inventory(_store, job_id, *, strict):
        assert job_id == "selected" and strict is True
        return []
    monkeypatch.setattr(JobStore, "job_processes", inventory)
    result = worker_control.execute_worker_control("inspect", "selected", "selected-pool", engine.model_dump(mode="json"))
    assert result["owner_matched"] is True
    assert result["receipt"]["namespace_verified"] is True
    assert result["receipt"]["execution_stopped"] is True
    assert result["receipt"]["fence"] == "cancel_marker"


def test_unreadable_inventory_never_becomes_a_stop_proof(tmp_path, monkeypatch):
    store, engine = store_fixture(tmp_path, monkeypatch)
    def unreadable(_store, job_id, *, strict):
        raise PermissionError("isolated unavailable process inventory")
    monkeypatch.setattr(JobStore, "job_processes", unreadable)
    result = worker_control.execute_worker_control("inspect", "selected", "selected-pool", engine.model_dump(mode="json"))
    assert result["receipt"]["execution_stopped"] is False
    assert "unavailable process inventory" in result["receipt"]["error"]


def test_worker_control_accepts_a_minimal_never_started_submission_tombstone(tmp_path, monkeypatch):
    settings = Settings(data_dir=tmp_path, celery_queue="selected-pool")
    monkeypatch.setattr(worker_control, "get_settings", lambda: settings)
    store = JobStore(settings)
    job_id = "00000000-0000-4000-8000-000000000001"
    engine = settings.engine_identity()
    fence_stable_submission(store, job_id, engine)
    assert not store.job_dir(job_id).exists()
    monkeypatch.setattr(JobStore, "job_processes", lambda _store, identity, *, strict=False: [])

    result = worker_control.execute_worker_control(
        "inspect", job_id, "selected-pool", engine.model_dump(mode="json")
    )

    assert result["owner_matched"] is True
    assert result["receipt"]["ownership_basis"] == "never_started_cancellation_fence"
    assert result["receipt"]["execution_stopped"] is True
    assert not store.job_dir(job_id).exists()


@pytest.mark.parametrize("mismatch", ["pool", "engine", "namespace"])
def test_wrong_worker_cannot_reap_another_execution(tmp_path, monkeypatch, mismatch):
    from airfoilfoam import tasks
    store, engine = store_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(tasks.kill_job_processes, "run", lambda identity: pytest.fail("Foreign execution must not be reaped"))
    pool = "other-pool" if mismatch == "pool" else "selected-pool"
    requested_engine = engine.model_dump(mode="json")
    if mismatch == "engine":
        requested_engine["version"] = "2406"
    if mismatch == "namespace":
        path = store.job_dir("selected") / ".execution-owner.json"
        owner = json.loads(path.read_text())
        owner["pid_namespace"] = "foreign-namespace"
        path.write_text(json.dumps(owner))
    result = worker_control.execute_worker_control("reap", "selected", pool, requested_engine)
    assert result["owner_matched"] is False


def test_commands_are_registered_in_worker_main_control_panel():
    from celery.worker.control import Panel
    worker_control.register_worker_controls()
    assert "airfoilfoam_inspect_execution" in Panel.data
    assert "airfoilfoam_reap_execution" in Panel.data
    assert "airfoilfoam_numerical_capabilities" in Panel.data


@pytest.mark.parametrize("second_version", [1, None, False, True, 0, 2, "1"])
def test_fast_wake_requires_exact_numerical_reply_from_every_worker(monkeypatch, second_version):
    from celery.worker.control import Panel
    from airfoilfoam.openfoam.dialects import OPENCFD_2606

    settings = Settings(celery_queue=OPENCFD_2606.queue_name)
    monkeypatch.setattr(worker_control, "get_settings", lambda: settings)
    worker_control.register_worker_controls()
    capability = Panel.data["airfoilfoam_numerical_capabilities"](None)
    assert capability["fast_wake_version"] == 1
    second = {**capability, "fast_wake_version": second_version}
    if second_version is None:
        del second["fast_wake_version"]
    calls = install_control(monkeypatch, [{"one": capability}, {"two": second}], bindings={
        "one": [{"name": OPENCFD_2606.queue_name}], "two": [{"name": OPENCFD_2606.queue_name}],
        "unrelated": [{"name": "other"}],
    })
    if type(second_version) is int and second_version == 1:
        worker_control.require_fast_wake_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity)
    else:
        with pytest.raises(RuntimeError, match="FAST wake"):
            worker_control.require_fast_wake_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity)
    assert calls[0][1]["destination"] == ["one", "two"]


def test_fast_wake_controller_probe_is_authenticated_explicit_and_never_uses_stale_workers(monkeypatch, tmp_path):
    from fastapi.testclient import TestClient
    from airfoilfoam.api import main as gateway
    from airfoilfoam.openfoam.dialects import OPENCFD_2606

    token = "controller-fixture-" * 3
    settings = Settings(data_dir=tmp_path, control_plane_token=token)
    monkeypatch.setattr(gateway, "get_settings", lambda: settings)
    client = TestClient(gateway.create_app())
    path = "/capabilities/fast-wake-workers"
    headers = {"Authorization": f"Bearer {token}"}
    pool = OPENCFD_2606.queue_name
    proof = {"engine": OPENCFD_2606.identity.model_dump(mode="json"),
             "execution_pool": pool, "fast_wake_version": 1}
    replies = [{"one": proof}, {"two": proof}]
    calls = install_control(monkeypatch, replies, bindings={
        "one": [{"name": pool}], "two": [{"name": pool}], "other": [{"name": "unrelated"}],
    })
    inspect = celery_app.control.inspect
    monkeypatch.setattr(celery_app.control, "inspect", lambda **_: pytest.fail("unexpected broker inspection"))
    assert client.get("/health").json()["fast_wake_version"] == 1
    assert client.get("/capabilities").json()["fast_wake_version"] == 1
    assert client.get(path).status_code == 401
    assert client.get(path, headers={"Authorization": "Bearer incorrect"}).status_code == 401
    assert not calls
    monkeypatch.setattr(celery_app.control, "inspect", inspect)
    result = client.get(path, headers=headers)
    assert result.status_code == 200 and result.json() == proof
    assert result.headers["cache-control"] == "no-store"
    assert calls == [("airfoilfoam_numerical_capabilities", {
        "destination": ["one", "two"], "reply": True, "timeout": 3, "limit": 2,
    })]
    for changed in ({"two": {**proof, "fast_wake_version": True}},
                    {"two": {**proof, "execution_pool": "other"}},
                    {"two": {"error": "old-worker-private-detail"}}, {"one": proof}, None):
        replies[:] = [{"one": proof}] + ([changed] if changed else [])
        result = client.get(path, headers=headers)
        assert result.status_code == 503
        assert result.json() == {"detail": {"code": "fast_wake_version_mismatch"}}
        assert result.headers["cache-control"] == "no-store"
    monkeypatch.setattr(Settings, "enabled_engine_key_set", lambda self: set())
    before = len(calls)
    assert client.get(path, headers=headers).status_code == 503
    assert len(calls) == before


def numerical_response(**changes):
    return {"engine": EngineIdentity().model_dump(mode="json"), "execution_pool": "selected-pool",
            "local_time_step_version": 1, **changes}


def test_numerical_gate_requires_every_serving_worker_and_ignores_other_pools(monkeypatch):
    calls = install_control(monkeypatch, [{"selected-worker": numerical_response()}, {"second-worker": numerical_response()}],
                            bindings={"selected-worker": [{"name": "selected-pool"}],
                                      "second-worker": [{"name": "selected-pool"}],
                                      "unrelated-worker": [{"name": "other-pool"}]})
    worker_control.require_local_time_step_workers("selected-pool", EngineIdentity())
    assert calls == [("airfoilfoam_numerical_capabilities", {
        "destination": ["second-worker", "selected-worker"], "reply": True, "timeout": 3, "limit": 2,
    })]


@pytest.mark.parametrize("reply", [
    [], [{"selected-worker": {"error": "unknown command"}}],
    [{"selected-worker": numerical_response(local_time_step_version=None)}],
    [{"selected-worker": numerical_response(local_time_step_version=True)}],
    [{"selected-worker": numerical_response(local_time_step_version=2)}],
    [{"selected-worker": numerical_response(execution_pool="other-pool")}],
    [{"selected-worker": numerical_response(engine={})}],
    [{"other-worker": numerical_response()}],
    [{"selected-worker": numerical_response()}, {"selected-worker": numerical_response()}],
])
def test_old_missing_malformed_or_foreign_workers_cannot_authorize_new_numerics(monkeypatch, reply):
    install_control(monkeypatch, reply)
    with pytest.raises(RuntimeError):
        worker_control.require_local_time_step_workers("selected-pool", EngineIdentity())


def test_one_new_worker_cannot_authorize_a_mixed_pool(monkeypatch):
    install_control(monkeypatch, [{"selected-worker": numerical_response()}], bindings={
        "selected-worker": [{"name": "selected-pool"}], "old-worker": [{"name": "selected-pool"}],
    })
    with pytest.raises(RuntimeError, match="every serving worker"):
        worker_control.require_local_time_step_workers("selected-pool", EngineIdentity())


def test_an_empty_pool_cannot_authorize_new_numerics(monkeypatch):
    calls = install_control(monkeypatch, [], bindings={})
    with pytest.raises(RuntimeError, match="No live worker"):
        worker_control.require_local_time_step_workers("selected-pool", EngineIdentity())
    assert calls == []


@pytest.mark.parametrize("bindings", [{"worker": None}, {"": [{"name": "selected-pool"}]}, {"worker": [{}]}])
def test_incomplete_binding_observation_cannot_authorize_new_numerics(monkeypatch, bindings):
    calls = install_control(monkeypatch, [], bindings=bindings)
    with pytest.raises(RuntimeError, match="malformed"):
        worker_control.require_local_time_step_workers("selected-pool", EngineIdentity())
    assert calls == []


@pytest.mark.parametrize("pilot,availability", [
    ("fast_rho_tail", "rho_tail_available"), ("fast_gas_selector", "gas_selector_available"),
])
def test_fast_gas_pilots_require_independent_all_worker_probe(monkeypatch, tmp_path, pilot, availability):
    from fastapi.testclient import TestClient
    from airfoilfoam.api import main as gateway
    from airfoilfoam.openfoam.dialects import OPENCFD_2606

    settings = Settings(data_dir=tmp_path, control_plane_token="controller-fixture-" * 3)
    monkeypatch.setattr(gateway, "get_settings", lambda: settings)
    client = TestClient(gateway.create_app())
    path = f"/capabilities/{pilot.replace('_', '-')}-workers"
    key = f"{pilot}_version"
    headers = {"Authorization": f"Bearer {settings.control_plane_token}"}
    pool = OPENCFD_2606.queue_name
    proof = {"engine": OPENCFD_2606.identity.model_dump(mode="json"),
             "execution_pool": pool, key: 1, "fast_gas_projection_version": 1}
    replies = [{"one": proof}, {"two": proof}]
    calls = install_control(monkeypatch, replies, bindings={"one": [{"name": pool}], "two": [{"name": pool}]})
    monkeypatch.setattr(gateway, availability, lambda: False)
    assert client.get(path).status_code == 401
    assert client.get(path, headers=headers).status_code == 503
    assert client.get("/health").json()[key] is None
    monkeypatch.setattr(gateway, availability, lambda: True)
    assert client.get("/capabilities").json()[key] == 1
    assert client.get("/health").json()["fast_gas_projection_version"] == 1
    assert client.get("/capabilities").json()["fast_gas_projection_version"] == 1
    assert not calls
    assert client.get(path, headers=headers).json() == proof
    if pilot == "fast_gas_selector":
        v2 = path + "?version=2"
        marker = "fast_gas_selector_v2_version"
        capable = {**proof, marker: 2}
        assert client.get(v2).status_code == 401
        assert client.get(v2, headers=headers).status_code == 503
        assert client.get(path + "?version=3", headers=headers).status_code == 422
        replies[0] = {"one": capable}
        for field, value in ((marker, None), (marker, "2"), (marker, True), (marker, 1),
                             ("fast_gas_projection_version", None), (key, True)):
            replies[1] = {"two": {**capable, field: value}}
            assert client.get(v2, headers=headers).status_code == 503
        replies[1] = {"two": proof}
        assert client.get(path, headers=headers).json() == proof
        assert client.get(v2, headers=headers).status_code == 503
        replies[1] = {"two": capable}
        assert client.get(v2, headers=headers).json() == capable
        assert client.get("/health").json()[marker] == client.get("/capabilities").json()[marker] == 2
        with monkeypatch.context() as m:
            m.setattr(gateway, "gas_selector_v2_available", lambda: False)
            assert client.get(v2, headers=headers).status_code == 503
            assert client.get(path, headers=headers).json() == proof
            assert client.get("/health").json()[marker] is None
        replies[0] = {"one": proof}
    replies[1] = {"two": {k: v for k, v in proof.items() if k != "fast_gas_projection_version"}}
    assert client.get(path, headers=headers).status_code == 503
    for bad in (None, True, 2, "1"):
        replies[1] = {"two": {**proof, "fast_wake_version": 1, key: bad}}
        assert client.get(path, headers=headers).status_code == 503
        replies[1] = {"two": {**proof, "fast_gas_projection_version": bad}}
        assert client.get(path, headers=headers).status_code == 503
