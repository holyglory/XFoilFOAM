"""End-to-end API/job-lifecycle test using eager Celery and a mocked CFD runner."""
from __future__ import annotations

from pathlib import Path
import json

import pytest
from fastapi.testclient import TestClient

from airfoilfoam import jobs
from airfoilfoam.capabilities import LOCAL_TIME_STEP_VERSION, SOLVER_BUDGET_VERSION, URANS_INITIALIZATION_VERSION, URANS_RECOVERY_VERSION
from airfoilfoam.celery_app import celery_app
from airfoilfoam.api.main import app
from airfoilfoam.storage import JobStore
from airfoilfoam.openfoam.dialects import OPENCFD_2606, OPENCFD_2606_IDENTITY
from airfoilfoam.pipeline import CaseOutcome
from airfoilfoam.models import (
    AirfoilInput,
    ContinuationFailureKind,
    JobResult,
    JobState,
    JobStatus,
    PolarRequest,
)


@pytest.fixture(autouse=True)
def eager_celery():
    celery_app.conf.task_always_eager = True
    celery_app.conf.task_eager_propagates = True
    yield
    celery_app.conf.task_always_eager = False


@pytest.fixture
def fake_run_case(monkeypatch):
    """Replace meshing + the marched-polar solve with cheap analytic stand-ins."""
    import math
    from types import SimpleNamespace

    from airfoilfoam import physics
    from airfoilfoam.models import CaseSpec

    def fake_prepare_mesh(mesh_dir, airfoil, resolved, chord, mesher, runner, **_kwargs):
        mesh_dir.mkdir(parents=True, exist_ok=True)
        return SimpleNamespace(n_cells=1000, patches=[], span_chords=0.1), resolved, False

    def fake_run_case(case_dir, airfoil, spec, fluid, roughness, mesh_params, solver_params,
                      mesher, runner, n_proc=1, render_images=True, solver_timeout=7200,
                      mesh_dir=None, **_kwargs):
        cl = 2 * math.pi * math.radians(spec.aoa_deg)
        cd = 0.01 + 0.02 * cl**2
        images = {}
        if render_images and solver_params.write_images:
            img_dir = case_dir / "images"
            img_dir.mkdir(parents=True, exist_ok=True)
            for f in solver_params.write_images:
                (img_dir / f"{f.value}.png").write_bytes(b"\x89PNG\r\n\x1a\nFAKE")
                images[f.value] = f"images/{f.value}.png"
        return CaseOutcome(
            spec=spec, reynolds=physics.reynolds(spec.speed, spec.chord, fluid.nu),
            cl=cl, cd=cd, cm=-0.01, cl_cd=cl / cd, converged=True, iterations=300,
            final_residual=1e-6, y_plus_avg=0.8, y_plus_max=3.0, n_cells=1000, images=images,
        )

    monkeypatch.setattr(jobs, "prepare_mesh_with_recovery", fake_prepare_mesh)
    monkeypatch.setattr(jobs, "run_case", fake_run_case)
    return fake_run_case


@pytest.fixture
def client():
    return TestClient(app)


def test_health_and_capabilities(client):
    health = client.get("/health").json()
    assert health["status"] == "ok"
    assert health["mesh_recovery_version"] == 3
    assert health["urans_recovery_version"] == URANS_RECOVERY_VERSION
    assert health["checkpoint_archive_version"] == 1
    assert health["solver_budget_version"] == SOLVER_BUDGET_VERSION == 2
    assert health["evidence_storage"]["backend"] == "volume"
    assert health["evidence_storage"]["bucket"] is None
    caps = client.get("/capabilities").json()
    assert caps["solver_budget_version"] == SOLVER_BUDGET_VERSION
    assert health["fast_wake_version"] == caps["fast_wake_version"] == 1
    assert "blockmesh-cgrid-fast-wake-v1" not in caps["meshers"]
    assert "blockmesh-cgrid" in caps["meshers"]
    assert "kOmegaSST" in caps["turbulence_models"]
    assert "kOmegaSSTLM" in caps["turbulence_models"]  # transition model exposed


@pytest.fixture
def fast_wake_request(naca0012_selig_text):
    from uuid import uuid4

    mesh = dict(mesher="blockmesh-cgrid-fast-wake-v1", n_surface=84, n_radial=52, n_wake=40,
                target_y_plus=40, span_chords=0.1, farfield_radius_chords=15, wake_length_chords=12)
    return {
        "execution_id": str(uuid4()), "expected_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json"),
        "expected_execution_pool": OPENCFD_2606.queue_name, "expected_mesh_recovery_version": 3,
        "expected_solver_budget_version": 2, "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
        "chord_lengths": [0.05], "speeds": [30], "aoa": {"angles": [-5]},
        "fluid": {"density": 1.225, "kinematic_viscosity": 1.5e-5},
        "mesh": mesh, "urans_mesh": mesh.copy(), "urans_precalc_mesh": mesh.copy(),
        "solver": {"flow_solver_family": "simpleFoam", "turbulence": {"model": "kOmegaSST"},
                   "n_iterations": 1500, "convergence_tolerance": 1e-4, "momentum_scheme": "linearUpwind",
                   "warm_start": True, "rans_failure_policy": "continue", "force_transient": False,
                   "transient_fallback": False, "write_images": []},
        "resources": {"case_solver_budget_seconds": 680, "case_concurrency": 1, "solver_processes": 1},
    }


@pytest.mark.parametrize("change", [
    {"execution_id": None}, {"expected_engine": None}, {"expected_execution_pool": None},
    {"expected_mesh_recovery_version": None}, {"expected_solver_budget_version": None},
    {"aoa": {"angles": [-5, -5]}}, {"aoa": {"angles": [0, 5]}},
    {"speeds": [30, 90]}, {"chord_lengths": [0.05, 0.1]},
    {"mesh": {"mesher": "blockmesh-cgrid-fast-wake-v2"}}, {"mesh": {"mesher": "blockmesh-cgrid"}},
    {"mesh": {"first_cell_height_chords": 0.006}}, {"mesh": {"n_surface": 130}},
    {"mesh": {"n_radial": 80}}, {"mesh": {"n_wake": 60}}, {"mesh": {"target_y_plus": 2}},
    {"urans_mesh": {"n_wake": 60}}, {"urans_precalc_mesh": {"mesher": "blockmesh-cgrid"}},
    {"solver": {"force_transient": True, "flow_solver_family": "pimpleFoam"}},
    {"solver": {"force_transient": True, "flow_solver_family": "pimpleFoam"},
     "expected_urans_recovery_version": URANS_RECOVERY_VERSION,
     "continue_from": {"engine_job_id": "deadbeef", "case_slug": "c0p05_u30/transient_a0"}},
    {"solver": {"transient_fallback": True}}, {"solver": {"n_iterations": 3000}},
    {"solver": {"urans_fidelity": "precalc"}}, {"solver": {"steady_oscillation_window": 300}},
    {"solver": {"momentum_scheme": "upwind"}}, {"solver": {"convergence_tolerance": 1e-5}},
    {"solver": {"turbulence": {"model": "kOmegaSSTLM"}}}, {"solver": {"rans_failure_policy": "abort_for_precalc"}},
    {"resources": {"case_solver_budget_seconds": 901}}, {"resources": {"solver_processes": 2}},
    {"roughness": {"sand_grain_height": 0.001}}, {"expected_urans_recovery_version": URANS_RECOVERY_VERSION},
])
def test_fast_wake_refuses_incompatible_request_at_both_boundaries(
    client, fast_wake_request, change, monkeypatch,
):
    from airfoilfoam import tasks

    payload = fast_wake_request
    for key, value in change.items():
        payload[key] = {**payload.get(key, {}), **value} if isinstance(value, dict) else value
    if "mesh" in change and "mesher" not in change["mesh"]:
        payload["urans_mesh"] = payload["urans_precalc_mesh"] = payload["mesh"].copy()
    monkeypatch.setattr(tasks.run_polar, "apply_async", lambda **kw: pytest.fail("unexpected enqueue"))
    monkeypatch.setattr(jobs, "get_runner", lambda *_: pytest.fail("unexpected CFD"))
    response = client.post("/polars", json=payload)
    assert response.status_code == 422, response.text
    assert response.json()["detail"]["code"] == "invalid_fast_wake_request"
    with pytest.raises(ValueError, match="FAST wake"):
        jobs.execute_job("refused", PolarRequest.model_validate(payload))


@pytest.mark.parametrize("target", [1, 40])
def test_fast_wake_preserves_native_first_height_and_roughness(fast_wake_request, target):
    import math
    from airfoilfoam.airfoil import load_airfoil
    from airfoilfoam.fast_wake_admission import validate_fast_wake_request
    from airfoilfoam.pipeline import resolve_mesh_params

    for key in ("mesh", "urans_mesh", "urans_precalc_mesh"):
        fast_wake_request[key]["target_y_plus"] = target
    request = PolarRequest.model_validate(fast_wake_request)
    foil = load_airfoil(request.airfoil.name, request.airfoil.coordinates, None, request.airfoil.format)
    spec = request.cases()[0]
    height = resolve_mesh_params(request.mesh, spec, request.fluid).first_cell_height_chords * spec.chord
    request.roughness.sand_grain_height = height
    with pytest.raises(ValueError, match="sand-grain height"):
        validate_fast_wake_request(request, foil)
    request.roughness.sand_grain_height = math.nextafter(height, 0)
    original = request.model_dump_json()
    assert validate_fast_wake_request(request, foil)
    assert request.model_dump_json() == original


def test_fast_wake_preserves_submission_fence_and_checks_workers_before_enqueue(
    client, fast_wake_request, sharp_naca0012_selig_text, monkeypatch,
):
    from types import SimpleNamespace
    from airfoilfoam import tasks, worker_control

    request = fast_wake_request
    job = request["execution_id"]
    calls = []

    def unsupported(pool, engine):
        assert pool == OPENCFD_2606.queue_name and engine == OPENCFD_2606_IDENTITY
        calls.append("preflight")
        raise RuntimeError("legacy worker")

    def enqueue(**kwargs):
        calls.append("dispatch")
        assert kwargs["task_id"] == job and kwargs["queue"] == OPENCFD_2606.queue_name
        assert PolarRequest.model_validate_json(kwargs["args"][1]) == PolarRequest.model_validate(request)
        return SimpleNamespace(id=job)

    monkeypatch.setattr(worker_control, "require_fast_wake_workers", unsupported)
    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    sharp = {**request, "airfoil": {"coordinates": sharp_naca0012_selig_text}}
    assert client.post("/polars", json=sharp).status_code == 422
    with pytest.raises(ValueError, match="finite trailing edge"):
        jobs.execute_job(job, PolarRequest.model_validate(sharp))
    refused = client.post("/polars", json=request)
    assert refused.status_code == 409 and refused.json()["detail"]["code"] == "fast_wake_version_mismatch"
    assert calls == ["preflight"] and not JobStore().exists(job)
    monkeypatch.setattr(worker_control, "require_fast_wake_workers", lambda *_: calls.append("ready"))
    assert client.post("/polars", json=request).status_code == 202
    monkeypatch.setattr(worker_control, "require_fast_wake_workers", unsupported)
    assert client.post("/polars", json=request).status_code == 202
    assert calls == ["preflight", "ready", "dispatch"]
    assert JobStore().read_request(job) == PolarRequest.model_validate(request)


@pytest.mark.parametrize("existing", ["cases/c0p05_u30/1/U", "meshes/recipe-old/log.blockMesh", "result.json"])
def test_fast_wake_refuses_to_restart_over_existing_work(
    tmp_path, fast_wake_request, existing, monkeypatch,
):
    from airfoilfoam.config import Settings
    from airfoilfoam.openfoam.runner import InfrastructureError

    settings = Settings(data_dir=tmp_path)
    store = JobStore(settings)
    request = PolarRequest.model_validate(fast_wake_request)
    job = str(request.execution_id)
    store.create(job, request)
    prior = store.job_dir(job) / existing
    prior.parent.mkdir(parents=True, exist_ok=True)
    prior.write_bytes(b"retained")
    monkeypatch.setattr(jobs, "get_runner", lambda *_: pytest.fail("unexpected CFD"))
    with pytest.raises(InfrastructureError, match="fresh job"):
        jobs.execute_job(job, request, store=store, settings=settings)
    assert prior.read_bytes() == b"retained"


def test_fast_wake_worker_cold_start_cache_and_qa(tmp_path, fast_wake_request, monkeypatch):
    """Run the real request, generator, case writer and marcher to a controlled
    initialization refusal. Only the OpenFOAM subprocesses are stand-ins."""
    from uuid import uuid4
    from airfoilfoam import pipeline
    from airfoilfoam.cache import EngineCache
    from airfoilfoam.config import Settings
    from airfoilfoam.openfoam.runner import DeterministicMeshError, InfrastructureError, Runner, RunResult

    settings = Settings(data_dir=tmp_path / "jobs-data", cache_dir=tmp_path / "cache",
                        cpu_token_state_path=tmp_path / "tokens.json", worker_cpu_budget=1)
    store = JobStore(settings)
    calls = []
    qa = "Mesh non-orthogonality Max: 36 average: 8\nMesh OK.\n"
    extra_patch = ""
    wall_source = "clear"

    class MeshRunner(Runner):
        def run(self, case_dir, command, timeout=7200, monitor=None):
            app = command.split()[0]
            calls.append(app)
            if app == "blockMesh":
                assert " // CW39" in (case_dir / "system/blockMeshDict").read_text()
                poly = case_dir / "constant/polyMesh"
                poly.mkdir(parents=True, exist_ok=True)
                for name in ("points", "faces", "owner", "neighbour"):
                    (poly / name).write_text(f"{name} fixture\n")
                from solver_wall_fixture import archived_wall, wall_mesh

                points, faces = archived_wall(wall_source)
                wall_mesh(case_dir, points=points, faces=faces, other=[
                    ("inlet", "patch", 248), ("outlet", "patch", 105), ("frontAndBack", "empty", 26000),
                    *([("wakeFine12", "patch", 1)] if extra_patch else []),
                ])
                return RunResult(command, 0, "nCells: 13000\n")
            if app == "checkMesh":
                return RunResult(command, 0, qa)
            if app == "foamDictionary":
                return RunResult(command, 0, "")
            if app == "potentialFoam":
                assert "simpleFoam" in (case_dir / "system/controlDict").read_text()
                return RunResult(command, 1, "controlled cold-start failure")
            pytest.fail(f"unexpected application {app}")

    monkeypatch.setattr(jobs, "get_runner", MeshRunner)
    monkeypatch.setattr(EngineCache, "find_seed", lambda *a, **k: pytest.fail("warm donor lookup"))
    monkeypatch.setattr(pipeline, "_solve_warm", lambda *a, **k: pytest.fail("warm march"))

    def run(warm_start):
        job = str(uuid4())
        payload = {**fast_wake_request, "execution_id": job,
                   "solver": {**fast_wake_request["solver"], "warm_start": warm_start}}
        request = PolarRequest.model_validate(payload)
        store.create(job, request)
        result = jobs.execute_job(job, request, store=store, settings=settings)
        attempt, = result.polars[0].attempts
        assert result.state == JobState.failed and not attempt.converged
        assert attempt.n_cells == 13000 and attempt.failure_disposition.value == "infrastructure"
        assert "potentialFoam initialization failed" in attempt.error
        directory, = (store.job_dir(job) / "meshes").glob("*/recipe-*")
        assert pipeline.shared_mesh_qa_verified(directory) and pipeline.shared_mesh_evidence_verified(directory)
        evidence = directory / pipeline.SHARED_MESH_EVIDENCE_DIR / pipeline.SHARED_MESH_EVIDENCE_MANIFEST
        manifest = json.loads(evidence.read_text())
        actual = manifest["actualMesh"]
        assert actual["mesher"] == {"name": request.mesh.mesher, "cacheVersion": "finite-edge-fast-wake-compact-v1"}
        expected = pipeline.resolve_mesh_params(request.mesh, request.cases()[0], request.fluid)
        assert actual["params"] == expected.model_dump(mode="json")
        return manifest["resolvedMeshIdentity"]

    assert run(True) == run(False)
    assert calls.count("blockMesh") == 1 and calls.count("checkMesh") == calls.count("potentialFoam") == 2
    qa = "no readable verdict\n"
    with pytest.raises(InfrastructureError, match="verified shared checkMesh"):
        run(True)
    qa = "Mesh non-orthogonality Max: 94 average: 30\n*** negative volume cells\nFailed 1 mesh checks.\n"
    with pytest.raises(DeterministicMeshError):
        run(True)
    assert calls.count("blockMesh") == 1 and calls.count("checkMesh") == 4
    extra_patch = "wakeFine12 { type patch; nFaces 1; }"
    with pytest.raises(DeterministicMeshError, match="mesher=blockmesh-cgrid-fast-wake-v1.*unresolved join"):
        run(True)
    assert calls.count("blockMesh") == 2 and calls.count("potentialFoam") == 2

    # An otherwise successful build with a proper intersection must stop at
    # mesh admission, even if the usual checkMesh verdict would be positive.
    extra_patch = ""
    wall_source = "crossed"
    qa = "Mesh non-orthogonality Max: 36 average: 8\nMesh OK.\n"
    before = len(calls)
    with pytest.raises(DeterministicMeshError, match="airfoil wall.*crossing"):
        run(True)
    assert calls[before:] == ["blockMesh"]


def test_settings_treat_empty_optional_compose_values_as_unset(monkeypatch):
    from airfoilfoam.config import Settings

    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "")
    monkeypatch.setenv("AIRFOILFOAM_CONTROL_PLANE_TOKEN", "")

    settings = Settings()

    assert settings.evidence_bucket is None
    assert settings.control_plane_token is None


def test_parse_airfoil_endpoint(client, naca0012_selig_text):
    r = client.post("/airfoils/parse", json={"name": "n12", "coordinates": naca0012_selig_text})
    assert r.status_code == 200
    body = r.json()
    assert body["max_thickness_fraction"] == pytest.approx(0.12, abs=0.02)


def test_parse_airfoil_bad_geometry(client):
    r = client.post("/airfoils/parse", json={"name": "x", "coordinates": "garbage\n1 1\n"})
    assert r.status_code == 422


def test_full_polar_job(client, fake_run_case, naca0012_selig_text):
    request = {
        "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
        "chord_lengths": [1.0],
        "speeds": [50.0],
        "aoa": {"angles": [0, 5, 10]},
        "fluid": {"density": 1.225, "kinematic_viscosity": 1.5e-5},
        "solver": {"n_iterations": 100, "write_images": ["velocity_magnitude", "pressure"]},
    }
    r = client.post("/polars", json=request)
    assert r.status_code == 202
    job_id = r.json()["job_id"]

    status = client.get(f"/jobs/{job_id}").json()
    assert status["state"] == "completed"
    assert status["total_cases"] == 3
    assert status["completed_cases"] == 3
    assert status["mesh_recovery_version"] == 3
    result = client.get(f"/jobs/{job_id}/result").json()
    assert result["state"] == "completed"
    assert result["mesh_recovery_version"] == 3
    assert len(result["polars"]) == 1
    polar = result["polars"][0]
    assert polar["reynolds"] == pytest.approx(50 * 1.0 / 1.5e-5)
    assert len(polar["points"]) == 3
    # lift increases with AoA in the analytic stand-in
    cls = [p["cl"] for p in polar["points"]]
    assert cls[0] < cls[1] < cls[2]

    # image is served
    img_url = polar["points"][1]["images"]["velocity_magnitude"]
    img = client.get(img_url)
    assert img.status_code == 200
    assert img.content.startswith(b"\x89PNG")

    # CSV export
    csv = client.get(f"/jobs/{job_id}/polar.csv")
    assert csv.status_code == 200
    assert "aoa_deg,cl,cd" in csv.text
    assert csv.text.count("\n") >= 4  # header + 3 rows


@pytest.mark.parametrize("known_origin", [False, True])
def test_result_http_preserves_windowed_history_origin_without_mutating_legacy_bytes(client, known_origin):
    from windowed_force_history_fixture import windowed_history_fixture

    _, history = windowed_history_fixture(offset=203)
    payload = history.model_dump(mode="json", exclude_unset=True)
    if not known_origin:
        payload.pop("source_start_time")
    job_id = f"isolated-history-origin-{known_origin}"
    store = JobStore()
    directory = store.job_dir(job_id)
    directory.mkdir(parents=True, exist_ok=True)
    result = {
        "job_id": job_id, "state": "completed",
        "polars": [{"speed": 20, "chord": 1, "reynolds": 1_000_000, "points": [{
            "aoa_deg": 0, "cl": 0.5, "cd": 0.025, "cm": -0.03,
            "unsteady": True, "converged": False, "first_order_fallback": False,
            "images": {}, "force_history": payload,
        }]}],
    }
    path = directory / "result.json"
    original = json.dumps(result).encode()
    path.write_bytes(original)
    response = client.get(f"/jobs/{job_id}/result")
    assert response.status_code == 200
    assert response.json()["polars"][0]["points"][0]["force_history"] == payload
    assert path.read_bytes() == original


def test_result_transport_preserves_absent_legacy_certificate():
    """Serving a legacy result must not turn field absence into explicit null.

    ``aperiodic_mean_certificate`` distinguishes an old producer that did not
    know the contract (absent) from a current producer that declined to
    certify it (null).  Pydantic may read both, but the HTTP transport must
    preserve that immutable producer distinction for idempotent ingestion.
    """

    job_id = "legacy-absent-aperiodic-certificate"
    store = JobStore()
    job_dir = store.job_dir(job_id)
    job_dir.mkdir(parents=True, exist_ok=True)
    (job_dir / "result.json").write_text(
        """{
  "job_id": "legacy-absent-aperiodic-certificate",
  "state": "completed",
  "polars": [{
    "speed": 30.0,
    "chord": 0.05,
    "reynolds": 100000.0,
    "points": [{
      "aoa_deg": -5.0,
      "cl": -0.3,
      "cd": 0.04,
      "unsteady": false,
      "converged": true,
      "first_order_fallback": false,
      "images": {},
      "video": {},
      "mean_images": {},
      "urans_cycle_certificate": null,
      "no_shedding_certificate": null,
      "fidelity": "urans_precalc",
      "quality_warnings": [],
      "evidence_artifacts": [],
      "failure_disposition": "none"
    }],
    "attempts": []
  }]
}
"""
    )

    route = next(
        route
        for route in app.routes
        if getattr(route, "path", None) == "/jobs/{job_id}/result"
    )
    assert route.response_model_exclude_unset is True
    result = route.endpoint(job_id)
    payload = result.model_dump(
        mode="json",
        exclude_unset=route.response_model_exclude_unset,
    )
    point = payload["polars"][0]["points"][0]
    assert "aperiodic_mean_certificate" not in point
    assert point["urans_cycle_certificate"] is None
    assert point["no_shedding_certificate"] is None


def test_polar_submit_rejects_capability_cutover_before_queueing(
    client, naca0012_selig_text
):
    response = client.post(
        "/polars",
        json={
            "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
            "aoa": {"angles": [0]},
            "expected_mesh_recovery_version": 4,
        },
    )

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail == {
        "code": "mesh_recovery_version_mismatch",
        "requested_version": 4,
        "actual_version": 3,
        "message": (
            "Engine mesh-recovery capability changed before submission: "
            "requested v4, API is v3. Refresh capability and retry."
        ),
    }


def test_worker_rejects_capability_mismatch_before_geometry_or_solver(tmp_path):
    request = PolarRequest.model_validate(
        {
            "airfoil": {"name": "bad-on-purpose", "coordinates": "not geometry"},
            "aoa": {"angles": [0]},
            "expected_mesh_recovery_version": 4,
        }
    )

    with pytest.raises(RuntimeError, match="requested v4, worker is v3"):
        jobs.execute_job(
            "capability-mismatch",
            request,
            store=JobStore(),
        )


def test_initializer_health_is_separate_from_scientific_recovery_version(client):
    health = client.get("/health").json()
    assert health["urans_initialization_version"] == URANS_INITIALIZATION_VERSION == 1
    assert health["urans_recovery_version"] == URANS_RECOVERY_VERSION == 14


def test_local_step_capability_is_advertised_separately(client):
    assert client.get("/health").json()["local_time_step_version"] == LOCAL_TIME_STEP_VERSION == 1
    assert client.get("/capabilities").json()["local_time_step_version"] == 1


@pytest.mark.parametrize("stable_identity", [False, True])
def test_new_gateway_refuses_explicit_numerics_when_a_serving_worker_is_old(client, monkeypatch, stable_identity):
    from uuid import uuid4
    from airfoilfoam import tasks, worker_control
    from scripts.materials.reproduce_mach3_failure import diagnostic_request
    root = Path(__file__).parents[1]
    payload = diagnostic_request(root / "packages/db/seed/selig-database/fx60100.dat",
                                 root / "tests/fixtures/air-thermophysics-audit.json",
                                 "cold", smoothing=0.2).model_dump(mode="json")
    identity = str(uuid4())
    if stable_identity:
        payload["execution_id"] = identity
    calls = []

    def unavailable(pool, engine):
        calls.append((pool, engine))
        raise RuntimeError("isolated legacy worker lacks the capability")

    monkeypatch.setattr(worker_control, "require_local_time_step_workers", unavailable)
    monkeypatch.setattr(tasks.run_polar, "apply_async", lambda **kwargs: pytest.fail("Unsupported worker must never receive CFD"))
    response = client.post("/polars", json=payload)
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "local_time_step_version_mismatch"
    assert len(calls) == 1
    assert not JobStore().exists(identity)


@pytest.mark.parametrize("version", [0, 2])
def test_polar_submit_rejects_local_step_mismatch_before_queueing(client, version):
    response = client.post("/polars", json={
        "airfoil": {"name": "invalid-on-purpose", "coordinates": "not geometry"},
        "aoa": {"angles": [0]}, "expected_local_time_step_version": version,
    })
    assert response.status_code == 409
    assert response.json()["detail"] == {"code": "local_time_step_version_mismatch",
                                         "requested_version": version, "actual_version": 1}


@pytest.mark.parametrize("version", [None, 0, 2])
def test_worker_rejects_local_step_mismatch_before_geometry(version):
    from scripts.materials.reproduce_mach3_failure import diagnostic_request
    root = Path(__file__).parents[1]
    request = diagnostic_request(root / "packages/db/seed/selig-database/fx60100.dat",
                                 root / "tests/fixtures/air-thermophysics-audit.json",
                                 "cold", smoothing=0.2)
    request = request.model_copy(update={"expected_local_time_step_version": version})
    with pytest.raises(RuntimeError, match="local-time-step capability mismatch"):
        jobs.execute_job("local-step-mismatch", request, store=JobStore())


def test_polar_submit_rejects_urans_initialization_mismatch_before_queueing(client, naca0012_selig_text):
    response = client.post("/polars", json={
        "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
        "aoa": {"angles": [12]},
        "solver": {"force_transient": True, "urans_initialization_iterations": 1200},
        "expected_urans_initialization_version": 2,
    })
    assert response.status_code == 409
    assert response.json()["detail"] == {
        "code": "urans_initialization_version_mismatch",
        "requested_version": 2,
        "actual_version": 1,
    }


@pytest.mark.parametrize("version", [None, 0, 2])
def test_worker_rejects_urans_initialization_mismatch_before_geometry(version):
    request = PolarRequest.model_validate({
        "airfoil": {"name": "bad-on-purpose", "coordinates": "not geometry"},
        "aoa": {"angles": [12]},
        "solver": {"force_transient": True, "urans_initialization_iterations": 1200},
        "expected_urans_initialization_version": 1,
    }).model_copy(update={"expected_urans_initialization_version": version})
    with pytest.raises(RuntimeError, match="URANS-initialization capability mismatch"):
        jobs.execute_job("initialization-mismatch", request, store=JobStore())


@pytest.mark.parametrize("version", [0, 1, 3])
def test_polar_submit_rejects_solver_budget_mismatch_before_queueing(client, version):
    response = client.post("/polars", json={
        "airfoil": {"name": "bad-on-purpose", "coordinates": "not geometry"},
        "chord_lengths": [1], "speeds": [30], "aoa": {"angles": [0]},
        "resources": {"case_solver_allocations": [{"chord": 1, "speed": 30, "aoa_deg": 0, "limit_seconds": 6}]},
        "expected_solver_budget_version": version,
    })
    assert response.status_code == 409
    assert response.json()["detail"] == {"code": "solver_budget_version_mismatch",
                                          "requested_version": version, "actual_version": 2}


@pytest.mark.parametrize("version", [None, 0, 1, 3])
def test_worker_rejects_solver_budget_mismatch_before_geometry(version):
    request = PolarRequest.model_validate({
        "airfoil": {"name": "bad-on-purpose", "coordinates": "not geometry"},
        "chord_lengths": [1], "speeds": [30], "aoa": {"angles": [0]},
        "resources": {"case_solver_allocations": [{"chord": 1, "speed": 30, "aoa_deg": 0, "limit_seconds": 6}]},
        "expected_solver_budget_version": 2,
    }).model_copy(update={"expected_solver_budget_version": version})
    with pytest.raises(RuntimeError, match="solver-budget capability mismatch"):
        jobs.execute_job("allocation-mismatch", request, store=JobStore())


def test_polar_submit_rejects_urans_recovery_cutover_before_queueing(
    client, naca0012_selig_text
):
    response = client.post(
        "/polars",
        json={
            "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
            "aoa": {"angles": [0]},
            "expected_urans_recovery_version": 1,
        },
    )

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail == {
        "code": "urans_recovery_version_mismatch",
        "requested_version": 1,
        "actual_version": URANS_RECOVERY_VERSION,
        "message": (
            "Engine URANS-recovery capability changed before submission: "
            f"requested v1, API is v{URANS_RECOVERY_VERSION}. "
            "Refresh capability and retry."
        ),
    }


def test_worker_rejects_urans_recovery_mismatch_before_geometry_or_solver(tmp_path):
    request = PolarRequest.model_validate(
        {
            "airfoil": {"name": "bad-on-purpose", "coordinates": "not geometry"},
            "aoa": {"angles": [0]},
            "expected_urans_recovery_version": 1,
        }
    )

    with pytest.raises(
        RuntimeError,
        match=f"requested v1, worker is v{URANS_RECOVERY_VERSION}",
    ):
        jobs.execute_job(
            "urans-recovery-capability-mismatch",
            request,
            store=JobStore(),
        )


def test_polar_submit_rejects_continuation_without_recovery_version_pin(
    client, naca0012_selig_text
):
    response = client.post(
        "/polars",
        json={
            "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
            "aoa": {"angles": [0]},
            "solver": {"force_transient": True},
            "continue_from": {
                "engine_job_id": "a" * 32,
                "case_slug": "c1_u10_a0",
            },
        },
    )

    assert response.status_code == 422
    assert "expected_urans_recovery_version" in response.text


def test_worker_rejects_unpinned_continuation_before_geometry_or_solver(
    naca0012_selig_text,
):
    valid = PolarRequest.model_validate(
        {
            "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
            "aoa": {"angles": [0]},
            "solver": {"force_transient": True},
            "continue_from": {
                "engine_job_id": "b" * 32,
                "case_slug": "c1_u10_a0",
            },
            "expected_urans_recovery_version": URANS_RECOVERY_VERSION,
        }
    )
    # Bypass model revalidation to prove the worker independently fails closed
    # before trying to parse deliberately invalid geometry.
    unsafe = valid.model_copy(
        update={
            "airfoil": AirfoilInput(
                name="bad-on-purpose",
                coordinates="not geometry",
            ),
            "expected_urans_recovery_version": None,
        }
    )

    with pytest.raises(
        RuntimeError,
        match="requires expected_urans_recovery_version",
    ):
        jobs.execute_job(
            "unpinned-continuation",
            unsafe,
            store=JobStore(),
        )


def test_api_queued_status_does_not_claim_worker_execution(tmp_path, naca0012_selig_text):
    from airfoilfoam.config import Settings

    store = JobStore(Settings(data_dir=tmp_path / "data"))
    request = PolarRequest.model_validate(
        {
            "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
            "aoa": {"angles": [0]},
            "expected_mesh_recovery_version": 2,
        }
    )
    store.create("queued-only", request)

    status = store.read_status("queued-only")
    assert status is not None
    assert status.state.value == "pending"
    assert status.mesh_recovery_version is None


def test_multi_speed_chord_produces_multiple_polars(client, fake_run_case, naca0012_selig_text):
    request = {
        "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
        "chord_lengths": [0.5, 1.0],
        "speeds": [20.0, 40.0],
        "aoa": {"start": 0, "stop": 4, "step": 2},
        "solver": {"write_images": []},
    }
    r = client.post("/polars", json=request)
    job_id = r.json()["job_id"]
    result = client.get(f"/jobs/{job_id}/result").json()
    assert len(result["polars"]) == 4  # 2 chords x 2 speeds
    for polar in result["polars"]:
        assert len(polar["points"]) == 3  # 0,2,4


def test_cold_case_parallel_publishes_result_before_completed_count(
    tmp_path, monkeypatch, fake_run_case, naca0012_selig_text
):
    """A finished cold case must publish evidence before advertising progress.

    The second case stays inside ``run_case`` until the first running partial is
    durably readable.  This proves both that cold case-parallel publication is
    per-future (not end-of-batch) and that ``completed_cases`` can never lead
    the result file consumed by the sweeper.
    """
    import threading

    from airfoilfoam.config import Settings
    from airfoilfoam.models import AoASpec, ResourceParams, SolverParams

    partial_written = threading.Event()
    slow_case_returned = threading.Event()
    count_observations: list[bool] = []
    partial_observations: list[bool] = []
    job_id = "cold-case-parallel-partial-order"

    def point_count(result: JobResult | None) -> int:
        if result is None:
            return 0
        return sum(len(polar.points) for polar in result.polars)

    class ObservingStore(JobStore):
        def write_status(self, status):
            if status.state is JobState.running and status.completed_cases == 1:
                visible = self.read_result(status.job_id)
                count_observations.append(
                    visible is not None
                    and visible.state is JobState.running
                    and point_count(visible) == 1
                )
            super().write_status(status)

        def write_result(self, result):
            super().write_result(result)
            if result.state is JobState.running and point_count(result) == 1:
                # Observe before waking the slow case: the partial was written
                # while its sibling future was still genuinely open.
                partial_observations.append(not slow_case_returned.is_set())
                partial_written.set()

    def controlled_run_case(
        case_dir,
        airfoil,
        spec,
        fluid,
        roughness,
        mesh_params,
        solver_params,
        mesher,
        runner,
        **_kwargs,
    ):
        if spec.aoa_deg == 1.0:
            assert partial_written.wait(timeout=5.0)
            slow_case_returned.set()
        return CaseOutcome(
            spec=spec,
            reynolds=100_000.0,
            cl=0.1 + spec.aoa_deg,
            cd=0.02,
            cm=0.0,
            cl_cd=(0.1 + spec.aoa_deg) / 0.02,
            converged=True,
        )

    monkeypatch.setattr(jobs, "run_case", controlled_run_case)
    settings = Settings(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        cpu_token_state_path=tmp_path / "cpu-tokens.json",
        worker_cpu_budget=2,
        case_concurrency=2,
        solver_processes=1,
    )
    store = ObservingStore(settings)
    request = PolarRequest(
        airfoil=AirfoilInput(
            name="naca0012",
            coordinates=naca0012_selig_text,
        ),
        aoa=AoASpec(angles=[0.0, 1.0]),
        solver=SolverParams(
            force_transient=True,
            warm_start=False,
            write_images=[],
        ),
        resources=ResourceParams(
            policy="case_parallel",
            cpu_budget=2,
            case_concurrency=2,
            solver_processes=1,
        ),
    )
    store.create(job_id, request)

    result = jobs.execute_job(
        job_id,
        request,
        store=store,
        settings=settings,
    )

    assert partial_observations == [True]
    # More than one status callback may legitimately persist the same
    # completed count while the sibling remains open; every such snapshot
    # must observe the already-published partial.
    assert count_observations
    assert all(count_observations)
    assert result.state is JobState.completed
    assert point_count(result) == 2


def test_cold_case_parallel_serializes_status_context_writes(
    tmp_path, monkeypatch, fake_run_case, naca0012_selig_text
):
    """Concurrent case callbacks must not tear the singular status snapshot.

    ``JobStatus`` intentionally keeps one representative active case for
    compatibility.  More than one cold future can report phase progress at the
    same instant, so mutation of the shared status context and its persisted
    snapshot must be serialized.  This fixture forces two callbacks to enter
    together and makes an overlapping store write deterministic.
    """
    import threading
    import time

    from airfoilfoam.config import Settings
    from airfoilfoam.models import AoASpec, JobPhase, ResourceParams, SolverParams

    callback_barrier = threading.Barrier(2)
    write_guard = threading.Lock()
    concurrent_writes = 0
    max_concurrent_writes = 0
    observed_pairs: list[tuple[str | None, float | None]] = []

    class ObservingStore(JobStore):
        def write_status(self, status):
            nonlocal concurrent_writes, max_concurrent_writes
            if (
                status.state is JobState.running
                and status.message == "parallel observability probe"
            ):
                with write_guard:
                    concurrent_writes += 1
                    max_concurrent_writes = max(max_concurrent_writes, concurrent_writes)
                # Keep the first writer inside the persistence boundary long
                # enough for its sibling to expose an absent status lock.
                time.sleep(0.05)
                observed_pairs.append((status.active_case_slug, status.active_aoa_deg))
                try:
                    return super().write_status(status)
                finally:
                    with write_guard:
                        concurrent_writes -= 1
            return super().write_status(status)

    def controlled_run_case(
        case_dir,
        airfoil,
        spec,
        fluid,
        roughness,
        mesh_params,
        solver_params,
        mesher,
        runner,
        **kwargs,
    ):
        callback_barrier.wait(timeout=5.0)
        kwargs["phase_progress"](
            JobPhase.solving_urans,
            spec.aoa_deg,
            spec.slug,
            "pimpleFoam",
            "parallel observability probe",
        )
        return CaseOutcome(
            spec=spec,
            reynolds=100_000.0,
            cl=0.1 + spec.aoa_deg,
            cd=0.02,
            cm=0.0,
            cl_cd=(0.1 + spec.aoa_deg) / 0.02,
            converged=True,
        )

    monkeypatch.setattr(jobs, "run_case", controlled_run_case)
    settings = Settings(
        data_dir=tmp_path / "data",
        cache_dir=tmp_path / "cache",
        cpu_token_state_path=tmp_path / "cpu-tokens.json",
        worker_cpu_budget=2,
        case_concurrency=2,
        solver_processes=1,
    )
    store = ObservingStore(settings)
    request = PolarRequest(
        airfoil=AirfoilInput(name="naca0012", coordinates=naca0012_selig_text),
        aoa=AoASpec(angles=[-5.0, -4.0]),
        solver=SolverParams(force_transient=True, warm_start=False, write_images=[]),
        resources=ResourceParams(
            policy="case_parallel",
            cpu_budget=2,
            case_concurrency=2,
            solver_processes=1,
        ),
    )
    store.create("cold-parallel-status-lock", request)

    result = jobs.execute_job(
        "cold-parallel-status-lock",
        request,
        store=store,
        settings=settings,
    )

    expected = {(spec.slug, spec.aoa_deg) for spec in request.cases()}
    assert set(observed_pairs) == expected
    assert max_concurrent_writes == 1
    assert result.state is JobState.completed


def test_job_not_found(client):
    assert client.get("/jobs/doesnotexist").status_code == 404


def test_job_status_preserves_actual_budget_observation_time(client, naca0012_selig_text):
    from datetime import datetime, timezone
    from airfoilfoam.models import SolverBudgetProgress

    store = JobStore()
    job_id = "budget-observation"
    store.create(job_id, PolarRequest(airfoil=AirfoilInput(name="budget", coordinates=naca0012_selig_text), aoa={"angles": [-2, 0]}))
    assert store.read_status(job_id).requested_engine == OPENCFD_2606_IDENTITY
    assert store.read_request(job_id).expected_engine is None
    progress = SolverBudgetProgress(version=1, job_id=job_id, observed_at=datetime(2026, 9, 6, tzinfo=timezone.utc), cases=[{
        "chord": 1, "speed": 30, "aoa_deg": -2, "solver_active_seconds": 8.25,
        "limit_seconds": 900, "solver_running": True,
    }])
    store.write_runtime_heartbeat(job_id, 1234, 1, solver_budget_progress=progress)
    before = store.read_status(job_id).updated_at
    response = client.get(f"/jobs/{job_id}")
    assert response.status_code == 200
    assert response.json()["solver_budget_progress"] == progress.model_dump(mode="json")
    assert response.json()["solver_budget_error"] is None
    assert store.read_status(job_id).updated_at == before
    assert store.read_status(job_id).solver_budget_progress is None
    assert store.read_result(job_id) is None
    with pytest.raises(ValueError, match="another job"):
        store.write_runtime_heartbeat("another-job", 1234, 1, solver_budget_progress=progress)


@pytest.mark.parametrize("corruption", ["identity", "version", "missing_version", "nonfinite", "duplicate", "timezone"])
def test_invalid_budget_progress_is_unavailable_not_zero(client, naca0012_selig_text, corruption):
    import json

    store = JobStore()
    job_id = f"bad-budget-{corruption}"
    store.create(job_id, PolarRequest(airfoil=AirfoilInput(name="budget", coordinates=naca0012_selig_text), aoa={"angles": [-2, 0]}))
    progress = {"version": 1, "job_id": job_id, "observed_at": "2026-09-06T00:00:00Z", "cases": [{
        "chord": 1, "speed": 30, "aoa_deg": 0, "solver_active_seconds": 8.25,
        "limit_seconds": 900, "solver_running": True,
    }]}
    if corruption == "identity":
        progress["job_id"] = "another-job"
    elif corruption == "version":
        progress["version"] = 2
    elif corruption == "missing_version":
        del progress["version"]
    elif corruption == "nonfinite":
        progress["cases"][0]["solver_active_seconds"] = float("inf")
    elif corruption == "duplicate":
        progress["cases"].append(dict(progress["cases"][0]))
    else:
        progress["observed_at"] = "2026-09-06T00:00:00"
    store._write_json_atomic(store.job_dir(job_id) / "runtime.json", json.dumps({
        "job_id": job_id, "solver_budget_progress": progress,
    }))
    response = client.get(f"/jobs/{job_id}")
    assert response.status_code == 200
    assert response.json()["solver_budget_progress"] is None
    assert response.json()["solver_budget_error"]


def test_completed_worker_keeps_budget_observation_without_inventing_unexecuted_case_time(client, fake_run_case, naca0012_selig_text):
    response = client.post("/polars", json={
        "airfoil": {"name": "budget-worker", "coordinates": naca0012_selig_text},
        "chord_lengths": [1], "speeds": [30], "aoa": {"angles": [0]},
        "resources": {"case_solver_budget_seconds": 900},
        "solver": {"n_iterations": 100, "write_images": []},
    })
    assert response.status_code == 202
    status = client.get(f"/jobs/{response.json()['job_id']}").json()
    assert status["state"] == "completed"
    assert status["solver_budget_progress"]["job_id"] == response.json()["job_id"]
    assert status["requested_engine"] == OPENCFD_2606_IDENTITY.model_dump(mode="json")
    # All requested angles are registered before meshing. The stand-in
    # completes the case without ever starting an OpenFOAM process.
    assert status["solver_budget_progress"]["cases"] == [{
        "chord": 1.0,
        "speed": 30.0,
        "aoa_deg": 0.0,
        "solver_active_seconds": 0.0,
        "limit_seconds": 900.0,
        "solver_running": False,
    }]
    assert status["solver_budget_progress"]["observed_at"]
    assert status["solver_budget_error"] is None


def test_stable_execution_submission_is_idempotent_and_conflicts_on_changed_scope(client, fake_run_case, naca0012_selig_text, monkeypatch):
    from uuid import uuid4
    from airfoilfoam import tasks

    calls = []
    original = tasks.run_polar.apply_async

    def enqueue(*args, **kwargs):
        calls.append(kwargs["task_id"])
        return original(*args, **kwargs)

    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    identity = str(uuid4())
    request = {"execution_id": identity, "airfoil": {"name": "stable-n12", "coordinates": naca0012_selig_text},
               "aoa": {"angles": [0]}, "solver": {"n_iterations": 100, "write_images": []}}
    first = client.post("/polars", json=request)
    assert first.status_code == 202 and first.json()["job_id"] == identity
    assert first.json()["state"] == "completed"
    replay = client.post("/polars", json=request)
    assert replay.status_code == 202 and replay.json() == first.json()
    assert calls == [identity]
    conflict = client.post("/polars", json={**request, "aoa": {"angles": [1]}})
    assert conflict.status_code == 409 and conflict.json()["detail"]["code"] == "execution_identity_conflict"
    assert calls == [identity]


@pytest.mark.parametrize("inventory_readable", [True, False])
@pytest.mark.parametrize("registered", [True, False])
def test_stable_queued_cancellation_fences_replay_without_solver_evidence(client, naca0012_selig_text, monkeypatch, inventory_readable, registered):
    from types import SimpleNamespace
    from uuid import uuid4
    from airfoilfoam import tasks
    from airfoilfoam.execution_stop import execution_stop_proof

    identity = str(uuid4())
    calls = []

    def enqueue(*_args, **kwargs):
        calls.append(kwargs["task_id"])
        return SimpleNamespace(id=kwargs["task_id"])

    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    monkeypatch.setattr(celery_app.control, "revoke", lambda *_args, **_kwargs: None)
    store = JobStore()
    def inventory(job_id, *, strict):
        assert job_id == identity and strict is True
        if not inventory_readable:
            raise PermissionError("isolated unreadable worker inventory")
        return []

    monkeypatch.setattr(store, "job_processes", inventory)
    from airfoilfoam import worker_control
    def worker_control_receipt(action, job_id, _pool, _engine):
        proof = execution_stop_proof(store, job_id)
        return {"stop_proof": proof} if action == "reap" else proof
    monkeypatch.setattr(worker_control, "request_worker_control", worker_control_receipt)
    request = {"execution_id": identity, "airfoil": {"name": "queued-n12", "coordinates": naca0012_selig_text}, "aoa": {"angles": [0]}, "expected_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json")}
    if registered:
        submitted = client.post("/polars", json=request)
        assert submitted.status_code == 202 and submitted.json()["state"] == "pending"
        cancelled = client.post(f"/jobs/{identity}/cancel")
    else:
        assert client.post(f"/jobs/{identity}/cancel").status_code == 404
        cancelled = client.post(f"/jobs/{identity}/cancel", json={"expected_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json")})
    assert cancelled.status_code == 200
    assert cancelled.json()["execution_stopped"] is inventory_readable
    if not inventory_readable:
        assert cancelled.json()["stop_proof"]["error"] == "isolated unreadable worker inventory"
    replay = client.post("/polars", json=request)
    assert replay.status_code == 409 and replay.json()["detail"]["code"] == "execution_cancelled"
    assert calls == ([identity] if registered else [])
    assert store.read_result(identity) is None
    assert not (store.job_dir(identity) / ".execution-owner.json").exists()
    if not registered:
        assert not store.job_dir(identity).exists()
        cancellation_receipt = json.loads((store.submission_dir(identity) / ".submission-cancelled.json").read_text())
        assert cancellation_receipt["never_started"] is True
        if inventory_readable:
            assert cancelled.json()["stop_proof"]["ownership_basis"] == "never_started_cancellation_fence"
        replay_proof = client.post(f"/jobs/{identity}/execution-stop-proof")
        assert replay_proof.status_code == 200
        if inventory_readable:
            assert replay_proof.json()["ownership_basis"] == "never_started_cancellation_fence"


def test_cancel_terminalizes_partial_result_without_discarding_polars():
    store = JobStore()
    job_id = "cancel-partial-result"
    store.job_dir(job_id).mkdir(parents=True, exist_ok=True)
    store.write_result(JobResult(job_id=job_id, state=JobState.running, polars=[]))

    changed = store.terminalize_cancelled_result(job_id, "worker lost")

    result = store.read_result(job_id)
    assert changed is True
    assert result is not None
    assert result.state is JobState.cancelled
    assert result.message == "worker lost"


@pytest.mark.parametrize("invalid", ["identity", "pool", "missing_engine"])
def test_unregistered_cancellation_validates_scope_before_creating_a_tombstone(client, invalid):
    from uuid import uuid4

    identity = "not-a-uuid" if invalid == "identity" else str(uuid4())
    payload = {"expected_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json")}
    if invalid in {"pool", "missing_engine"}:
        payload["expected_execution_pool"] = "unrelated-execution-pool"
    if invalid == "missing_engine":
        del payload["expected_engine"]
    response = client.post(f"/jobs/{identity}/cancel", json=payload)
    assert response.status_code == (409 if invalid == "pool" else 422)
    assert not JobStore().exists(identity)


def test_cancel_does_not_overwrite_terminal_result():
    store = JobStore()
    job_id = "cancel-completed-result"
    store.job_dir(job_id).mkdir(parents=True, exist_ok=True)
    store.write_result(JobResult(job_id=job_id, state=JobState.completed, polars=[]))

    assert store.terminalize_cancelled_result(job_id) is False
    assert store.read_result(job_id).state is JobState.completed


def test_runtime_endpoint_reports_unreadable_status(client):
    store = JobStore()
    job_id = "runtime-broken-status"
    job_dir = store.job_dir(job_id)
    job_dir.mkdir(parents=True, exist_ok=True)
    (job_dir / "status.json").write_text("")

    body = client.post("/jobs/runtime", json={"job_ids": [job_id]}).json()
    row = body["jobs"][0]
    assert row["job_id"] == job_id
    assert row["exists"] is True
    assert row["status_readable"] is False
    assert "empty JSON" in row["status_error"]
    assert row["has_result"] is False
    assert row["process_count"] == 0
    assert client.get(f"/jobs/{job_id}").status_code == 409


def test_runtime_endpoint_reports_typed_continuation_failure(client):
    store = JobStore()
    job_id = "runtime-continuation-permanent"
    store.job_dir(job_id).mkdir(parents=True, exist_ok=True)
    store.write_status(
        JobStatus(
            job_id=job_id,
            state=JobState.failed,
            message="continuation_source_permanent: archive checksum mismatch",
            continuation_failure_kind=ContinuationFailureKind.permanent,
        )
    )
    store.write_result(
        JobResult(
            job_id=job_id,
            state=JobState.failed,
            polars=[],
            message="continuation_source_permanent: archive checksum mismatch",
            continuation_failure_kind=ContinuationFailureKind.permanent,
        )
    )

    body = client.post("/jobs/runtime", json={"job_ids": [job_id]}).json()
    row = body["jobs"][0]
    assert row["status_failure_disposition"] is None
    assert row["status_continuation_failure_kind"] == "permanent"
    assert row["result_failure_disposition"] is None
    assert row["result_continuation_failure_kind"] == "permanent"


def test_file_traversal_blocked(client, fake_run_case, naca0012_selig_text):
    request = {
        "airfoil": {"name": "n12", "coordinates": naca0012_selig_text},
        "aoa": {"angles": [0]}, "solver": {"write_images": []},
    }
    job_id = client.post("/polars", json=request).json()["job_id"]
    r = client.get(f"/jobs/{job_id}/files/../../../etc/passwd")
    assert r.status_code in (400, 404)


@pytest.fixture
def covered_strip_job(tmp_path, monkeypatch):
    """An exact remote-sweep job with a real, fully authenticated local tar."""
    import hashlib
    import io
    import tarfile

    from airfoilfoam.api import main as api_main
    from airfoilfoam.config import get_settings

    settings = get_settings().model_copy(update={"data_dir": tmp_path})
    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    job_id = "covered-strip-remote-sweep"
    root = settings.job_dir(job_id)
    case = root / "cases/c1_u25"

    def write(path, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    write(root / "request.json", json.dumps({"execution_id": job_id}).encode())
    write(root / "status.json", json.dumps({"job_id": job_id, "state": "completed"}).encode())
    write(root / "result.json", json.dumps({"job_id": job_id, "state": "completed", "polars": []}).encode())
    write(root / "meshes/c1/constant/polyMesh/points", b"exact shared mesh")
    (case / "constant").mkdir(parents=True)
    (case / "constant/polyMesh").symlink_to(root / "meshes/c1/constant/polyMesh", target_is_directory=True)
    members = {}
    for relative, member, payload in (
        ("0/U", "time_directories/0/U", b"initial field"),
        ("141/U", "time_directories/141/U", b"latest field"),
        ("system/controlDict", "openfoam/system/controlDict", b"solver dictionary"),
    ):
        write(case / relative, payload)
        members[member] = payload
    members["openfoam/constant/polyMesh/points"] = (case / "constant/polyMesh/points").read_bytes()
    media = write(case / "a0/images/velocity_magnitude.png", b"\x89PNG\r\n\x1a\nfixture-media")
    evidence = case / "a0/evidence"
    manifest = json.dumps({
        "casePath": str(case), "postPath": str(case),
        "files": [
            {"path": name, "byteSize": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
            for name, payload in members.items()
        ],
    }).encode()
    write(evidence / "evidence_manifest.json", manifest)
    archive_path = evidence / "openfoam_evidence.tar.gz"
    with tarfile.open(archive_path, "w:gz", format=tarfile.PAX_FORMAT) as archive:
        for name, payload in {"evidence_manifest.json": manifest, **members}.items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))

    def snapshot():
        return {
            path.relative_to(root).as_posix(): (
                ("link", str(path.readlink())) if path.is_symlink()
                else ("directory", None) if path.is_dir()
                else ("file", path.read_bytes())
            )
            for path in root.rglob("*") if path.name != ".execute.lock"
        }

    yield TestClient(api_main.create_app()), job_id, root, case, media, snapshot


@pytest.mark.usefixtures("strip_archive_scratch")
@pytest.mark.parametrize("route", ["strip", "strip-covered-v1"])
@pytest.mark.parametrize("uncovered_path", ["7/U", "processor0/141/U", "transient_a13/0.1/U"])
def test_covered_strip_api_refuses_before_mutation_then_retries_same_job(covered_strip_job, route, uncovered_path):
    api, job_id, root, case, media, snapshot = covered_strip_job
    uncovered = case / uncovered_path
    uncovered.parent.mkdir(parents=True)
    uncovered.write_bytes(b"unarchived earlier, partitioned or partial solver state")
    before = snapshot()
    refused = api.post(f"/jobs/{job_id}/{route}", json={"keep_case_state": False})
    assert refused.status_code == 409
    assert "no exact authenticated archive coverage" in refused.json()["detail"]
    assert snapshot() == before
    assert not (root / ".stripped.json").exists()

    # Remove only the deliberately uncovered test input. The original archive,
    # terminal result and media stay in place throughout the same retry journey.
    uncovered.unlink()
    response = api.post(f"/jobs/{job_id}/{route}", json={"keep_case_state": False})
    assert response.status_code == 200
    assert response.json()["covered_strip_version"] == 1
    assert response.json()["job_id"] == job_id
    assert response.json()["kept_case_state"] is False
    assert response.json()["bytes_freed"] > 0
    assert response.json()["unknown_entries"] == []
    assert not (root / "meshes").exists()
    assert not (case / "0").exists() and not (case / "141").exists()
    assert (root / "result.json").read_bytes() == before["result.json"][1]
    stored_media = api.get(f"/jobs/{job_id}/files/{media.relative_to(root).as_posix()}")
    assert stored_media.status_code == 200 and stored_media.content == media.read_bytes()
    repeated = api.post(f"/jobs/{job_id}/{route}", json={"keep_case_state": False})
    assert repeated.status_code == 200
    assert repeated.json()["no_op"] is True
    assert repeated.json()["covered_strip_version"] == 1
    assert repeated.json()["bytes_freed"] == 0


@pytest.mark.parametrize("route", ["strip", "strip-covered-v1"])
@pytest.mark.parametrize("running_source", ["status.json", "result.json"])
def test_covered_strip_api_keeps_the_execution_lock_and_running_guard(covered_strip_job, route, running_source):
    import fcntl

    api, job_id, root, _case, _media, snapshot = covered_strip_job
    before = snapshot()
    with (root / ".execute.lock").open("a+") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        response = api.post(f"/jobs/{job_id}/{route}", json={})
        assert response.status_code == 409
        assert ".execute.lock is held" in response.json()["detail"]
        assert snapshot() == before

    (root / running_source).write_text(json.dumps({"job_id": job_id, "state": "running"}))
    before = snapshot()
    response = api.post(f"/jobs/{job_id}/{route}", json={})
    assert response.status_code == 409
    assert f"{running_source} state is running" in response.json()["detail"]
    assert snapshot() == before
    assert api.post(f"/jobs/missing-covered-strip/{route}", json={}).status_code == 404


@pytest.mark.parametrize("route", ["strip", "strip-covered-v1"])
def test_covered_strip_api_preserves_case_state_without_requiring_full_coverage(covered_strip_job, route):
    api, job_id, root, case, _media, _snapshot = covered_strip_job
    uncovered = case / "7/U"
    uncovered.parent.mkdir()
    uncovered.write_bytes(b"unarchived continuation state")
    response = api.post(f"/jobs/{job_id}/{route}", json={"keep_case_state": True})
    assert response.status_code == 200
    assert response.json()["covered_strip_version"] == 1
    assert response.json()["kept_case_state"] is True
    assert uncovered.read_bytes() == b"unarchived continuation state"
    assert (root / "meshes/c1/constant/polyMesh/points").read_bytes() == b"exact shared mesh"


@pytest.fixture
def rho_tail_request(fast_wake_request):
    from test_rans_hold_continuation import reviewed_rho_air

    gas, state = reviewed_rho_air()
    request = fast_wake_request
    for slot in ("mesh", "urans_mesh", "urans_precalc_mesh"):
        request[slot]["mesher"] = "blockmesh-cgrid"
    request["solver"].update(fast_rho_tail_version=1, flow_solver_family="rhoSimpleFoam",
                             turbulent_prandtl=0.85, n_iterations=2300)
    request["resources"]["case_solver_budget_seconds"] = 900
    request.update(speeds=[166], flow_state=state.model_dump(), fluid={
        "gas": gas.model_dump(), "density": gas.density(state),
        "kinematic_viscosity": gas.dynamic_viscosity(288.15) / gas.density(state),
    })
    return request


@pytest.mark.parametrize("speed,version", [(90, 1), (166, 1), (90, 2)])
def test_fast_rho_tail_pinned_gateway_worker_and_generator(
    client, rho_tail_request, speed, version, tmp_path, monkeypatch,
):
    from types import SimpleNamespace
    from airfoilfoam import fast_rho_tail_admission as pilot, tasks, worker_control
    from airfoilfoam.case.compressible import CompressibleCaseBuilder
    from airfoilfoam.meshing.base import BoundaryPatch
    from airfoilfoam.pipeline import _steady_rans_params

    payload = rho_tail_request
    payload["speeds"] = [speed]
    payload["solver"]["fast_rho_tail_version"] = version
    request = PolarRequest.model_validate(payload)
    foil = jobs.load_airfoil(request.airfoil.name, request.airfoil.coordinates, None, request.airfoil.format)
    job = str(request.execution_id)
    monkeypatch.setattr(pilot, "rho_tail_available", lambda: False)
    assert client.post("/polars", json=payload).status_code == 422
    with pytest.raises(ValueError, match="archived (hold|field)"):
        jobs.execute_job(job, request)
    assert not JobStore().exists(job)
    # This fixture is independent of the separately versioned native parser.
    monkeypatch.setattr(pilot, "rho_tail_available", lambda: True)
    calls = []

    def enqueue(**kwargs):
        assert kwargs["task_id"] == job
        assert PolarRequest.model_validate_json(kwargs["args"][1]) == request
        calls.append("dispatch")
        return SimpleNamespace(id=job)

    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    def unavailable(*_):
        raise RuntimeError("legacy worker")
    monkeypatch.setattr(worker_control, "require_fast_rho_tail_workers", unavailable)
    refused = client.post("/polars", json=payload)
    assert refused.status_code == 409 and refused.json()["detail"]["code"] == "fast_rho_tail_version_mismatch"
    assert not JobStore().exists(job)
    monkeypatch.setattr(worker_control, "require_fast_rho_tail_workers", lambda *args: calls.append(args[2]))
    assert client.post("/polars", json=payload).status_code == 202
    assert client.post("/polars", json=payload).status_code == 202
    assert calls == [version, "dispatch"]
    other = dict(payload, solver=dict(payload["solver"], fast_rho_tail_version=3-version))
    if speed == 90:
        assert client.post("/polars", json=other).status_code == 409
        assert calls == [version, "dispatch"]
    store = JobStore()
    assert store.read_request(job) == request
    from airfoilfoam.openfoam.runner import InfrastructureError
    existing = store.job_dir(job) / "cases" / "prior"
    existing.parent.mkdir(parents=True, exist_ok=True)
    existing.write_bytes(b"retained")
    monkeypatch.setattr(jobs, "get_runner", lambda *_: pytest.fail("unexpected CFD"))
    with pytest.raises(InfrastructureError, match="fresh job"):
        jobs.execute_job(job, request, store=store)
    assert existing.read_bytes() == b"retained"
    original = request.solver.model_copy(update={"fast_rho_tail_version": None, "n_iterations": 1500})
    assert "fast_rho_tail_version" not in original.model_dump()
    for params, cap in ((original, 1500), (request.solver, 2300)):
        directory = tmp_path / str(cap)
        CompressibleCaseBuilder(
            airfoil=foil, patches=[BoundaryPatch("airfoil", "wall"), BoundaryPatch("inlet", "inlet"),
                BoundaryPatch("outlet", "outlet"), BoundaryPatch("frontAndBack", "empty")],
            mesh_params=request.mesh, spec=request.cases()[0], fluid=request.fluid,
            roughness=request.roughness, solver=_steady_rans_params(params, 600), gas=request.fluid.gas,
            state=request.flow_state, solver_family="rhoSimpleFoam", turbulent_prandtl=0.85,
        ).write(directory)
        control = " ".join((directory / "system/controlDict").read_text().split())
        assert f"endTime {cap};" in control and f"writeInterval {cap};" in control
        numerical = json.loads((directory / "constant/numericalExecution.json").read_text())
        if cap == 2300:
            assert numerical["fast_rho_tail"]["recipe_id"] == f"openfoam-fast-rho-tail-v{version}"
            assert numerical["fast_rho_tail"]["version"] == version
            assert numerical["fast_rho_tail"]["maximum_iterations"] == cap
            assert numerical["fast_rho_tail"]["maximum_solver_seconds"] == 900
        else:
            assert "fast_rho_tail" not in numerical
    for name in ("fvSolution", "fvSchemes"):
        assert (tmp_path / "1500/system" / name).read_bytes() == (tmp_path / "2300/system" / name).read_bytes()
    solution = " ".join((tmp_path / "2300/system/fvSolution").read_text().split())
    assert "p 0.3;" in solution and "U 0.3;" in solution


@pytest.mark.parametrize("changes", [
    {"speeds": [91]}, {"speeds": [167]}, {"speeds": [170.3]}, {"speeds": [90, 166]},
    {"aoa": {"angles": [-5, 0]}}, {"resources": {"case_solver_budget_seconds": 901}},
    {"resources": {"solver_processes": 2}}, {"solver": {"fast_rho_tail_version": True}},
    {"solver": {"fast_rho_tail_version": None}}, {"solver": {"fast_rho_tail_version": 2}},
    {"solver": {"n_iterations": 2301}},
    {"solver": {"n_iterations": 1500}}, {"solver": {"compressible_transonic": True}},
    {"solver": {"compressible_density_subsonic": True}}, {"solver": {"momentum_scheme": "upwind"}},
    {"solver": {"convergence_tolerance": 1e-3}}, {"solver": {"compressible_pressure_min_factor": 0.3}},
    {"solver": {"compressible_pressure_solver": "PBiCGStab"}}, {"solver": {"compressible_energy_relaxation": 0.5}},
    {"solver": {"force_transient": True}}, {"solver": {"transient_fallback": True}},
    {"solver": {"flow_solver_family": "rhoPimpleFoam"}}, {"solver": {"flow_solver_family": "simpleFoam"}},
    {"mesh": {"n_surface": 83}}, {"expected_execution_pool": "other"},
])
def test_fast_rho_tail_refuses_drift(client, rho_tail_request, changes, monkeypatch):
    from airfoilfoam import fast_rho_tail_admission as pilot, tasks
    monkeypatch.setattr(pilot, "rho_tail_available", lambda: True)
    monkeypatch.setattr(tasks.run_polar, "apply_async", lambda **_: pytest.fail("unexpected enqueue"))
    for key, value in changes.items():
        if isinstance(value, dict):
            rho_tail_request[key].update(value)
        else:
            rho_tail_request[key] = value
    assert client.post("/polars", json=rho_tail_request).status_code in (409, 422)
    assert not JobStore().exists(rho_tail_request["execution_id"])

@pytest.fixture
def gas_selector_request(rho_tail_request, sharp_naca0012_selig_text):
    from airfoilfoam.airfoil import parse_airfoil

    request = rho_tail_request
    request["airfoil"] = dict(name="NACA 0012", points=parse_airfoil(sharp_naca0012_selig_text).tolist())
    del request["solver"]["fast_rho_tail_version"]
    request["solver"]["fast_gas_selector_version"] = 1
    return request


@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("reverse,scale,reflect", [
    (False, 1, 1), (True, 1, 1), (False, 7, -1), (True, 0.125, -1),
])
def test_selector_refuses_explicit_vertical_closure_on_real_bacj(
    client, gas_selector_request, reverse, scale, reflect, version,
):
    from airfoilfoam.airfoil import parse_airfoil

    source = Path(__file__).parents[1] / "packages/db/seed/selig-database/bacj.dat"
    points = parse_airfoil(source.read_text()).tolist()
    assert len(points) == 100 and points[0] == points[-1] == [1, 0.00095]
    assert points[-2] == [1, -0.00041]
    request = gas_selector_request
    request["solver"]["fast_gas_selector_version"] = version
    request["airfoil"] = dict(name="BACJ", points=[
        [x * scale, reflect * y * scale] for x, y in (points[::-1] if reverse else points)
    ])
    parsed = PolarRequest.model_validate(request)
    before = parsed.model_dump_json()
    assert client.post("/polars", json=request).status_code == 422
    with pytest.raises(ValueError, match="sharp geometry"):
        jobs.execute_job(str(parsed.execution_id), parsed)
    assert parsed.model_dump_json() == before
    assert not JobStore().exists(str(parsed.execution_id))


@pytest.mark.parametrize("scope,change", [
    ("solver", {"fast_rho_tail_version": 1}), ("solver", {"fast_gas_selector_version": True}),
    ("solver", {"fast_gas_selector_version": None}), ("solver", {"fast_gas_selector_version": 3}),
    ("solver", {"fast_gas_selector_version": "2"}), ("solver", {"fast_gas_selector_version": 2.0}),
    ("solver", {"n_iterations": 1500}), ("solver", {"momentum_scheme": "upwind"}),
    ("solver", {"flow_solver_family": "simpleFoam"}), ("solver", {"transient_fallback": True}),
    ("mesh", {"mesher": "blockmesh-cgrid-fast-wake-v1"}),
    ("mesh", {"mesher": "blockmesh-cgrid-segmented-normal-20"}),
    ("mesh", {"n_surface": 168}), ("urans_mesh", {"n_wake": 80}),
    ("resources", {"case_solver_budget_seconds": 901}), ("resources", {"solver_processes": 2}),
    ("aoa", {"angles": [-5, 0]}), ("flow_state", {"pressure_pa": 101326}),
    (None, {"speeds": [91]}), (None, {"execution_id": None}), (None, {"expected_solver_budget_version": None}),
])
@pytest.mark.parametrize("version", [1, 2])
def test_selector_refuses_incompatible_envelopes(client, gas_selector_request, scope, change, version):
    payload = gas_selector_request
    payload["solver"]["fast_gas_selector_version"] = version
    (payload[scope] if scope else payload).update(change)
    assert client.post("/polars", json=payload).status_code == 422


@pytest.mark.parametrize("axis", [0, 1])
def test_selector_requires_both_exact_source_endpoints(client, gas_selector_request, axis):
    payload = gas_selector_request
    payload["airfoil"]["points"][-1][axis] += 1e-12
    assert client.post("/polars", json=payload).status_code == 422


@pytest.mark.parametrize("version", [1, 2])
def test_selector_gateway_pins_the_cold_execution(client, gas_selector_request, monkeypatch, version):
    from types import SimpleNamespace
    from airfoilfoam import fast_gas_selector_admission as pilot, tasks, worker_control
    from airfoilfoam.openfoam.runner import InfrastructureError

    payload = gas_selector_request
    payload["solver"]["fast_gas_selector_version"] = version
    request = PolarRequest.model_validate(payload)
    job = str(request.execution_id)
    store = JobStore()
    with monkeypatch.context() as m:
        m.setattr(pilot, "gas_selector_available", lambda: False)
        assert client.post("/polars", json=payload).status_code == 422
        with pytest.raises(ValueError, match="archived hold"):
            jobs.execute_job(job, request)
    assert not store.exists(job)
    calls = []

    def enqueue(**kwargs):
        assert kwargs["task_id"] == job
        assert PolarRequest.model_validate_json(kwargs["args"][1]) == request
        calls.append("dispatch")
        return SimpleNamespace(id=job)

    def unavailable(*_):
        raise RuntimeError("legacy worker")

    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    monkeypatch.setattr(worker_control, "require_fast_gas_selector_workers", unavailable)
    refused = client.post("/polars", json=payload)
    assert refused.status_code == 409 and refused.json()["detail"]["code"] == "fast_gas_selector_version_mismatch"
    assert not store.exists(job)
    monkeypatch.setattr(worker_control, "require_fast_gas_selector_workers", lambda *args: calls.append(args[2]))
    assert client.post("/polars", json=payload).status_code == 202
    assert client.post("/polars", json=payload).status_code == 202
    assert calls == [version, "dispatch"]
    changed = dict(payload, solver=dict(payload["solver"], fast_gas_selector_version=3 - version))
    assert client.post("/polars", json=changed).status_code == 409
    assert calls == [version, "dispatch"]
    assert store.read_request(job) == request
    monkeypatch.setattr(jobs, "get_runner", lambda *_: pytest.fail("unexpected solve"))
    with pytest.raises(InfrastructureError, match="registered execution"):
        jobs.execute_job(job, request.model_copy(update={"speeds": [90.0]}), store=store)
    existing = store.job_dir(job) / "cases" / "prior"
    existing.parent.mkdir()
    existing.write_bytes(b"retained")
    with pytest.raises(InfrastructureError, match="fresh job"):
        jobs.execute_job(job, request, store=store)
    assert existing.read_bytes() == b"retained"


@pytest.mark.parametrize("speed,peaks,fault,selected", [
    (90, [305], None, "stock"),
    (166, [318], None, "stock"),
    (90, [318], None, None),                     # below ambient sound speed, above local
    (90, [350], None, None),
    (90, ["sonic"], None, None),
    (90, ["nan"], None, None),
    (90, ["inf"], None, None),
    (90, [250], "crossflow", None),              # second component makes the vector sonic
    (90, [305], "missing_stock_gate", "stock"),
    (90, [305], "changed_stock_gate", "stock"),
    (90, [900, 305], "changed_replacement_gate", "segmented"),
    (90, [900, "sonic"], None, None),
    (90, [900, "nan"], None, None),
    (166, [900, 318], None, "segmented"),        # 318 < local sonic only at 166
    (90, [900, 318], None, None),
    (90, [900, 900], None, None),
    (90, [900], "potential_exit", None),
    (90, [], "recovered_mesh", None),
    (90, [], "negative_volume", None),
    (90, [900, 305], "bound", "segmented"),
    (90, [900, 305], "pressure", "segmented"),
    (90, [305], "early_min", "stock"),
    (166, [900, 318], "early_max", "segmented"),
    (90, [900, 305], "early_hash", "segmented"),
    (90, [305], "early_material", "stock"),
    (90, [900, 305], "rho_exit", "segmented"),
    (90, [900], "receipt", None),
    (90, [900, 305], "stock_hash", "segmented"),
    (90, [305], "selection_hash", "stock"),
    (90, [305], "selection_bytes", "stock"),
    (90, [900, 305], "hold_restart", "segmented"),
    (90, [305], "final_sonic", "stock"),
    (90, [900, 305], "final_supersonic", "segmented"),
])
def test_gas_selector_single_physical_trajectory(
    tmp_path, monkeypatch, gas_selector_request, speed, peaks, fault, selected,
):
    _gas_trajectory(tmp_path, monkeypatch, gas_selector_request, speed, peaks, fault, selected)


@pytest.mark.parametrize("speed,peaks,fault,selected", [
    (90, [305], None, "stock"),
    (166, [318], None, "stock"),
    (90, [900, 305], None, "segmented"),  # independent enthalpy decision
    (90, [318, 305], None, "segmented"),  # subsonic at ambient T but sonic at the conserved h
    (90, [400, 305], "hold_restart", "segmented"),
    (166, [400, 318], None, "segmented"),
    (90, [400, 900], None, None),
    (90, [400, "sonic"], None, None),
    (90, [400, "nan"], None, None),
    (90, ["inf"], None, None),
    (90, [400], "potential_exit", None),
    (90, [400], "receipt", None),
    (90, [], "recovered_mesh", None),
    (90, [], "negative_volume", None),
    (90, [400], "prior_physical", None),
    (90, [400], "missing_v2_refusal", None),
    (90, [400], "forged_v2_gate", None),
    (90, [400], "startup_exhausted", None),
    (90, [400, 305], "changed_replacement_gate", None),
    (90, [400, 305], "changed_stock_velocity", "segmented"),
    (90, [400, 305], "stock_hash", "segmented"),
    (90, [400, 305], "selection_bytes", "segmented"),
    (90, [400, 305], "missing_v2_archive_gate", "segmented"),
    (90, [400, 305], "bound", "segmented"),
    (90, [400, 305], "pressure", "segmented"),
    (90, [305], "early_min", "stock"),
    (90, [900, 305], "early_enthalpy", "segmented"),
    (166, [400, 318], "early_max", "segmented"),
    (90, [400, 305], "early_missing_gate", "segmented"),
    (90, [400, 305], "early_budget", "segmented"),
    (90, [400, 305], "rho_exit", "segmented"),
    (90, [305], "final_supersonic", "stock"),
    (90, [400, 305], "final_sonic", "segmented"),
    (90, [900, 305], "final_bad_count", "segmented"),
])
def test_selector_v2_binds_both_cold_starts_to_the_one_trajectory(
    archive_tmp_path, monkeypatch, gas_selector_request, speed, peaks, fault, selected,
):
    gas_selector_request["solver"]["fast_gas_selector_version"] = 2
    _gas_trajectory(archive_tmp_path, monkeypatch, gas_selector_request, speed, peaks, fault, selected)


@pytest.mark.parametrize("speed,peak,fault,starts", [
    (90, 305, None, True), (166, 318, None, True), (90, 318, None, False),
    (90, "sonic", None, False), (90, "nan", None, False), (90, "inf", None, False),
    (90, 900, None, False), (90, 250, "crossflow", False),
    (90, 305, "missing_tail_proof", True), (90, 305, "changed_tail_velocity", True),
    (90, 305, "changed_tail_receipt", True),
    (166, 318, "early_tail", True),
    (90, 305, "final_supersonic", True),
])
def test_finite_rho_tail_requires_the_selected_subsonic_projection(
    tmp_path, monkeypatch, rho_tail_request, speed, peak, fault, starts,
):
    _gas_trajectory(tmp_path, monkeypatch, rho_tail_request, speed, [peak], fault, "rho" if starts else None)


@pytest.mark.parametrize("change", [
    {"speeds": [166]}, {"speeds": [90.000001]}, {"mesh": {"target_y_plus": 1}},
    {"mesh": {"first_cell_height_chords": 1e-4}}, {"mesh": {"n_wake": 41}},
    {"fluid": {"density": 1.2250159925165}}, {"fluid": {"kinematic_viscosity": 1.46656388539e-5}},
    {"solver": {"fast_gas_selector_version": 2}}, {"solver": {"fast_rho_tail_version": 3}},
    {"solver": {"turbulence": {"model": "kOmegaSST", "intensity": 0.02}}},
    {"roughness": {"sand_grain_height": 1e-6}}, {"flow_state": {"pressure_pa": 101326}},
    {"solver": {"n_iterations": 1500}}, {"solver": {"force_transient": True}},
    {"solver": {"transient_fallback": True}}, {"resources": {"case_solver_budget_seconds": 899}},
    {"aoa": {"angles": [-5, -4]}}, {"expected_solver_budget_version": None},
])
def test_compact_tail_refuses_drift_before_persistence(client, rho_tail_request, change, monkeypatch):
    from airfoilfoam import worker_control

    payload = rho_tail_request
    payload["solver"]["fast_rho_tail_version"] = 2
    payload["speeds"] = [90]
    for key, value in change.items():
        if isinstance(value, dict):
            payload.setdefault(key, {}).update(value)
        else:
            payload[key] = value
    monkeypatch.setattr(worker_control, "require_fast_rho_tail_workers", lambda *_: pytest.fail("worker probe"))
    assert client.post("/polars", json=payload).status_code in (409, 422)
    assert not JobStore().exists(payload["execution_id"])


@pytest.mark.parametrize("slot", ["mesh", "urans_mesh", "urans_precalc_mesh"])
def test_compact_mesher_is_never_an_input(client, rho_tail_request, slot):
    from airfoilfoam.capabilities import FAST_RHO_COMPACT_MESHER
    from airfoilfoam.meshing.base import list_meshers

    assert FAST_RHO_COMPACT_MESHER not in list_meshers()
    payload = rho_tail_request
    del payload["solver"]["fast_rho_tail_version"]
    payload[slot]["mesher"] = FAST_RHO_COMPACT_MESHER
    assert client.post("/polars", json=payload).status_code == 422
    with pytest.raises(ValueError, match="internal"):
        jobs.execute_job(payload["execution_id"], PolarRequest.model_validate(payload))
    assert not JobStore().exists(payload["execution_id"])


@pytest.mark.parametrize("peaks,fault,starts", [
    ([305], None, True), ([305], "hold_restart", True),
    ([], "negative_volume", False), ([], "open_join", False), ([], "recovered_mesh", False),
    ([], "missing_cell_proof", False), ([], "bad_partition", False),
    ([900], None, False), (["sonic"], None, False), ([305], "early_tail", True),
    ([305], "bound", True), ([305], "pressure", True), ([305], "final_supersonic", True),
    ([305], "final_bad_count", True), ([305], "changed_tail_receipt", True),
    ([305], "missing_export", True), ([305], "compact_mesh_hash", True),
    ([305], "compact_stamp", True), ([305], "compact_pressure", True),
])
def test_compact_tail_only_one_cold_mesh_and_trajectory(
    archive_tmp_path, monkeypatch, rho_tail_request, peaks, fault, starts,
):
    rho_tail_request["solver"]["fast_rho_tail_version"] = 2
    if fault == "hold_restart":
        foil = rho_tail_request["airfoil"]
        rows = foil.pop("coordinates").splitlines()[1:]
        foil.update(format="selig", points=[list(map(float, row.split())) for row in rows])
    _gas_trajectory(archive_tmp_path, monkeypatch, rho_tail_request, 90, peaks, fault, "rho" if starts else None)


def _gas_trajectory(tmp_path, monkeypatch, payload, speed, peaks, fault, selected):
    """Only substitute binary exits. Keep both grids, startup, budgets, hold and storage real."""
    import hashlib
    import math
    import shlex
    import signal
    import sys

    from airfoilfoam import pipeline
    from airfoilfoam.api import main as gateway
    from airfoilfoam.config import Settings
    from airfoilfoam.openfoam import fast_gas_selector as selector
    from airfoilfoam.openfoam.runner import DeterministicMeshError, LocalRunner, RunResult
    from test_rans_hold_continuation import RhoTailRunner

    payload["speeds"] = [speed]
    source = PolarRequest.model_validate(payload)
    version = source.solver.fast_gas_selector_version
    compact = source.solver.fast_rho_tail_version == 2
    if "sonic" in peaks:
        # Solve h(T*) + a(T*)²/2 = h(T_inf) + U_inf²/2 independently,
        # then exercise the actual initialization and archive at Mach one.
        gas = source.fluid.gas
        low, high = gas.nasa7.minimum_temperature_k, source.flow_state.temperature_k
        total = gas.gas_constant * gas.nasa7.enthalpy_ratio(high) + speed**2 / 2
        for _ in range(80):
            mid = (low + high) / 2
            if gas.gas_constant * (gas.nasa7.enthalpy_ratio(mid) + gas.gamma_at(mid) * mid / 2) < total:
                low = mid
            else:
                high = mid
        peaks = [*peaks[:-1], math.sqrt(gas.gamma_at(mid) * gas.gas_constant * mid)]
    settings = Settings(data_dir=tmp_path / "jobs", cache_dir=tmp_path / "cache",
                        cpu_token_state_path=tmp_path / "tokens.json", worker_cpu_budget=1,
                        case_concurrency=1, solver_processes=1, openfoam_runner="local")
    history = RhoTailRunner(60 if fault == "hold_restart" else 260, {
        "bound": {250: "bounding k, min: -1\n"},
        "pressure": {1: "pressureControl: p min -2431\n"},
    }.get(fault, {}), fault)
    projections, physical, grids = [], [], []
    if fault == "startup_exhausted":
        from types import SimpleNamespace
        from airfoilfoam.openfoam import budget
        monkeypatch.setattr(budget, "time", SimpleNamespace(monotonic=lambda: 900.0 if projections else 0.0))
    early = (fault or "").startswith("early_")
    step = {"early_min": 1, "early_tail": 2, "early_enthalpy": 2}.get(fault, 3)
    line = "pressureControl: p " + ("max 2.10123e+05\n" if fault == "early_max" else "min -2431.8135\n")
    trace = tmp_path / "command.stdout"
    if early:
        # Generate the same native prefix as the normal fixture, outside the
        # case. A stopped solver has no final fields or completed force window.
        reference = tmp_path / "prefix"
        reference.mkdir()
        raw = RhoTailRunner(step, {step: line}, None).solver(reference, "rhoSimpleFoam", 1, 900).stdout
        trace.write_text(raw[:raw.index(line) + len(line)])
    if early or fault in (None, "hold_restart"):
        # Keep the actual local shell, pipe reader, process group, budget and
        # archive boundary for the clipped AND successful control trajectories.
        bashrc = tmp_path / "fixture-bashrc"
        child = (
            "import pathlib, sys, time\n"
            "sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())\n"
            "sys.stdout.flush()\n"
        )
        if early:
            if fault == "early_material":
                child = (
                    "import signal, os\n"
                    "def flush_warning(sig, frame):\n"
                    "    print('attempt to use janafThermo<EquationOfState> out of temperature range', flush=True)\n"
                    "    signal.signal(sig, signal.SIG_DFL)\n"
                    "    os.kill(os.getpid(), sig)\n"
                    "signal.signal(signal.SIGTERM, flush_warning)\n"
                ) + child
            child += "time.sleep(3)\npathlib.Path('unexpected-work').touch()\n"
        command = shlex.join([sys.executable, "-c", child, str(trace)])
        bashrc.write_text(f"rhoSimpleFoam() {{ exec {command}; }}\n")
        settings.openfoam_bashrc = str(bashrc)

    class Applications(LocalRunner):
        def run(self, case_dir, command, timeout=7200, monitor=None):
            app = command.split()[0]
            if app == "blockMesh":
                grids.append(case_dir)
                poly = case_dir / "constant/polyMesh"
                poly.mkdir(parents=True, exist_ok=True)
                for name in ("points", "faces", "owner", "neighbour", "boundary"):
                    (poly / name).write_text(f"{name} fixture {len(projections)}\n")
                from solver_wall_fixture import wall_mesh

                wall_mesh(case_dir, marker=f"fixture {len(projections)}", other=[
                    ("inlet", "patch", 1), ("outlet", "patch", 1), ("frontAndBack", "empty", 4),
                ])
                if compact:
                    boundary = (poly / "boundary").read_text()
                    (poly / "boundary").write_text(
                        boundary.replace("outlet", "wakeFine3") if fault == "open_join" else
                        boundary.replace("startFace 5;", "startFace 6;") if fault == "bad_partition" else boundary)
                result = RunResult(command, 0, "nCells: 2\n")
            elif app == "checkMesh":
                if fault == "negative_volume":
                    return RunResult(command, 1, "negative volume\nFailed 1 mesh checks.\n")
                checks = ""
                if compact and fault != "missing_cell_proof":
                    checks = ("cells: 2\nBoundary openness (0 0 0) OK.\nMax cell openness = 0 OK.\n"
                              "Cell volumes OK.\nFace pyramids OK.\n")
                result = RunResult(command, 0, checks + "Mesh non-orthogonality Max: 36 average: 8\nMesh OK.\n")
            elif app == "foamDictionary":
                assert command == "foamDictionary -entry purgeWrite -set 3 system/controlDict"
                result = RunResult(command, 0, "")
            elif app == "potentialFoam":
                assert command == selector._INIT and timeout == 600
                assert "nNonOrthogonalCorrectors 10;" in (case_dir / "system/fvSolution").read_text()
                peak = peaks[len(projections)]
                projections.append(peak)
                lateral = 250 if fault == "crossflow" else 0
                (case_dir / "0/U").write_text(f"internalField nonuniform List<vector> 2 ((90 0 0) ({peak} {lateral} 0));")
                result = RunResult(command, int(fault == "potential_exit"), "Calculating potential flow\nEnd\n")
            elif command == "rhoSimpleFoam":
                physical.append(timeout)
                if early:
                    return super().run(case_dir, command, timeout=min(timeout, 8), monitor=monitor)
                elif fault == "rho_exit":
                    result = RunResult(command, 1, "failed physical command\n")
                else:
                    result = history.solver(case_dir, command, 1, timeout, restart=bool(history.invocations))
                    if fault in (None, "hold_restart"):
                        trace.write_text(result.stdout)
                        actual = super().run(case_dir, command, timeout=min(timeout, 8), monitor=monitor)
                        assert actual == result and self.fast_rho_startup_case is None
                        return actual
            elif "yPlus" in command:
                result = history.run(case_dir, command)
            elif compact and app == "foamToVTK":
                assert command == OPENCFD_2606.vtk_latest_time_command
                if fault != "missing_export":
                    export = case_dir / "VTK" / f"{case_dir.name}_260"
                    export.mkdir(parents=True)
                    (export / "internal.vtu").write_bytes(b"fixture exported field")
                result = RunResult(command, 0, "")
            else:
                pytest.fail(command)
            return result

    monkeypatch.setattr(jobs, "get_runner", Applications)
    if fault in {"missing_stock_gate", "changed_stock_gate", "changed_replacement_gate",
                 "missing_v2_refusal", "forged_v2_gate", "prior_physical"}:
        capture = selector.GasSelection.capture

        def altered_start(self, case, mesh, *, rejected):
            # Even a self-consistent manifest/selection must be checked
            # against the actual vectors, not just a plausible scalar.
            if rejected and fault == "prior_physical":
                (case / "log.a0").write_bytes(b"Time = 1\n")
            elif rejected and fault in {"missing_v2_refusal", "forged_v2_gate"}:
                decision, = (case / "pressure_initialization").glob("*/stock-sonic-refusal-v2.json")
                if fault == "missing_v2_refusal":
                    decision.unlink()
                else:
                    data = json.loads(decision.read_bytes())
                    data["gate"]["maximum_local_mach"] = 2.5
                    self.starts[0]["stock_gate"] = data["gate"]
                    decision.write_bytes(selector._encode(data))
                    self.starts[0]["decision_sha256"] = selector._sha(decision.read_bytes())
            elif not rejected:
                if fault == "changed_replacement_gate":
                    self.starts[-1]["replacement_gate"]["maximum_local_mach"] = 0.1
                else:
                    receipt, = (case / "pressure_initialization").glob("*/stock-subsonic-v1.json")
                    if fault == "missing_stock_gate":
                        receipt.unlink()
                    else:
                        data = json.loads(receipt.read_bytes())
                        data["gate"]["maximum_local_mach"] = 0.1
                        receipt.write_bytes(selector._encode(data))
            return capture(self, case, mesh, rejected=rejected)

        monkeypatch.setattr(selector.GasSelection, "capture", altered_start)
    if fault == "receipt":
        inspect = selector._projection

        def tampered(case, *args):
            receipt = case / "pressure-initialization.json"
            data = json.loads(receipt.read_bytes())
            data["maximum_proposed_velocity"] = 91
            for file in (receipt, case / "pressure_initialization" / data["attempt_directory"] / receipt.name):
                file.write_bytes(selector._encode(data))
            return inspect(case, *args)

        monkeypatch.setattr(selector, "_projection", tampered)
    if fault == "recovered_mesh":
        write = pipeline.write_shared_mesh_evidence

        def recovered(directory, resolved, mesher, chord, result, attempts, **kwargs):
            return write(directory, resolved, mesher, chord, result,
                         [dict(attemptNumber=1, disposition="rejected"), *attempts], **kwargs)

        monkeypatch.setattr(pipeline, "write_shared_mesh_evidence", recovered)

    if fault in {"stock_hash", "selection_hash", "selection_bytes", "missing_tail_proof", "early_hash",
                 "changed_stock_velocity", "missing_v2_archive_gate", "early_missing_gate", "early_budget",
                 "changed_tail_velocity", "changed_tail_receipt", "compact_mesh_hash", "compact_pressure",
                 "compact_stamp"}:
        archive = pipeline._archive_case_evidence

        def altered(directory, post, outcome, **kwargs):
            archive(directory, post, outcome, **kwargs)
            if fault.startswith("compact_"):
                suffix = {"compact_mesh_hash": "/mesh_evidence/system/blockMeshDict",
                          "compact_stamp": "/numericalExecution.json",
                          "compact_pressure": "/time_directories/260/p"}[fault]
                member, = [a for a in outcome.evidence_artifacts if a.path.endswith(suffix)]
                member.sha256 = "f"*64
                return
            if fault == "early_budget":
                outcome.gas_selection.startup_seconds = 0
                return
            if fault == "changed_stock_velocity":
                (grids[0] / "selector-startup/0/U").write_bytes(b"internalField uniform (80 0 0);")
                return
            if fault in {"missing_v2_archive_gate", "early_missing_gate"}:
                member, = [a for a in outcome.evidence_artifacts if a.path.endswith("/stock-sonic-refusal-v2.json")]
                outcome.evidence_artifacts.remove(member)
                return
            if fault == "early_hash":
                next(a for a in outcome.evidence_artifacts if a.path.endswith("/log.a0")).sha256 = "f"*64
                return
            if fault == "missing_tail_proof":
                outcome.rho_tail_projection = None
                return
            if fault == "changed_tail_velocity":
                (directory / "0/U").write_text("internalField uniform (550 0 0);")
                return
            if fault == "changed_tail_receipt":
                next(a for a in outcome.evidence_artifacts if a.path.endswith("/rho-tail-subsonic-v1.json")).sha256 = "f"*64
                return
            if fault == "selection_bytes":
                (directory / "a0/evidence/openfoam/fast_gas_selector/selection.json").write_bytes(b"{}")
                return
            suffix = "/stock/pressure-initialization.json" if fault == "stock_hash" else "/selection.json"
            next(a for a in outcome.evidence_artifacts if a.path.endswith(suffix)).sha256 = "f"*64

        monkeypatch.setattr(pipeline, "_archive_case_evidence", altered)

    job = str(source.execution_id)
    store = JobStore(settings)
    store.create(job, source)
    if fault in ("negative_volume", "open_join", "bad_partition"):
        with pytest.raises(DeterministicMeshError):
            jobs.execute_job(job, source, settings=settings, store=store)
        assert len(grids) == 1 and not projections and not physical
        if fault == "negative_volume":
            assert "negative volume" in (grids[0] / "log.checkMesh").read_text()
        elif fault == "open_join":
            assert "wakeFine3" in (grids[0] / "constant/polyMesh/boundary").read_text()
        else:
            assert "startFace 6;" in (grids[0] / "constant/polyMesh/boundary").read_text()
        return
    result = jobs.execute_job(job, source, settings=settings, store=store)
    assert store.read_result(job) == result and store.read_request(job) == source
    polar, = result.polars
    point, = polar.attempts
    assert projections == peaks, point
    assert len(physical) == (2 if fault == "hold_restart" else int(selected is not None)), point
    assert point.fast_wake_hold_guard is None
    assert len(grids) == result.scheduling.mesh_build_count == max(1, len(peaks))
    assert not point.first_order_fallback and 0 <= point.solver_active_seconds <= 900
    assert (point.solver_active_seconds > 0) == bool(peaks)
    artifacts = {a.path: a for a in point.evidence_artifacts}
    prefix = "a0/evidence/openfoam/fast_gas_selector/"
    directory = store.job_dir(job) / "cases" / point.case_slug
    if early:
        assert result.state == "failed" and not polar.points and not point.converged
        assert polar.rans_precalc_promotion is None and not history.invocations
        assert point.rans_hold_certificate is point.fast_gas_selector_hold_guard is point.fast_rho_tail_hold_guard is None
        assert point.cl is point.cd is point.cm is point.force_history is point.iterations is None
        assert point.solver_budget.limit_seconds == 900 and not point.solver_budget.exhausted
        assert not (directory / "unexpected-work").exists()
        log = artifacts[f"a0/evidence/openfoam/logs/{point.case_slug}/log.a0"]
        raw = (directory / "log.a0").read_bytes()
        assert log.role == "log" and log.byte_size == len(raw) and raw.startswith(trace.read_bytes())
        assert any(p.endswith("/U.potential") for p in artifacts)
        if selected == "rho":
            assert any(p.endswith("/rho-tail-subsonic-v1.json") for p in artifacts)
        else:
            selection = artifacts[prefix + "selection.json"]
            original = (directory / selection.path).read_bytes()
            data = json.loads(original)
            assert data["selected"] == selected and data["version"] == version
            assert data["execution_id"] == job and data["recipe_id"] == f"openfoam-fast-gas-selector-v{version}"
            assert data["request_sha256"] == hashlib.sha256(source.model_dump_json().encode()).hexdigest()
            assert hashlib.sha256(original).hexdigest() == selection.sha256
            startup = sum(start["active_seconds"] for start in data["starts"])
            assert 0 < startup < point.solver_active_seconds < 900
            assert physical[0] == pytest.approx(900 - startup, abs=1e-8)
        if fault in {"early_missing_gate", "early_budget"}:
            assert point.failure_disposition == "infrastructure"
            assert ("missing selector member" if fault == "early_missing_gate" else "scope or budget") in point.error
            assert all("pressure_limited" not in msg for msg in point.quality_warnings)
            return
        if fault == "early_hash":
            assert point.failure_disposition == "infrastructure" and "Unverified FAST gas startup" in point.error
            return
        assert hashlib.sha256(raw).hexdigest() == log.sha256
        if fault == "early_material":
            assert point.failure_disposition == "material_domain" and b"out of temperature range" in raw
            assert any(p.endswith("/material-domain-diagnostic.json") for p in artifacts)
            return
        assert point.failure_disposition == "hard_solver", point.error
        name = "rho tail" if selected == "rho" else "gas selector"
        assert [msg for msg in point.quality_warnings if "pressure_limited" in msg] == [
            f"FAST {name} guard v{version or source.solver.fast_rho_tail_version} rejected: pressure_limited"
        ]
        assert point.error == (
            f"HardSolverError: pressure_limited at rhoSimpleFoam startup step {step}, {line.strip()} Pa, "
            f"line_sha256={hashlib.sha256(line.encode()).hexdigest()}, exit={-signal.SIGTERM}"
        )
        if version == 2:
            _check_v2_selection_archive(directory, data, selected, peaks, point, artifacts)
        monkeypatch.setattr(gateway, "get_settings", lambda: settings)
        with TestClient(gateway.create_app()) as api:
            published = api.get(f"/jobs/{job}/result").json()["polars"][0]
            assert not published["points"]
            failed, = published["attempts"]
            assert failed["failure_disposition"] == "hard_solver" and failed["error"] == point.error
            assert failed["quality_warnings"] == point.quality_warnings
            assert failed["solver_active_seconds"] == point.solver_active_seconds
            assert "fast_gas_selector_hold_guard" not in failed and "fast_rho_tail_hold_guard" not in failed
            assert api.get(log.url).content == raw
        return
    if (fault or "").startswith("final_"):
        assert not point.converged and point.rans_hold_certificate is None
        assert point.fast_rho_tail_hold_guard is point.fast_gas_selector_hold_guard is None
        assert all(not other.converged for other in polar.points)
        assert point.iterations == 260 and point.solver_active_seconds > 0
        if fault == "final_bad_count":
            assert point.failure_disposition == "infrastructure"
        else:
            assert point.failure_disposition == "hard_solver", point.quality_warnings
            expected = "1.23" if fault == "final_supersonic" else "1"
            assert any(f"final_local_mach maximum={expected} sonic_cells=1" in w for w in point.quality_warnings)
        if version:
            assert prefix + "selection.json" in artifacts
        monkeypatch.setattr(gateway, "get_settings", lambda: settings)
        with TestClient(gateway.create_app()) as api:
            published = api.get(f"/jobs/{job}/result").json()["polars"][0]
            failed, = published["attempts"]
            assert not failed["converged"] and failed["failure_disposition"] == point.failure_disposition
            assert not any(item["converged"] for item in published["points"])
            for field in ("T", "U"):
                entry = artifacts[f"a0/evidence/time_directories/260/{field}"]
                assert hashlib.sha256(api.get(entry.url).content).hexdigest() == entry.sha256
        return
    if source.solver.fast_rho_tail_version is not None:
        assert not any(path.startswith(prefix) for path in artifacts)
        assert point.fast_gas_selector_hold_guard is None
        if compact and fault in ("recovered_mesh", "missing_cell_proof"):
            assert not physical and not point.converged and point.failure_disposition == "infrastructure"
            assert not point.fast_rho_tail_hold_guard and not polar.points
            return
        assert any(path.endswith("/U.potential") for path in artifacts)
        if compact and fault in ("bound", "pressure"):
            assert not point.converged and not point.fast_rho_tail_hold_guard
            assert point.failure_disposition == "hard_solver" and point.rans_hold_certificate is None
            assert not any(p.converged for p in polar.points)
            return
        if not selected or fault not in (None, "hold_restart"):
            assert not point.converged and point.rans_hold_certificate is None
            assert point.fast_rho_tail_hold_guard is None and point.failure_disposition == "infrastructure"
            if selected:
                assert any(f"guard v{source.solver.fast_rho_tail_version} rejected" in warning
                           for warning in point.quality_warnings), point
                return
            assert not polar.points and not (directory / "log.a0").exists()
            assert not any(path.endswith("/rho-tail-subsonic-v1.json") for path in artifacts)
            if peaks[0] in ("nan", "inf"):
                assert "finite" in point.error
            elif peaks[0] == 900:
                assert "initialization fallback" in point.error
            else:
                assert "startup local Mach" in point.error
                receipt, = [path for path in artifacts if path.endswith("/rho-tail-sonic-refusal-v1.json")]
                gate = json.loads((directory / receipt).read_bytes())["gate"]
                assert gate["subsonic"] is False
                if isinstance(peaks[0], float):
                    assert gate["maximum_local_mach"] == pytest.approx(1.0, abs=1e-12)
                else:
                    assert gate["maximum_local_mach"] > 1
            return
        assert point.converged and point.fast_rho_tail_hold_guard and point.rans_hold_certificate, point
        assert point == polar.points[0]
        if compact:
            _check_compact_archive(source, store, job, directory, point, grids[0], artifacts, settings, monkeypatch)
        else:
            assert point.fast_rho_tail_hold_guard.version == 1
            assert "final_u_sha256" not in point.fast_rho_tail_hold_guard.model_dump()
        receipt, = [path for path in artifacts if path.endswith("/rho-tail-subsonic-v1.json")]
        raw = (directory / receipt).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == artifacts[receipt].sha256
        gate = json.loads(raw)["gate"]
        assert gate["subsonic"] is True and 0 < gate["maximum_local_mach"] < 1
        assert 0 < physical[0] < 900 and 0 < point.solver_active_seconds < 900
        return
    assert point.fast_rho_tail_hold_guard is None
    selection = artifacts[prefix + "selection.json"]
    assert selection.kind == "field_data" and selection.role == "quality_evidence"
    if len(peaks) == 2 or fault in {"prior_physical", "missing_v2_refusal", "forged_v2_gate"}:
        assert prefix + "stock/pressure-initialization.json" in artifacts
        assert prefix + "stock/constant/polyMesh/points" in artifacts
        assert prefix + "stock/constant/numericalExecution.json" in artifacts
        assert any(p.startswith(prefix + "stock/pressure_initialization/") and p.endswith("/U.potential")
                   for p in artifacts)
    else:
        assert not any(p.startswith(prefix + "stock/") for p in artifacts)
    if not selected or fault not in (None, "hold_restart"):
        assert not point.converged and point.rans_hold_certificate is None
        assert "fast_gas_selector_hold_guard" not in point.model_dump()
        assert all(not other.converged for other in polar.points)
        if fault == "pressure":
            assert f"FAST gas selector guard v{version} rejected: pressure_limited" in point.quality_warnings
        if fault == "startup_exhausted":
            assert point.solver_active_seconds == 900 and point.solver_budget.exhausted
        if fault in ("prior_physical", "missing_v2_refusal", "forged_v2_gate") or (
                version == 2 and fault == "changed_replacement_gate"):
            assert not physical and not polar.points and point.failure_disposition == "infrastructure"
            assert not (directory / "log.a0").exists()
            assert json.loads((directory / selection.path).read_bytes())["selected"] is None
        if selected and fault in ("stock_hash", "selection_hash", "selection_bytes", "missing_stock_gate",
                     "changed_stock_gate", "changed_replacement_gate", "changed_stock_velocity", "missing_v2_archive_gate"):
            assert any("unverified_startup" in warning for warning in point.quality_warnings)
        if (fault in (None, "crossflow") and not selected and peaks[-1] != 900):
            assert not physical and not polar.points and point.failure_disposition == "infrastructure"
            assert not (directory / "log.a0").exists()
            refused = json.loads((directory / selection.path).read_bytes())
            assert refused["selected"] is None
            assert not any(path.endswith("/stock-subsonic-v1.json") for path in artifacts)
            assert any(path.endswith("/U.potential") for path in artifacts)
            if peaks[-1] in ("nan", "inf"):
                assert "finite" in point.error
                return
            branch = "replacement" if len(peaks) == 2 else "stock"
            assert point.error == f"InfrastructureError: FAST gas selector refused {branch} local Mach"
            if branch == "stock":
                receipt, = [path for path in artifacts if path.endswith("/stock-sonic-refusal-v1.json")]
                gate = json.loads((directory / receipt).read_bytes())["gate"]
            else:
                gate = refused["starts"][-1]["replacement_gate"]
            assert gate["subsonic"] is False
            if isinstance(peaks[-1], float):
                assert gate["maximum_local_mach"] == pytest.approx(1.0, abs=1e-12)
            else:
                assert gate["maximum_local_mach"] > 1
        return
    assert point.converged and point.rans_hold_certificate, point.quality_warnings
    guard = point.fast_gas_selector_hold_guard
    assert guard and guard == polar.points[0].fast_gas_selector_hold_guard
    assert guard.version == version and guard.selected == selected and guard.selection_sha256 == selection.sha256
    assert guard.end_iteration == 260 and guard.sample_count == 200
    assert history.invocations == ([(0, 60), (60, 260)] if fault == "hold_restart" else [(0, 260)])
    raw = (directory / selection.path).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == guard.selection_sha256
    monkeypatch.setattr(gateway, "get_settings", lambda: settings)
    with TestClient(gateway.create_app()) as api:
        published = api.get(f"/jobs/{job}/result").json()["polars"][0]
        for item in (published["points"][0], published["attempts"][0]):
            assert item["fast_gas_selector_hold_guard"] == guard.model_dump(mode="json")
            assert "fast_rho_tail_hold_guard" not in item and "fast_wake_hold_guard" not in item
        assert api.get(selection.url).content == raw
    data = json.loads(raw)
    assert data["execution_id"] == job and data["recipe_id"] == f"openfoam-fast-gas-selector-v{version}"
    assert data["version"] == version
    assert data["request_sha256"] == hashlib.sha256(source.model_dump_json().encode()).hexdigest()
    assert data["selected"] == selected and data["speed"] == speed and data["aoa_deg"] == -5
    starts = data["starts"]
    assert len(starts) == len(peaks) and starts[-1]["projection"]["applied"]
    startup = sum(start["active_seconds"] for start in starts)
    assert 0 < startup < point.solver_active_seconds < 900
    assert physical[0] == pytest.approx(900 - startup, abs=1e-8)
    if fault == "hold_restart":
        assert 0 < physical[1] < physical[0]
    assert point.solver_budget.limit_seconds == 900 and not point.solver_budget.exhausted
    assert "replacement_gate" not in starts[0]
    if version == 2:
        _check_v2_selection_archive(directory, data, selected, peaks, point, artifacts)
        assert data["trigger"] == guard.trigger
        assert starts[0]["decision_sha256"] == guard.stock_decision_sha256
        assert starts[-1]["decision_sha256"] == guard.selected_gate_sha256
    else:
        assert "trigger" not in data and "trigger" not in guard.model_dump()
    if selected == "stock":
        scope = starts[0]["projection"]["attempt_directory"]
        path = f"a0/evidence/openfoam/pressure_initialization/{point.case_slug}/{scope}/stock-subsonic-v{version}.json"
        data = (directory / path).read_bytes()
        assert hashlib.sha256(data).hexdigest() == artifacts[path].sha256
        receipt = json.loads(data)
        assert receipt["version"] == version and receipt["projection"] == starts[0]["projection"]
        assert receipt["gate"]["subsonic"] is True and 0 < receipt["gate"]["maximum_local_mach"] < 1
    if selected == "segmented":
        assert not any(path.endswith("/stock-subsonic-v1.json") for path in artifacts)
        stock, replacement = starts
        if version == 2 and guard.trigger == "stock_sonic":
            assert stock["projection"]["applied"] and stock["projection"]["fallback_reason"] is None
            assert not stock["stock_gate"]["subsonic"] and stock["stock_gate"]["maximum_local_mach"] >= 1
            assert not (grids[0] / "selector-startup/log.a0").exists()
        else:
            assert stock["projection"]["fallback_reason"] == "exceeds_available_stagnation_enthalpy"
            assert not stock["projection"]["applied"]
        assert stock["mesh"]["direct"] and replacement["mesh"]["direct"]
        assert replacement["mesh"]["content_sha256"] != stock["mesh"]["content_sha256"]
        assert replacement["mesh"]["recipe_sha256"] != stock["mesh"]["recipe_sha256"]
        assert 0 < replacement["replacement_gate"]["maximum_local_mach"] < 1
        assert replacement["projection"]["freestream_sha256"] == stock["projection"]["freestream_sha256"]
    assert not any("upwind" in warning.lower() for warning in point.quality_warnings)


def _check_compact_archive(source, store, job, directory, point, mesh, artifacts, settings, monkeypatch):
    import hashlib
    import math
    from airfoilfoam import pipeline
    from airfoilfoam.api import main as gateway
    from airfoilfoam.cache import EngineCache
    from airfoilfoam.capabilities import FAST_RHO_COMPACT_MESHER, FAST_WAKE_MESHER
    from airfoilfoam.meshing.base import get_mesher

    proof = point.fast_rho_tail_hold_guard
    assert proof.version == 2 and proof.sonic_cells == 0
    gas = source.fluid.gas
    assert proof.max_local_mach == pytest.approx(250 / math.sqrt(gas.gamma_at(290)*gas.gas_constant*290))
    assert point.iterations == proof.end_iteration == 260 and proof.sample_count == 200
    assert source.mesh.mesher == "blockmesh-cgrid" and store.read_request(job) == source
    foil = jobs.load_airfoil(source.airfoil.name, source.airfoil.coordinates, source.airfoil.points, source.airfoil.format)
    spec, = source.cases()
    stock = pipeline.resolve_mesh_params(source.mesh, spec, source.fluid)
    resolved = stock.model_copy(update={"mesher": FAST_RHO_COMPACT_MESHER})
    key = EngineCache.mesh_key(foil, spec.chord, resolved)
    assert mesh.name == f"recipe-{key}"
    assert key != EngineCache.mesh_key(foil, spec.chord, stock)
    assert key != EngineCache.mesh_key(foil, spec.chord, stock.model_copy(update={"mesher":"blockmesh-cgrid-finite-edge"}))
    # The independent simpleFoam compact version and this grid share only
    # their geometry. No changes to the first height, wall or airfoil blocks.
    expected = get_mesher(FAST_WAKE_MESHER).build_dict(foil, stock, spec.chord)
    assert (mesh / "system/blockMeshDict").read_text() == expected
    manifest_path = "a0/evidence/openfoam/mesh_evidence/manifest.json"
    manifest = json.loads((directory / manifest_path).read_bytes())
    assert manifest["source"] == {"cacheHit": False, "meshCacheKey": key}
    assert manifest["actualMesh"]["params"] == resolved.model_dump(mode="json")
    assert manifest["actualMesh"]["mesher"] == {
        "name": FAST_RHO_COMPACT_MESHER, "cacheVersion": "finite-edge-compact-v1"}
    assert len(manifest["attempts"]) == 1 and manifest["attempts"][0]["qaVerified"] is True
    pins = {manifest_path: proof.mesh_manifest_sha256}
    for field in ("U", "T", "p"):
        pins[f"a0/evidence/time_directories/260/{field}"] = getattr(proof, f"final_{field.lower()}_sha256")
    monkeypatch.setattr(gateway, "get_settings", lambda: settings)
    with TestClient(gateway.create_app()) as api:
        published = api.get(f"/jobs/{job}/result").json()["polars"][0]
        assert published["points"] == published["attempts"]
        assert published["points"][0]["fast_rho_tail_hold_guard"] == proof.model_dump()
        for path, digest in pins.items():
            assert digest == artifacts[path].sha256 == hashlib.sha256(api.get(artifacts[path].url).content).hexdigest()


def _check_v2_selection_archive(directory, data, selected, peaks, point, artifacts):
    import hashlib
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members

    starts = data["starts"]
    assert len(starts) == len(peaks)
    prefix = "a0/evidence/openfoam/fast_gas_selector/"
    evidence = directory / "a0/evidence"
    verify_local_archive_manifest_members(evidence / "engine_evidence.tar.zst",
                                          expected_manifest=(evidence / "evidence_manifest.json").read_bytes())
    trigger = "none" if selected == "stock" else "enthalpy" if peaks[0] == 900 else "stock_sonic"
    assert data["trigger"] == trigger
    assert starts[0]["setup_sha256"] == starts[-1]["setup_sha256"]
    for i, start in enumerate(starts):
        root = "a0/evidence/openfoam/"
        scope = start["projection"]["attempt_directory"]
        if i == 0 and selected == "segmented":
            root = prefix + "stock/"
            name = "stock-sonic-refusal-v2.json" if trigger == "stock_sonic" else "stock-enthalpy-refusal-v2.json"
            path = root + f"pressure_initialization/{scope}/{name}"
        else:
            path = root + f"pressure_initialization/{point.case_slug}/{scope}/{selected}-subsonic-v2.json"
        stamp = json.loads((directory / (root + "constant/numericalExecution.json")).read_bytes())
        assert stamp["fast_gas_selector"]["recipe_id"] == data["recipe_id"]
        decision = (directory / path).read_bytes()
        assert hashlib.sha256(decision).hexdigest() == artifacts[path].sha256 == start["decision_sha256"]
        assert json.loads(decision)["projection"] == start["projection"]
        assert json.loads(decision)["gate"] == start["replacement_gate" if i else "stock_gate"]


@pytest.fixture
def finite_d_request(rho_tail_request):
    """First116 f000 geometry, with no campaign identifiers or stored coefficients."""
    import hashlib
    from airfoilfoam.models import ALL_IMAGE_FIELDS

    data = (Path(__file__).parent / "fixtures/finite-d-ames02.dat").read_bytes()
    assert hashlib.sha256(data).hexdigest() == "3cfd292d61974c4b62ba5061a339bbcce32b7ca42c3a98f02848562136d6353f"
    name, *rows = data.decode().splitlines()
    payload = rho_tail_request
    payload["airfoil"] = dict(name=name, format="selig", points=[list(map(float, s.split())) for s in rows])
    payload.update(chord_lengths=[.1], aoa={"angles": [0]},
                   roughness=dict(sand_grain_height=0, roughness_constant=.5))
    del payload["solver"]["fast_rho_tail_version"]
    payload["solver"].update(fast_finite_d_version=1, compressible_startup="uniform_freestream",
                             compressible_transonic=False, write_images=[f.value for f in ALL_IMAGE_FIELDS],
                             transient_cycles=10, transient_discard_fraction=.4, transient_max_courant=4)
    payload["resources"]["cpu_budget"] = 1
    # The aerodynamic reference embeds the production audit provenance verbatim.
    payload["fluid"]["gas"]["provenance"] = (
        "CoolProp 8.0.0 HEOS::Air; nonreacting ideal-gas fit; source audit "
        "92e5e59716e71c02dfe1788f85d7774f87cc6cb01788e4e841fad39ab947a4f5; "
        "transport reference 101325 Pa; not an airfoil accuracy certification"
    )
    return payload


def test_finite_d_requires_authenticated_explicit_exact_scope(finite_d_request, tmp_path, monkeypatch):
    from copy import deepcopy
    from types import SimpleNamespace
    from airfoilfoam import tasks
    from airfoilfoam.api import main as gateway
    from airfoilfoam.config import Settings
    from test_worker_control import install_control

    token = "controller-fixture-" * 3
    settings = Settings(data_dir=tmp_path, control_plane_token=token, openfoam_runner="local")
    monkeypatch.setattr(gateway, "get_settings", lambda: settings)
    client = TestClient(gateway.create_app())
    payload = finite_d_request
    job = payload["execution_id"]
    store = JobStore(settings)
    headers = {"Authorization": f"Bearer {token}"}
    path = "/capabilities/fast-finite-d-workers"
    key = "fast_finite_d_version"
    pool = OPENCFD_2606.queue_name
    proof = dict(engine=OPENCFD_2606.identity.model_dump(mode="json"), execution_pool=pool, fast_finite_d_version=1)
    replies = [{"one": proof}, {"two": proof}]
    calls = install_control(monkeypatch, replies, bindings={"one": [{"name": pool}], "two": [{"name": pool}]})
    enqueued = []

    def enqueue(**kwargs):
        assert kwargs["task_id"] == job
        enqueued.append(PolarRequest.model_validate_json(kwargs["args"][1]))
        return SimpleNamespace(id=job)

    monkeypatch.setattr(tasks.run_polar, "apply_async", enqueue)
    assert client.get(path).status_code == client.post("/polars", json=payload).status_code == 401
    assert client.get(path, headers=headers).status_code == 503
    assert client.get("/health").json()[key] is None
    assert client.post("/polars", json=payload, headers=headers).status_code == 409
    assert not calls and not store.exists(job)
    settings.enable_fast_finite_d = True
    assert client.get("/capabilities").json()[key] == 1
    changed = deepcopy(payload["airfoil"]["points"])
    changed[-1] = changed[0]
    for slot, update in [
        ("airfoil", {"points": changed}), ("airfoil", {"coordinates": "duplicate"}),
        ("airfoil", {"role": "sharp"}), ("aoa", {"angles": [False]}),
        ("solver", {"n_iterations": "2300"}), (None, {"chord_lengths": [True]}),
        ("solver", {key: None}), ("solver", {key: True}), ("solver", {key: 2}),
        ("solver", {"fast_rho_tail_version": 1}), ("solver", {"fast_gas_selector_version": 1}),
        ("solver", {"flow_solver_family": "simpleFoam"}), ("solver", {"compressible_startup": "potential"}),
        ("solver", {"compressible_transonic": True}), ("solver", {"n_iterations": 2301}),
        ("solver", {"momentum_scheme": "upwind"}), ("solver", {"transient_fallback": True}),
        ("solver", {"compressible_energy_relaxation": .6}), ("solver", {"write_images": []}),
        ("mesh", {"target_y_plus": 1}), ("mesh", {"mesher": "blockmesh-cgrid-finite-compact-v1"}),
        ("resources", {"case_solver_budget_seconds": 901}), ("resources", {"solver_processes": 2}),
        ("flow_state", {"pressure_pa": 101326}), ("roughness", {"sand_grain_height": .001}),
        ("aoa", {"angles": [7]}), ("aoa", {"angles": [0, 0]}),
        (None, {"speeds": [90]}), (None, {"execution_id": None}), (None, {"chord_lengths": [.2]}),
    ]:
        other = deepcopy(payload)
        (other[slot] if slot else other).update(update)
        refused = client.post("/polars", json=other, headers=headers)
        assert refused.status_code == 422, (slot, update, refused.json())
    assert not calls and not store.exists(job)
    for v in (None, "1", True, 2):
        replies[1] = {"two": {**proof, "fast_rho_tail_v2_version": 2, key: v}}
        assert client.get(path, headers=headers).status_code == 503
        assert client.post("/polars", json=payload, headers=headers).status_code == 409
    assert not enqueued and not store.exists(job)
    replies[1] = {"two": proof}
    assert client.get(path, headers=headers).json() == proof
    assert client.get(path + "?version=2", headers=headers).status_code == 422
    for _ in range(2):
        assert client.post("/polars", json=payload, headers=headers).status_code == 202
    assert enqueued == [store.read_request(job)] == [PolarRequest.model_validate(payload)]


@pytest.mark.parametrize("fault", [
    None, "continued", "unregistered", "crossing", "scheme", "relaxation", "exit", "header_only",
    "unsafe_primary", "pressure_log", "pressure", "material", "turbulence", "sonic", "patch_sonic",
    "archive_drift", "flux_drift", "endpoint", "wrong_patch", "budget", "hold_drift", "hold_material",
    "auto96", "control", "changed_owner",
    "cap_proved", "cap_converged", "cap_short", "cap_timeout", "cap_unread", "cap_truncated", "cap_gap",
    "cap_partial", "cap_criteria", "cap_duplicate", "cap_wrong_stop", "cap_missing_force", "cap_limited",
    "cap_clock", "cap_bundle", "cap_endpoint",
])
def test_finite_d_registered_single_trajectory(archive_tmp_path, monkeypatch, finite_d_request, fault):
    import hashlib
    from airfoilfoam import pipeline
    from airfoilfoam.config import Settings
    from airfoilfoam.evidence_store import verify_local_archive_manifest_members
    from airfoilfoam.openfoam.runner import InfrastructureError, DeterministicMeshError
    from airfoilfoam.submission import register_stable_submission
    from finite_d_fixture import applications

    root = archive_tmp_path
    if fault == "auto96":
        finite_d_request["resources"] = dict(cpu_budget=96, policy="auto", case_concurrency=1,
                                             case_solver_budget_seconds=900)
    capacity = finite_d_request["resources"]["cpu_budget"]
    settings = Settings(data_dir=root/"jobs", cache_dir=root/"cache", cpu_token_state_path=root/"tokens.json",
                        worker_cpu_budget=capacity, case_concurrency=1, solver_processes=1, openfoam_runner="local",
                        enable_fast_finite_d=True)
    source = PolarRequest.model_validate(finite_d_request)
    job = str(source.execution_id)
    store = JobStore(settings)
    history = applications(monkeypatch, settings, root, fault)
    if fault == "unregistered":
        store.create(job, source)
        with pytest.raises(InfrastructureError, match="dispatch"):
            jobs.execute_job(job, source, settings=settings, store=store)
        assert not history.invocations
        return
    register_stable_submission(store, source, lambda identity, _: identity)
    if fault == "changed_owner":
        path = store.submission_dir(job) / ".submission-dispatching.json"
        path.write_text(json.dumps({**json.loads(path.read_bytes()), "request_sha256": "0"*64}))
        with pytest.raises(InfrastructureError, match="registered execution"):
            jobs.execute_job(job, source, settings=settings, store=store)
        assert not history.invocations
        return
    if fault == "crossing":
        with pytest.raises(DeterministicMeshError):
            jobs.execute_job(job, source, settings=settings, store=store)
        assert not history.invocations
        return
    if fault in ("archive_drift", "flux_drift", "endpoint", "hold_drift", "cap_clock", "cap_bundle", "cap_endpoint"):
        archive = pipeline._archive_case_evidence

        def changed(case, post, outcome, **kwargs):
            if fault == "hold_drift":
                # Even a self-consistent archive must match the measured command.
                path, = (case/"system/ransHold").glob("*/fvSolution")
                path.write_text(path.read_text().replace("0.45;", "0.3;"))
                return archive(case, post, outcome, **kwargs)
            archive(case, post, outcome, **kwargs)
            if fault == "cap_clock":
                outcome.finite_d_run.calls[0]["after"] -= 0.001
            elif fault == "cap_bundle":
                path = case / "a0/evidence/engine_evidence.tar.zst"
                path.write_bytes(path.read_bytes()[:-1])
            elif fault == "cap_endpoint":
                (case / "2300").rename(case / "2299")
            elif fault == "archive_drift":
                receipt, = [a for a in outcome.evidence_artifacts if a.path.endswith("fast_finite_d/startup.json")]
                receipt.sha256 = "f"*64
            elif fault == "flux_drift":
                (case / "0/phi").write_bytes(b"changed")
            else:
                (case / "260").rename(case / "259")

        monkeypatch.setattr(pipeline, "_archive_case_evidence", changed)

    result = jobs.execute_job(job, source, settings=settings, store=store)
    assert store.read_result(job) == result and store.read_request(job) == source
    polar, = result.polars
    point, = polar.attempts
    detail = point.error or point.quality_warnings
    assert len(history.invocations) == (0 if fault in ("scheme", "relaxation", "control") else
                                        2 if fault in ("continued", "hold_drift", "hold_material") else 1), detail
    assert result.scheduling.mesh_build_count == result.scheduling.solver_processes == 1
    assert result.scheduling.worker_cpu_budget == result.scheduling.resolved_cpu_budget == capacity
    assert result.scheduling.resolved_case_concurrency == 1
    assert not point.first_order_fallback and point.solver_budget.limit_seconds == 900
    assert point.fast_rho_tail_hold_guard is point.fast_gas_selector_hold_guard is point.fast_wake_hold_guard is None
    if (fault or "").startswith("cap_"):
        assert 0 < point.solver_active_seconds < 900 and not point.solver_budget.exhausted
        assert history.invocations == [(0, 2299 if fault == "cap_short" else 2300)]
        assert not point.unsteady and not source.solver.transient_fallback
        assert source.solver.rans_failure_policy == "continue"
        if fault == "cap_converged":
            assert result.state == "completed" and polar.points == [point] and point.converged
            assert point.fast_finite_d_hold_guard.end_iteration == point.iterations == 2300
            assert point.rans_hold_certificate.certified
            return
        # A measured rejection belongs to the attempt, not a job-level launch failure.
        assert result.state == "failed" and result.failure_disposition is None, detail
        if fault == "cap_proved":
            assert point.iterations == 2300 and point.failure_disposition == "hard_solver", detail
            assert "2300-iteration cap without native SIMPLE convergence" in point.error
            base = store.job_dir(job) / "cases" / point.case_slug / "a0/evidence"
            record, count = verify_local_archive_manifest_members(
                base/"engine_evidence.tar.zst", expected_manifest=(base/"evidence_manifest.json").read_bytes(),
            )
            bundle, = [a for a in point.evidence_artifacts if a.kind == "engine_bundle"]
            assert count > 20 and record.stored_sha256 == bundle.sha256
            call, = json.loads((base/"openfoam/fast_finite_d/startup.json").read_bytes())["calls"]
            assert call["exit"] == 0 and not call["timed_out"] and not call["restart"]
            assert call["before"] == 0 and call["after"] == point.solver_active_seconds
        else:
            assert point.failure_disposition == "infrastructure", detail
    if fault not in (None, "continued", "auto96"):
        assert not polar.points and not point.converged and point.rans_hold_certificate is None, detail
        assert "fast_finite_d_hold_guard" not in point.model_dump()
        if fault in ("pressure_log", "pressure", "turbulence", "sonic", "patch_sonic", "unsafe_primary"):
            assert point.failure_disposition == "hard_solver", detail
        if fault in ("material", "hold_material"):
            assert point.failure_disposition == "material_domain", detail
        if fault == "hold_material":
            assert any("/log.ransHold." in a.path and a.role == "log" for a in point.evidence_artifacts)
        if fault == "budget":
            assert point.solver_active_seconds == 900 and point.solver_budget.exhausted, detail
        if fault in ("exit", "header_only", "pressure_log", "material", "turbulence", "unsafe_primary", "hold_material"):
            assert any(a.kind == "engine_bundle" for a in point.evidence_artifacts), detail
        return
    assert result.state == "completed" and polar.points == [point] and point.converged, detail
    assert point.rans_hold_certificate.certified and 0 < point.solver_active_seconds < 900
    guard = point.fast_finite_d_hold_guard
    assert guard.start_iteration == 61 and guard.end_iteration == point.iterations == 260
    assert guard.sample_count == 200 and guard.sonic_cells == 0 and 0 < guard.max_local_mach < 1
    case = store.job_dir(job) / "cases" / point.case_slug
    base = case/"a0/evidence"
    record, count = verify_local_archive_manifest_members(
        base/"engine_evidence.tar.zst", expected_manifest=(base/"evidence_manifest.json").read_bytes(),
    )
    bundle, = [a for a in point.evidence_artifacts if a.kind == "engine_bundle"]
    assert count > 20 and record.stored_sha256 == bundle.sha256
    artifacts = {m.path.removeprefix("a0/evidence/"): m for m in point.evidence_artifacts}
    receipt = "openfoam/fast_finite_d/startup.json"
    raw = (base/receipt).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == artifacts[receipt].sha256 == guard.startup_sha256
    data = json.loads(raw)
    assert data["request_sha256"] == hashlib.sha256(source.model_dump_json().encode()).hexdigest()
    assert data["execution_id"] == job and data["recipe"]["recipe_id"] == "openfoam-fast-finite-d-v1"
    assert data["recipe"]["velocity_relaxation"] == .45 and data["recipe"]["pressure_relaxation"] == .30
    assert data["recipe"]["outer_chords"] == 8 and data["recipe"]["inner_chords"] == .55
    assert data["calls"][0]["solution_sha256"] == "e15dc83c4da1e7321e83c66d9b71ace6741ce6a7229293a8e403418c8b729163"
    assert data["calls"][-1]["after"] == point.solver_active_seconds
    assert set(data["fields"]) == ({"0", "60", "260"} if fault == "continued" else {"0", "260"})
    assert data["startup"]["envelope_peak"] == pytest.approx(223.23719891517825, abs=1e-11)
    assert data["startup"]["envelope_peak_radius"] == pytest.approx(3.1501509580168556, abs=1e-13)
    assert data["startup"]["balance"]["max_over_reference"] < 1e-12
    assert data["startup"]["stagnant"] > 0
    assert data["startup"]["expanded_sha256"].keys() == {"U", "phi"}
    assert data["startup_files"].keys() == {"U", "phi", "flux105/U.patches", "flux105/phi.patches"}
    for key, pin in data["startup_files"].items():
        assert pin == artifacts["openfoam/fast_finite_d/0/" + key].sha256
    for name in ("U", "T", "p"):
        assert getattr(guard, "final_" + name.lower() + "_sha256") == artifacts["time_directories/260/"+name].sha256
    for change in ({"version": True}, {"extra": 0}, {"startup_sha256": "A"*64}, {"sonic_cells": 1},
                   {"max_local_mach": 1.}, {"start_iteration": 62}, {"sample_count": "200"}):
        with pytest.raises(ValueError):
            type(point).model_validate({**point.model_dump(), "fast_finite_d_hold_guard":
                                        {**guard.model_dump(), **change}})
    with pytest.raises(ValueError):
        guard.startup_sha256 = "0"*64
    with pytest.raises(InfrastructureError, match="fresh"):
        jobs.execute_job(job, source, settings=settings, store=store)
