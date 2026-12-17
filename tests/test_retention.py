from __future__ import annotations

import json
import shutil
import fcntl
import base64
import hashlib
import io
import os
import tarfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import airfoilfoam.pipeline as pipeline
from airfoilfoam.api.main import app
from airfoilfoam.config import Settings, get_settings
from airfoilfoam.evidence_store import (
    extract_verified_evidence_archive,
    transcode_gzip_tar_to_zst,
)
from airfoilfoam.models import CaseSpec, ForceHistory
from airfoilfoam.material_domain import material_domain_failure
from airfoilfoam.openfoam.runner import RunResult
from airfoilfoam.pipeline import CaseOutcome
from airfoilfoam.retention import JobRetentionRefused, delete_job_dir, strip_job_dir


def _write(path: Path, payload: bytes = b"x" * 17) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _write_gzip_evidence_archive(
    path: Path,
    manifest: Path,
    members: dict[str, bytes],
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    archived = {
        "evidence_manifest.json": manifest.read_bytes(),
        **members,
    }
    with tarfile.open(path, mode="w:gz", format=tarfile.PAX_FORMAT) as archive:
        for name, payload in archived.items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            info.mtime = 0
            archive.addfile(info, io.BytesIO(payload))
    return path


def _retention_snapshot(root: Path) -> dict:
    return {
        path.relative_to(root).as_posix(): (
            ("link", os.readlink(path)) if path.is_symlink()
            else ("directory", None) if path.is_dir()
            else ("file", path.read_bytes())
        )
        for path in root.rglob("*") if path.name != ".execute.lock"
    }


def _make_realistic_job(job_root: Path, *, unknown: bool = False) -> dict[str, Path]:
    job_root.mkdir(parents=True, exist_ok=True)
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})

    _write(job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points", b"mesh-points")

    case = job_root / "cases" / "c1_u25"
    _write(case / "0" / "U", b"U0")
    _write(case / "141" / "U", b"U141")
    _write(case / "3.5" / "p", b"p3.5")
    (case / "constant").mkdir()
    (case / "constant" / "polyMesh").symlink_to(
        job_root / "meshes" / "c1" / "constant" / "polyMesh", target_is_directory=True
    )
    _write(case / "system" / "controlDict", b"control")
    _write(case / "postProcessing" / "forceCoeffs1" / "0" / "coefficient.dat", b"coeffs")
    _write(case / "VTK" / "case.vtu", b"case-vtk")
    _write(case / "dynamicCode" / "code.C", b"code")
    _write(case / "log.simpleFoam", b"log")
    # Production finalization snapshots this evidence into the canonical
    # engine archive under openfoam/mesh_evidence.  The live case copy is
    # therefore duplicate solver state after a full strip.
    mesh_evidence = _write(
        case / "mesh-evidence" / "system" / "blockMeshDict",
        b"archived-mesh-dictionary",
    )
    _write(case / "images" / "root.png", b"\x89PNG\r\n\x1a\nroot")
    _write(case / "frames" / "vorticity" / "f0000.png", b"\x89PNG\r\n\x1a\nroot-frame")

    segment = case / "a0"
    media_png = _write(segment / "images" / "velocity_magnitude.png", b"\x89PNG\r\n\x1a\nmedia")
    media_video = _write(segment / "images" / "velocity_magnitude.mp4", b"mp4")
    frame_png = _write(segment / "frames" / "vorticity" / "f0000.png", b"\x89PNG\r\n\x1a\nframe")

    evidence = segment / "evidence"
    scaled = _write(evidence / "scaled_media" / "default_v1" / "v1" / "pressure.png", b"\x89PNG scaled")
    custom = _write(evidence / "custom_renders" / "hash" / "pressure.png", b"\x89PNG custom")
    rerender_vtk = _write(evidence / "VTK" / "window.vtu", b"vtk-window")
    rerender_series = _write(evidence / "VTK" / "window.series", b"series")
    archived_frame = _write(evidence / "frames" / "vorticity" / "f0000.png", b"\x89PNG archived-frame")
    redundant_openfoam = _write(evidence / "openfoam" / "system" / "controlDict", b"control")
    redundant_time = _write(evidence / "time_directories" / "141" / "U", b"U141")
    incomplete_quarantine_controls = [
        _write(evidence / name, f"retained-{name}".encode("utf-8"))
        for name in (
            "incomplete_evidence_quarantine.tar.zst",
            "incomplete_evidence_quarantine.remote.json",
            "incomplete_evidence_quarantine.manifest.json",
            "incomplete_evidence_quarantine.receipt.json",
            "incomplete_evidence_quarantine.database.json",
        )
    ]
    archive_members = {
        "VTK/window.vtu": rerender_vtk.read_bytes(),
        "VTK/window.series": rerender_series.read_bytes(),
        "openfoam/system/controlDict": redundant_openfoam.read_bytes(),
        "time_directories/141/U": redundant_time.read_bytes(),
    }
    # A successful full strip needs exact custody of *all* removed science.
    # Earlier times and MPI partitions omitted by normal finalization are
    # tested separately as refusals, never declared disposable by this fixture.
    for source, member in (
        ("0/U", "time_directories/0/U"),
        ("3.5/p", "time_directories/3.5/p"),
        ("constant/polyMesh/points", "openfoam/constant/polyMesh/points"),
        ("postProcessing/forceCoeffs1/0/coefficient.dat", "openfoam/postProcessing/forceCoeffs1/0/coefficient.dat"),
        ("mesh-evidence/system/blockMeshDict", "openfoam/mesh_evidence/system/blockMeshDict"),
        ("log.simpleFoam", "openfoam/logs/c1_u25/log.simpleFoam"),
        ("VTK/case.vtu", "VTK/case.vtu"),
    ):
        archive_members[member] = (case / source).read_bytes()
    manifest = _write_json(
        evidence / "evidence_manifest.json",
        {
            "casePath": str(case),
            "postPath": str(case),
            "windowStart": 0.0,
            "windowEnd": 141.0,
            "bundleExcludes": ["frames"],
            "files": [
                {
                    "path": name,
                    "byteSize": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
                for name, payload in archive_members.items()
            ],
        },
    )
    bundle = _write_gzip_evidence_archive(
        evidence / "openfoam_evidence.tar.gz",
        manifest,
        archive_members,
    )

    unknown_path = None
    if unknown:
        unknown_path = _write(case / "operator_notes.dat", b"must survive")

    return {
        "case": case,
        "media_png": media_png,
        "media_video": media_video,
        "frame_png": frame_png,
        "manifest": manifest,
        "bundle": bundle,
        "scaled": scaled,
        "custom": custom,
        "rerender_vtk": rerender_vtk,
        "rerender_series": rerender_series,
        "archived_frame": archived_frame,
        "redundant_openfoam": redundant_openfoam,
        "redundant_time": redundant_time,
        "incomplete_quarantine_controls": incomplete_quarantine_controls,
        "mesh_evidence": mesh_evidence,
        "unknown": unknown_path,
    }


def _clean_store_job(job_id: str) -> Path:
    root = get_settings().job_dir(job_id)
    if root.exists():
        shutil.rmtree(root)
    return root


def _write_remote_pointer(evidence: Path, archive: Path, *, stored_sha: str | None = None) -> Path:
    payload = archive.read_bytes()
    return _write_json(
        evidence / "engine_evidence.remote.json",
        {
            "schemaVersion": 1,
            "format": "tar+zstd",
            "bucket": "airfoils-pro-storage-bucket",
            "objectKey": "solver-evidence/v1/sha256/aa/archive.tar.zst",
            "generation": 1234567890123456789,
            "storedSha256": stored_sha or hashlib.sha256(payload).hexdigest(),
            "storedSize": len(payload),
            "tarSha256": "b" * 64,
            "tarSize": 123,
            "crc32c": base64.b64encode(b"\0\0\0\0").decode("ascii"),
            "zstdLevel": 10,
            "createdAt": "2026-07-15T00:00:00+00:00",
        },
    )


@pytest.mark.parametrize("keep_case_state", [False, True])
def test_strip_retains_known_initialization_evidence_without_permanent_unknowns(tmp_path, keep_case_state):
    job_root = tmp_path / "initialization-evidence"
    paths = _make_realistic_job(job_root)
    retained = []
    for directory in (paths["case"], paths["case"] / "transient_a0"):
        for name in ("pressure-initialization.json", "acoustic-startup.json", "material-domain-diagnostic.json"):
            retained.append(_write(directory / name, b'{"fixture":"retained diagnostic"}'))
        retained.append(_write(directory / "pressure_initialization" / "U.potential", b"initialization velocity"))
        retained.append(_write(directory / "steady_initialization" / "postProcessing" / "coefficient.dat", b"iteration-based history"))
    before = {path: path.read_bytes() for path in retained}
    report = strip_job_dir(job_root, keep_case_state=keep_case_state)
    assert report.unknown_entries == []
    assert {path: path.read_bytes() for path in retained} == before
    assert strip_job_dir(job_root, keep_case_state=keep_case_state).no_op


@pytest.mark.parametrize("keep_case_state", [False, True])
def test_strip_preserves_material_failure_logs_without_an_archive(tmp_path, keep_case_state):
    job_root = tmp_path / "failed-material-job"
    _write_json(job_root / "status.json", {"state": "failed"})
    _write_json(job_root / "result.json", {"state": "failed", "polars": []})
    case = job_root / "cases" / "c1_u1021"
    retained = {}
    ordinary_logs = []
    for directory in (case, case / "transient_a13", case / "transient_a13" / "transient_retry"):
        for temperature in (92.4, 89.1):
            stdout = (
                "Time = 14\n"
                "attempt to use janafThermo<EquationOfState> out of temperature range "
                f"100 -> 2000; T = {temperature}\n"
            )
            failure = material_domain_failure(directory, RunResult("rhoCentralFoam", -15, stdout))
            assert failure is not None
            diagnostic = json.loads((directory / "material-domain-diagnostic.json").read_text())
            log_path = directory / diagnostic["solver_log"]
            assert hashlib.sha256(log_path.read_bytes()).hexdigest() == diagnostic["solver_log_sha256"]
            retained[log_path] = stdout.encode()
        diagnostic_path = directory / "material-domain-diagnostic.json"
        retained[diagnostic_path] = diagnostic_path.read_bytes()
        ordinary_logs.append(_write(directory / "log.rhoCentralFoam", b"ordinary solver output"))
        ordinary_logs.append(_write(directory / "log.material-domain-unrelated", b"unrelated log"))
    assert not list(job_root.rglob("evidence_manifest.json"))
    if keep_case_state:
        report = strip_job_dir(job_root, keep_case_state=True)
        assert report.unknown_entries == []
    # The old test allowed ordinary raw logs to disappear without custody.
    # Full strip now also protects those logs, including early failed jobs
    # which never reached archive finalization.
    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(job_root, keep_case_state=False)
    assert {path: path.read_bytes() for path in retained} == retained
    assert all(path.is_file() for path in ordinary_logs)


def test_material_log_preservation_does_not_classify_a_directory_as_a_diagnostic(tmp_path):
    job_root = tmp_path / "material-log-lookalike"
    _write_json(job_root / "status.json", {"state": "failed"})
    case = job_root / "cases" / "c1_u1021"
    lookalike = case / ("log.material-domain-" + "a" * 64)
    payload = _write(lookalike / "unrecognized", b"keep unknown evidence")
    report = strip_job_dir(job_root)
    assert report.unknown_entries == [lookalike.relative_to(job_root).as_posix()]
    assert payload.read_bytes() == b"keep unknown evidence"
    assert not (job_root / ".stripped.json").exists()


def test_strip_removes_bulk_and_keeps_consumed_files(tmp_path: Path):
    job_root = tmp_path / "job-strip"
    paths = _make_realistic_job(job_root)
    case = paths["case"]

    report = strip_job_dir(job_root)

    assert report.bytes_freed > 0
    assert report.files_removed > 0
    assert report.kept_case_state is False
    assert not (job_root / "meshes").exists()
    for rel in ("0", "141", "3.5", "constant", "system", "postProcessing", "VTK", "dynamicCode"):
        assert not (case / rel).exists()
    assert not (case / "log.simpleFoam").exists()
    # MUST-CATCH (2026-07-17 production canary): a full strip must not leave
    # the archived live mesh-evidence copy as an unknown case entry.
    assert not (case / "mesh-evidence").exists()
    assert report.unknown_entries == []
    assert (case / "a0" / "evidence" / "openfoam").exists()
    assert (case / "a0" / "evidence" / "time_directories").exists()

    for rel in ("request.json", "result.json", "status.json", "runtime.json"):
        assert (job_root / rel).is_file()
    for key in (
        "media_png",
        "media_video",
        "frame_png",
        "manifest",
        "bundle",
        "scaled",
        "custom",
        "rerender_vtk",
        "rerender_series",
        "archived_frame",
    ):
        assert paths[key].is_file(), key
    for control in paths["incomplete_quarantine_controls"]:
        assert control.is_file(), control


def test_finished_urans_archives_immutable_transient_markers_before_full_strip(
    tmp_path: Path,
    monkeypatch,
):
    """MUST-CATCH: guarded OpenCFD 2606 canaries completed physical URANS,
    then retention found immutable transient-root JSON records missing from
    their canonical archives.  Both the trajectory boundary and certified
    early-stop averaging window must be in the real archive before cleanup;
    the mutable watchdog budget must not be mistaken for immutable evidence.
    """

    job_root = tmp_path / "job-forced-urans-retention"
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})

    case = job_root / "cases" / "c0p05_u166_a0"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(case / "constant" / "polyMesh" / "points", b"steady mesh\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    _write(transient / "constant" / "polyMesh" / "points", b"transient mesh\n")
    _write(transient / "0.4" / "U", b"final velocity field\n")
    _write(transient / "0.4" / "p", b"final pressure field\n")

    # Exact bytes and SHA observed in the preserved failed production job.
    transient_start_bytes = b'{\n  "transient_start": 0.0\n}\n'
    transient_start = _write(
        transient / pipeline.TRANSIENT_START_MARKER,
        transient_start_bytes,
    )
    assert hashlib.sha256(transient_start_bytes).hexdigest() == (
        "b50f4dc750325e2969c0c8192e88592d7144f0680651ee69787dce9815b71bcf"
    )
    # Exact bytes and SHA observed in the third failed production canary
    # (job b57cb2d8cee741eaa146b528d6fbdc6f).  This record owns the retained
    # window used to compute the published result; it is not process arming.
    early_stop_bytes = (
        b'{\n'
        b'  "cycles": 2,\n'
        b'  "frame_count": 58,\n'
        b'  "frames_per_cycle": 29.0,\n'
        b'  "mean_drift": 0.014638154531983683,\n'
        b'  "period_s": 0.004088886963848821,\n'
        b'  "reason": "two stable periods with sufficient frames",\n'
        b'  "retain_from": 0.0013769880265579494,\n'
        b'  "similarity": 0.02387152845931142,\n'
        b'  "window_end": 0.0179609,\n'
        b'  "window_start": 0.009783126072302356\n'
        b'}\n'
    )
    early_stop = _write(
        transient / pipeline.URANS_EARLY_STOP_MARKER,
        early_stop_bytes,
    )
    assert hashlib.sha256(early_stop_bytes).hexdigest() == (
        "fb4225b911b1713d05163ced26291eaa0610a1e80b7c2ffdbb37641ecc293fb3"
    )
    march_budget = _write_json(
        transient / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )
    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=166.0, aoa_deg=0.0),
        reynolds=568_493,
        unsteady=True,
    )
    pipeline._archive_case_evidence(case, transient, outcome)

    evidence = case / "evidence"
    manifest_path = evidence / "evidence_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    archived_start_path = "openfoam/transient/transient_start.json"
    start_entry = next(
        entry
        for entry in manifest["files"]
        if entry["path"] == archived_start_path
    )
    assert start_entry["role"] == "continuation_state"
    assert start_entry["sha256"] == hashlib.sha256(
        transient_start_bytes
    ).hexdigest()
    assert start_entry["byteSize"] == len(transient_start_bytes)
    archived_early_stop_path = "openfoam/transient/urans_early_stop.json"
    early_stop_entry = next(
        entry
        for entry in manifest["files"]
        if entry["path"] == archived_early_stop_path
    )
    assert early_stop_entry["role"] == "quality_evidence"
    assert early_stop_entry["sha256"] == hashlib.sha256(
        early_stop_bytes
    ).hexdigest()
    assert early_stop_entry["byteSize"] == len(early_stop_bytes)
    assert all(
        entry["path"] != "openfoam/transient/march_budget.json"
        for entry in manifest["files"]
    )
    start_artifact = next(
        artifact
        for artifact in outcome.evidence_artifacts
        if artifact.path == f"evidence/{archived_start_path}"
    )
    assert start_artifact.kind == "dictionary"
    assert start_artifact.role == "continuation_state"
    assert start_artifact.sha256 == start_entry["sha256"]
    early_stop_artifact = next(
        artifact
        for artifact in outcome.evidence_artifacts
        if artifact.path == f"evidence/{archived_early_stop_path}"
    )
    assert early_stop_artifact.kind == "field_data"
    assert early_stop_artifact.role == "quality_evidence"
    assert early_stop_artifact.sha256 == early_stop_entry["sha256"]

    # Inspect the actual canonical tar.zst, not merely the unpacked staging
    # copy or manifest claim.  The verified extractor authenticates all bundled
    # members against the manifest before making the selected evidence visible.
    restored = tmp_path / "restored-forced-urans-evidence"
    extract_verified_evidence_archive(
        evidence / "engine_evidence.tar.zst",
        restored,
        compression="zstd",
        include_prefixes=(archived_start_path, archived_early_stop_path),
        expected_manifest=manifest_path.read_bytes(),
    )
    archived_transient_start = evidence / archived_start_path
    archived_early_stop = evidence / archived_early_stop_path
    assert archived_transient_start.read_bytes() == transient_start_bytes
    assert archived_early_stop.read_bytes() == early_stop_bytes
    assert (restored / archived_start_path).read_bytes() == transient_start_bytes
    assert (restored / archived_early_stop_path).read_bytes() == early_stop_bytes
    archive = evidence / "engine_evidence.tar.zst"
    pointer = _write_remote_pointer(evidence, archive)
    # Production remote-only finalization removes this unpacked duplicate only
    # after a pinned all-member restore, while retaining the canonical archive,
    # manifest and pointer until database acknowledgement.
    shutil.rmtree(evidence / "openfoam")
    assert not archived_transient_start.exists()

    report = strip_job_dir(job_root)

    assert not transient_start.exists()
    assert not early_stop.exists()
    assert not march_budget.exists()
    assert archive.is_file()
    assert manifest_path.is_file()
    assert pointer.is_file()
    assert (restored / archived_start_path).read_bytes() == transient_start_bytes
    assert (restored / archived_early_stop_path).read_bytes() == early_stop_bytes
    assert report.unknown_entries == []


def test_keep_case_state_preserves_continuation_and_packaged_evidence(tmp_path: Path):
    job_root = tmp_path / "job-keep-state"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    transient_start = _write(
        case / "transient" / pipeline.TRANSIENT_START_MARKER,
        b'{\n  "transient_start": 0.0\n}\n',
    )
    early_stop = _write_json(
        case / "transient" / pipeline.URANS_EARLY_STOP_MARKER,
        {"retain_from": 0.1, "period_s": 0.02, "cycles": 2},
    )
    march_budget = _write_json(
        case / "transient" / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    # Prod cases symlink constant/polyMesh into the shared job-root meshes/
    # store (jobs.py mesh_reuse_mode="symlink"); a dangling link makes the
    # saved case not restartable, so this mode MUST keep meshes/ alive.
    poly = case / "constant" / "polyMesh"
    assert poly.is_symlink()
    _write(case / "processor0" / "141" / "U", b"decomposed")

    report = strip_job_dir(job_root, keep_case_state=True)

    assert report.kept_case_state is True
    assert (job_root / "meshes").exists()
    for rel in ("0", "141", "3.5", "constant", "system", "postProcessing", "processor0"):
        assert (case / rel).exists()
    assert paths["mesh_evidence"].is_file()
    assert transient_start.is_file()
    assert early_stop.is_file()
    assert march_budget.is_file()
    assert not (case / "VTK").exists()
    assert (case / "log.simpleFoam").is_file()
    # MUST-CATCH (continuation restartability): the shared-mesh symlink still
    # resolves to real mesh files after a case-state-preserving strip.
    assert (case / "constant" / "polyMesh" / "points").is_file()
    assert (case / "a0" / "evidence" / "openfoam").exists()
    assert (case / "a0" / "evidence" / "time_directories").exists()
    assert paths["rerender_vtk"].is_file()


def test_remote_pointer_alone_never_authorizes_raw_vtk_or_local_zstd_removal(
    tmp_path: Path,
):
    job_root = tmp_path / "job-remote-backed"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"verified-zstd")
    pointer = _write_remote_pointer(evidence, archive)

    strip_job_dir(job_root)

    assert pointer.is_file()
    assert paths["manifest"].is_file()
    assert archive.is_file()
    assert (evidence / "VTK").is_dir()
    assert (evidence / "openfoam").exists()
    assert (evidence / "time_directories").exists()
    # The legacy encoding is retained for the dedicated migration to prove
    # tar equivalence before it removes that historical source.
    assert paths["bundle"].is_file()


def test_awaiting_database_registration_prevents_retention_cleanup(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-migration-pending"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"verified-zstd")
    _write_remote_pointer(evidence, archive)
    receipt = _write_json(
        evidence / "storage_migration.json",
        {"schemaVersion": 1, "state": "awaiting_database_registration"},
    )

    report = strip_job_dir(job_root)

    for path in (
        archive,
        paths["bundle"],
        paths["rerender_vtk"],
        paths["redundant_openfoam"],
        paths["redundant_time"],
    ):
        assert path.exists(), path
    assert str(receipt.relative_to(job_root)) in report.unknown_entries


def test_mismatched_remote_pointer_never_authorizes_evidence_deletion(tmp_path: Path):
    job_root = tmp_path / "job-bad-pointer"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    archive = _write(evidence / "engine_evidence.tar.zst", b"local-zstd")
    pointer = _write_remote_pointer(evidence, archive, stored_sha="f" * 64)

    report = strip_job_dir(job_root)

    assert archive.is_file()
    assert paths["rerender_vtk"].is_file()
    assert (evidence / "openfoam").exists()
    assert (evidence / "time_directories").exists()
    assert str(pointer.relative_to(job_root)) in report.unknown_entries


@pytest.mark.parametrize("bundle_bytes", [b"", b"truncated-not-a-tar"])
def test_invalid_local_bundle_refuses_full_strip_before_mutation(
    tmp_path: Path,
    bundle_bytes: bytes,
) -> None:
    job_root = tmp_path / "job-corrupt-bundle"
    paths = _make_realistic_job(job_root)
    paths["bundle"].write_bytes(bundle_bytes)

    with pytest.raises(JobRetentionRefused, match="no local evidence archive"):
        strip_job_dir(job_root)

    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    assert (paths["case"] / "141" / "U").is_file()
    assert paths["bundle"].is_file()
    assert paths["rerender_vtk"].is_file()
    assert paths["redundant_openfoam"].is_file()
    assert paths["redundant_time"].is_file()
    assert not (job_root / ".stripped.json").exists()


def test_truncated_production_style_gzip_preserves_all_live_and_raw_evidence(
    tmp_path: Path,
) -> None:
    """MUST-CATCH: job 7dcc.../a19 had a present but truncated gzip.

    Retention must authenticate the bundle before its first removal.  Keeping
    only the corrupt archive after deleting the shared mesh and live case would
    make the completed result neither reproducible nor continuable.
    """

    job_root = tmp_path / "7dcc-retention-regression"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    _write(case / "processor0" / "141" / "U", b"decomposed")
    (case / "a0").rename(case / "a19")
    evidence = case / "a19" / "evidence"
    gzip_archive = evidence / "openfoam_evidence.tar.gz"
    complete_bundle = gzip_archive.read_bytes()
    truncated_bundle = complete_bundle[:-8]
    gzip_archive.write_bytes(truncated_bundle)

    with pytest.raises(JobRetentionRefused, match="no local evidence archive"):
        strip_job_dir(job_root)

    # Shared mesh and the complete live solver state survive the failed proof.
    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    for relative in (
        "0/U",
        "141/U",
        "3.5/p",
        "constant/polyMesh/points",
        "system/controlDict",
        "postProcessing/forceCoeffs1/0/coefficient.dat",
        "VTK/case.vtu",
        "processor0/141/U",
        "log.simpleFoam",
    ):
        assert (case / relative).is_file(), relative

    # The corrupt source and every unpacked raw/rerender source also survive.
    assert gzip_archive.read_bytes() == truncated_bundle
    for relative in (
        "VTK/window.vtu",
        "VTK/window.series",
        "openfoam/system/controlDict",
        "time_directories/141/U",
    ):
        assert (evidence / relative).is_file(), relative
    assert not (job_root / ".stripped.json").exists()


def test_one_valid_alternate_archive_allows_full_strip(tmp_path: Path) -> None:
    job_root = tmp_path / "job-valid-alternate-archive"
    paths = _make_realistic_job(job_root)
    evidence = paths["case"] / "a0" / "evidence"
    transcode_gzip_tar_to_zst(
        paths["bundle"],
        evidence / "engine_evidence.tar.zst",
    )
    paths["bundle"].write_bytes(paths["bundle"].read_bytes()[:-8])

    report = strip_job_dir(job_root)

    assert report.unknown_entries == []
    assert not (job_root / "meshes").exists()
    assert (job_root / ".stripped.json").is_file()


def test_every_evidence_directory_passes_before_full_strip_mutates_job(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-one-corrupt-segment"
    paths = _make_realistic_job(job_root)
    case = paths["case"]
    shutil.copytree(case / "a0", case / "a1")
    corrupt = case / "a1" / "evidence" / "openfoam_evidence.tar.gz"
    corrupt.write_bytes(corrupt.read_bytes()[:-8])

    with pytest.raises(JobRetentionRefused, match="cases/c1_u25/a1/evidence"):
        strip_job_dir(job_root)

    assert (job_root / "meshes" / "c1" / "constant" / "polyMesh" / "points").is_file()
    assert (case / "141" / "U").is_file()
    assert paths["bundle"].is_file()
    assert corrupt.is_file()
    assert not (job_root / ".stripped.json").exists()


@pytest.mark.parametrize("state", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize("relative", [
    "cases/c1_u25/1e-2/U",
    "cases/c1_u25/processor0/141/U",
    "cases/c1_u25/processors4/141/U",
    "cases/c1_u25/transient_a0/0.1/U",
    "cases/c1_u25/transient_a0/transient_retry/0.2/p",
    "cases/c1_u25/constant/transportProperties",
    "cases/c1_u25/system/fvSchemes",
    "cases/c1_u25/postProcessing/yPlus/0/yPlus.dat",
    "cases/c1_u25/mesh-evidence/system/meshDict",
    "cases/c1_u25/VTK/earlier.vtu",
    "cases/c1_u25/log.pimpleFoam",
    "meshes/unused/constant/polyMesh/points",
])
def test_full_strip_covers_every_scientific_deletion_target_before_any_removal(
    tmp_path: Path, state: str, relative: str,
) -> None:
    root = tmp_path / "partial-job"
    _make_realistic_job(root)
    _write_json(root / "status.json", {"state": state, "completed_cases": 1})
    _write_json(root / "result.json", {"state": state, "polars": []})
    _write(root / relative, b"unpackaged scientific state")
    # Even known disposable state must survive a refused whole-job preflight.
    _write(root / "cases/c1_u25/transient_a0/march_budget.json", b"process arming")
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before


@pytest.mark.parametrize("relative", [
    "cases/sibling/141/U",
    "cases/c1_u25/transient_a1/141/U",
    "cases/c1_u25/processor0/141/U",
    "meshes/sibling/constant/polyMesh/points",
])
def test_equal_bytes_in_a_sibling_archive_do_not_prove_source_custody(tmp_path: Path, relative: str):
    root = tmp_path / "sibling-scope"
    paths = _make_realistic_job(root)
    # Matching an archive checksum somewhere in the job is insufficient: the
    # file must belong to the exact source identified by that manifest.
    payload = (paths["case"] / "141/U").read_bytes() if relative.endswith("/U") else b"mesh-points"
    _write(root / relative, payload)
    before = _retention_snapshot(root)
    with pytest.raises(JobRetentionRefused, match="no exact authenticated archive coverage"):
        strip_job_dir(root)
    assert _retention_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "missing-manifest", "missing-archive", "empty-bundle", "missing-source",
    "wrong-case", "wrong-post", "excluded-fields", "changed-live-bytes", "linked-time",
])
def test_full_strip_refuses_missing_stale_or_ambiguous_coverage(tmp_path: Path, fault: str):
    root = tmp_path / "damaged-proof"
    paths = _make_realistic_job(root)
    manifest = json.loads(paths["manifest"].read_bytes())
    with tarfile.open(paths["bundle"], "r:gz") as archive:
        members = {
            member.name: archive.extractfile(member).read()
            for member in archive if member.isfile() and member.name != "evidence_manifest.json"
        }
    if fault == "missing-manifest":
        paths["manifest"].unlink()
    elif fault == "missing-archive":
        paths["bundle"].unlink()
    elif fault == "changed-live-bytes":
        # Same length, different bytes: a size-only proof would lose this state.
        (paths["case"] / "141/U").write_bytes(b"V141")
    elif fault == "linked-time":
        saved = tmp_path / "saved-time"
        (paths["case"] / "141").rename(saved)
        (paths["case"] / "141").symlink_to(saved, target_is_directory=True)
    else:
        if fault == "empty-bundle":
            manifest["files"] = []
            members = {}
        elif fault == "missing-source":
            manifest.pop("casePath")
        elif fault == "wrong-case":
            manifest["casePath"] = str(root / "cases/sibling")
            manifest["postPath"] = manifest["casePath"]
        elif fault == "wrong-post":
            manifest["postPath"] = str(paths["case"] / "transient_a0")
        elif fault == "excluded-fields":
            manifest["bundleExcludes"].append("time_directories")
            members = {name: data for name, data in members.items() if not name.startswith("time_directories/")}
        _write_json(paths["manifest"], manifest)
        _write_gzip_evidence_archive(paths["bundle"], paths["manifest"], members)
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="full strip refused"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before
    if fault == "linked-time":
        assert (saved / "U").read_bytes() == b"U141"


def test_full_strip_still_removes_only_disposable_process_state_without_an_archive(tmp_path):
    root = tmp_path / "disposable"
    _write_json(root / "status.json", {"state": "cancelled", "completed_cases": 0})
    compiler = _write(root / "cases/case/dynamicCode/code.C", b"generated code")
    budget = _write(root / "cases/case/transient/march_budget.json", b"mutable watchdog")
    diagnostic = _write(root / "cases/case/material-domain-diagnostic.json", b"retained diagnostic")

    report = strip_job_dir(root)

    assert not compiler.exists() and not budget.exists()
    assert diagnostic.read_bytes() == b"retained diagnostic"
    assert report.unknown_entries == []
    assert strip_job_dir(root).no_op


def test_case_state_strip_does_not_require_complete_local_archive(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "job-keep-state-corrupt-bundle"
    paths = _make_realistic_job(job_root)
    paths["bundle"].write_bytes(paths["bundle"].read_bytes()[:-8])

    report = strip_job_dir(job_root, keep_case_state=True)

    assert report.kept_case_state is True
    assert (job_root / "meshes").is_dir()
    assert (paths["case"] / "141" / "U").is_file()
    assert paths["bundle"].is_file()


def test_uncovered_full_upgrade_preserves_the_continuation_strip_and_all_remaining_state(tmp_path):
    root = tmp_path / "continuation-upgrade"
    paths = _make_realistic_job(root)
    _write(paths["case"] / "processor0/141/U", b"unarchived restart")
    strip_job_dir(root, keep_case_state=True)
    before = _retention_snapshot(root)

    with pytest.raises(JobRetentionRefused, match="processor0/141/U.*no exact authenticated archive coverage"):
        strip_job_dir(root)

    assert _retention_snapshot(root) == before
    assert strip_job_dir(root, keep_case_state=True).no_op


def test_strip_idempotency_uses_marker(tmp_path: Path):
    job_root = tmp_path / "job-idempotent"
    _make_realistic_job(job_root)

    first = strip_job_dir(job_root)
    second = strip_job_dir(job_root)

    assert first.no_op is False
    assert (job_root / ".stripped.json").is_file()
    marker = json.loads((job_root / ".stripped.json").read_text())
    assert marker["schemaVersion"] == 2
    assert marker["complete"] is True
    assert second.no_op is True
    assert second.bytes_freed == 0
    assert second.files_removed == 0


def test_unknown_case_entries_are_retained_and_reported(tmp_path: Path):
    job_root = tmp_path / "job-unknown"
    paths = _make_realistic_job(job_root, unknown=True)

    report = strip_job_dir(job_root)

    assert paths["unknown"].is_file()
    assert "cases/c1_u25/operator_notes.dat" in report.unknown_entries
    # An incomplete pass must remain retryable.  A strength-only success marker
    # hid this unknown forever in production, even after a later engine learned
    # how to archive/remove it.
    assert not (job_root / ".stripped.json").exists()

    paths["unknown"].unlink()
    retried = strip_job_dir(job_root)
    assert retried.no_op is False
    assert retried.unknown_entries == []
    assert (job_root / ".stripped.json").is_file()


def test_legacy_strength_marker_is_not_complete_retention_proof(tmp_path: Path):
    """MUST-CATCH: schema-1 wrote a marker despite retained unknown entries.

    A legacy full-strength marker must get one real fail-safe re-evaluation,
    not suppress cleanup solely because its requested mode was already full.
    """

    job_root = tmp_path / "job-legacy-strip-marker"
    paths = _make_realistic_job(job_root)
    _write_json(
        job_root / ".stripped.json",
        {
            "timestamp": "2026-07-17T00:00:00+00:00",
            "mode": "full",
            "keep_case_state": False,
            "bytes_freed": 1,
            "files_removed": 1,
            "dirs_removed": 1,
        },
    )

    report = strip_job_dir(job_root)

    assert report.no_op is False
    assert report.unknown_entries == []
    assert not paths["case"].joinpath("constant").exists()
    marker = json.loads((job_root / ".stripped.json").read_text())
    assert marker["schemaVersion"] == 2
    assert marker["complete"] is True


def test_unrecognized_transient_json_is_not_deleted_by_marker_allowlist(tmp_path: Path):
    job_root = tmp_path / "job-unknown-transient-json"
    paths = _make_realistic_job(job_root)
    unknown = _write_json(
        paths["case"] / "transient" / "operator_diagnostic.json",
        {"must_survive": True},
    )

    report = strip_job_dir(job_root)

    assert unknown.is_file()
    assert (
        "cases/c1_u25/transient/operator_diagnostic.json"
        in report.unknown_entries
    )


def test_full_strip_retains_immutable_markers_without_exact_archive_members(
    tmp_path: Path,
    monkeypatch,
):
    """False-positive guard for the preserved failed production generation.

    Old engines left real trajectory/quality records but their manifest/archive
    did not contain those members.  A filename match alone must never authorize
    deletion; the unrelated mutable watchdog marker remains safe to remove.
    """

    job_root = tmp_path / "job-old-source-unarchived-start"
    job_id = job_root.name
    _write_json(job_root / "request.json", {"job_id": job_id})
    _write_json(job_root / "result.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "status.json", {"job_id": job_id, "state": "completed"})
    _write_json(job_root / "runtime.json", {"job_id": job_id, "process_count": 0})
    case = job_root / "cases" / "c0p05_u166_a0"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(case / "constant" / "polyMesh" / "points", b"steady mesh\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    _write(transient / "constant" / "polyMesh" / "points", b"transient mesh\n")
    _write(transient / "0.4" / "U", b"final velocity field\n")
    _write(transient / "0.4" / "p", b"final pressure field\n")
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )
    pipeline._archive_case_evidence(
        case,
        transient,
        CaseOutcome(
            spec=CaseSpec(chord=0.05, speed=166.0, aoa_deg=0.0),
            reynolds=568_493,
            unsteady=True,
        ),
    )
    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert all(
        entry["path"]
        not in {
            "openfoam/transient/transient_start.json",
            "openfoam/transient/urans_early_stop.json",
        }
        for entry in manifest["files"]
    )
    assert (case / "evidence" / "engine_evidence.tar.zst").is_file()

    # Recreate the exact preserved old-engine condition: the live files exist,
    # but the already-finalized immutable generation has no marker member.
    transient_start = _write(
        transient / pipeline.TRANSIENT_START_MARKER,
        b'{\n  "transient_start": 0.0\n}\n',
    )
    early_stop = _write(
        transient / pipeline.URANS_EARLY_STOP_MARKER,
        b'{\n  "retain_from": 0.0,\n  "period_s": 0.01\n}\n',
    )
    march_budget = _write_json(
        transient / pipeline.MARCH_BUDGET_MARKER_FILENAME,
        {"end_t": 0.4, "budget_s": 14400.0, "wall_start": 123.0},
    )

    report = strip_job_dir(job_root)

    assert transient_start.is_file()
    assert early_stop.is_file()
    assert not march_budget.exists()
    assert report.unknown_entries == [
        "cases/c0p05_u166_a0/transient/transient_start.json",
        "cases/c0p05_u166_a0/transient/urans_early_stop.json",
    ]
    assert not (job_root / ".stripped.json").exists()


def test_windowless_evidence_keeps_only_the_latest_real_field_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_root = tmp_path / "cancelled-windowless"
    _write_json(job_root / "status.json", {"state": "cancelled", "completed_cases": 1})
    case = job_root / "cases" / "case"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    for time_name in ("0.1", "0.2", "0.3"):
        _write(transient / time_name / "U", time_name.encode("ascii"))
        _write(transient / time_name / "p", time_name.encode("ascii"))
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )

    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=90.0, aoa_deg=14.0),
        reynolds=300_000,
        unsteady=True,
        converged=False,
    )
    pipeline._archive_case_evidence(case, transient, outcome)

    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text()
    )
    time_members = sorted(
        entry["path"]
        for entry in manifest["files"]
        if entry["role"] == "time_directory"
    )
    assert time_members == [
        "time_directories/0.3/U",
        "time_directories/0.3/p",
    ]
    before = _retention_snapshot(job_root)
    with pytest.raises(JobRetentionRefused, match="0.1/U.*no exact authenticated archive coverage"):
        strip_job_dir(job_root)
    assert _retention_snapshot(job_root) == before


def test_exact_evidence_window_is_independent_of_media_rendering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_root = tmp_path / "selected-window"
    _write_json(job_root / "status.json", {"state": "completed"})
    case = job_root / "cases" / "case"
    transient = case / "transient"
    _write(case / "system" / "controlDict", b"application simpleFoam;\n")
    _write(transient / "system" / "controlDict", b"application pimpleFoam;\n")
    for time_name in ("0.1", "0.2", "0.3", "0.4"):
        _write(transient / time_name / "U", time_name.encode("ascii"))
    monkeypatch.setattr(
        pipeline,
        "get_settings",
        lambda: Settings(
            data_dir=tmp_path,
            evidence_bucket=None,
            evidence_remote_only=False,
        ),
    )

    outcome = CaseOutcome(
        spec=CaseSpec(chord=0.05, speed=90.0, aoa_deg=14.0),
        reynolds=300_000,
        # Certified no-shedding URANS is displayed as steady-equivalent, but
        # its field evidence still belongs to the real retained URANS window.
        unsteady=False,
        converged=True,
        force_history=ForceHistory(
            t=[0.1, 0.2, 0.3, 0.4],
            cl=[0.1, 0.1, 0.1, 0.1],
            cd=[0.01, 0.01, 0.01, 0.01],
            cm=[0.0, 0.0, 0.0, 0.0],
            window_start=0.2,
            window_end=0.3,
        ),
    )
    start, end = pipeline._retained_field_evidence_window(outcome, None)
    pipeline._archive_case_evidence(
        case,
        transient,
        outcome,
        start_time=start,
        end_time=end,
        requested_fields=[],
    )

    manifest = json.loads(
        (case / "evidence" / "evidence_manifest.json").read_text()
    )
    assert sorted(
        entry["path"]
        for entry in manifest["files"]
        if entry["role"] == "time_directory"
    ) == ["time_directories/0.2/U", "time_directories/0.3/U"]
    before = _retention_snapshot(job_root)
    with pytest.raises(JobRetentionRefused, match="0.1/U.*no exact authenticated archive coverage"):
        strip_job_dir(job_root)
    assert _retention_snapshot(job_root) == before


def test_running_guard_refuses_strip_and_delete(tmp_path: Path):
    job_root = tmp_path / "job-running"
    _make_realistic_job(job_root)
    with (job_root / ".execute.lock").open("w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(JobRetentionRefused):
            strip_job_dir(job_root)
        with pytest.raises(JobRetentionRefused):
            delete_job_dir(job_root)


def test_released_fresh_lock_does_not_delay_terminal_retention(tmp_path: Path):
    job_root = tmp_path / "job-released-lock"
    _make_realistic_job(job_root)
    _write(job_root / ".execute.lock", b"released moments ago")

    report = strip_job_dir(job_root)

    assert report.bytes_freed > 0


def test_api_strip_preserves_served_media_and_reports_maintenance():
    client = TestClient(app)
    job_id = "retention-api-strip"
    job_root = _clean_store_job(job_id)
    paths = _make_realistic_job(job_root)
    uncovered = _write(paths["case"] / "transient_a13/0.1/U", b"partial cancelled attempt")
    before = _retention_snapshot(job_root)
    refused = client.post(f"/jobs/{job_id}/strip", json={"keep_case_state": False})
    assert refused.status_code == 409
    assert "no exact authenticated archive coverage" in refused.json()["detail"]
    assert _retention_snapshot(job_root) == before
    # Remove only this deliberately unarchived test input, then exercise the
    # unchanged successful HTTP/media/maintenance journey below.
    uncovered.unlink()

    response = client.post(f"/jobs/{job_id}/strip", json={"keep_case_state": False})

    assert response.status_code == 200
    body = response.json()
    assert body["bytes_freed"] > 0
    assert body["unknown_entries_count"] == 0

    media = client.get(f"/jobs/{job_id}/files/cases/c1_u25/a0/images/velocity_magnitude.png")
    assert media.status_code == 200
    assert media.content.startswith(b"\x89PNG")

    jobs = client.get("/maintenance/jobs").json()
    # Cross-runtime contract pin: wrapped {"items": [...]}, never a bare list
    # (the node orphan sweep iterates response.items — incident 2026-07-10:
    # a bare list shipped and every prod orphan sweep failed "not iterable").
    assert isinstance(jobs, dict)
    assert any(row["job_id"] == job_id and row["mtime_epoch"] > 0 and row["bytes"] is None for row in jobs["items"])

    disk = client.get("/maintenance/disk").json()
    assert disk["total_bytes"] > 0
    assert disk["free_bytes"] >= 0
    assert 0 <= disk["used_pct"] <= 100


def test_api_running_guard_and_delete_status_codes(tmp_path):
    from airfoilfoam.automatic_retention import direct_request, disposable
    local = tmp_path / "legacy-mirror"
    _write_json(local / "request.json", {"execution_id":None})
    _write_json(local / "status.json", {"job_id":local.name,"state":"cancelled","completed_cases":0})
    _write(local / ".execute.lock", b"")
    record = _write(local / "cases/c0/a0/evidence/historical_raw_custody.database.json", b"registered physical custody")
    original = _write(record.parent / "engine_evidence.tar.zst", b"original stored bytes")
    with pytest.raises(JobRetentionRefused):
        disposable(local, None)
    with pytest.raises(JobRetentionRefused):
        strip_job_dir(local, keep_case_state=False, source_guard=direct_request)
    assert original.read_bytes() == b"original stored bytes" and record.is_file()
    redirected = tmp_path / "direct-case-with-alias"
    _write_json(redirected / "request.json", {"execution_id":None})
    _write_json(redirected / "status.json", {"job_id":redirected.name,"state":"failed","completed_cases":0})
    (redirected/"cases").mkdir()
    (redirected/"cases/other").symlink_to(local/"cases/c0",target_is_directory=True)
    with pytest.raises(JobRetentionRefused, match="unknown linked case"):
        strip_job_dir(redirected, keep_case_state=False, source_guard=direct_request)
    assert original.read_bytes() == b"original stored bytes"

    client = TestClient(app)
    running_id = "retention-api-running"
    running_root = _clean_store_job(running_id)
    _make_realistic_job(running_root)
    with (running_root / ".execute.lock").open("w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert client.post(f"/jobs/{running_id}/strip", json={}).status_code == 409
        assert client.delete(f"/jobs/{running_id}").status_code == 409

    delete_id = "retention-api-delete"
    delete_root = _clean_store_job(delete_id)
    _make_realistic_job(delete_root)

    deleted = client.delete(f"/jobs/{delete_id}")
    assert deleted.status_code == 200
    assert deleted.json()["bytes_freed"] > 0
    assert not delete_root.exists()
    assert client.delete("/jobs/retention-api-missing").status_code == 404


@pytest.mark.parametrize("first_import", [
    "automatic_retention", "closed_progressive_retention", "working_file_recovery", "working_file_restore",
])
def test_sweeper_retention_imports_only_docker_copy_sources(tmp_path, first_import):
    import shlex
    import subprocess
    import sys
    import textwrap

    from airfoilfoam.force_coefficient_files import FORCE_COEFFICIENT_FILENAMES, force_coefficient_file_generation
    from airfoilfoam.openfoam import dialects

    assert dialects.force_coefficient_file_generation is force_coefficient_file_generation
    assert tuple(dict.fromkeys(d.coefficient_filename for d in dialects._DIALECTS)) == FORCE_COEFFICIENT_FILENAMES
    repo = Path(__file__).resolve().parents[1]
    image = tmp_path / "image"
    stage = None
    # Derive membership from the real Dockerfile rather than a second file list.
    for line in (repo / "docker/Dockerfile.node").read_text().replace("\\\n", " ").splitlines():
        parts = shlex.split(line, comments=True)
        if not parts:
            continue
        if parts[0] == "FROM":
            stage = parts[-1]
        if stage == "sweeper" and parts[0] == "COPY" and any(p.startswith("src/airfoilfoam/") for p in parts[1:-1]):
            destination = image / Path(parts[-1]).relative_to("/")
            destination.mkdir(parents=True, exist_ok=True)
            for source in parts[1:-1]:
                assert source.startswith("src/airfoilfoam/") and (repo / source).is_file()
                shutil.copyfile(repo / source, destination / Path(source).name)
    source_root = image / "app/src"
    assert (source_root / "airfoilfoam/__init__.py").is_file()
    assert not (source_root / "airfoilfoam/openfoam").exists()
    assert not (source_root / "airfoilfoam/models.py").exists()
    probe = textwrap.dedent("""\
        import importlib
        from importlib.machinery import PathFinder
        from pathlib import Path
        import sys

        root = Path(sys.argv[1]).resolve()
        class ShippedPackageFinder:
            @staticmethod
            def find_spec(fullname, path=None, target=None):
                # The retention image deliberately omits the HTTP framework.
                if fullname.split(".", 1)[0] in ("fastapi", "starlette"):
                    raise ModuleNotFoundError(fullname + " is absent from the retention runtime")
                if fullname == "airfoilfoam" or fullname.startswith("airfoilfoam."):
                    spec = PathFinder.find_spec(fullname, [str(root)] if path is None else path)
                    if spec is None or spec.origin is None or not Path(spec.origin).resolve().is_relative_to(root):
                        raise ModuleNotFoundError(fullname + " is absent from the Docker COPY files")
                    return spec
        # Refuse editable installs and other full-tree fallbacks, even in this venv.
        sys.meta_path.insert(0, ShippedPackageFinder())
        importlib.import_module("airfoilfoam." + sys.argv[2])
        from airfoilfoam.automatic_retention import main
        from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
        from airfoilfoam.working_file_recovery import recover
        from airfoilfoam.force_coefficient_files import FORCE_COEFFICIENT_FILENAMES, force_coefficient_file_generation

        assert all(callable(f) for f in (main, reclaim_closed_progressive_files, recover))
        assert "airfoilfoam.openfoam" not in sys.modules and "numpy" not in sys.modules
        assert "fastapi" not in sys.modules and "starlette" not in sys.modules
        for filename in FORCE_COEFFICIENT_FILENAMES:
            stem = Path(filename).stem
            assert force_coefficient_file_generation(filename) == (filename, -1)
            for digits in ("0", "12", "012"):
                assert force_coefficient_file_generation(stem + "_" + digits + ".dat") == (filename, int(digits))
            for digits in ("-1", "1.5", "١", ""):
                assert force_coefficient_file_generation(stem + "_" + digits + ".dat") is None
        assert force_coefficient_file_generation("unrelated.dat") is None
    """)
    result = subprocess.run(
        [sys.executable, "-IB", "-c", probe, str(source_root), first_import],
        cwd=image, capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_preserved_solver_samples_current_force_coefficient_generation(tmp_path):
    from airfoilfoam.closed_progressive_retention import _preserved_solver_tree

    root = tmp_path / "job"
    solver = root / "cases" / "foil" / "transient_a2" / "postProcessing" / "forceCoeffs1" / "0"
    _write(solver / "coefficient.dat", b"classic generation")
    _write(solver / "coefficient_0.dat", b"older numbered generation")
    current = _write(solver / "coefficient_12.dat", b"current numbered generation")

    preserved = _preserved_solver_tree(root, Path("cases/foil/transient_a2"))

    assert preserved["sample"] == {
        "path": current.relative_to(root).as_posix(),
        "sha256": hashlib.sha256(current.read_bytes()).hexdigest(),
        "byteSize": current.stat().st_size,
    }
    assert (solver / "coefficient.dat").is_file()
    assert (solver / "coefficient_0.dat").is_file()

    mixed = _write(solver / "forceCoeffs.dat", b"mixed dialect")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient dialects"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))
    mixed.unlink()

    segment_alias = _write(solver.parent / "0.0" / "coefficient.dat", b"aliased segment")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient segments"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))
    segment_alias.unlink()

    _write(solver / "coefficient_012.dat", b"ambiguous generation")
    with pytest.raises(JobRetentionRefused, match="ambiguous force coefficient generations"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))

    (solver / "coefficient_012.dat").unlink()
    current.write_bytes(b"")
    with pytest.raises(JobRetentionRefused, match="current force coefficient generation is empty"):
        _preserved_solver_tree(root, Path("cases/foil/transient_a2"))


@pytest.mark.parametrize("mode", ["no-media", "rans-images", "rans-original-images", "urans-images", "urans-all-media", "urans-all-media-typed", "urans-empty", "urans-preserve-next", "urans-preserve-linked", "urans-foreign-method", "urans-foreign-solver"])
def test_closed_progressive_exact_duplicates_require_whole_job_proof(tmp_path, monkeypatch, mode):
    keep_media = mode != "no-media"
    urans = mode.startswith("urans-")
    mixed_media = mode.startswith("urans-all-media")
    extended_media = mixed_media or mode == "rans-original-images"
    from datetime import datetime, timezone
    import runpy
    peer = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-engine.py"))
    native = (Path(__file__).resolve().parents[1] / "src/airfoilfoam/closed_progressive_retention.py").read_text()

    job = "ddfebc12-aeb9-4d2c-8ef7-794cb27ca0bc"
    settings = get_settings().model_copy(update={"data_dir": tmp_path, "control_plane_token": "fixture-control"})
    root = tmp_path / "jobs" / job
    case = root / "cases" / "foil"
    post = case / "transient_a0"
    archived = b"actual saved field"
    sha = lambda b: hashlib.sha256(b).hexdigest()
    copies = [_write(post / t / "U", archived) for t in ("1", "2")]
    _write(post / "2" / "p", b"last pressure")
    mismatch = _write(post / "1" / "p", b"changed same size")
    force = _write(post / "postProcessing" / "forceCoeffs" / "0" / "coefficient.dat", archived)
    other = _write(post / "postProcessing" / "unknown.dat", b"unique archive-independent record")
    members = [{"path": f"time_directories/{t}/U", "byteSize": len(archived), "sha256": sha(archived)} for t in ("1", "2")]
    members.append({"path": "time_directories/1/p", "byteSize": len(mismatch.read_bytes()), "sha256": sha(b"other")})
    members.append({"path": "openfoam/postProcessing/forceCoeffs/0/coefficient.dat", "byteSize": len(archived), "sha256": sha(archived)})
    members.append({"path": "openfoam/mesh_evidence/log.blockMesh", "byteSize": 3, "sha256": sha(b"log")})
    archive_members = {
        **{f"time_directories/{t}/U": archived for t in ("1", "2")},
        "time_directories/1/p": b"other",
        "openfoam/postProcessing/forceCoeffs/0/coefficient.dat": archived,
        "openfoam/mesh_evidence/log.blockMesh": b"log",
    }
    if extended_media:
        members[2]["byteSize"] = len(archive_members["time_directories/1/p"])
    duplicates = [copies[0], force]
    protected = {}
    if urans:
        for rel, item, deletable in (
            ("log.pimpleFoam", "openfoam/logs/transient_a0/log.pimpleFoam", True),
            ("1/uniform/time", "time_directories/1/uniform/time", False),
            ("1/core.123", "time_directories/1/core.123", False),
            ("1/excluded", "time_directories/1/excluded", False),
            ("processor0/1/U", None, False),
            ("VTK/transient_a0_302766/internal.vtu", None, False),
        ):
            source = _write(post / rel, rel.encode())
            if item:
                if extended_media and item == "time_directories/1/excluded":
                    item = "frames/excluded"
                members.append({"path": item, "byteSize": len(rel), "sha256": sha(rel.encode())})
                archive_members[item] = rel.encode()
            if deletable:
                duplicates.append(source)
            else:
                protected[source] = source.read_bytes()
        link = post / "processor0/1/uniform"
        link.symlink_to("../../1/uniform", target_is_directory=True)
        base_time = _write(case / "3180/uniform/time", b"original case time")
        protected[base_time] = base_time.read_bytes()
        base_link = case / "processor2/3180/uniform"
        base_link.parent.mkdir(parents=True)
        base_link.symlink_to("../../3180/uniform", target_is_directory=True)
    cache_bytes = b"local-only cache data"
    members.append({"path":"openfoam/postProcessing/historical_cache/member.bin","byteSize":len(cache_bytes),
                    "sha256":sha(cache_bytes)})
    archive_members["openfoam/postProcessing/historical_cache/member.bin"] = cache_bytes
    proofs, points = [], []
    retained, archives = {}, {}
    for index in (0, 1):
        base = f"a{index}/evidence"
        directory = f"cases/foil/{base}"
        folder = root / directory
        original = case / f"a{index}/images/pressure.png"
        scaled = folder / "scaled_media/default_v1_zoom2/v8/pressure.png"
        has_images = keep_media and mode != "urans-empty" and (not urans or index == 0)
        pictures = [(original, b"engine image"), (scaled, b"scaled image")]
        if urans or mode == "rans-original-images":
            pictures.append((folder / "scaled_media/default_v1_zoom2/v7/pressure.png", b"previous scale"))
        media = {"instantaneous": {"pressure": f"a{index}/images/pressure.png"} if has_images else {}}
        media_rows = []
        if mixed_media and has_images:
            from airfoilfoam.models import ALL_IMAGE_FIELDS
            pictures = []
            media = {key: {} for key in ("instantaneous", "mean", "video")}
            for field_index, field in enumerate(ALL_IMAGE_FIELDS):
                for key, kind, role, suffix, mime in (
                    ("instantaneous", "image", "instantaneous", ".png", "image/png"),
                    ("mean", "image", "mean", "_mean.png", "image/png"),
                    ("video", "video", "instantaneous", ".mp4", "video/mp4"),
                ):
                    name = field.value + suffix
                    media[key][field.value] = f"a{index}/images/{name}"
                    paths = [case / media[key][field.value], *(
                        folder / f"scaled_media/default_v1_zoom2/{version}/{name}" for version in ("v8", "v7")
                    )]
                    for version, path in enumerate(paths):
                        header = b"\x00\x00\x00\x18ftypmp42" if kind == "video" else b"\x89PNG\r\n\x1a\n"
                        pictures.append((path, header + f"saved {field.value} {role} {version}".encode()))
                    # The registered selection can be original or scaled; both
                    # versions and all original stills/movies must remain local.
                    registered = paths[field_index % 2]
                    media_rows.append({
                        "path": registered.relative_to(root).as_posix(), "field": field.value,
                        **({"kind": kind, "role": role, "mimeType": mime}
                           if key != "instantaneous" or mode.endswith("-typed") else {}),
                        "id": f"00000000-0000-4000-8000-{len(media_rows) + 1:012d}",
                        "legend": {"mode": "track", "vmin": -1.25, "vmax": 2.75,
                                   "policy": "default_v1_zoom2", "version": 8, "status": "ready"},
                    })
        for picture, data in pictures if has_images else ():
            _write(picture, data + str(index).encode())
            retained[picture] = picture.read_bytes()
        solver = case / f"transient_a{index}" if urans else post
        if mode == "urans-foreign-solver" and index == 0:
            solver = case / "transient_a1"
        solver.mkdir(exist_ok=True)
        mf = _write_json(folder / "evidence_manifest.json", {"casePath": str(case), "postPath": str(solver),
                          "methodKey": "openfoam.urans" if urans and mode != "urans-foreign-method" else "openfoam.rans",
                          "unsteady": urans and index == 1,
                          "bundleExcludes": ["frames"] if extended_media else ["frames", "time_directories/1/excluded"],
                          "files": members if not index else [], "media": media})
        mf_sha = sha(mf.read_bytes())
        upload = f"upload-{index}"
        bundle = b"gzip"
        if extended_media:
            from airfoilfoam.evidence_store import create_tar_zst, verify_local_archive_manifest_members
            source = tmp_path / "archive-source" / str(index)
            _write(source / "evidence_manifest.json", mf.read_bytes())
            bundled = {name: data for name, data in archive_members.items()
                       if not name.startswith("frames/")} if not index else {}
            for name, data in bundled.items():
                _write(source / name, data)
            archive = tmp_path / f"authenticated-{index}.tar.zst"
            record = create_tar_zst(source, archive, level=10)
            verified, count = verify_local_archive_manifest_members(archive, expected_manifest=mf.read_bytes())
            assert verified == record and count == len(bundled)
            restored = tmp_path / "archive-restored" / str(index)
            assert extract_verified_evidence_archive(
                archive, restored, compression="zstd", expected_manifest=mf.read_bytes(),
            ) == len(bundled)
            assert (restored / "evidence_manifest.json").read_bytes() == mf.read_bytes()
            assert {p.relative_to(restored).as_posix(): p.read_bytes() for p in restored.rglob("*") if p.is_file()} == {
                "evidence_manifest.json": mf.read_bytes(), **bundled,
            }
            bundle = archive.read_bytes()
        archives[upload] = bundle
        proof = {"directory": directory, "manifestSha256": mf_sha, "manifestByteSize": mf.stat().st_size,
                 "brokeredUploadId": upload, "generation": "18446744073709551614", "receiptHmac": "f" * 64}
        auth = {"jobId": job, "caseSlug": "foil", "evidenceBase": base, "receiptHmac": proof["receiptHmac"],
                "receipt": {"brokeredUploadId": upload, "remote": {"generation": proof["generation"], "manifestSha256": mf_sha, "storedSha256": sha(bundle), "storedByteSize": len(bundle)}}}
        _write_json(folder / "brokered_hub_binding.database.json", {"authorization": auth, "schemaVersion": 1, "state": "hub_progressive_custody"})
        intent = {"authorization": auth, "schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent",
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        _write_json(folder / "brokered_local_reclaim.intent.json", intent)
        _write_json(folder / "brokered_local_reclaim.json", {"authorization": auth, "state": "complete", "schemaVersion": 1, "bytesDeleted": 0, "deletedPaths": [],
                    "intentSha256": sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})
        artifacts = [{"path": f"{base}/evidence_manifest.json", "kind": "manifest", "sha256": mf_sha, "byte_size": mf.stat().st_size},
                     {"path": f"{base}/engine_evidence.tar.zst", "kind": "engine_bundle", "sha256": sha(bundle), "byte_size": len(bundle)}]
        if not index:
            artifacts.append({"path": f"{base}/{members[0]['path']}", "kind": "time_directory", "sha256": sha(archived), "byte_size": len(archived)})
            artifacts.append({"path": f"{base}/openfoam/mesh_evidence/log.blockMesh", "kind": "mesh_evidence", "sha256": sha(b"log"), "byte_size": 3})
        catalog = sorted(f"{'mesh' if a['kind'] == 'mesh_evidence' else a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in artifacts)
        proof["catalogSha256"] = sha("\n".join(catalog).encode())
        points.append({"case_slug": "foil", "evidence_artifacts": artifacts})
        if keep_media:
            if urans:
                proof["regime"] = "urans"
            registered = original if urans or mode == "rans-original-images" else scaled
            proof["keepMedia"] = media_rows if mixed_media else [{"path": registered.relative_to(root).as_posix(), "sha256": sha(retained[registered]),
                                   "byteSize": len(retained[registered]), "field": "pressure"}] if has_images else []
            for row in media_rows:
                data = retained[root / row["path"]]
                row.update(sha256=sha(data), byteSize=len(data), evidenceSha256=mf_sha,
                           engineUrl=f"/jobs/{job}/files/{row['path']}")
            points[-1]["images"] = {"pressure": "/jobs/" + job + "/files/" + original.relative_to(root).as_posix()} if has_images else {}
            if mixed_media:
                points[-1].update({result_key: {field: f"/jobs/{job}/files/cases/foil/{name}"
                                               for field, name in media.get(manifest_key, {}).items()}
                                  for manifest_key, result_key in (("instantaneous", "images"), ("mean", "mean_images"), ("video", "video"))})
        proofs.append(proof)
    _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    status = _write_json(root / "status.json", {"job_id": job, "state": "completed"})
    lockpath = _write(root / ".execute.lock", b"")
    scope = {"keepMedia": keep_media, "nonce": "test-session", "id": job, "helper": sha(native.encode()), "jobsInode": peer["inode"](root.parent),
             "jobInode": peer["inode"](root), "lockInode": peer["inode"](lockpath)}
    readbacks = [dict(brokeredUploadId=p["brokeredUploadId"], generation=p["generation"], storedSha256=sha(archives[p["brokeredUploadId"]]),
                      storedByteSize=len(archives[p["brokeredUploadId"]]), verifiedAt=datetime.now(timezone.utc).isoformat()) for p in proofs]
    preserve_directory = "cases/foil/transient_a2" if mode in {"urans-preserve-next", "urans-preserve-linked"} else None
    child_id = "adf10a20-1b23-463c-8027-000000000041"
    linked_owner = child_id + "/foil_a12" if mode == "urans-preserve-linked" else None
    def request(proof_list=proofs, plan=None, objects=readbacks, mode=None, token="fixture-control", peer_scope=None,
                preserve=preserve_directory, continuation=linked_owner):
        mode = mode or ("reclaim" if plan else "proof")
        linked = continuation if preserve is not None else None
        ctx = {**scope, "mode": mode, "plan": plan, "preserveSolver": preserve, "linkedContinuation": linked, **(peer_scope or {})}
        body = json.dumps({"keepMedia":keep_media,"preserveSolver":preserve,"linkedContinuation":linked,"id": job, "step": 2 if plan else 1, "helper": scope["helper"], "mode": mode,
                           "expectedPlan": plan, "manifests": proof_list, "readbacks": objects if plan else []})
        packet = {"body": body, "mac": peer["signature"](token, "request", ctx["nonce"], body)}
        answer = peer["run_engine"](ctx, packet, native, settings)
        assert answer["mac"] == peer["signature"](token, "response", ctx["nonce"], answer["body"])
        return json.loads(answer["body"])["result"]

    def refused(*args, **kwargs):
        with pytest.raises(JobRetentionRefused) as caught:
            request(*args, **kwargs)
        return str(caught.value)

    if preserve_directory:
        next_solver = root / preserve_directory
        coefficient = _write(next_solver / "postProcessing/forceCoeffs/0/coefficient.dat", b"0.1 0.2 0.015 0.001\n")
        original_bytes = coefficient.read_bytes()
        unique = _write(next_solver / "1/U", b"unreported flow field")
        mesh = root / "meshes/recipe/constant/polyMesh"
        faces = _write(mesh / "faces", b"original shared mesh")
        (next_solver / "constant").mkdir()
        (next_solver / "constant/polyMesh").symlink_to(mesh, target_is_directory=True)
        if linked_owner:
            child = root.parent / child_id
            child_case = child / "cases/foil_a12"
            (child_case / "transient_a2/1").mkdir(parents=True)
            clone = child_case / "transient_a2/1/U"
            os.link(unique, clone)
            mesh_clones = []
            for location in ("constant", "transient_a2/constant"):
                copy = child_case / location / "polyMesh/faces"
                copy.parent.mkdir(parents=True)
                os.link(faces,copy)
                mesh_clones.append(copy)
            _write_json(child / "status.json", {"job_id":child_id,"state":"failed"})
            _write_json(child / "result.json", {"job_id":child_id,"state":"failed"})
            child_lock = _write(child / ".execute.lock",b"")
            assert "shared or redirected" in refused(continuation=None) or "retained mesh changed" in refused(continuation=None)
            with pytest.raises(ValueError, match="continuation scope differs"):
                request(peer_scope={"linkedContinuation":child_id+"/another_case"})
            with child_lock.open("rb") as held:
                fcntl.flock(held,fcntl.LOCK_EX)
                assert "active writer" in refused()
            _write_json(child / "status.json", {"job_id":child_id,"state":"running"})
            assert "no exact terminal" in refused()
            _write_json(child / "status.json", {"job_id":child_id,"state":"failed"})
            foreign = child / "other"
            os.link(unique,foreign)
            assert "retained reconstructed time" in refused() or "every other hardlink" in refused()
            foreign.unlink()
            clone.rename(clone.with_name("undeclared"))
            _write(clone,unique.read_bytes())
            assert "does not account for every other hardlink" in refused()
            clone.unlink()
            clone.with_name("undeclared").rename(clone)
            os.link(faces, foreign)
            assert "does not account for every other hardlink" in refused()
            foreign.unlink()
        assert "unarchived case state" in refused(preserve=None)
        assert "next sibling" in refused(preserve="cases/foil/transient_a3")
        with pytest.raises(ValueError, match="scope differs"):
            request(peer_scope={"preserveSolver": None})
        plan = request()
        assert plan["preservedSolver"]["sample"] == {"path": coefficient.relative_to(root).as_posix(),
                                                      "sha256": sha(original_bytes), "byteSize": len(original_bytes)}
        assert {p.relative_to(root).as_posix() for p in duplicates} == set(plan["workingPaths"])
        assert plan["preservedSolver"]["files"] == 2
        if linked_owner:
            link_proof=plan["preservedSolver"]["linkedContinuation"]
            assert (link_proof["jobId"],link_proof["caseSlug"],link_proof["sharedFiles"],link_proof["otherLinks"])==(child_id,"foil_a12",2,3)
            assert not any(path.startswith("cases/foil/transient_a2/") for path in plan["workingPaths"])

        assert plan["preservedSolver"]["sharedMeshInventories"][0]["name"] == mesh.relative_to(root).as_posix()
        faces.write_bytes(b"changed shared mesh")
        refused(plan=plan["plan"])
        faces.write_bytes(b"original shared mesh")
        coefficient.write_bytes(b"changed original")
        refused(plan=plan["plan"])
        assert all(p.exists() for p in duplicates)
        coefficient.write_bytes(original_bytes)
        escape = next_solver / "foreign"
        escape.symlink_to(copies[0])
        assert "symlink" in refused()
        escape.unlink()
        unowned = _write(next_solver / "evidence/evidence_manifest.json", b"unowned manifest")
        assert "unowned evidence" in refused()
        unowned.unlink()
        unowned.parent.rmdir()
        plan = request()
        with monkeypatch.context() as interrupted:
            normal_unlink = Path.unlink
            def lose_process(path, *args, **kwargs):
                if path == force:
                    raise OSError("lost worker after recording the sibling intent")
                return normal_unlink(path, *args, **kwargs)
            interrupted.setattr(Path, "unlink", lose_process)
            refused(plan=plan["plan"])
        assert coefficient.read_bytes() == original_bytes and unique.is_file() and force.is_file()
        assert (root / "closed_progressive_sibling_files.intent.json").is_file()
        assert not (root / "closed_progressive_sibling_files.complete.json").exists()
        done = request(plan=plan["plan"])
        assert done["preservedSolver"] == plan["preservedSolver"] and done["allocation"]["fileAllocatedBytes"] > 0
        assert request()["replayed"] and not any(p.exists() for p in duplicates)
        assert coefficient.read_bytes() == original_bytes and unique.read_bytes() == b"unreported flow field"
        if linked_owner:
            assert clone.read_bytes()==unique.read_bytes() and clone.samefile(unique) and unique.stat().st_nlink==2
            assert all(p.samefile(faces) and p.read_bytes()==b"original shared mesh" for p in mesh_clones)
            assert faces.stat().st_nlink==3

        assert not (root / "closed_progressive_duplicate_files.complete.json").exists()
        assert "unarchived case state" in refused(preserve=None)
        # A later real source for this third point must still enter the ordinary full-job workflow.
        folder = case / "a2/evidence"
        member = {"path": "openfoam/postProcessing/forceCoeffs/0/coefficient.dat", "byteSize": len(original_bytes), "sha256": sha(original_bytes)}
        mf = _write_json(folder / "evidence_manifest.json", {"casePath": str(case), "postPath": str(next_solver),
                         "methodKey": "openfoam.urans", "unsteady": True, "files": [member], "media": {"instantaneous": {}}})
        new_sha, new_size = sha(mf.read_bytes()), mf.stat().st_size
        arts = [{"path": "a2/evidence/evidence_manifest.json", "kind": "manifest", "sha256": new_sha, "byte_size": new_size},
                {"path": "a2/evidence/engine_evidence.tar.zst", "kind": "engine_bundle", "sha256": sha(b"gzip"), "byte_size": 4}]
        catalog = sorted(f"{a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in arts)
        third = {**proofs[1], "directory": "cases/foil/a2/evidence", "manifestSha256": new_sha, "manifestByteSize": new_size,
                 "brokeredUploadId": "third-upload", "keepMedia": [], "catalogSha256": sha("\n".join(catalog).encode())}
        authorization = json.loads((case / "a1/evidence/brokered_hub_binding.database.json").read_bytes())["authorization"]
        authorization["evidenceBase"] = "a2/evidence"
        authorization["receipt"]["brokeredUploadId"] = third["brokeredUploadId"]
        authorization["receipt"]["remote"]["manifestSha256"] = new_sha
        _write_json(folder / "brokered_hub_binding.database.json", {"schemaVersion": 1, "state": "hub_progressive_custody", "authorization": authorization})
        intent = {"schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent", "authorization": authorization,
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        _write_json(folder / "brokered_local_reclaim.intent.json", intent)
        _write_json(folder / "brokered_local_reclaim.json", {"schemaVersion": 1, "state": "complete", "authorization": authorization,
                    "bytesDeleted": 0, "deletedPaths": [], "intentSha256": sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})
        points.append({"case_slug": "foil", "images": {}, "evidence_artifacts": arts})
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        full = request(proof_list=[*proofs, third], preserve=None)
        assert full["workingPaths"] == [coefficient.relative_to(root).as_posix()]
        refused(proof_list=[*proofs,third], plan=full["plan"], preserve=None, objects=readbacks)
        assert coefficient.is_file()
        complete = request(proof_list=[*proofs,third], plan=full["plan"], preserve=None,
                           objects=[*readbacks, {**readbacks[1], "brokeredUploadId": third["brokeredUploadId"]}])
        assert complete["state"] == "reclaimed" and not coefficient.exists() and unique.is_file()
        assert (root / "closed_progressive_sibling_files.complete.json").is_file()
        return
    if mode == "urans-empty":
        plan = request()
        assert plan["mediaFiles"] == [] and set(plan["workingPaths"]) == {p.relative_to(root).as_posix() for p in duplicates}
        unexpected = _write(case / "a0/images/unregistered.png", b"unique unregistered image")
        refused(plan=plan["plan"])
        assert all(p.is_file() for p in duplicates)
        unexpected.unlink()
        points[1].pop("images")
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        assert "no instantaneous image inventory" in refused(plan=plan["plan"])
        points[1]["images"] = {}
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        done = request(plan=plan["plan"])
        assert done["state"] == "reclaimed" and not any(p.exists() for p in duplicates)
        assert request()["replayed"] and all(p.read_bytes() == data for p, data in protected.items())
        return
    if mode in {"urans-foreign-method", "urans-foreign-solver"}:
        assert "does not own this transient solver" in refused()
        assert all(path.exists() for path in duplicates)
        return
    with pytest.raises(ValueError, match="authentication refused"):
        request(token="wrong")
    with pytest.raises(ValueError, match="execution locks differ"):
        request(peer_scope={"lockInode": [0, 0]})
    with pytest.raises(ValueError, match="authorized plan"):
        request(mode="proof", plan="0" * 64)
    if keep_media:
        with pytest.raises(ValueError, match="explicitly named"):
            request(peer_scope={"keepMedia":False})
        bad = [{**proofs[0], "keepMedia": [{**proofs[0]["keepMedia"][0], "path":
                proofs[0]["keepMedia"][0]["path"].rsplit("/", 1)[0] + "/unowned.png"}, *proofs[0]["keepMedia"][1:]]}, proofs[1]]
        assert "owner" in refused(bad)
        symlink = next(iter(retained)).parent / "other.png"
        symlink.symlink_to(next(iter(retained)))
        assert "symlink" in refused() or "unaccounted" in refused()
        symlink.unlink()
        # The previously supported, job-owned polyMesh link is never unlinked.
        mesh = root / "meshes/recipe/constant/polyMesh"
        mesh.mkdir(parents=True)
        (case / "constant").mkdir()
        (case / "constant/polyMesh").symlink_to(mesh, target_is_directory=True)
    if urans:
        link.unlink()
        link.symlink_to("../../2", target_is_directory=True)
        assert "symlink" in refused()
        link.unlink()
        link.symlink_to("../../1/uniform", target_is_directory=True)
        foreign_vtk = post / "VTK/transient_a1_302766"
        foreign_vtk.mkdir()
        assert "unarchived case state" in refused()
        foreign_vtk.rmdir()
        base_link.unlink()
        base_link.symlink_to(post / "1/uniform", target_is_directory=True)
        assert "symlink" in refused()
        base_link.unlink()
        base_link.symlink_to("../../3180/uniform", target_is_directory=True)
        intruder = _write(case / "a0/evidence/scaled_media/default_v1_zoom2/v7/unknown.png", b"foreign image")
        assert "unknown scaled-media field" in refused()
        intruder.unlink()
        points[1].pop("images")
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        assert "no instantaneous image inventory" in refused()
        points[1]["images"] = {}
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    local_archive = _write(case / "a0/evidence/engine_evidence.tar.zst", b"the sole native archive")
    refused()
    assert local_archive.read_bytes()==b"the sole native archive" and copies[0].exists()
    local_archive.unlink()
    cache_only = _write(post / "postProcessing/historical_cache/member.bin", cache_bytes)
    assert "cache, raw, forensic or unsupported" in refused()
    assert cache_only.read_bytes()==cache_bytes and copies[0].exists()
    cache_only.unlink()
    refused(proofs[:1])
    refused([proofs[0], {**proofs[1], "catalogSha256": "0" * 64}])
    stored_result = json.loads((root / "result.json").read_bytes())
    missing_frame = {"path": "a0/evidence/frames/frame.png", "kind": "frame_image", "sha256": sha(b"png"), "byte_size": 3}
    stored_result["polars"][0]["points"][0]["evidence_artifacts"].append(missing_frame)
    _write_json(root / "result.json", stored_result)
    refused()
    assert copies[0].exists()
    all_artifacts = stored_result["polars"][0]["points"][0]["evidence_artifacts"]
    lines = sorted(f"{'mesh' if a['kind'] == 'mesh_evidence' else a['kind']}\tjobs/{job}/cases/foil/{a['path']}\t{a['byte_size']}\t{a['sha256']}" for a in all_artifacts)
    declared_frame = refused([{**proofs[0], "catalogSha256": sha("\n".join(lines).encode())}, proofs[1]])
    assert "outside authenticated bundle" in declared_frame
    _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
    plan = request()
    assert plan["state"] == "planned" and plan["files"] == len(duplicates)
    assert plan["bytes"] == sum(p.stat().st_size for p in duplicates)
    assert all(p.is_file() for p in copies)
    # Compute the old fingerprint independently, including its original absent
    # kind/role/MIME keys. Adding support must not rewrite historical receipts.
    working_rows = [[p.relative_to(root).as_posix(), sha(p.read_bytes()), p.stat().st_size]
                    for p in sorted(duplicates)]
    media_rows = [{"path": p.relative_to(root).as_posix(), "sha256": sha(data), "byteSize": len(data)}
                  for p, data in sorted(retained.items())]
    fingerprint = [proofs, working_rows, media_rows] if keep_media else [proofs, working_rows]
    assert plan["plan"] == sha(json.dumps(fingerprint, sort_keys=True, separators=(",", ":")).encode())
    if keep_media and not mixed_media:
        assert all(set(row) == {"path", "sha256", "byteSize", "field"} for p in proofs for row in p["keepMedia"])
    protected_bytes = {p: p.read_bytes() for p in root.rglob("*") if p.is_file() and not p.is_symlink()
                       and p not in duplicates and p != lockpath}
    signed_proofs = json.dumps(proofs, sort_keys=True)
    http_before = {}
    if extended_media:
        from airfoilfoam.api import main as api_main
        monkeypatch.setattr(api_main, "get_settings", lambda: settings)
        client = TestClient(api_main.create_app())
        before_reads = _retention_snapshot(root)
        for path, data in retained.items():
            url = f"/jobs/{job}/files/{path.relative_to(root).as_posix()}"
            response = client.get(url)
            mime = "video/mp4" if path.suffix == ".mp4" else "image/png"
            assert response.status_code == 200 and response.content == data
            assert response.headers["content-type"] == mime
            assert int(response.headers["content-length"]) == len(data)
            http_before[url] = (response.content, mime)
        assert _retention_snapshot(root) == before_reads
        for row in proofs[0]["keepMedia"]:
            url = f"/jobs/{job}/files/{row['path']}"
            assert (len(http_before[url][0]), sha(http_before[url][0])) == (row["byteSize"], row["sha256"])
    if mixed_media:
        assert len(proofs[0]["keepMedia"]) == 24 and len(retained) == 72
        assert len(points[0]["images"]) == len(points[0]["mean_images"]) == len(points[0]["video"]) == 8
        assert plan["mediaFiles"] == media_rows

        def untouched_refusal(proof_list=proofs, **kwargs):
            before = _retention_snapshot(root)
            detail = refused(proof_list, plan=plan["plan"], **kwargs)
            assert _retention_snapshot(root) == before
            assert all(p.is_file() for p in duplicates)
            return detail

        mean = next(i for i, row in enumerate(proofs[0]["keepMedia"]) if row.get("role") == "mean")
        video = next(i for i, row in enumerate(proofs[0]["keepMedia"]) if row.get("kind") == "video")
        for target, key, value, message in (
            (mean, "kind", "video", "unknown or incomplete"),
            (mean, "role", "instantaneous", "registered media roles differ"),
            (mean, "mimeType", "video/mp4", "unknown or incomplete"),
            (video, "role", "mean", "unknown or incomplete"),
            (video, "mimeType", "image/png", "unknown or incomplete"),
            (video, "kind", "unknown", "unknown or incomplete"),
            (video, "currentImage", {"id": "another-attempt"}, "not the exact current attempt"),
            (video, "byteSize", True, "invalid retained media content identity"),
            (video, "byteSize", 0, "invalid retained media content identity"),
            (video, "byteSize", proofs[0]["keepMedia"][video]["byteSize"] + 1, "retained media bytes"),
            (video, "sha256", "0" * 64, "retained media bytes"),
            (mean, "path", proofs[0]["keepMedia"][video]["path"], "different or duplicate owner"),
        ):
            bad = json.loads(json.dumps(proofs))
            bad[0]["keepMedia"][target][key] = value
            assert message in untouched_refusal(bad), (target, key)
        for key in ("kind", "role", "mimeType"):
            bad = json.loads(json.dumps(proofs))
            del bad[0]["keepMedia"][mean][key]
            assert "unknown or incomplete" in untouched_refusal(bad)
        for target in (mean, video):
            bad = json.loads(json.dumps(proofs))
            for key in ("kind", "role", "mimeType"):
                del bad[0]["keepMedia"][target][key]
            assert "registered media roles differ" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"][-1] = dict(bad[0]["keepMedia"][0])
        assert "duplicate owner" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"].pop(video)
        assert "registered image fields differ" in untouched_refusal(bad)
        bad = json.loads(json.dumps(proofs))
        bad[0]["keepMedia"][video]["id"] = "00000000-0000-4000-8000-000000000099"
        assert "job changed after preflight" in untouched_refusal(bad)
        for key in ("mode", "vmin", "vmax", "version", "policy", "status"):
            bad = json.loads(json.dumps(proofs))
            bad[0]["keepMedia"][mean]["legend"][key] = "changed"
            assert "job changed after preflight" in untouched_refusal(bad)
        for key in ("mean_images", "video"):
            saved = points[0].pop(key)
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
            assert "registered image fields differ" in untouched_refusal()
            points[0][key] = saved
        _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        for path in (case / "a0/images/velocity_magnitude_mean.png",
                     case / "a0/images/velocity_magnitude.mp4",
                     case / "a0/evidence/scaled_media/default_v1_zoom2/v8/velocity_magnitude.mp4",
                     case / "a0/evidence/scaled_media/default_v1_zoom2/v7/velocity_magnitude_mean.png"):
            data = retained[path]
            for replacement in (None, b"", b"X" + data[1:]):
                if replacement is None:
                    path.unlink()
                else:
                    path.write_bytes(replacement)
                untouched_refusal()
                path.write_bytes(data)
        alias = case / "a0/images/unregistered-hardlink.mp4"
        os.link(case / "a0/images/velocity_magnitude.mp4", alias)
        assert "not a distinct regular file" in untouched_refusal()
        alias.unlink()
        for name in ("unregistered.mp4", "pressure_mean.mp4", "velocity_magnitude_mean.png"):
            extra = _write(case / "a1/images" / name, b"unregistered saved media")
            assert "unaccounted local media" in untouched_refusal()
            extra.unlink()
            extra.parent.rmdir()
        for key, value in (("storedSha256", "0" * 64), ("storedByteSize", readbacks[0]["storedByteSize"] + 1),
                           ("verifiedAt", "2000-01-01T00:00:00+00:00")):
            assert "fresh complete object readback differs" in untouched_refusal(objects=[{**readbacks[0], key: value}, readbacks[1]])
        manifest_path = case / "a0/evidence/evidence_manifest.json"
        manifest_bytes = manifest_path.read_bytes()
        manifest_path.write_bytes(manifest_bytes + b" ")
        assert "manifest size differs" in untouched_refusal()
        manifest_path.write_bytes(manifest_bytes)
        if mode == "urans-all-media":
            # Sparse allocation reaches the existing byte cap without reading
            # or allocating a 128 MiB media fixture.
            large = root / proofs[0]["keepMedia"][video]["path"]
            with large.open("wb") as stream:
                stream.truncate(128 * 1024**2 + 1)
            assert "bounded byte budget" in refused(plan=plan["plan"])
            assert all(p.is_file() for p in duplicates)
            large.write_bytes(retained[large])
            extra_versions = []
            for version in range(9, 28):
                for row in proofs[0]["keepMedia"]:
                    extra_versions.append(_write(case / f"a0/evidence/scaled_media/default_v1_zoom2/v{version}" / Path(row["path"]).name))
            assert "media inventory exceeds the bounded job proof" in untouched_refusal()
            for extra in extra_versions:
                extra.unlink()
            for directory in {p.parent for p in extra_versions}:
                directory.rmdir()
            # Registered rows are bounded independently of physical variants.
            too_many, too_many_points = [], []
            for index in range(11):
                too_many.append(json.loads(json.dumps(proofs[0]).replace("a0/", f"a{index}/")))
                too_many_points.append(json.loads(json.dumps(points[0]).replace("a0/", f"a{index}/")))
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": too_many_points}]})
            assert "registered media inventory exceeds the bounded job proof" in refused(too_many)
            assert all(p.is_file() for p in duplicates)
            _write_json(root / "result.json", {"job_id": job, "state": "completed", "polars": [{"points": points}]})
        # Restore the original serialization too, not just equivalent maps.
        _write(root / "result.json", protected_bytes[root / "result.json"])
    if keep_media:
        assert {f["path"] for f in plan["mediaFiles"]} == {p.relative_to(root).as_posix() for p in retained}
        assert set(plan["workingPaths"]) == {p.relative_to(root).as_posix() for p in duplicates}
        assert plan["plannedAllocatedBytes"] == sum(p.stat().st_blocks * 512 for p in duplicates)
        image = next(iter(retained))
        image.write_bytes(b"changed original image")
        refused(plan=plan["plan"])
        image.write_bytes(retained[image])
        assert copies[0].is_file()
    refused(plan=plan["plan"], objects=readbacks[:1])
    refused(plan=plan["plan"], objects=[readbacks[0], {**readbacks[1], "generation": "8"}])
    assert copies[0].is_file()
    for rel in ("cases/foil/a1/evidence/incomplete_evidence_quarantine.receipt.json",
                "cases/foil/a1/images/unregistered.png", "cases/foil/a2/evidence/evidence_manifest.json"):
        blocker = _write(root / rel, b"must retain")
        refused(plan=plan["plan"])
        assert blocker.is_file() and copies[0].is_file()
        blocker.unlink()
        if urans and rel.endswith("a1/images/unregistered.png"):
            blocker.parent.rmdir()
        if rel.endswith("a2/evidence/evidence_manifest.json"):
            blocker.parent.rmdir()
    _write_json(status, {"job_id": job, "state": "running"})
    refused(plan=plan["plan"])
    assert copies[0].exists()
    _write_json(status, {"job_id": job, "state": "completed"})
    with (root / ".execute.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        assert "worker holds" in refused()
        refused(plan=plan["plan"])
        assert copies[0].exists()
    refused(plan="0" * 64)
    assert copies[0].exists()
    with monkeypatch.context() as interrupted:
        unlink = Path.unlink
        def fail_at_force(path, *args, **kwargs):
            if path == force:
                raise OSError("interrupted after first verified duplicate")
            return unlink(path, *args, **kwargs)
        interrupted.setattr(Path, "unlink", fail_at_force)
        refused(plan=plan["plan"])
    assert not copies[0].exists() and force.is_file() and request() == plan
    done = request(plan=plan["plan"])
    measured = done.pop("allocation")
    assert done == {**plan, "state": "reclaimed"}
    assert measured["fileAllocatedBytes"] > 0
    assert measured["netAttributedAllocatedBytes"] == (measured["fileAllocatedBytes"] -
            measured["receiptAllocatedBytes"] - measured["directoryAllocatedDelta"])
    assert not copies[0].exists() and copies[1].read_bytes() == archived
    assert other.is_file() and mismatch.is_file() and (root / "result.json").is_file()
    assert all(p.read_bytes() == data for p, data in protected_bytes.items())
    receipt_file = root / "closed_progressive_duplicate_files.complete.json"
    receipt_bytes = receipt_file.read_bytes()
    expected_receipt = {"job_id": job, "plan": plan["plan"], "bytes": plan["bytes"], "files": plan["files"]}
    assert json.loads(receipt_bytes) == expected_receipt
    assert json.loads((root / "closed_progressive_duplicate_files.intent.json").read_bytes())["files"] == working_rows
    replay = request()
    assert replay.pop("allocation")["fileAllocatedBytes"] == measured["fileAllocatedBytes"]
    assert replay == {**plan, "replayed": True}
    retry = request(plan=plan["plan"])
    retry.pop("allocation")
    assert retry == {**plan, "state": "reclaimed", "replayed": True}
    assert receipt_file.read_bytes() == receipt_bytes
    assert json.dumps(proofs, sort_keys=True) == signed_proofs
    if extended_media:
        before_reads = _retention_snapshot(root)
        for url, (data, mime) in http_before.items():
            response = client.get(url)
            assert response.status_code == 200 and response.content == data, url
            assert response.headers["content-type"] == mime
            assert int(response.headers["content-length"]) == len(data)
            assert sha(response.content) == sha(data)
        # Reading any original/mean/movie/old-scale URL must only read stored
        # bytes; it must not render or repair evidence while the user opens it.
        assert _retention_snapshot(root) == before_reads
        assert all((tmp_path / f"authenticated-{index}.tar.zst").read_bytes() == archives[f"upload-{index}"]
                   for index in (0, 1))
    if keep_media:
        assert all(p.read_bytes()==data for p,data in retained.items())
        assert (case / "constant/polyMesh").is_symlink()
    if urans:
        assert not (post / "log.pimpleFoam").exists()
        assert all(p.read_bytes() == data for p, data in protected.items())
        assert link.is_symlink() and (link / "time").read_bytes() == b"1/uniform/time"
        assert base_link.is_symlink() and (base_link / "time").read_bytes() == b"original case time"
    _write(copies[0], archived)
    refused(plan=plan["plan"])
    assert copies[0].is_file()


_CLOSED_JOB_ENGINE_MODULES = (
    "retention", "evidence_store", "evidence_runtime", "config", "jobs", "tasks", "force_coefficient_files",
)


def test_closed_maintenance_pins_every_engine_module_to_the_current_candidate(monkeypatch):
    import runpy

    repo = Path(__file__).resolve().parents[1]
    operator = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-maintenance.py"))
    source_package = operator["source_package"]
    revision = "f" * 40
    reads = []

    def git_source(argv):
        # Model Git's immutable reads so this also runs in sealed exports without .git.
        assert argv[:3] == ["git", "-C", str(repo)]
        if argv[3:] == ["rev-parse", "HEAD"]:
            return revision.encode()
        assert len(argv) == 5 and argv[3] == "show"
        ref, path = argv[4].split(":", 1)
        assert ref in (revision, operator["RUNTIME_BASE"])
        reads.append((ref, path))
        data = (repo / path).read_bytes()
        return data if ref == revision else b"legacy source\n" + data

    monkeypatch.setitem(source_package.__globals__, "command", git_source)
    package = source_package(repo)
    assert tuple(operator["ENGINE_MODULES"]) == _CLOSED_JOB_ENGINE_MODULES
    paths = {name: f"src/airfoilfoam/{name}.py" for name in _CLOSED_JOB_ENGINE_MODULES}
    assert package["revision"] == revision
    assert package["engineHashes"] == {
        name: hashlib.sha256((repo / path).read_bytes()).hexdigest() for name, path in paths.items()
    }
    assert {(ref, path) for ref, path in reads if path in paths.values()} == {
        (revision, path) for path in paths.values()
    }
    fingerprint = operator["validate_sources"](package)
    for name in _CLOSED_JOB_ENGINE_MODULES:
        legacy = hashlib.sha256(b"legacy source\n" + (repo / paths[name]).read_bytes()).hexdigest()
        assert operator["validate_sources"]({
            **package, "engineHashes": {**package["engineHashes"], name: legacy},
        }) != fingerprint
        incomplete = {key: value for key, value in package["engineHashes"].items() if key != name}
        with pytest.raises(ValueError, match="incomplete runtime dependency identity"):
            operator["validate_sources"]({**package, "engineHashes": incomplete})
    with pytest.raises(ValueError, match="incomplete runtime dependency identity"):
        operator["validate_sources"]({
            **package, "engineHashes": {**package["engineHashes"], "unexpected": "a" * 64},
        })


@pytest.mark.parametrize("module_name,fault", [
    (None, None),
    *((name, fault) for name in _CLOSED_JOB_ENGINE_MODULES for fault in ("missing", "no-origin", "changed")),
])
def test_closed_worker_probe_requires_every_exact_installed_engine_module(tmp_path, monkeypatch, module_name, fault):
    import importlib.util
    import runpy
    import sys
    from types import SimpleNamespace

    import airfoilfoam.config as config

    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    files = {name: _write(tmp_path / (name + ".py"), ("current " + name).encode()) for name in _CLOSED_JOB_ENGINE_MODULES}
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in files.items()}
    if fault == "changed":
        files[module_name].write_bytes(b"old or modified installed source")
    real_find_spec = importlib.util.find_spec
    looked_up = []
    settings_calls = []

    def installed_module(fullname):
        name = fullname.removeprefix("airfoilfoam.")
        if name not in files:
            return real_find_spec(fullname)
        looked_up.append(name)
        if name == module_name and fault == "missing":
            return None
        return SimpleNamespace(origin=None if name == module_name and fault == "no-origin" else str(files[name]))

    class ModulesVerified(Exception):
        pass

    def runtime_settings():
        settings_calls.append(True)
        # Stop at the next boundary; never inspect a real worker job or installed wheels.
        raise ModulesVerified

    monkeypatch.setattr(importlib.util, "find_spec", installed_module)
    monkeypatch.setattr(config, "get_settings", runtime_settings)
    monkeypatch.setattr(sys, "stdin", io.StringIO(operator["encoded"]({"engineHashes": hashes}).decode()))
    if fault is None:
        with pytest.raises(ModulesVerified):
            exec(operator["WORKER_PROBE"], {})
        assert looked_up == sorted(_CLOSED_JOB_ENGINE_MODULES)
        assert settings_calls == [True]
    else:
        with pytest.raises(SystemExit) as refused:
            exec(operator["WORKER_PROBE"], {})
        reason = "source mismatch" if fault == "changed" else "module missing"
        assert str(refused.value) == f"worker retention {reason}: {module_name}"
        assert settings_calls == []


def test_completed_sibling_replay_binds_both_the_original_stop_and_all_continuation_links():
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    solver, promise, job, child = [f"00000000-0000-4000-8000-{n:012d}" for n in range(1, 5)]
    witness = {"solverId":solver, "promiseId":promise, "baseUrl":"https://hub.example/api/sync/v1",
               "executionId":job, "assignmentSignature":"a"*64, "localEnvelopeSha256":"b"*64,
               "stoppedReportSignature":"c"*64, "receivedSequence":1024, "promiseState":"cancelled",
               "jobState":"cancelled", "engineState":"cancelled"}
    # canonicalAnalysisJson on the original fixed-shape witness.
    fingerprint = "c29a034fcacc42a7e6e4f17d31746d88463fe44527b29c5a3e4fb7716df60423"
    preserved = {"directory":"cases/c1/transient_a2","linkedContinuation":{"jobId":child,"caseSlug":"c1_a12",
                 "sharedFiles":2,"otherLinks":3,"pathSetSha256":"f"*64}}
    target = {"job":job,"id":job,"plan":"1"*64,"preserveSolver":preserved["directory"],
              "linkedContinuation":child+"/c1_a12","keepMedia":True}
    original = {"registeredTerminalPromise":witness,"preservedSolver":preserved,"scientificSha256":"d"*64,"mediaSha256":"e"*64}
    assert operator["terminal_stop_digest"](original) == fingerprint
    effect = {"status":"already-settled","record":original}
    def restored(check):
        assert check["terminalStop"] == fingerprint and check["linkedContinuation"] == target["linkedContinuation"]
        return {"status":"verified","databaseReadOnly":True,"plan":{"preservedSolver":preserved,"replayed":True},
                "scientificSha256":"d"*64,"mediaSha256":"e"*64,"readbacks":[{}],"points":[{}],
                "registeredTerminalPromise":dict(witness),"registeredTerminalPromiseSha256":fingerprint}
    assert operator["confirm_reclaim"]({},target,effect,restored)["status"] == "verified"
    with pytest.raises(ValueError,match="fingerprint"):
        operator["confirm_reclaim"]({},target,effect,lambda check: {**restored(check),
                                    "registeredTerminalPromise":{**witness,"receivedSequence":1023}})
    with pytest.raises(ValueError,match="unreported working source"):
        operator["confirm_reclaim"]({},target,effect,lambda check: {**restored(check),
                                    "plan":{"preservedSolver":{"directory":preserved["directory"]},"replayed":True}})


def test_closed_storage_inventory_resumes_one_pinned_job_and_preserves_refusals(tmp_path, monkeypatch):
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    run = operator["run_inventory"]
    ids = [f"00000000-0000-4000-8000-{n:012d}" for n in range(3)]
    inventory = tmp_path / "private.jsonl"
    inventory.write_text("".join(json.dumps({"id": i, "plan": "a"*64})+"\n" for i in ids))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    state = tmp_path / "state"
    applied = set()
    calls = []
    scientific = "d"*64
    baseline={"job":ids[0],"status":"verified","databaseReadOnly":True,"helperSha256":"c"*64,
              "plan":{"replayed":True,"plan":"a"*64}, "readbacks":[{}],"dependenciesSha256":"e"*64,"nodePackagesSha256":"f"*64,"nativePackages":{"worker":"1"*64,"gateway":"2"*64},"scientificSha256":scientific,
              "containers":{s:{"image":"old"} for s in ("api","worker","sweeper")}}
    def remote(_, target):
        job, mode = target["id"], target["mode"]
        calls.append((job, mode))
        if job==ids[2] and mode=="verify" and target.get("images",{}).get("api")=="old":
            return {"status":"runtime-changed","observedImages":{s:"new" for s in baseline["containers"]}}
        if job == ids[1]:
            return {"job":job, "status":"refused","reason":"held worker execution lock"}
        allocation={"fileAllocatedBytes":8192,"netAttributedAllocatedBytes":4096}
        if mode=="reclaim" and job in applied:
            return {"status":"already-settled","record":{"scientificSha256":scientific,"allocation":allocation}}
        if mode=="reclaim":
            applied.add(job)
            if job==ids[0]:
                raise RuntimeError("response lost after commit")
        return {"job":job,"status":"settled" if mode=="reclaim" else "verified", "scientificSha256":scientific,
                "settled":mode=="reclaim","databaseReadOnly":mode=="verify","dependenciesSha256":"e"*64,"nodePackagesSha256":"f"*64,"nativePackages":{"worker":"1"*64,"gateway":"2"*64},
                "containers":{s:{"image":"new"} for s in baseline["containers"]},"plan":{"plan":"a"*64,"files":2,"bytes":5000,
                "replayed":mode=="verify"}, "allocation":allocation, "points":[{"attemptId":job}],
                "readbacks":[{"brokeredUploadId":job,"generation":"1","storedSha256":"b"*64,"storedByteSize":120}]}
    monkeypatch.setitem(run.__globals__, "run_remote", remote)
    monkeypatch.setitem(run.__globals__, "validate_sources", lambda _: "c"*64)
    with pytest.raises(RuntimeError, match="lost"):
        run({"revision":"test"},inventory,digest,state,True,baseline)
    assert run({"revision":"test"},inventory,digest,state,True,baseline)==0
    summary=json.loads((state/"status.json").read_bytes())
    assert (summary["verified"], summary["deferred"], summary["fileAllocatedBytes"], summary["netAttributedAllocatedBytes"])==(2,1,16384,8192)
    assert sum(mode=="verify" for _,mode in calls)==4
    assert sum(mode=="reclaim" and job==ids[2] for job,mode in calls)==1
    assert len(list((state/"receipts").glob("*.json")))==3
    count=len(calls)
    assert run({"revision":"test"},inventory,digest,state,True,baseline)==0 and len(calls)==count
    with pytest.raises(ValueError, match="same pinned helper"):
        run({"revision":"different"},inventory,digest,state,True,baseline)



def test_keep_media_pins_the_read_only_api_mount_without_changing_the_original_service_set(monkeypatch):
    import runpy
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-maintenance.py"))
    lookup = module["containers"]
    reads = []
    writable_api = False

    def inspect(argv):
        service = argv[-1].removeprefix("hz-solver2-").removesuffix("-1")
        reads.append(service)
        rw = "false" if service == "node-api" and not writable_api else "true"
        return f"{'a'*64}|image|true|start|hz-solver2|{service}|volume|hz-solver2_results|{rw}".encode()

    monkeypatch.setitem(lookup.__globals__, "command", inspect)
    assert set(lookup()) == {"sweeper", "api", "worker"}
    assert set(lookup(True)) == {"sweeper", "api", "worker", "node-api"}
    writable_api = True
    with pytest.raises(ValueError, match="node-api container/volume"):
        lookup(True)


def test_media_queue_uses_the_same_lane_and_recovers_a_real_persisted_effect(tmp_path, monkeypatch):
    import runpy
    operator = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-media-queue.py"))
    process = operator["process"]
    job, result, attempt, img = (f"00000000-0000-4000-8000-{n:012d}" for n in range(4))
    path = "cases/point/evidence/scaled_media/p.png"
    readback = {"brokeredUploadId": "source", "generation": "1", "storedSha256": "a"*64, "storedByteSize": 123}
    plan = {"plan": "b"*64, "files": 1, "bytes": 9, "plannedAllocatedBytes": 4096,
            "workingPaths": ["cases/old/p"], "mediaFiles": [{"path": path}, {"path": "cases/point/images/p.png"}]}
    row = {"id": job, "expectedPointCount": 1, "media": [{"id": img, "attempt": attempt, "result": result, "field": "p",
           "path": f"jobs/{job}/{path}", "sha": "c"*64, "bytes": 20, "hubAttempt": attempt,
           "hubResult": result, "manifest": "d"*64}],
           "objects": [{"upload": "source", "generation": "1", "sha": "a"*64, "bytes": 123}]}
    receipt = {
        "job": job, "helperRevision": "source", "helperSha256": "helper", "dependenciesSha256": "dependencies",
        "nodePackagesSha256": "node", "nativePackages": {"worker": "worker", "gateway": "api"}, "jobsInode": [3, 4],
        "deployLockInode": [5, 6], "lockInode": [7, 8], "jobInode": [9, 10], "containers": {"api": "frozen"},
        "deployedRevision": "release", "readbacks": [readback], "points": [{"attemptId": attempt, "resultId": result,
                                                      "canonicalAttemptId": attempt, "canonicalResultId": result}],
        "scientificSha256": "science", "mediaSha256": "images", "plan": plan,
        "keptMediaRows": [{"id": img, "resultId": result, "attemptId": attempt, "field": "p",
                           "path": path, "sha256": "c"*64, "byteSize": 20, "evidenceSha256": "d"*64}],
    }
    with pytest.raises(ValueError, match="canonical point owners"):
        operator["match_roster"](row, dict(receipt, databaseReadOnly=True, status="proved", settled=False,
                                 points=[{**receipt["points"][0], "canonicalResultId": job}]))
    calls = []

    def invoke(_, mode, jid, expected=None, proof=None):
        assert jid == job
        calls.append(mode)
        if mode == "proof":
            return dict(receipt, databaseReadOnly=True, status="proved", settled=False)
        assert expected == plan["plan"]
        if mode == "reclaim":
            assert json.loads(proof.read_bytes())["plan"] == plan
            assert operator["read"](tmp_path / "pending" / (job + ".json"))["applying"]
            raise RuntimeError("lost reply after native completion")
        assert mode == "verify"
        return dict(receipt, databaseReadOnly=True, status="verified", plan={**plan, "replayed": True})

    monkeypatch.setitem(process.__globals__, "invoke", invoke)
    lock = tmp_path / "operator.lock"
    with operator["exclusive"](lock, create=True):
        with pytest.raises(BlockingIOError), operator["exclusive"](lock):
            pytest.fail("second operator acquired the active lane")
        with pytest.raises(RuntimeError, match="lost reply"):
            process(row, tmp_path, {}, receipt)
        assert process(row, tmp_path, {}, receipt) == "verified"
        assert process(row, tmp_path, {}, receipt) == "verified"
    assert calls == ["proof", "reclaim", "verify"]
    assert not list((tmp_path / "pending").glob("*.json"))
    missing = tmp_path / "prior"
    missing.mkdir()
    operator["publish"](missing / "status.json", {"phase": "attention"})
    assert not operator["predecessor_complete"]({"state": str(missing)}, [])
    operator["publish"](missing / "status.json", {"phase": "complete", "total": 1, "nextOffset": 1,
                                                   "examined": 1, "verified": 1, "deferred": 0})
    with pytest.raises(ValueError, match="missing predecessor receipts"):
        operator["predecessor_complete"]({"state": str(missing)}, [{"id": job, "plan": plan["plan"]}])


@pytest.mark.parametrize("boundary", ["clear", "original-effect", "original-uncertain", "interrupted-read-only-slot"])
def test_media_queue_runs_original_frozen_inventory_before_the_remaining_media(tmp_path, monkeypatch, boundary):
    import runpy
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-closed-job-media-queue.py"))
    publish, run = module["publish"], module["run"]
    state, old = tmp_path / "media", tmp_path / "original"
    state.mkdir(mode=0o700)
    old.mkdir()
    (old / "operator.lock").touch()
    lead, other, original, anchor = [f"00000000-0000-4000-8000-{n:012d}" for n in range(4)]
    original_row = {"id": original, "plan": "a"*64}
    previous, selected = tmp_path / "previous.jsonl", tmp_path / "selected.jsonl"
    previous.write_text(json.dumps(original_row)+"\n")
    selected.write_text("\n".join(json.dumps(r) for r in [{"id": lead, "measured": {"plan": "b"*64}}, {"id": other}])+"\n")
    publish(old / "manifest.json", {})
    publish(old / "status.json", {"phase": "checking"})
    proof = tmp_path / "canary.json"
    publish(proof, {"job": anchor})
    if boundary == "original-effect":
        publish(old / "pending" / "work.json", {"effect": {"settled": True}})
    if boundary == "original-uncertain":
        publish(old / "pending" / "work.json", {"startedAt": "before lost response"})
    if boundary == "interrupted-read-only-slot":
        publish(state / "named-slot.json", {"job": lead})
    sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    old_config = {"repository": str(old), "state": str(old), "inventory": str(previous), "sha256": sha(previous),
                  "manifestSha256": sha(old / "manifest.json"), "runtimeProof": str(proof), "runtimeProofSha256": sha(proof)}
    config = {"state": str(state), "previous": old_config, "operator": {}, "runtimeProof": str(proof),
              "runtimeProofSha256": sha(proof), "inventory": str(selected), "sha256": sha(selected), "lead": lead}
    calls = []
    def one(row, s, installation, runtime):
        calls.append(row["id"])
        with pytest.raises(BlockingIOError), module["exclusive"](old / "operator.lock"):
            pytest.fail("media and raw inventory overlapped")
        publish(s / "receipts" / (row["id"]+".json"), {"job": row["id"], "outcome": "verified"})
        return "verified"
    def prior(argv, cwd, check):
        assert argv[1:] == ["run-inventory", str(previous), "--sha256", sha(previous), "--state", str(old),
                            "--runtime-proof", str(proof), "--apply"]
        with module["exclusive"](old / "operator.lock"):
            calls.append(original)
            (old / "pending" / "work.json").unlink(missing_ok=True)
            publish(old / "receipts" / "00000.json", {"index": 0, "target": original_row, "outcome": "verified"})
            publish(old / "status.json", {"phase": "complete", "verified": 1, "deferred": 0, "total": 1,
                                          "nextOffset": 1, "examined": 1})
    monkeypatch.setitem(run.__globals__, "process", one)
    monkeypatch.setitem(run.__globals__, "command", lambda _: ["frozen"])
    monkeypatch.setitem(run.__globals__, "anchor_read", lambda *_: {})
    monkeypatch.setattr(module["subprocess"], "run", prior)
    run(config, "contract")
    assert calls == ([lead, original, other] if boundary == "clear" else [original, lead, other])
    calls.clear()
    run(config, "contract")
    assert not calls and module["read"](state / "status.json")["verified"] == 2


def test_closed_historical_raw_reclaims_only_after_whole_job_proof_and_restores_original_urls(
    tmp_path, monkeypatch
):
    import runpy
    import threading
    from datetime import datetime, timezone
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlsplit
    import google_crc32c
    from airfoilfoam import historical_raw_restore
    from airfoilfoam.api import main as api_main
    from airfoilfoam.closed_progressive_retention import reclaim_closed_progressive_files
    from airfoilfoam.evidence_store import create_tar_zst

    job = "7fd42905-29e4-44cf-b98b-3cd6588a03c3"
    token = "isolated-local-engine"
    settings = get_settings().model_copy(
        update={"data_dir": tmp_path, "control_plane_token": token, "evidence_bucket": None}
    )
    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    client = TestClient(api_main.create_app())
    root = settings.job_dir(job)
    _write(root / ".execute.lock", b"")
    _write_json(root / "status.json", {"job_id": job, "state": "cancelled"})
    sha = lambda b: hashlib.sha256(b).hexdigest()
    proofs, points, cloud, local = [], [], {}, {}
    for n in (1, 2):
        case = root / "cases" / f"c{n}"
        directory = f"cases/c{n}/a0/evidence"
        folder = root / directory
        members = {
            "openfoam/postProcessing/forceCoeffs.dat": (b"0 0.4 0.03 0\n" * 9000) + bytes([n]),
            "openfoam/postProcessing/forceCoeffs_0.dat": b"older numbered generation" + bytes([n]),
            "openfoam/postProcessing/forceCoeffs_2.dat": b"current numbered generation" + bytes([n]),
            "time_directories/1/U": (b"isolated stored field fixture\n" * 3200) + bytes([n]),
            "openfoam/logs/transient_a0/source.log": b"isolated stored log" + bytes([n]),
        }
        for name, data in members.items():
            _write(folder / name, data)
        mf = _write_json(
            folder / "evidence_manifest.json",
            {
                "casePath": str(case),
                "postPath": str(case / ("transient_a0" if n == 2 else "transient")),
                **({"methodKey": "openfoam.urans", "unsteady": False} if n == 2 else {}),
                "bundleExcludes": ["frames"],
                "files": [
                    {"path": name, "byteSize": len(data), "sha256": sha(data)}
                    for name, data in members.items()
                ],
            },
        )
        archive = folder / "engine_evidence.tar.zst"
        rec = create_tar_zst(folder, archive, level=10)
        body = archive.read_bytes()
        manifest = mf.read_bytes()
        data = {**members, "evidence_manifest.json": manifest, "engine_evidence.tar.zst": body}
        kinds = {
            "evidence_manifest.json": "manifest",
            "engine_evidence.tar.zst": "engine_bundle",
            "openfoam/postProcessing/forceCoeffs.dat": "force_coefficients",
            "openfoam/postProcessing/forceCoeffs_0.dat": "force_coefficients",
            "openfoam/postProcessing/forceCoeffs_2.dat": "force_coefficients",
            "time_directories/1/U": "field_data",
            "openfoam/logs/transient_a0/source.log": "log",
        }
        arts = [
            {"kind": kinds[name], "path": "a0/evidence/" + name, "sha256": sha(buf), "byte_size": len(buf)}
            for name, buf in data.items()
        ]
        point = {"case_slug": case.name, "evidence_artifacts": arts}
        points.append(point)
        sig = sha(json.dumps(point, sort_keys=True).encode())
        receipt = {
            "sim_job_id": job,
            "sequence": n,
            "point_content_signature": sig,
            "report_signature": sha((job + str(n)).encode()),
            "solver_id": job,
            "source_instance_id": "registered-fixture",
            "promise_id": job,
            "assignment_signature": "e" * 64,
            "stop_signature": "f" * 64,
            "stored_sha256": rec.stored_sha256,
            "stored_bytes": rec.stored_size,
            "tar_sha256": rec.tar_sha256,
            "tar_bytes": rec.tar_size,
            "manifest_sha256": sha(manifest),
            "manifest_bytes": len(manifest),
            "manifest_set_sha256": "b" * 64,
            "bundled_file_count": len(members),
            "zstd_level": 10,
            "generation": str(18446744073709551615 - n),
            "bucket": "fixture",
            "object_key": "solver-evidence/v1/sha256/" + sha(body)[:2] + "/" + sha(body) + ".tar.zst",
            "crc32c": base64.b64encode(google_crc32c.value(body).to_bytes(4, "big")).decode(),
            "verified_at": datetime.now(timezone.utc).isoformat(),
        }
        catalog = "\n".join(
            sorted(f"{kinds[k]}\tjobs/{job}/{directory}/{k}\t{len(b)}\t{sha(b)}" for k, b in data.items())
        )
        proofs.append(
            {
                "directory": directory,
                "catalogSha256": sha(catalog.encode()),
                "manifestSha256": sha(manifest),
                "manifestByteSize": len(manifest),
                "generation": receipt["generation"],
                "historicalRaw": receipt,
                **({"regime": "urans"} if n == 2 else {}),
            }
        )
        cloud[sig] = body
        local[sig] = data
    result = {"job_id": job, "state": "cancelled", "polars": [{"points": points}]}
    _write_json(root / "result.json", result)
    core = _write(root / "cases/c1/core.317", b"separate forensic scope")
    work = _write(root / "cases/c1/transient/system/controlDict", b"separate working source")
    vtk_export = _write(root / "cases/c2/transient_a0/VTK/transient_a0_0/internal.vtu", b"working VTK export")
    calls = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path)
            parts = path.path.split("/")
            sig = parts[-2]
            pin = parts[-1]
            q = parse_qs(path.query)
            receipt = next((p for p in proofs if p["historicalRaw"]["point_content_signature"] == sig), None)
            if (
                not receipt
                or pin != receipt["generation"]
                or self.headers.get("Authorization") != "Bearer " + token
                or q["directory"] != [receipt["directory"]]
            ):
                self.send_error(409)
                return
            body = cloud[sig]
            calls.append((sig, pin))
            self.send_response(200)
            self.send_header("Content-Type", "application/zstd")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Gcs-Generation", pin)
            self.send_header("X-Content-Sha256", receipt["historicalRaw"]["stored_sha256"])
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(historical_raw_restore, "WORKER_GATEWAY", f"http://127.0.0.1:{server.server_port}")

    def read(proof, file="engine_evidence.tar.zst", force=False):
        hdr = (
            {
                "authorization": "Bearer " + token,
                "x-historical-raw-preflight": base64.b64encode(
                    json.dumps(
                        {"version": 1, "directory": proof["directory"], "receipt": proof["historicalRaw"]}
                    ).encode()
                ).decode(),
            }
            if force
            else {}
        )
        return client.get(f"/jobs/{job}/files/{proof['directory']}/{file}", headers=hdr)

    try:
        repo = Path(__file__).resolve().parents[1]
        peer = runpy.run_path(str(repo / "scripts/deploy/hz-closed-job-engine.py"))
        native = (repo / "src/airfoilfoam/closed_progressive_retention.py").read_text()
        scope = {
            "historicalRaw": True,
            "nonce": "historical-read-test",
            "mode": "proof",
            "id": job,
            "helper": sha(native.encode()),
            "jobsInode": peer["inode"](root.parent),
            "jobInode": peer["inode"](root),
            "lockInode": peer["inode"](root / ".execute.lock"),
        }

        def signed_request(expected=None, readbacks=()):
            mode = "proof" if expected is None else "reclaim"
            body = json.dumps(
                {
                    "id": job,
                    "historicalRaw": True,
                    "step": 1 if expected is None else 2,
                    "helper": scope["helper"],
                    "mode": mode,
                    "manifests": proofs,
                    "expectedPlan": expected,
                    "readbacks": list(readbacks),
                }
            )
            packet = {"body": body, "mac": peer["signature"](token, "request", scope["nonce"], body)}
            response = peer["run_engine"]({**scope, "mode": mode, "plan": expected}, packet, native, settings)
            assert response["mac"] == peer["signature"](token, "response", scope["nonce"], response["body"])
            return json.loads(response["body"])["result"]

        plan = signed_request()
        assert plan["files"] == 12 and all(
            not (root / p["directory"] / historical_raw_restore.MARKER).exists() for p in proofs
        )
        readbacks = []
        for p in proofs:
            c = p["historicalRaw"]
            resp = read(p, force=True)
            assert resp.status_code == 200, resp.text
            assert (
                resp.content == cloud[c["point_content_signature"]]
                and resp.headers["x-historical-raw-source"] == "registered-hub"
            )
            sample = plan["historicalSamples"][c["point_content_signature"]]
            assert sample["path"] == "openfoam/postProcessing/forceCoeffs_2.dat"
            member = read(p, sample["path"], force=True)
            assert member.status_code == 200 and member.headers["x-historical-raw-source"] == "registered-hub"
            assert member.headers["x-gcs-generation"] == resp.headers["x-gcs-generation"]
            assert (len(member.content), sha(member.content)) == (sample["byteSize"], sample["sha256"])
            readbacks.append(
                {
                    "historicalPointSignature": c["point_content_signature"],
                    "generation": resp.headers["x-gcs-generation"],
                    "verifiedMember": sample,
                    "storedSha256": sha(resp.content),
                    "storedByteSize": len(resp.content),
                    "verifiedAt": datetime.now(timezone.utc).isoformat(),
                }
            )

        def apply():
            return signed_request(plan["plan"], readbacks)

        # A genuine undeclared point, an unowned folder, or a mismatch in the last source must protect the first.
        points.append({"case_slug": "c2", "evidence_artifacts": []})
        _write_json(root / "result.json", result)
        with pytest.raises(JobRetentionRefused):
            apply()
        points.pop()
        _write_json(root / "result.json", result)
        stray = _write(root / "cases/c2/transient_a9/system/controlDict")
        with pytest.raises(JobRetentionRefused, match="unarchived case state"):
            apply()
        shutil.rmtree(stray.parent.parent)
        unknown = _write(root / "cases/c2/unmatched/evidence/evidence_manifest.json")
        with pytest.raises(JobRetentionRefused):
            apply()
        shutil.rmtree(unknown.parent)
        last = root / proofs[-1]["directory"] / "time_directories/1/U"
        original = last.read_bytes()
        last.write_bytes(b"!" + original[1:])
        with pytest.raises(JobRetentionRefused):
            apply()
        assert all((root / p["directory"] / "engine_evidence.tar.zst").exists() for p in proofs)
        last.write_bytes(original)
        with pytest.raises(JobRetentionRefused):
            reclaim_closed_progressive_files(root, proofs, plan["plan"], readbacks[:-1])
        with pytest.raises(JobRetentionRefused, match="member readback"):
            signed_request(plan["plan"], [*readbacks[:-1], {**readbacks[-1], "verifiedMember": None}])
        real_unlink = Path.unlink
        removed = []

        def fail_after_first_file(path, *args, **kwargs):
            if path in [root / p["directory"] / "engine_evidence.tar.zst" for p in proofs]:
                if removed:
                    raise OSError("fixture interrupted before second archive")
                removed.append(path)
            return real_unlink(path, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(Path, "unlink", fail_after_first_file)
            with pytest.raises(JobRetentionRefused, match="interrupted"):
                apply()
        assert (
            removed
            and not removed[0].exists()
            and all((root / p["directory"] / historical_raw_restore.MARKER).is_file() for p in proofs)
        )
        done = apply()
        assert done["state"] == "reclaimed" and done["allocation"]["netAttributedAllocatedBytes"] > 0
        assert (
            apply()["replayed"]
            and core.read_bytes() == b"separate forensic scope"
            and work.read_bytes() == b"separate working source"
            and vtk_export.read_bytes() == b"working VTK export"
        )
        for p in proofs:
            sig = p["historicalRaw"]["point_content_signature"]
            for name in (
                "engine_evidence.tar.zst",
                "openfoam/postProcessing/forceCoeffs.dat",
                "openfoam/postProcessing/forceCoeffs_0.dat",
                "openfoam/postProcessing/forceCoeffs_2.dat",
                "time_directories/1/U",
                "openfoam/logs/transient_a0/source.log",
            ):
                assert not (root / p["directory"] / name).exists()
                response = read(p, name)
                assert response.status_code == 200, response.text
                assert (
                    response.content == local[sig][name]
                    and response.headers["x-gcs-generation"] == p["generation"]
                )
            assert read(p, "openfoam/nonexistent").status_code == 404
            assert (root / p["directory"] / "evidence_manifest.json").read_bytes() == local[sig][
                "evidence_manifest.json"
            ]
        p = proofs[-1]
        sig = p["historicalRaw"]["point_content_signature"]
        cloud[sig] = b"X" + cloud[sig][1:]
        assert read(p).status_code != 200
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def _processor_manifest_bytes(manifest):
    return (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


@pytest.fixture
def processor_pilot(tmp_path, monkeypatch):
    """The local operator boundary: a locked, named job and separate private staging.

    The existing retention suite covers native evidence/closed-job preservation.
    This extends that boundary with real packing and native restoration, without
    a service, shared database, solver, cloud connection, or existing fixture edit.
    """
    import importlib.util
    from types import SimpleNamespace

    script = Path(__file__).resolve().parents[1] / "scripts/deploy/hz_processor_times.py"
    spec = importlib.util.spec_from_file_location("processor_pilot_under_test", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # Capacity checks are deterministic; no host capacity is borrowed as proof.
    monkeypatch.setattr(module.shutil, "disk_usage", lambda _: SimpleNamespace(
        total=128 * 1024**3, free=64 * 1024**3,
    ))
    source = {
        "instanceId": "hz-solver2", "solverId": "10000000-0000-4000-8000-000000000001",
        "engineJobId": "20000000-0000-4000-8000-000000000002",
        "planSha256": hashlib.sha256(b"operator plan").hexdigest(),
        "readbackSha256": hashlib.sha256(b"operator readback").hexdigest(),
        "scientificSha256": hashlib.sha256(b"operator science").hexdigest(),
        "casePath": "cases/hz.archive-7/transient_a12",
    }
    root = tmp_path / "solved" / "jobs" / source["engineJobId"]
    case = root / source["casePath"]
    _write(root / "closed_progressive_duplicate_files.complete.json", b"prior durable receipt\n")
    _write(case.parent / "a12/evidence/evidence_manifest.json", b"canonical evidence untouched\n")
    _write(case / "system/controlDict", b"original run configuration\n")
    _write(case / "constant/polyMesh/points", b"original mesh\n")
    # Two positive old times, a latest time, and independent initial conditions.
    fields = ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
              "uniform/time", "uniform/cumulativeContErr",
              "uniform/functionObjects/functionObjectProperties")
    for time in ("0", "0.025", "1e-1", "0.3"):
        for field in ("U", "p"):
            _write(case / time / field, f"reconstructed {time} {field}\n".encode())
        for rank in range(2):
            for index, field in enumerate(fields):
                path = _write(case / f"processor{rank}" / time / field,
                              f"FoamFile\n{{format ascii; object {Path(field).name};}}\n"
                              f"// rank {rank}, time {time}\n".encode())
                os.chmod(path, 0o440 if index % 2 else 0o640)
                stamp = 1_798_000_000_123_456_789 + index + rank
                os.utime(path, ns=(stamp, stamp))
    # Retain a caller-owned lock for the entire prepare/verify test.
    lock_path = _write(root / ".execute.lock", b"existing execution lock\n")
    with lock_path.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield module, root, source, tmp_path / "private-stage"


def _processor_source_snapshot(root):
    import stat

    snapshot = {}
    for path in [root, *sorted(root.rglob("*"))]:
        info = path.lstat()
        metadata = (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
                    info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        content = path.read_bytes() if stat.S_ISREG(info.st_mode) else (
            os.readlink(path) if path.is_symlink() else None
        )
        snapshot[path.relative_to(root).as_posix()] = (metadata, content)
    return snapshot


def _independent_processor_manifest(source):
    """A hand-authored wire fixture: no packing implementation supplies validation input."""
    return {
        "schemaVersion": 1, "purpose": "closed-hz-processor-times", "source": dict(source),
        "latestTime": "0.3", "rankCount": 2,
        "files": [
            {"path": f"{source['casePath']}/processor{rank}/0.025/{field}", "byteSize": 5,
             "sha256": hashlib.sha256(b"field").hexdigest(), "mode": 0o640,
             "uid": os.geteuid(), "gid": os.getegid(), "mtimeNs": 1_798_000_000_123_456_789}
            for rank in range(2) for field in ("U", "p")
        ],
    }


def test_processor_pilot_native_roundtrip_restores_every_byte_and_exact_manifest_metadata(processor_pilot):
    import stat
    import zstandard
    from airfoilfoam.evidence_store import (
        inspect_tar_zst, manifest_bundle_member_set_sha256, verify_local_archive_manifest_members,
    )

    pilot, root, source, staging = processor_pilot
    case = root / source["casePath"]
    # Unselected latest fields may have metadata that the old-field archive
    # cannot represent. They stay entirely outside the partition and intact.
    os.setxattr(case / "0.3/U", "user.leave-latest-alone", b"latest metadata")
    (case / "processor1/0.3/unselected-link").symlink_to(case / "0.3/U")
    # Support the caller-supplied, already-created private empty directory too.
    staging.mkdir(mode=0o700)
    before = _processor_source_snapshot(root)
    result = pilot.prepare(root, source, staging)
    raw = (staging / "evidence_manifest.json").read_bytes()
    manifest = pilot.validate_manifest(raw, source)
    assert _processor_manifest_bytes(manifest) == raw
    assert set(manifest) == {"schemaVersion", "purpose", "source", "latestTime", "rankCount", "files"}
    assert manifest["latestTime"] == result["latestTime"] == "0.3"
    assert manifest["rankCount"] == result["rankCount"] == 2
    assert result["fileCount"] == len(manifest["files"]) == 48
    assert (staging / "payload/evidence_manifest.json").read_bytes() == raw
    assert set(path.name for path in staging.iterdir()) == {
        "payload", "processor.tar.zst", "evidence_manifest.json",
    }
    assert result["manifest"] == {
        "path": "evidence_manifest.json", "sha256": hashlib.sha256(raw).hexdigest(),
        "byteSize": len(raw), "closedMemberCount": 49,
        "closedMemberSetSha256": manifest_bundle_member_set_sha256(raw)[1],
    }
    record, count = verify_local_archive_manifest_members(
        staging / "processor.tar.zst", expected_manifest=raw, level=10,
    )
    assert count == 48 and inspect_tar_zst(staging / "processor.tar.zst") == record
    assert result["archive"] == {
        "path": "processor.tar.zst", "sha256": record.stored_sha256,
        "byteSize": record.stored_size, "tarSha256": record.tar_sha256,
        "tarByteSize": record.tar_size, "zstdLevel": 10,
    }
    assert hashlib.sha256((staging / "processor.tar.zst").read_bytes()).hexdigest() == record.stored_sha256
    restored = staging / "native-restored"
    assert extract_verified_evidence_archive(
        staging / "processor.tar.zst", restored, compression="zstd", expected_manifest=raw,
    ) == 48
    assert (restored / "evidence_manifest.json").read_bytes() == raw
    rows = {row["path"]: row for row in manifest["files"]}
    assert set(rows) == {
        f"{source['casePath']}/processor{rank}/{time}/{field}"
        for rank in range(2) for time in ("0.025", "1e-1")
        for field in ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
                      "uniform/time", "uniform/cumulativeContErr",
                      "uniform/functionObjects/functionObjectProperties")
    }
    assert result["uncompressedByteSize"] == sum(row["byteSize"] for row in rows.values())
    assert {p.relative_to(restored).as_posix() for p in restored.rglob("*") if p.is_file()} == {
        "evidence_manifest.json", *rows,
    }
    # Check native tar metadata too; exact nanoseconds are recovered from the
    # manifest because the existing tar writer uses floating-point seconds.
    with (staging / "processor.tar.zst").open("rb") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(compressed) as stream:
            with tarfile.open(fileobj=stream, mode="r|") as archive:
                for member in archive:
                    if member.name in rows:
                        row = rows[member.name]
                        assert (member.mode, member.uid, member.gid, member.size) == (
                            row["mode"], row["uid"], row["gid"], row["byteSize"],
                        )
    for row in rows.values():
        relative = row["path"]
        assert "/0.3/" not in relative and "/0/" not in relative
        original, mirror, restored_file = root / relative, staging / "payload" / relative, restored / relative
        assert original.read_bytes() == mirror.read_bytes() == restored_file.read_bytes()
        assert hashlib.sha256(restored_file.read_bytes()).hexdigest() == row["sha256"]
        metadata = mirror.stat()
        assert (stat.S_IMODE(metadata.st_mode), metadata.st_uid, metadata.st_gid, metadata.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"],
        )
        os.chmod(restored_file, row["mode"])
        os.utime(restored_file, ns=(row["mtimeNs"], row["mtimeNs"]))
        metadata = restored_file.stat()
        assert (stat.S_IMODE(metadata.st_mode), metadata.st_uid, metadata.st_gid, metadata.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"],
        )
    assert _processor_source_snapshot(root) == before
    assert os.getxattr(case / "0.3/U", "user.leave-latest-alone") == b"latest metadata"
    assert json.loads(json.dumps(result)) == result
    # A previous archive/receipt cannot be overwritten by replaying prepare.
    prior = (staging / "processor.tar.zst").read_bytes()
    with pytest.raises(ValueError, match="empty"):
        pilot.prepare(root, source, staging)
    assert (staging / "processor.tar.zst").read_bytes() == prior
    assert _processor_source_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "rank-hole", "rank-alias", "single-rank", "too-many-ranks", "missing-old-time",
    "newer-rank-time", "missing-combined-time", "combined-time-alias", "rank-time-alias",
    "missing-old-p", "empty-old-times", "missing-latest-root-U", "missing-latest-rank-p", "unknown-field",
    "unknown-uniform", "unknown-directory", "symlink-field", "hardlink-field",
    "fifo-field", "symlink-uniform", "symlink-rank", "xattr-field",
])
def test_processor_pilot_refuses_incomplete_or_unrepresentable_source_without_output(
    processor_pilot, tmp_path, fault,
):
    pilot, root, source, staging = processor_pilot
    case = root / source["casePath"]
    field = case / "processor0/0.025/U"
    if fault == "rank-hole":
        (case / "processor1").rename(case / "processor2")
    elif fault == "rank-alias":
        (case / "processor1").rename(case / "processor01")
    elif fault == "single-rank":
        shutil.rmtree(case / "processor1")
    elif fault == "too-many-ranks":
        for index in range(2, 17):
            (case / f"processor{index}").mkdir()
    elif fault == "missing-old-time":
        shutil.rmtree(case / "processor1/1e-1")
    elif fault == "newer-rank-time":
        _write(case / "processor1/0.4/U")
        _write(case / "processor1/0.4/p")
    elif fault == "missing-combined-time":
        shutil.rmtree(case / "1e-1")
    elif fault == "combined-time-alias":
        (case / "0.100").mkdir()
    elif fault == "rank-time-alias":
        (case / "processor1/1e-1").rename(case / "processor1/0.10")
    elif fault == "missing-old-p":
        (case / "processor1/0.025/p").unlink()
    elif fault == "empty-old-times":
        for rank in range(2):
            empty = case / f"processor{rank}/0.025"
            shutil.rmtree(empty)
            empty.mkdir()
    elif fault == "missing-latest-root-U":
        (case / "0.3/U").unlink()
    elif fault == "missing-latest-rank-p":
        (case / "processor1/0.3/p").unlink()
    elif fault == "unknown-field":
        _write(case / "processor1/0.025/U.gz")
    elif fault == "unknown-uniform":
        _write(case / "processor1/0.025/uniform/privateState")
    elif fault == "unknown-directory":
        (case / "processor1/0.025/extra").mkdir()
    elif fault in {"symlink-field", "hardlink-field", "fifo-field"}:
        field.unlink()
        if fault == "symlink-field":
            field.symlink_to(case / "0.025/U")
        elif fault == "hardlink-field":
            os.link(case / "0.025/U", field)
        else:
            os.mkfifo(field)
    elif fault == "symlink-uniform":
        uniform = case / "processor0/0.025/uniform"
        uniform.rename(tmp_path / "unselected-uniform")
        uniform.symlink_to(tmp_path / "unselected-uniform", target_is_directory=True)
    elif fault == "symlink-rank":
        (case / "processor1").rename(tmp_path / "unselected-rank")
        (case / "processor1").symlink_to(tmp_path / "unselected-rank", target_is_directory=True)
    else:
        field.chmod(0o640)
        os.setxattr(field, "user.processor-pilot", b"not representable")
    before = _processor_source_snapshot(root)
    with pytest.raises((ValueError, OSError)):
        pilot.prepare(root, source, staging)
    assert not staging.exists()
    assert _processor_source_snapshot(root) == before
    if fault == "xattr-field":
        assert os.getxattr(field, "user.processor-pilot") == b"not representable"


@pytest.mark.parametrize("fault", ["inside-case", "inside-data", "nonempty", "public", "symlink", "wrong-job"])
def test_processor_pilot_requires_a_new_private_stage_outside_solved_data(processor_pilot, tmp_path, fault):
    pilot, root, source, staging = processor_pilot
    if fault == "inside-case":
        staging = root / source["casePath"] / "stage"
    elif fault == "inside-data":
        staging = root.parent.parent / "private-stage"
    elif fault == "nonempty":
        _write(staging / "prior-receipt.json", b"never overwrite this\n")
        staging.chmod(0o700)
    elif fault == "public":
        staging.mkdir(mode=0o755)
        staging.chmod(0o755)
    elif fault == "symlink":
        actual = tmp_path / "other-private"
        actual.mkdir(mode=0o700)
        staging.symlink_to(actual, target_is_directory=True)
    else:
        source = {**source, "engineJobId": "30000000-0000-4000-8000-000000000003"}
    before = _processor_source_snapshot(root)
    with pytest.raises((ValueError, OSError)):
        pilot.prepare(root, source, staging)
    assert _processor_source_snapshot(root) == before
    if fault == "nonempty":
        assert (staging / "prior-receipt.json").read_bytes() == b"never overwrite this\n"
        assert list(staging.iterdir()) == [staging / "prior-receipt.json"]


@pytest.mark.parametrize("fault", ["disk", "disk-during-copy", "files", "bytes"])
def test_processor_pilot_preflights_capacity_and_payload_caps(processor_pilot, monkeypatch, fault):
    from types import SimpleNamespace

    pilot, root, source, staging = processor_pilot
    before = _processor_source_snapshot(root)
    if fault == "disk":
        monkeypatch.setattr(pilot.shutil, "disk_usage", lambda _: SimpleNamespace(total=128 * 1024**3, free=1024))
    elif fault == "disk-during-copy":
        calls = 0

        def diminishing_capacity(_):
            nonlocal calls
            calls += 1
            return SimpleNamespace(total=128 * 1024**3, free=64 * 1024**3 if calls == 1 else 1024)

        monkeypatch.setattr(pilot.shutil, "disk_usage", diminishing_capacity)
    elif fault == "files":
        monkeypatch.setattr(pilot, "MAX_FILES", 4)
    else:
        monkeypatch.setattr(pilot, "MAX_CASE_BYTES", 4)
    with pytest.raises(ValueError, match="headroom|count|bound"):
        pilot.prepare(root, source, staging)
    if fault != "disk-during-copy":
        assert not staging.exists() or not list(staging.iterdir())
    assert not (staging / "processor.tar.zst").exists()
    assert _processor_source_snapshot(root) == before


@pytest.mark.parametrize("fault", [
    "archive-corruption", "archive-truncation", "changed-source", "replaced-source",
    "archive-symlink", "archive-hardlink", "latest-root", "latest-rank", "new-time",
    "staged-payload", "staged-inode", "staged-metadata", "sidecar", "source-directory",
])
def test_processor_pilot_rechecks_native_archive_source_identity_and_mirror_after_packing(
    processor_pilot, monkeypatch, fault,
):
    from airfoilfoam import evidence_store

    pilot, root, source, staging = processor_pilot
    real_create = evidence_store.create_tar_zst
    before = _processor_source_snapshot(root)
    victim = root / source["casePath"] / "processor0/0.025/U"
    affected = set()
    injected = None

    def alter_after_pack(payload, archive, **kwargs):
        nonlocal injected
        record = real_create(payload, archive, **kwargs)
        if fault == "archive-corruption":
            data = archive.read_bytes()
            archive.write_bytes(b"!" + data[1:])
        elif fault == "archive-truncation":
            archive.write_bytes(archive.read_bytes()[:-17])
        elif fault in {"archive-symlink", "archive-hardlink"}:
            alias = staging / "alias.tar.zst"
            if fault == "archive-symlink":
                archive.rename(alias)
                archive.symlink_to(alias)
            else:
                os.link(archive, alias)
        elif fault in {"changed-source", "replaced-source", "latest-root", "latest-rank"}:
            selected = victim
            if fault == "latest-root":
                selected = root / source["casePath"] / "0.3/U"
            elif fault == "latest-rank":
                selected = root / source["casePath"] / "processor1/0.3/p"
            if fault == "replaced-source":
                info, data = selected.stat(), selected.read_bytes()
                selected.unlink()
                selected.write_bytes(data)
                selected.chmod(info.st_mode & 0o7777)
                os.utime(selected, ns=(info.st_atime_ns, info.st_mtime_ns))
                affected.add(selected.parent.relative_to(root).as_posix())
            else:
                selected.chmod(0o640)
                selected.write_bytes(b"changed while locked -- must refuse\n")
            affected.add(selected.relative_to(root).as_posix())
        elif fault == "new-time":
            _write(root / source["casePath"] / "processor0/0.4/U")
            affected.add((Path(source["casePath"]) / "processor0").as_posix())
        elif fault in {"staged-payload", "staged-inode", "staged-metadata"}:
            staged = payload / victim.relative_to(root)
            if fault == "staged-inode":
                info, data = staged.stat(), staged.read_bytes()
                staged.unlink()
                staged.write_bytes(data)
                staged.chmod(info.st_mode & 0o7777)
                os.utime(staged, ns=(info.st_atime_ns, info.st_mtime_ns))
            else:
                staged.chmod(0o640)
                if fault == "staged-payload":
                    staged.write_bytes(b"changed mirror\n")
        elif fault == "sidecar":
            (staging / "evidence_manifest.json").write_bytes(b"{}\n")
        else:
            folder = victim.parent
            folder.rename(folder.with_name("moved-old-time"))
            folder.symlink_to(folder.with_name("moved-old-time"), target_is_directory=True)
            affected.add(folder.parent.relative_to(root).as_posix())
        injected = _processor_source_snapshot(root)
        return record

    monkeypatch.setattr(evidence_store, "create_tar_zst", alter_after_pack)
    with pytest.raises((ValueError, OSError, evidence_store.EvidenceStoreError)):
        pilot.prepare(root, source, staging)
    assert (staging / "processor.tar.zst").exists()
    assert (root / "closed_progressive_duplicate_files.complete.json").read_bytes() == b"prior durable receipt\n"
    after = _processor_source_snapshot(root)
    assert after == injected
    for name, value in before.items():
        if name not in affected and not (fault == "source-directory" and name.startswith(
            victim.parent.relative_to(root).as_posix() + "/"
        )) and not (fault == "source-directory" and name == victim.parent.relative_to(root).as_posix()):
            assert after[name] == value, name


def test_processor_pilot_detects_source_write_during_its_initial_read(processor_pilot, monkeypatch):
    pilot, root, source, staging = processor_pilot
    target = root / source["casePath"] / "processor0/0.025/U"
    inode = target.stat().st_ino
    real_read = pilot.os.read
    changed = False

    def change_during_read(descriptor, size):
        nonlocal changed
        chunk = real_read(descriptor, size)
        if not changed and chunk and os.fstat(descriptor).st_ino == inode:
            changed = True
            target.chmod(0o640)
            target.write_bytes(b"different source generation\n")
        return chunk

    monkeypatch.setattr(pilot.os, "read", change_during_read)
    with pytest.raises(ValueError, match="changed|grew"):
        pilot.prepare(root, source, staging)
    assert changed and not staging.exists()
    assert target.read_bytes() == b"different source generation\n"


def test_processor_manifest_accepts_scientific_times_all_allowed_fields_and_exact_caps(processor_pilot):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    assert pilot.validate_manifest(_processor_manifest_bytes(manifest), source) == manifest
    # Decimal comparison, independent of binary float rounding.
    manifest["latestTime"] = "0.1000000000000000000000000000001"
    manifest["rankCount"] = 16
    template = manifest["files"][0]
    manifest["files"] = sorted([
        {**template, "path": f"{source['casePath']}/processor{rank}/1e-1/{field}"}
        for rank in range(16)
        for field in ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut",
                      "uniform/time", "uniform/cumulativeContErr",
                      "uniform/functionObjects/functionObjectProperties")
    ], key=lambda row: row["path"])
    manifest["files"][0]["byteSize"] = 12 * 1024**3 - 5 * (len(manifest["files"]) - 1)
    assert pilot.validate_manifest(_processor_manifest_bytes(manifest), source) == manifest
    assert pilot.MAX_FILES == 50_000 and pilot.MAX_CASE_BYTES == 12 * 1024**3


@pytest.mark.parametrize("fault", [
    "extra-top-key", "wrong-purpose", "schema-bool", "rank-bool", "rank-one", "rank-seventeen",
    "source-extra-key", "source-mismatch", "source-uuid", "source-path", "source-instance",
    "source-sha", "source-null", "reversed", "duplicate-file", "missing-p", "missing-rank",
    "extra-time-one-rank", "rank-hole", "rank-alias", "time-alias", "time-zero", "time-latest",
    "time-newer", "time-negative", "time-nan", "time-leading-zero", "absolute-path", "parent-path",
    "backslash-path", "unknown-field", "field-alias", "unknown-uniform", "extra-file-key",
    "size-negative", "size-bool", "size-float", "size-total-cap", "size-case-cap",
    "mode-bool", "mode-type-bits", "uid-negative", "gid-bool", "mtime-float", "file-sha",
    "latest-zero", "latest-float", "latest-nan", "empty-files", "not-object", "files-object", "file-count-cap",
])
def test_processor_manifest_rejects_noncanonical_scope_unsafe_members_and_incomplete_proof(processor_pilot, fault):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    first = manifest["files"][0]
    if fault == "extra-top-key":
        manifest["estimated"] = True
    elif fault == "wrong-purpose":
        manifest["purpose"] = "canonical-cfd-evidence"
    elif fault == "schema-bool":
        manifest["schemaVersion"] = True
    elif fault in {"rank-bool", "rank-one", "rank-seventeen"}:
        manifest["rankCount"] = {"rank-bool": True, "rank-one": 1, "rank-seventeen": 17}[fault]
    elif fault.startswith("source-"):
        key, value = {
            "source-extra-key": ("jobName", "untrusted"),
            "source-mismatch": ("planSha256", "f" * 64),
            "source-uuid": ("solverId", "not-a-uuid"),
            "source-path": ("casePath", "cases/../transient_a12"),
            "source-instance": ("instanceId", "hz/solver"),
            "source-sha": ("readbackSha256", "A" * 64),
            "source-null": ("scientificSha256", None),
        }[fault]
        manifest["source"][key] = value
    elif fault == "reversed":
        manifest["files"].reverse()
    elif fault == "duplicate-file":
        manifest["files"].insert(0, dict(first))
    elif fault == "missing-p":
        manifest["files"].pop()
    elif fault == "missing-rank":
        manifest["files"] = manifest["files"][:2]
    elif fault == "extra-time-one-rank":
        manifest["files"].extend({**row, "path": row["path"].replace("/0.025/", "/0.1/")}
                                 for row in list(manifest["files"][:2]))
        manifest["files"].sort(key=lambda row: row["path"])
    elif fault == "rank-hole":
        first["path"] = first["path"].replace("processor0", "processor2")
    elif fault == "rank-alias":
        first["path"] = first["path"].replace("processor0", "processor00")
    elif fault == "time-alias":
        first["path"] = first["path"].replace("/0.025/", "/0.0250/")
    elif fault.startswith("time-"):
        value = {"time-zero": "0", "time-latest": "0.3", "time-newer": "0.4",
                 "time-negative": "-1", "time-nan": "NaN", "time-leading-zero": "00.025"}[fault]
        first["path"] = first["path"].replace("/0.025/", f"/{value}/")
    elif fault == "absolute-path":
        first["path"] = "/" + first["path"]
    elif fault == "parent-path":
        first["path"] = first["path"].replace("/U", "/../U")
    elif fault == "backslash-path":
        first["path"] = first["path"].replace("/U", "\\U")
    elif fault in {"unknown-field", "field-alias", "unknown-uniform"}:
        first["path"] += {"unknown-field": "-extra", "field-alias": ".gz", "unknown-uniform": "/uniform/private"}[fault]
    elif fault == "extra-file-key":
        first["inode"] = 42
    elif fault in {"size-negative", "size-bool", "size-float", "size-total-cap", "size-case-cap"}:
        first["byteSize"] = {"size-negative": -1, "size-bool": True, "size-float": 5.0,
                             "size-total-cap": 12 * 1024**3, "size-case-cap": 12 * 1024**3 + 1}[fault]
    elif fault == "mode-bool":
        first["mode"] = True
    elif fault == "mode-type-bits":
        first["mode"] = 0o100640
    elif fault == "uid-negative":
        first["uid"] = -1
    elif fault == "gid-bool":
        first["gid"] = False
    elif fault == "mtime-float":
        first["mtimeNs"] = 1.5
    elif fault == "file-sha":
        first["sha256"] = "A" * 64
    elif fault.startswith("latest-"):
        manifest["latestTime"] = {"latest-zero": "0", "latest-float": 0.3, "latest-nan": "NaN"}[fault]
    elif fault == "empty-files":
        manifest["files"] = []
    elif fault == "not-object":
        manifest = []
    elif fault == "file-count-cap":
        manifest["files"] = [first] * 50_001
    else:
        manifest["files"] = {}
    with pytest.raises(ValueError):
        pilot.validate_manifest(_processor_manifest_bytes(manifest), source)


@pytest.mark.parametrize("encoding", ["pretty", "no-newline", "two-newlines", "duplicate-key", "nonfinite", "bad-utf8"])
def test_processor_manifest_requires_exact_canonical_utf8_json(processor_pilot, encoding):
    pilot, _, source, _ = processor_pilot
    manifest = _independent_processor_manifest(source)
    raw = _processor_manifest_bytes(manifest)
    if encoding == "pretty":
        raw = (json.dumps(manifest, indent=2) + "\n").encode()
    elif encoding == "no-newline":
        raw = raw[:-1]
    elif encoding == "two-newlines":
        raw += b"\n"
    elif encoding == "duplicate-key":
        raw = raw.replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1')
    elif encoding == "nonfinite":
        raw = raw.replace(b'"rankCount":2', b'"rankCount":NaN')
    else:
        raw = b"\xff" + raw
    with pytest.raises(ValueError):
        pilot.validate_manifest(raw, source)
