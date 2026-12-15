from __future__ import annotations

import base64
from copy import deepcopy
import errno
import fcntl
import gzip
import hashlib
import importlib.util
import io
import json
import os
import shutil
import tarfile
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path
from types import SimpleNamespace

import google_crc32c
import pytest
import zstandard

from airfoilfoam import evidence_store
from airfoilfoam.evidence_store import (
    ARCHIVE_FORMAT,
    ArchiveRecord,
    EvidenceCapacityError,
    EvidenceHydrationError,
    EvidenceObjectStore,
    EvidenceStoreError,
    EvidenceUploadError,
    RemoteEvidencePointer,
    create_tar_zst,
    extract_verified_evidence_archive,
    inspect_tar_zst,
    manifest_bundle_member_set_sha256,
    read_remote_pointer,
    transcode_gzip_tar_to_zst,
)
from airfoilfoam.config import Settings
from airfoilfoam.evidence_runtime import (
    BROKERED_LOCAL_RECLAIM_INTENT_NAME,
    BROKERED_LOCAL_RECLAIM_RECEIPT_NAME,
    EVIDENCE_ARCHIVE_NAME,
    EVIDENCE_FINALIZATION_ACK_NAME,
    EVIDENCE_FINALIZATION_RECEIPT_NAME,
    EvidenceCleanupAuthorization,
    EvidenceCleanupError,
    EvidenceDatabaseAssociation,
    EvidencePublication,
    BrokeredRemoteEvidenceReclaim,
    finalize_remote_evidence_cleanup,
    prepare_brokered_legacy_evidence_archive,
    reclaim_brokered_remote_evidence,
    hydrated_volume_render_source,
    verify_remote_evidence_restore,
)


@pytest.fixture(autouse=True)
def _toy_archive_volume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep toy restores independent of unrelated usage on a large host disk."""
    disk_usage = shutil.disk_usage
    root = tmp_path.resolve()
    write_budget = 16 * 1024**2

    def fixture_disk_usage(path):
        usage = disk_usage(path)
        if not Path(path).resolve().is_relative_to(root):
            return usage
        # Check physical space before fixture writes, and again for every
        # restore. Never invent free bytes or intercept filesystem write errors.
        if usage.free < 4 * 1024**3 + write_budget:
            raise EvidenceCapacityError(
                "toy evidence fixture needs 4 GiB physical reserve plus "
                f"{write_budget} bytes for writes; actual free: {usage.free}"
            )
        if usage.free - max(4 * 1024**3, int(usage.total * 0.10)) >= write_budget:
            return usage
        # If tmp_path shares a pressured large disk, model a small dedicated
        # volume only for this test's paths; production still
        # computes its unchanged 4 GiB / 10% reserve and extraction limit.
        total = min(usage.total, 16 * 1024**3)
        free = min(usage.free, 8 * 1024**3, total)
        return type(usage)(total, total - free, free)

    fixture_disk_usage(root)
    # shutil is a shared module: replace only evidence_store's view so sibling
    # suites and the physical preflight continue to see the real filesystem.
    monkeypatch.setattr(
        evidence_store,
        "shutil",
        SimpleNamespace(**{**vars(shutil), "disk_usage": fixture_disk_usage}),
    )


class FakePreconditionFailed(Exception):
    code = 412


def test_default_gcs_client_initialization_failure_is_a_recoverable_storage_error(
    tmp_path: Path, monkeypatch
) -> None:
    from google.cloud import storage

    def fail_client():
        raise RuntimeError("simulated missing Application Default Credentials")

    monkeypatch.setattr(storage, "Client", fail_client)

    with pytest.raises(EvidenceStoreError, match="Application Default Credentials"):
        EvidenceObjectStore("test-bucket", tmp_path / "cache")


@dataclass
class _StoredObject:
    data: bytes
    metadata: dict[str, str]
    content_type: str
    crc32c: str
    generation: int


class _FakeBlob:
    def __init__(self, client: "_FakeStorageClient", bucket: str, name: str):
        self.client = client
        self.bucket_name = bucket
        self.name = name
        self.metadata: dict[str, str] | None = None
        self.content_type: str | None = None
        self.crc32c: str | None = None
        self.generation: int | None = None
        self.size: int | None = None

    @property
    def _identity(self) -> tuple[str, str]:
        return self.bucket_name, self.name

    def upload_from_filename(
        self,
        filename: str,
        *,
        if_generation_match: int,
        checksum: str,
        timeout: float,
    ) -> None:
        self.client.upload_attempts += 1
        assert if_generation_match == 0
        assert checksum == "crc32c"
        assert timeout > 0
        if self.client.fail_upload:
            raise RuntimeError("simulated upload failure")
        if self._identity in self.client.objects:
            raise FakePreconditionFailed("already exists")
        data = Path(filename).read_bytes()
        checksum_value = google_crc32c.Checksum(data).digest()
        stored = _StoredObject(
            data=data,
            metadata=dict(self.metadata or {}),
            content_type=str(self.content_type or ""),
            crc32c=base64.b64encode(checksum_value).decode("ascii"),
            generation=self.client.next_generation,
        )
        self.client.next_generation += 1
        self.client.objects[self._identity] = stored
        self._load(stored)

    def reload(self, *, timeout: float) -> None:
        assert timeout > 0
        self._load(self.client.objects[self._identity])

    def download_to_filename(
        self,
        filename: str,
        *,
        if_generation_match: int,
        checksum: str,
        timeout: float,
    ) -> None:
        assert checksum == "crc32c"
        assert timeout > 0
        stored = self.client.objects[self._identity]
        if stored.generation != if_generation_match:
            raise FakePreconditionFailed("generation changed")
        self.client.downloads += 1
        if self.client.download_delay:
            time.sleep(self.client.download_delay)
        Path(filename).write_bytes(stored.data)

    def _load(self, stored: _StoredObject) -> None:
        self.metadata = dict(stored.metadata)
        self.content_type = stored.content_type
        self.crc32c = stored.crc32c
        self.generation = stored.generation
        self.size = len(stored.data)


class _FakeBucket:
    def __init__(self, client: "_FakeStorageClient", name: str):
        self.client = client
        self.name = name

    def blob(self, name: str) -> _FakeBlob:
        return _FakeBlob(self.client, self.name, name)


class _FakeStorageClient:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], _StoredObject] = {}
        self.next_generation = 1
        self.upload_attempts = 0
        self.downloads = 0
        self.download_delay = 0.0
        self.fail_upload = False

    def bucket(self, name: str) -> _FakeBucket:
        return _FakeBucket(self, name)


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _write_source_tree(root: Path) -> dict[str, bytes]:
    vtk_files = {
        "VTK/a.vtu": b"vtk-one\n",
        "VTK/nested/b.vtu": b"vtk-two\x00\xff",
        "VTK/c.series": b'{"files": []}',
    }
    for relative, payload in vtk_files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    (root / "openfoam" / "logs").mkdir(parents=True)
    (root / "openfoam" / "logs" / "log.simpleFoam").write_text("solver log\n")
    manifest = {
        "schemaVersion": 2,
        "files": [
            {"path": relative, "byteSize": len(payload), "sha256": _sha(payload), "role": "vtk_window"}
            for relative, payload in sorted(vtk_files.items())
        ]
        + [
            {
                "path": "openfoam/logs/log.simpleFoam",
                "byteSize": 11,
                "sha256": _sha(b"solver log\n"),
                "role": "log",
            }
        ],
    }
    (root / "evidence_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return vtk_files


def _decompress_zstd(path: Path) -> bytes:
    with path.open("rb") as source:
        with zstandard.ZstdDecompressor().stream_reader(source, read_across_frames=True) as reader:
            return reader.read()


def _record_from_tar_bytes(path: Path, tar_bytes: bytes, *, level: int = 3) -> ArchiveRecord:
    compressed = zstandard.ZstdCompressor(level=level).compress(tar_bytes)
    path.write_bytes(compressed)
    return ArchiveRecord(
        path=path,
        stored_sha256=_sha(compressed),
        stored_size=len(compressed),
        tar_sha256=_sha(tar_bytes),
        tar_size=len(tar_bytes),
        zstd_level=level,
    )


def _tar_with_members(members: list[tuple[tarfile.TarInfo, bytes | None]]) -> bytes:
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for info, payload in members:
            if payload is not None:
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
            else:
                archive.addfile(info)
    return output.getvalue()


def _valid_manifest(vtk_files: dict[str, bytes]) -> bytes:
    return json.dumps(
        {
            "schemaVersion": 2,
            "files": [
                {"path": path, "byteSize": len(payload), "sha256": _sha(payload)}
                for path, payload in sorted(vtk_files.items())
            ],
        }
    ).encode()


def _publish_record(
    tmp_path: Path,
    record: ArchiveRecord,
    client: _FakeStorageClient,
) -> tuple[EvidenceObjectStore, RemoteEvidencePointer]:
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)
    pointer = store.upload_archive(record, tmp_path / "pointer.json")
    assert client.objects[("test-bucket", pointer.object_key)].content_type == "application/zstd"
    return store, pointer


def _cleanup_fixture(tmp_path: Path):
    job_root = tmp_path / "jobs" / "11111111-1111-4111-8111-111111111111"
    evidence = job_root / "cases" / "case-1" / "evidence"
    evidence.mkdir(parents=True)
    _write_source_tree(evidence)
    frame = evidence / "frames" / "pressure" / "f0000.png"
    frame.parent.mkdir(parents=True)
    frame.write_bytes(b"real-frame")
    manifest_path = evidence / "evidence_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["bundleExcludes"] = ["frames"]
    manifest["files"].append(
        {
            "path": "frames/pressure/f0000.png",
            "byteSize": len(b"real-frame"),
            "sha256": _sha(b"real-frame"),
            "role": "frame_image",
        }
    )
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    archive_path = evidence / "engine_evidence.tar.zst"
    record = create_tar_zst(
        evidence,
        archive_path,
        level=7,
        exclude_names=("frames", "engine_evidence.remote.json"),
    )
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)
    pointer_path = evidence / "engine_evidence.remote.json"
    pointer = store.upload_archive(record, pointer_path)
    publication = EvidencePublication(record, pointer, archive_path, pointer_path)
    settings = Settings(
        data_dir=tmp_path,
        evidence_bucket="test-bucket",
        evidence_remote_only=True,
        evidence_zstd_level=7,
        evidence_hydration_cache_dir=tmp_path / "cache",
        control_plane_token="test-control-plane-token-32-bytes-minimum",
    )
    member_count, manifest_digest = manifest_bundle_member_set_sha256(
        manifest_path.read_bytes()
    )
    association = EvidenceDatabaseAssociation(
        result_id="22222222-2222-4222-8222-222222222222",
        result_attempt_id="33333333-3333-4333-8333-333333333333",
        source_artifact_id="44444444-4444-4444-8444-444444444444",
        archive_id="55555555-5555-4555-8555-555555555555",
        member_association_count=member_count,
        member_associations_sha256="1" * 64,
        manifest_member_set_sha256=manifest_digest,
    )
    authorization = EvidenceCleanupAuthorization(
        job_id=job_root.name,
        case_slug="case-1",
        evidence_base="evidence",
        pointer=pointer,
        associations=(association,),
    )
    return (
        job_root,
        evidence,
        publication,
        settings,
        store,
        authorization,
        client,
    )


def test_database_ack_cleanup_fresh_restores_all_bundled_members_and_is_idempotent(
    tmp_path: Path,
) -> None:
    (
        job_root,
        evidence,
        _publication,
        settings,
        store,
        authorization,
        client,
    ) = _cleanup_fixture(tmp_path)

    completed = finalize_remote_evidence_cleanup(
        job_root, evidence, authorization, settings, store=store
    )
    assert completed.state == "complete"
    assert completed.association_count == 1
    assert completed.verification == "archive+manifest+all-members-restore:4"
    assert not (evidence / "engine_evidence.tar.zst").exists()
    assert not (evidence / "openfoam").exists()
    assert not (evidence / "VTK").exists()
    # Explicitly excluded incompressible frame artifacts are independently
    # registered and retained; they never masquerade as archive members.
    assert (evidence / "frames" / "pressure" / "f0000.png").is_file()
    assert (evidence / EVIDENCE_FINALIZATION_ACK_NAME).is_file()
    assert (evidence / EVIDENCE_FINALIZATION_RECEIPT_NAME).is_file()
    downloads_after_first = client.downloads

    replay = finalize_remote_evidence_cleanup(
        job_root, evidence, authorization, settings, store=store
    )
    assert replay.state == "no_local_bytes"
    assert client.downloads == downloads_after_first + 1


def test_cleanup_member_count_mismatch_fails_before_ack_or_delete(
    tmp_path: Path,
) -> None:
    job_root, evidence, _publication, settings, store, authorization, _client = (
        _cleanup_fixture(tmp_path)
    )
    association = authorization.associations[0]
    invalid = EvidenceCleanupAuthorization(
        job_id=authorization.job_id,
        case_slug=authorization.case_slug,
        evidence_base=authorization.evidence_base,
        pointer=authorization.pointer,
        associations=(
            EvidenceDatabaseAssociation(
                result_id=association.result_id,
                result_attempt_id=association.result_attempt_id,
                source_artifact_id=association.source_artifact_id,
                archive_id=association.archive_id,
                member_association_count=association.member_association_count - 1,
                member_associations_sha256=association.member_associations_sha256,
                manifest_member_set_sha256=association.manifest_member_set_sha256,
            ),
        ),
    )
    with pytest.raises(EvidenceCleanupError, match="count does not match"):
        finalize_remote_evidence_cleanup(
            job_root, evidence, invalid, settings, store=store
        )
    assert not (evidence / EVIDENCE_FINALIZATION_ACK_NAME).exists()
    assert (evidence / "engine_evidence.tar.zst").is_file()


def test_cleanup_rejects_symlinked_ack_and_only_unlinks_packaged_child_symlink(
    tmp_path: Path,
) -> None:
    job_root, evidence, _publication, settings, store, authorization, _client = (
        _cleanup_fixture(tmp_path)
    )
    outside_ack = tmp_path / "outside-ack.json"
    outside_ack.write_text("{}")
    (evidence / EVIDENCE_FINALIZATION_ACK_NAME).symlink_to(outside_ack)
    with pytest.raises(EvidenceCleanupError, match="must not be a symlink"):
        finalize_remote_evidence_cleanup(
            job_root, evidence, authorization, settings, store=store
        )
    assert outside_ack.read_text() == "{}"
    assert (evidence / "engine_evidence.tar.zst").is_file()

    (evidence / EVIDENCE_FINALIZATION_ACK_NAME).unlink()
    outside_raw = tmp_path / "outside-raw"
    outside_raw.mkdir()
    (outside_raw / "keep.txt").write_text("keep")
    (evidence / "openfoam" / "outside-link").symlink_to(
        outside_raw, target_is_directory=True
    )
    finalize_remote_evidence_cleanup(
        job_root, evidence, authorization, settings, store=store
    )
    assert (outside_raw / "keep.txt").read_text() == "keep"


def _brokered_reclaim_authorization(
    job_root: Path,
    evidence: Path,
    publication: EvidencePublication,
) -> BrokeredRemoteEvidenceReclaim:
    manifest = (evidence / "evidence_manifest.json").read_bytes()
    return BrokeredRemoteEvidenceReclaim(
        job_id=job_root.name,
        case_slug="case-1",
        evidence_base="evidence",
        receipt={
            "schemaVersion": 1,
            "kind": "hub-canonical-evidence-binding",
            "promiseId": "11111111-1111-4111-8111-111111111111",
            "aoaDeg": 3,
            "remoteResultId": "22222222-2222-4222-8222-222222222222",
            "remoteResultAttemptId": "33333333-3333-4333-8333-333333333333",
            "engineJobId": job_root.name,
            "engineCaseSlug": "case-1",
            "brokeredUploadId": "66666666-6666-4666-8666-666666666666",
            "bindingState": "bound",
            "promisePointState": "fulfilled",
            "remote": {
                "bucket": "test-bucket",
                "objectKey": publication.pointer.object_key,
                "generation": str(publication.pointer.generation),
                "crc32c": publication.pointer.crc32c,
                "storedSha256": publication.archive.stored_sha256,
                "storedByteSize": publication.archive.stored_size,
                "tarSha256": publication.archive.tar_sha256,
                "tarByteSize": publication.archive.tar_size,
                "manifestSha256": hashlib.sha256(manifest).hexdigest(),
                "manifestByteSize": len(manifest),
                "zstdLevel": publication.archive.zstd_level,
                "bundledFileCount": 4,
            },
            "canonical": {
                "resultId": "77777777-7777-4777-8777-777777777777",
                "resultAttemptId": "88888888-8888-4888-8888-888888888888",
                "artifactId": "99999999-9999-4999-8999-999999999999",
            },
            "boundAt": "2026-07-18T00:00:00+00:00",
            "fulfilledAt": "2026-07-18T00:00:01+00:00",
        },
        receipt_hmac="a" * 64,
    )


def _progressive_reclaim_authorization(authorization):
    receipt = authorization.receipt
    return BrokeredRemoteEvidenceReclaim(
        job_id=authorization.job_id,
        case_slug=authorization.case_slug,
        evidence_base=authorization.evidence_base,
        receipt={
            "schemaVersion": 1,
            "kind": "hub-progressive-evidence-custody",
            "source": {
                "engineJobId": authorization.job_id,
                "engineCaseSlug": authorization.case_slug,
                "progressiveEvidence": {
                    "sequence": 2,
                    "reportContentSignature": "b" * 64,
                    "pointContentSignature": "c" * 64,
                },
            },
            "brokeredUploadId": receipt["brokeredUploadId"],
            "canonical": {**receipt["canonical"], "archiveId": "d" * 36},
            "remote": receipt["remote"],
            "boundAt": receipt["boundAt"],
        },
        receipt_hmac=authorization.receipt_hmac,
    )


@pytest.mark.parametrize("progressive", [False, True])
def test_brokered_reclaim_intent_recovers_crash_before_and_during_delete(
    tmp_path: Path,
    progressive: bool,
) -> None:
    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    legacy_archive = evidence / "openfoam_evidence.tar.gz"
    legacy_archive.write_bytes(b"retained legacy archive")
    authorization = _brokered_reclaim_authorization(
        job_root, evidence, publication
    )
    if progressive:
        authorization = _progressive_reclaim_authorization(authorization)
    with pytest.raises(RuntimeError, match="injected"):
        reclaim_brokered_remote_evidence(
            job_root,
            evidence,
            authorization,
            crash_after_deletions=0,
        )
    intent_path = evidence / BROKERED_LOCAL_RECLAIM_INTENT_NAME
    intent_before = intent_path.read_bytes()
    assert (evidence / "engine_evidence.tar.zst").is_file()

    with pytest.raises(RuntimeError, match="injected"):
        reclaim_brokered_remote_evidence(
            job_root,
            evidence,
            authorization,
            crash_after_deletions=1,
        )
    assert intent_path.read_bytes() == intent_before
    completed = reclaim_brokered_remote_evidence(
        job_root, evidence, authorization
    )
    assert completed.state == "complete"
    assert completed.bytes_freed > 0
    assert not (evidence / "engine_evidence.tar.zst").exists()
    assert not legacy_archive.exists()
    assert not (evidence / "openfoam").exists()
    assert not (evidence / "VTK").exists()
    immutable_receipt = (evidence / BROKERED_LOCAL_RECLAIM_RECEIPT_NAME).read_bytes()
    replay = reclaim_brokered_remote_evidence(job_root, evidence, authorization)
    assert replay.state == "no_local_bytes"
    assert replay.bytes_freed == completed.bytes_freed
    assert (evidence / BROKERED_LOCAL_RECLAIM_RECEIPT_NAME).read_bytes() == immutable_receipt


def test_canonical_reclaim_acknowledges_completed_progressive_cleanup_without_rewriting(tmp_path, monkeypatch):
    from airfoilfoam import evidence_runtime

    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    canonical = _brokered_reclaim_authorization(job_root, evidence, publication)
    custody = _progressive_reclaim_authorization(canonical)
    completed = reclaim_brokered_remote_evidence(job_root, evidence, custody)
    assert completed.bytes_freed > 0
    retained = {path.name: path.read_bytes() for path in evidence.iterdir() if path.is_file()}
    monkeypatch.setattr(evidence_runtime, "_remove_path", lambda *args: pytest.fail("No second deletion is permitted"))
    for _repeat in range(2):
        replay = reclaim_brokered_remote_evidence(job_root, evidence, canonical)
        assert replay.state == "no_local_bytes"
        assert replay.bytes_freed == 0
        assert {path.name: path.read_bytes() for path in evidence.iterdir() if path.is_file()} == retained


@pytest.mark.parametrize("failure", ["remote", "upload", "source", "receipt", "intent", "reappeared", "running"])
def test_canonical_reclaim_refuses_unproven_prior_cleanup(tmp_path, failure):
    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    canonical = _brokered_reclaim_authorization(job_root, evidence, publication)
    custody = _progressive_reclaim_authorization(canonical)
    reclaim_brokered_remote_evidence(job_root, evidence, custody)
    receipt = json.loads(json.dumps(canonical.receipt))
    if failure == "remote":
        receipt["remote"]["generation"] = "987654321"
    elif failure == "upload":
        receipt["brokeredUploadId"] = "another-upload"
    elif failure == "source":
        receipt["engineJobId"] = "another-job"
    elif failure == "receipt":
        (evidence / BROKERED_LOCAL_RECLAIM_RECEIPT_NAME).unlink()
    elif failure == "intent":
        path = evidence / BROKERED_LOCAL_RECLAIM_INTENT_NAME
        intent = json.loads(path.read_text())
        intent["plannedBytes"] += 1
        path.write_text(json.dumps(intent))
    elif failure == "reappeared":
        (evidence / EVIDENCE_ARCHIVE_NAME).write_bytes(b"new bytes must survive")
    before = {path.name: path.read_bytes() for path in evidence.iterdir() if path.is_file()}
    with pytest.raises(EvidenceCleanupError):
        reclaim_brokered_remote_evidence(job_root, evidence, replace(canonical, receipt=receipt),
                                        acquire_job_lock=failure != "running")
    assert {path.name: path.read_bytes() for path in evidence.iterdir() if path.is_file()} == before


def test_brokered_reclaim_can_skip_job_lock_after_api_proves_case_inactive(
    tmp_path: Path,
) -> None:
    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    authorization = _brokered_reclaim_authorization(
        job_root, evidence, publication
    )
    lock_path = job_root / ".execute.lock"
    with lock_path.open("a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(EvidenceCleanupError, match="execution lock is held"):
            reclaim_brokered_remote_evidence(
                job_root, evidence, authorization
            )
        completed = reclaim_brokered_remote_evidence(
            job_root,
            evidence,
            authorization,
            acquire_job_lock=False,
        )
    assert completed.state == "complete"
    assert completed.bytes_freed > 0


@pytest.mark.parametrize("progressive", [False, True])
def test_brokered_reclaim_refuses_repopulated_or_changed_intended_paths(
    tmp_path: Path,
    progressive: bool,
) -> None:
    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    authorization = _brokered_reclaim_authorization(
        job_root, evidence, publication
    )
    if progressive:
        authorization = _progressive_reclaim_authorization(authorization)
    with pytest.raises(RuntimeError, match="injected"):
        reclaim_brokered_remote_evidence(
            job_root,
            evidence,
            authorization,
            crash_after_deletions=0,
        )
    (evidence / "VTK" / "changed.vtu").write_text("new bytes", encoding="utf-8")
    with pytest.raises(EvidenceCleanupError, match="changed after cleanup intent"):
        reclaim_brokered_remote_evidence(job_root, evidence, authorization)
    assert (evidence / "engine_evidence.tar.zst").is_file()
    assert not (evidence / BROKERED_LOCAL_RECLAIM_RECEIPT_NAME).exists()


@pytest.mark.parametrize("failure", ["unlocked", "foreign_source", "missing_archive", "bad_manifest"])
def test_progressive_reclaim_preserves_bytes_without_exact_stopped_custody(tmp_path, failure):
    job_root, evidence, publication, *_rest = _cleanup_fixture(tmp_path)
    authorization = _progressive_reclaim_authorization(
        _brokered_reclaim_authorization(job_root, evidence, publication)
    )
    if failure == "foreign_source":
        authorization.receipt["source"]["engineJobId"] = "foreign"
    elif failure == "missing_archive":
        authorization.receipt["canonical"].pop("archiveId")
    elif failure == "bad_manifest":
        authorization.receipt["remote"]["manifestSha256"] = "f" * 64
    with pytest.raises(EvidenceCleanupError):
        reclaim_brokered_remote_evidence(
            job_root, evidence, authorization, acquire_job_lock=failure != "unlocked"
        )
    assert (evidence / "engine_evidence.tar.zst").is_file()
    assert (evidence / "openfoam").is_dir()


def test_tar_zst_upload_materialize_and_selective_hydration_round_trip(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    vtk_files = _write_source_tree(source)
    archive_path = source / "openfoam_evidence.tar.zst"

    record = create_tar_zst(source, archive_path, level=7)

    assert record.format == ARCHIVE_FORMAT
    assert record.zstd_level == 7
    assert archive_path.is_file()
    tar_bytes = _decompress_zstd(archive_path)
    assert _sha(tar_bytes) == record.tar_sha256
    assert len(tar_bytes) == record.tar_size
    with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:") as archive:
        names = set(archive.getnames())
    assert "openfoam_evidence.tar.zst" not in names
    assert not any(name.startswith(".openfoam_evidence.tar.zst") for name in names)

    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)
    loaded = read_remote_pointer(tmp_path / "pointer.json")
    assert loaded == pointer
    assert pointer.object_key.endswith(f"/{record.stored_sha256}.tar.zst")
    assert archive_path.is_file(), "publishing must never remove the source archive"

    materialized = store.materialize_remote_archive(pointer, tmp_path / "download.tar.zst")
    assert materialized.read_bytes() == archive_path.read_bytes()

    with store.render_source(pointer) as evidence:
        assert (evidence / "evidence_manifest.json").is_file()
        assert not (evidence / "openfoam").exists()
        for relative, payload in vtk_files.items():
            assert (evidence / relative).read_bytes() == payload


def test_volume_render_hydration_restores_verified_vtk_and_removes_temporary_tree(
    tmp_path: Path,
) -> None:
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    expected_vtk = _write_source_tree(evidence)
    create_tar_zst(
        evidence,
        evidence / EVIDENCE_ARCHIVE_NAME,
        level=7,
    )
    shutil.rmtree(evidence / "VTK")
    cache = tmp_path / "volume-hydration-cache"
    settings = Settings(
        data_dir=tmp_path,
        evidence_zstd_level=7,
        evidence_hydration_cache_dir=cache,
    )

    with hydrated_volume_render_source(evidence, settings) as restored:
        assert restored.parent == cache
        assert restored != evidence
        assert restored.is_dir()
        assert {
            path.relative_to(restored).as_posix(): path.read_bytes()
            for path in (restored / "VTK").rglob("*")
            if path.is_file()
        } == expected_vtk
        assert list(cache.iterdir()) == [restored]

    assert cache.is_dir()
    assert list(cache.iterdir()) == []


def test_volume_render_hydration_rejects_manifest_drift_and_cleans_partial_tree(
    tmp_path: Path,
) -> None:
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    _write_source_tree(evidence)
    create_tar_zst(
        evidence,
        evidence / EVIDENCE_ARCHIVE_NAME,
        level=7,
    )
    manifest = evidence / "evidence_manifest.json"
    manifest.write_bytes(manifest.read_bytes() + b"\n")
    cache = tmp_path / "volume-hydration-cache"
    settings = Settings(
        data_dir=tmp_path,
        evidence_zstd_level=7,
        evidence_hydration_cache_dir=cache,
    )

    with pytest.raises(
        EvidenceHydrationError,
        match="restored evidence manifest does not match local manifest",
    ):
        with hydrated_volume_render_source(evidence, settings):
            pytest.fail("manifest drift must fail before yielding render evidence")

    assert cache.is_dir()
    assert list(cache.iterdir()) == []


def test_remote_restore_proof_downloads_exact_generation_before_cleanup_authorization(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, source / "engine_evidence.tar.zst", level=7)
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)
    publication = EvidencePublication(
        archive=record,
        pointer=pointer,
        archive_path=record.path,
        pointer_path=tmp_path / "pointer.json",
    )
    settings = Settings(
        data_dir=tmp_path,
        evidence_bucket="test-bucket",
        evidence_remote_only=True,
        control_plane_token="test-control-plane-token-32-bytes-minimum",
    )

    mode = verify_remote_evidence_restore(
        source, publication, settings, store=store
    )

    assert mode == "archive+manifest+all-members-restore:4"
    assert client.downloads == 1


def test_remote_restore_proof_rejects_corrupt_object_and_leaves_local_source(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, source / "engine_evidence.tar.zst", level=7)
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)
    publication = EvidencePublication(
        archive=record,
        pointer=pointer,
        archive_path=record.path,
        pointer_path=tmp_path / "pointer.json",
    )
    stored = client.objects[(pointer.bucket, pointer.object_key)]
    stored.data = b"corrupt"
    stored.crc32c = base64.b64encode(
        google_crc32c.Checksum(stored.data).digest()
    ).decode("ascii")
    settings = Settings(
        data_dir=tmp_path,
        evidence_bucket="test-bucket",
        evidence_remote_only=True,
        control_plane_token="test-control-plane-token-32-bytes-minimum",
    )

    with pytest.raises(EvidenceHydrationError):
        verify_remote_evidence_restore(source, publication, settings, store=store)

    assert record.path.is_file()
    assert (source / "VTK" / "a.vtu").is_file()


def test_gzip_transcode_preserves_exact_uncompressed_tar_bytes(tmp_path: Path) -> None:
    tar_bytes = _tar_with_members(
        [
            (tarfile.TarInfo("VTK/value.vtu"), b"exact tar bytes\x00\xff"),
            (tarfile.TarInfo("evidence_manifest.json"), b'{"files": []}'),
        ]
    )
    gzip_path = tmp_path / "evidence.tar.gz"
    with gzip.GzipFile(filename=str(gzip_path), mode="wb", compresslevel=6, mtime=0) as output:
        output.write(tar_bytes)
    destination = tmp_path / "evidence.tar.zst"

    record = transcode_gzip_tar_to_zst(gzip_path, destination, level=10)

    assert gzip_path.is_file()
    assert _decompress_zstd(destination) == tar_bytes
    assert record.tar_sha256 == _sha(tar_bytes)
    assert record.tar_size == len(tar_bytes)
    assert record.stored_sha256 == _sha(destination.read_bytes())
    assert record.stored_size == destination.stat().st_size
    assert inspect_tar_zst(destination, level=10) == record


def test_brokered_legacy_preparation_authenticates_every_member_and_retains_sources(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "jobs" / "job-legacy"
    evidence = job_root / "cases" / "case-1" / "a1" / "evidence"
    evidence.mkdir(parents=True)
    vtk = {"VTK/value.vtu": b"real field bytes\n"}
    manifest = _valid_manifest(vtk)
    (evidence / "evidence_manifest.json").write_bytes(manifest)
    tar_bytes = _tar_with_members(
        [
            (tarfile.TarInfo("VTK/value.vtu"), vtk["VTK/value.vtu"]),
            (tarfile.TarInfo("evidence_manifest.json"), manifest),
        ]
    )
    legacy = evidence / "openfoam_evidence.tar.gz"
    with gzip.GzipFile(
        filename=str(legacy), mode="wb", compresslevel=6, mtime=0
    ) as output:
        output.write(tar_bytes)

    prepared = prepare_brokered_legacy_evidence_archive(
        job_root,
        evidence,
        evidence_base="a1/evidence",
        legacy_archive_name=legacy.name,
        expected_legacy_sha256=_sha(legacy.read_bytes()),
        expected_legacy_byte_size=legacy.stat().st_size,
        expected_manifest_sha256=_sha(manifest),
        expected_manifest_byte_size=len(manifest),
        zstd_level=10,
    )

    assert legacy.is_file()
    assert prepared.archive.path == evidence / EVIDENCE_ARCHIVE_NAME
    assert _decompress_zstd(prepared.archive.path) == tar_bytes
    assert prepared.bundled_file_count == 1
    artifact = prepared.artifact(job_root.name, "case-1")
    assert artifact["kind"] == "engine_bundle"
    assert artifact["sha256"] == prepared.archive.stored_sha256
    assert artifact["metadata"]["legacySource"]["sha256"] == _sha(
        legacy.read_bytes()
    )


def test_brokered_legacy_preparation_refuses_manifest_member_mismatch(
    tmp_path: Path,
) -> None:
    job_root = tmp_path / "jobs" / "job-legacy"
    evidence = job_root / "cases" / "case-1" / "evidence"
    evidence.mkdir(parents=True)
    manifest = _valid_manifest({"VTK/value.vtu": b"declared"})
    (evidence / "evidence_manifest.json").write_bytes(manifest)
    tar_bytes = _tar_with_members(
        [
            (tarfile.TarInfo("VTK/value.vtu"), b"changed"),
            (tarfile.TarInfo("evidence_manifest.json"), manifest),
        ]
    )
    legacy = evidence / "openfoam_evidence.tar.gz"
    with gzip.GzipFile(
        filename=str(legacy), mode="wb", compresslevel=6, mtime=0
    ) as output:
        output.write(tar_bytes)

    with pytest.raises(EvidenceCleanupError, match="could not be verified"):
        prepare_brokered_legacy_evidence_archive(
            job_root,
            evidence,
            evidence_base="evidence",
            legacy_archive_name=legacy.name,
            expected_legacy_sha256=_sha(legacy.read_bytes()),
            expected_legacy_byte_size=legacy.stat().st_size,
            expected_manifest_sha256=_sha(manifest),
            expected_manifest_byte_size=len(manifest),
            zstd_level=10,
        )
    assert legacy.is_file()


@pytest.mark.parametrize("unsafe_name", ["../escaped", "/absolute"])
def test_hydration_rejects_traversal_and_absolute_tar_paths(tmp_path: Path, unsafe_name: str) -> None:
    vtk = {"VTK/value.vtu": b"vtk"}
    tar_bytes = _tar_with_members(
        [
            (tarfile.TarInfo(unsafe_name), b"malicious"),
            (tarfile.TarInfo("VTK/value.vtu"), vtk["VTK/value.vtu"]),
            (tarfile.TarInfo("evidence_manifest.json"), _valid_manifest(vtk)),
        ]
    )
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, _record_from_tar_bytes(tmp_path / "bad.tar.zst", tar_bytes), client)

    with pytest.raises(EvidenceHydrationError, match="unsafe archive path"):
        store.hydrate(pointer)
    assert not (tmp_path / "escaped").exists()


def test_hydration_rejects_symlink_even_outside_selected_vtk_tree(tmp_path: Path) -> None:
    vtk = {"VTK/value.vtu": b"vtk"}
    link = tarfile.TarInfo("openfoam/logs/link")
    link.type = tarfile.SYMTYPE
    link.linkname = "/etc/passwd"
    tar_bytes = _tar_with_members(
        [
            (link, None),
            (tarfile.TarInfo("VTK/value.vtu"), vtk["VTK/value.vtu"]),
            (tarfile.TarInfo("evidence_manifest.json"), _valid_manifest(vtk)),
        ]
    )
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, _record_from_tar_bytes(tmp_path / "link.tar.zst", tar_bytes), client)

    with pytest.raises(EvidenceHydrationError, match="unsafe archive member type"):
        store.hydrate(pointer)


@pytest.mark.parametrize("failure", ["corrupt", "missing"])
def test_hydration_rejects_corrupt_or_missing_manifest_members(tmp_path: Path, failure: str) -> None:
    actual_payload = b"real vtk"
    manifest_files = {
        "VTK/value.vtu": b"different vtk" if failure == "corrupt" else actual_payload,
    }
    if failure == "missing":
        manifest_files["VTK/missing.vtu"] = b"expected but absent"
    tar_bytes = _tar_with_members(
        [
            (tarfile.TarInfo("VTK/value.vtu"), actual_payload),
            (tarfile.TarInfo("evidence_manifest.json"), _valid_manifest(manifest_files)),
        ]
    )
    client = _FakeStorageClient()
    store, pointer = _publish_record(
        tmp_path,
        _record_from_tar_bytes(tmp_path / f"{failure}.tar.zst", tar_bytes),
        client,
    )

    expected = "failed manifest verification" if failure == "corrupt" else "missing from archive"
    with pytest.raises(EvidenceHydrationError, match=expected):
        store.hydrate(pointer)
    assert not (tmp_path / "cache" / pointer.tar_sha256).exists()


def test_upload_failure_leaves_archive_and_existing_pointer_untouched(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    pointer_path = tmp_path / "pointer.json"
    pointer_path.write_text("do not replace\n", encoding="utf-8")
    client = _FakeStorageClient()
    client.fail_upload = True
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)

    with pytest.raises(EvidenceUploadError, match="upload failed"):
        store.upload_archive(record, pointer_path)

    assert record.path.is_file()
    assert pointer_path.read_text(encoding="utf-8") == "do not replace\n"
    assert not client.objects


def test_verified_upload_wraps_pointer_persistence_oserror(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source-pointer-failure"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence-pointer-failure.tar.zst")
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)

    def fail_pointer_write(_path: Path, _payload: object) -> None:
        raise OSError("simulated pointer fsync failure")

    monkeypatch.setattr(
        "airfoilfoam.evidence_store._atomic_write_json",
        fail_pointer_write,
    )

    with pytest.raises(
        EvidenceStoreError,
        match="could not persist the verified remote evidence pointer.*pointer fsync failure",
    ):
        store.upload_archive(record, tmp_path / "pointer.json")

    assert record.path.is_file()
    assert not (tmp_path / "pointer.json").exists()
    assert len(client.objects) == 1, "the exact remote generation remains retryable"


def test_content_addressed_upload_is_idempotent_and_validates_existing_object(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)

    first = store.upload_archive(record, tmp_path / "pointer-one.json")
    second = store.upload_archive(record, tmp_path / "pointer-two.json")

    assert first.generation == second.generation == 1
    assert first.object_key == second.object_key
    assert client.upload_attempts == 2
    assert len(client.objects) == 1
    assert read_remote_pointer(tmp_path / "pointer-two.json").stored_sha256 == record.stored_sha256


def test_idempotent_upload_refuses_mismatched_existing_metadata(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)
    pointer_path = tmp_path / "pointer.json"
    store.upload_archive(record, pointer_path)
    pointer_path.write_text("preserve me\n", encoding="utf-8")
    client.objects[("test-bucket", store.object_key(record))].metadata["tar-sha256"] = "0" * 64

    with pytest.raises(EvidenceUploadError, match="metadata mismatch"):
        store.upload_archive(record, pointer_path)

    assert pointer_path.read_text(encoding="utf-8") == "preserve me\n"


def test_idempotent_upload_refuses_mismatched_existing_content_type(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source-content-type"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, source / "evidence.tar.zst", level=7)
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "cache", client=client)
    pointer_path = tmp_path / "pointer.json"
    store.upload_archive(record, pointer_path)
    pointer_path.write_text("preserve me too\n", encoding="utf-8")
    client.objects[("test-bucket", store.object_key(record))].content_type = (
        "application/octet-stream"
    )

    with pytest.raises(EvidenceUploadError, match="remote content type"):
        store.upload_archive(record, pointer_path)

    assert pointer_path.read_text(encoding="utf-8") == "preserve me too\n"


def test_concurrent_hydration_downloads_and_publishes_once(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    client.download_delay = 0.1
    store, pointer = _publish_record(tmp_path, record, client)
    barrier = threading.Barrier(3)
    results: list[Path] = []
    errors: list[BaseException] = []

    def run() -> None:
        barrier.wait()
        try:
            results.append(store.hydrate(pointer))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run), threading.Thread(target=run)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=5)

    assert not errors
    assert len(results) == 2
    assert results[0] == results[1]
    assert client.downloads == 1


def test_render_context_prevents_eviction_then_enforces_size_bound(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store = EvidenceObjectStore(
        "test-bucket",
        tmp_path / "cache",
        client=client,
        cache_max_bytes=0,
        cache_ttl_seconds=60,
    )
    pointer = store.upload_archive(record, tmp_path / "pointer.json")

    with store.render_source(pointer) as evidence:
        report = store.cleanup_cache()
        assert report.entries_removed == 0
        assert evidence.is_dir()

    assert not (tmp_path / "cache" / pointer.tar_sha256).exists()


def test_cleanup_counts_and_lock_safely_evicts_crash_orphan_stages(
    tmp_path: Path,
) -> None:
    cache = tmp_path / "cache"
    store = EvidenceObjectStore(
        "test-bucket",
        cache,
        client=_FakeStorageClient(),
        cache_max_bytes=0,
        cache_ttl_seconds=60,
    )
    digest = "a" * 64
    stage = cache / f".{digest}.{'b' * 32}.stage"
    stage.mkdir()
    (stage / "partial.vtu").write_bytes(b"crash-orphan")
    lock_path = store._lock_path(digest)

    with lock_path.open("a+b") as active_lock:
        fcntl.flock(active_lock.fileno(), fcntl.LOCK_EX)
        active_report = store.cleanup_cache()
        assert active_report.entries_removed == 0
        assert active_report.bytes_remaining == len(b"crash-orphan")
        assert stage.is_dir()

    orphan_report = store.cleanup_cache()
    assert orphan_report.entries_removed == 1
    assert orphan_report.bytes_removed == len(b"crash-orphan")
    assert orphan_report.bytes_remaining == 0
    assert not stage.exists()


def test_cache_lock_identity_uses_a_bounded_stripe_set(tmp_path: Path) -> None:
    store = EvidenceObjectStore(
        "test-bucket",
        tmp_path / "cache",
        client=_FakeStorageClient(),
    )
    paths = {
        store._lock_path(hashlib.sha256(str(index).encode()).hexdigest())
        for index in range(10_000)
    }

    assert len(paths) <= 4_096
    assert all(path.name.startswith("stripe-") for path in paths)
    assert all(len(path.name) == len("stripe-000.lock") for path in paths)


def test_archive_and_generic_member_sources_are_verified_and_cached(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)

    with store.member_source(pointer, "openfoam/logs/log.simpleFoam") as member:
        assert member.read_text(encoding="utf-8") == "solver log\n"
    with store.archive_source(pointer) as archive:
        assert archive.read_bytes() == record.path.read_bytes()

    assert client.downloads == 1
    assert store.materialize_member(pointer, "openfoam/logs/log.simpleFoam").is_file()


def test_generic_member_hydration_rejects_unmanifested_and_unsafe_paths(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    extra = source / "openfoam" / "logs" / "not-in-manifest"
    extra.write_text("unregistered\n", encoding="utf-8")
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)

    with pytest.raises(EvidenceHydrationError, match="missing from manifest"):
        store.materialize_member(pointer, "openfoam/logs/not-in-manifest")
    with pytest.raises(EvidenceHydrationError, match="unsafe archive path"):
        store.materialize_member(pointer, "../outside")


@pytest.mark.parametrize(
    "unsafe_member",
    [
        tarfile.TarInfo("../escape"),
        tarfile.TarInfo("/absolute"),
        tarfile.TarInfo("openfoam/system/duplicate"),
        tarfile.TarInfo("openfoam/system/link"),
        tarfile.TarInfo("openfoam/system/hardlink"),
        tarfile.TarInfo("openfoam/system/fifo"),
        tarfile.TarInfo("openfoam/system/device"),
    ],
)
def test_verified_archive_extractor_rejects_unsafe_member_types_and_paths(
    tmp_path: Path,
    unsafe_member: tarfile.TarInfo,
) -> None:
    manifest = _valid_manifest({})
    members: list[tuple[tarfile.TarInfo, bytes | None]] = [
        (tarfile.TarInfo("evidence_manifest.json"), manifest),
    ]
    if unsafe_member.name.endswith("duplicate"):
        members.extend(
            [
                (unsafe_member, b"first"),
                (tarfile.TarInfo(unsafe_member.name), b"second"),
            ]
        )
    elif unsafe_member.name.endswith("hardlink"):
        unsafe_member.type = tarfile.LNKTYPE
        unsafe_member.linkname = "evidence_manifest.json"
        members.append((unsafe_member, None))
    elif unsafe_member.name.endswith("link"):
        unsafe_member.type = tarfile.SYMTYPE
        unsafe_member.linkname = "../target"
        members.append((unsafe_member, None))
    elif unsafe_member.name.endswith("fifo"):
        unsafe_member.type = tarfile.FIFOTYPE
        members.append((unsafe_member, None))
    elif unsafe_member.name.endswith("device"):
        unsafe_member.type = tarfile.CHRTYPE
        members.append((unsafe_member, None))
    else:
        members.append((unsafe_member, b"unsafe"))
    archive = tmp_path / "unsafe.tar.zst"
    _record_from_tar_bytes(archive, _tar_with_members(members))
    destination = tmp_path / "restored"

    with pytest.raises(EvidenceHydrationError):
        extract_verified_evidence_archive(
            archive,
            destination,
            compression="zstd",
            include_prefixes=("openfoam",),
        )

    assert not destination.exists()
    assert not (tmp_path / "escape").exists()


def test_verified_archive_extractor_rejects_unmanifested_member_and_cleans_up(
    tmp_path: Path,
) -> None:
    manifest = _valid_manifest({})
    archive = tmp_path / "unmanifested.tar.zst"
    _record_from_tar_bytes(
        archive,
        _tar_with_members(
            [
                (tarfile.TarInfo("evidence_manifest.json"), manifest),
                (tarfile.TarInfo("openfoam/system/controlDict"), b"unregistered"),
            ]
        ),
    )
    destination = tmp_path / "restored"

    with pytest.raises(EvidenceHydrationError, match="missing from manifest"):
        extract_verified_evidence_archive(
            archive,
            destination,
            compression="zstd",
            include_prefixes=("openfoam",),
        )

    assert not destination.exists()


def test_verified_archive_extractor_rejects_manifest_excluded_member_even_if_listed(
    tmp_path: Path,
) -> None:
    payload = b"must never be bundled or extracted"
    manifest = json.dumps(
        {
            "schemaVersion": 2,
            "bundleExcludes": ["openfoam"],
            "files": [
                {
                    "path": "openfoam/system/controlDict",
                    "byteSize": len(payload),
                    # The old extractor skipped this hash because the root was
                    # excluded, yet still wrote the attacker-controlled bytes.
                    "sha256": "0" * 64,
                }
            ],
        }
    ).encode()
    archive = tmp_path / "excluded-member.tar.zst"
    _record_from_tar_bytes(
        archive,
        _tar_with_members(
            [
                (tarfile.TarInfo("evidence_manifest.json"), manifest),
                (tarfile.TarInfo("openfoam/system/controlDict"), payload),
            ]
        ),
    )
    destination = tmp_path / "restored"

    with pytest.raises(
        EvidenceHydrationError,
        match="member under manifest bundleExcludes",
    ):
        extract_verified_evidence_archive(
            archive,
            destination,
            compression="zstd",
            include_prefixes=("openfoam",),
        )

    assert not destination.exists()


@pytest.mark.parametrize(
    ("total", "free", "expected"),
    [
        pytest.param(32 * 1024**3, 4 * 1024**3 - 1, 0, id="below-4gib"),
        pytest.param(32 * 1024**3, 4 * 1024**3, 0, id="at-4gib"),
        pytest.param(32 * 1024**3, 4 * 1024**3 + 123, 123, id="above-4gib"),
        pytest.param(100 * 1024**3, 9 * 1024**3, 0, id="below-ten-percent"),
        pytest.param(100 * 1024**3, 10 * 1024**3, 0, id="at-ten-percent"),
        pytest.param(100 * 1024**3, 10 * 1024**3 + 123, 123, id="above-ten-percent"),
        pytest.param(4096 * 1024**3, 1024 * 1024**3, 256 * 1024**3, id="extraction-cap"),
    ],
)
def test_safe_extraction_capacity_preserves_production_reserves_and_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, total: int, free: int, expected: int
) -> None:
    inspected = []

    def disk_usage(path):
        inspected.append(path)
        return SimpleNamespace(total=total, used=total - free, free=free)

    monkeypatch.setattr(evidence_store.shutil, "disk_usage", disk_usage)

    assert evidence_store._safe_extraction_capacity(tmp_path / "absent" / "restored") == expected
    assert inspected == [tmp_path]


@pytest.mark.parametrize(
    ("total", "reserve"),
    [(32 * 1024**3, 4 * 1024**3), (100 * 1024**3, 10 * 1024**3)],
    ids=["4gib", "ten-percent"],
)
@pytest.mark.parametrize("headroom", [-1, 0, 1], ids=["one-byte-short", "exact-fit", "spare-byte"])
def test_verified_archive_extractor_reserves_free_space_before_selected_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    total: int,
    reserve: int,
    headroom: int,
) -> None:
    payload = b"x" * 128
    manifest = _valid_manifest({"openfoam/system/controlDict": payload})
    archive = tmp_path / "capacity.tar.zst"
    _record_from_tar_bytes(
        archive,
        _tar_with_members(
            [
                (tarfile.TarInfo("evidence_manifest.json"), manifest),
                (tarfile.TarInfo("openfoam/system/controlDict"), payload),
            ]
        ),
    )
    archive_bytes = archive.read_bytes()
    available = len(manifest) + len(payload) + headroom
    free = reserve + available
    monkeypatch.setattr(
        evidence_store.shutil, "disk_usage",
        lambda _path: SimpleNamespace(total=total, used=total - free, free=free),
    )
    destination = tmp_path / "capacity-restored"

    if headroom < 0:
        with pytest.raises(EvidenceCapacityError, match="exceed safe local restore capacity"):
            extract_verified_evidence_archive(
                archive,
                destination,
                compression="zstd",
                include_prefixes=("openfoam",),
            )
        assert not destination.exists()
    else:
        assert extract_verified_evidence_archive(
            archive,
            destination,
            compression="zstd",
            include_prefixes=("openfoam",),
        ) == 1
        assert (destination / "evidence_manifest.json").read_bytes() == manifest
        assert (destination / "openfoam/system/controlDict").read_bytes() == payload

    assert archive.read_bytes() == archive_bytes


@pytest.mark.parametrize(
    ("total", "free"),
    [(32 * 1024**3, 4 * 1024**3 - 1), (100 * 1024**3, 9 * 1024**3)],
    ids=["4gib", "ten-percent"],
)
def test_remote_archive_capacity_refusal_preserves_source_before_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, total: int, free: int
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)
    archive_bytes = record.path.read_bytes()
    monkeypatch.setattr(
        evidence_store.shutil, "disk_usage",
        lambda _path: SimpleNamespace(total=total, used=total - free, free=free),
    )
    destination = tmp_path / "refused.tar.zst"

    with pytest.raises(EvidenceCapacityError, match="insufficient safe free space"):
        store.materialize_remote_archive(pointer, destination)

    assert not destination.exists()
    assert not list(tmp_path.glob(".refused.tar.zst*"))
    assert client.downloads == 0
    assert record.path.read_bytes() == archive_bytes
    assert read_remote_pointer(tmp_path / "pointer.json") == pointer


def test_remote_archive_enospc_removes_partial_download_and_preserves_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    record = create_tar_zst(source, tmp_path / "evidence.tar.zst")
    client = _FakeStorageClient()
    store, pointer = _publish_record(tmp_path, record, client)
    archive_bytes = record.path.read_bytes()

    def exhausted_download(_blob, filename, **_kwargs):
        Path(filename).write_bytes(b"partial archive")
        raise OSError(errno.ENOSPC, "disk filled during download")

    monkeypatch.setattr(_FakeBlob, "download_to_filename", exhausted_download)
    destination = tmp_path / "full.tar.zst"

    with pytest.raises(EvidenceCapacityError, match="download exhausted safe local storage") as error:
        store.materialize_remote_archive(pointer, destination)

    assert error.value.__cause__.errno == errno.ENOSPC
    assert not destination.exists()
    assert not list(tmp_path.glob(".full.tar.zst*"))
    assert record.path.read_bytes() == archive_bytes
    assert read_remote_pointer(tmp_path / "pointer.json") == pointer


def test_verified_archive_extractor_rejects_unbounded_remote_pointer(
    tmp_path: Path,
    monkeypatch,
) -> None:
    manifest = _valid_manifest({})
    archive = tmp_path / "remote-bounded.tar.zst"
    record = _record_from_tar_bytes(
        archive,
        _tar_with_members(
            [(tarfile.TarInfo("evidence_manifest.json"), manifest)]
        ),
    )
    client = _FakeStorageClient()
    _store, pointer = _publish_record(tmp_path, record, client)
    monkeypatch.setattr(
        evidence_store,
        "_MAX_LOCAL_EVIDENCE_TAR_BYTES",
        pointer.tar_size - 1,
    )

    with pytest.raises(
        EvidenceHydrationError,
        match="remote evidence pointer declares an uncompressed tar larger",
    ):
        extract_verified_evidence_archive(
            archive,
            tmp_path / "remote-pointer-limit",
            compression="zstd",
            pointer=pointer,
        )
    assert not (tmp_path / "remote-pointer-limit").exists()


def test_verified_archive_extractor_bounds_local_tar_and_manifest(
    tmp_path: Path,
    monkeypatch,
) -> None:
    manifest = _valid_manifest({})
    archive = tmp_path / "bounded.tar.zst"
    _record_from_tar_bytes(
        archive,
        _tar_with_members(
            [(tarfile.TarInfo("evidence_manifest.json"), manifest)]
        ),
    )

    monkeypatch.setattr(evidence_store, "_MAX_LOCAL_EVIDENCE_TAR_BYTES", 512)
    with pytest.raises(EvidenceHydrationError, match="uncompressed tar exceeds"):
        extract_verified_evidence_archive(
            archive,
            tmp_path / "tar-limit",
            compression="zstd",
        )
    assert not (tmp_path / "tar-limit").exists()

    monkeypatch.setattr(
        evidence_store,
        "_MAX_LOCAL_EVIDENCE_TAR_BYTES",
        1024 * 1024,
    )
    monkeypatch.setattr(evidence_store, "MAX_EVIDENCE_MANIFEST_BYTES", 16)
    with pytest.raises(EvidenceHydrationError, match="manifest exceeds"):
        extract_verified_evidence_archive(
            archive,
            tmp_path / "manifest-limit",
            compression="zstd",
        )
    assert not (tmp_path / "manifest-limit").exists()


def _stage_held_hz_scope(pair, scope=None):
    scope = deepcopy(scope if scope is not None else pair.scope)
    raw = json.dumps(scope, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    digest = _sha(raw)
    stage = pair.root / "staging" / digest
    stage.mkdir(mode=0o700)
    for name, payload in ((pair.module.ARCHIVE, pair.archive_bytes), (pair.module.MANIFEST, pair.manifest_bytes)):
        path = stage / name
        path.write_bytes(payload)
        path.chmod(0o400)
    scope_path = pair.root / "scopes" / (digest + ".json")
    scope_path.write_bytes(raw)
    scope_path.chmod(0o400)
    pair.scope, pair.raw, pair.digest, pair.stage, pair.scope_path = scope, raw, digest, stage, scope_path
    return pair


def _held_hz_pair(tmp_path, monkeypatch):
    # Exercise the operator wrapper through the real native archive reader and
    # existing fake GCS transport; no jobs, database fixtures or credentials.
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/backup-held-hz-evidence.py"
    spec = importlib.util.spec_from_file_location("held_hz_forensic_backup", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    root = tmp_path / "operator"
    root.mkdir(mode=0o700)
    for name in ("scopes", "staging", "work", "proofs"):
        (root / name).mkdir(mode=0o700)
    monkeypatch.setattr(module, "OPERATOR_ROOT", root)
    tree = tmp_path / "original"
    _write_source_tree(tree)
    record = create_tar_zst(tree, tmp_path / "original.tar.zst")
    manifest = (tree / module.MANIFEST).read_bytes()
    count, member_set = manifest_bundle_member_set_sha256(manifest)
    instance = "hz-solver2"
    solver, job, unit, token = (f"{n:08d}-1111-4111-8111-111111111111" for n in range(2, 6))
    scope = {
        "schemaVersion": 1,
        "purpose": module.PURPOSE,
        "source": {"instanceId": instance, "solverId": solver, "engineJobId": job, "unitId": unit,
                   "token": token, "evidencePath": "cases/c23_u17/a0/evidence", "alpha": -2.5},
        "archive": {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                    "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size},
        "manifest": {"sha256": _sha(manifest), "byteSize": len(manifest),
                     "closedMemberCount": count, "closedMemberSetSha256": member_set},
        "report": {"simJobId": job, "assignmentSignature": "a" * 64, "sequence": 4, "contentSignature": "b" * 64},
        "stop": {"simJobId": job, "assignmentSignature": "a" * 64, "sequence": 5,
                 "contentSignature": "c" * 64, "stoppedEngineJobId": job},
    }
    client = _FakeStorageClient()
    configure_store = module._configured_store
    monkeypatch.setattr(module, "_configured_store", lambda work: EvidenceObjectStore(
        "test-bucket", work / "cache", client=client, object_prefix=module.FORENSIC_PREFIX,
    ))
    pair = SimpleNamespace(module=module, root=root, scope=scope, client=client,
                           archive_bytes=record.path.read_bytes(), manifest_bytes=manifest,
                           expected=(instance, solver, job), configure_store=configure_store)
    return _stage_held_hz_scope(pair)


def _held_hz_call(pair, *, apply=True):
    return pair.module.backup_pair(pair.digest, *pair.expected, apply=apply)


def _assert_held_hz_sources(pair):
    assert {p.name for p in pair.stage.iterdir()} == {pair.module.ARCHIVE, pair.module.MANIFEST}
    assert (pair.stage / pair.module.ARCHIVE).read_bytes() == pair.archive_bytes
    assert (pair.stage / pair.module.MANIFEST).read_bytes() == pair.manifest_bytes
    assert pair.scope_path.read_bytes() == pair.raw


def test_held_hz_cli_defaults_to_local_verification_without_storage_or_proofs(tmp_path, monkeypatch, capsys):
    pair = _held_hz_pair(tmp_path, monkeypatch)

    def forbidden(work):
        pytest.fail("dry-run must not initialize a GCS client")

    monkeypatch.setattr(pair.module, "_configured_store", forbidden)
    assert pair.module.main([
        "--scope-sha256", pair.digest, "--expected-instance-id", pair.expected[0],
        "--expected-solver-id", pair.expected[1], "--expected-engine-job-id", pair.expected[2],
    ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "verified-local-only"
    assert result["closedMemberCount"] == pair.scope["manifest"]["closedMemberCount"]
    assert not list((pair.root / "proofs").iterdir())
    assert not list((pair.root / "work").iterdir())
    assert not pair.client.objects
    _assert_held_hz_sources(pair)


def test_held_hz_destination_uses_existing_bucket_and_fixed_forensic_prefix_only(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    calls = []

    def store(bucket, cache, **kwargs):
        calls.append((bucket, cache, kwargs))

    monkeypatch.setattr(evidence_store, "EvidenceObjectStore", store)
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "configured-private-bucket")
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_OBJECT_PREFIX", "solver-evidence/v1")
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_GCS_TIMEOUT_SECONDS", "900")
    pair.configure_store(tmp_path / "private-work")
    assert calls == [("configured-private-bucket", tmp_path / "private-work/cache", {
        "object_prefix": pair.module.FORENSIC_PREFIX, "timeout_seconds": 900,
    })]
    for bad in ("", "gs://configured-private-bucket", "https://different.example/bucket", "bucket/prefix"):
        monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", bad)
        with pytest.raises(ValueError, match="bucket name only"):
            pair.configure_store(tmp_path / "private-work")
    assert len(calls) == 1


def test_held_hz_apply_keeps_exact_pair_and_provenance_and_reverifies_replay(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    verifications = []
    original = EvidenceObjectStore.verify_all_manifest_members

    def verify(store, pointer, *, expected_manifest=None, fresh_download=False):
        verifications.append((pointer.generation, expected_manifest, fresh_download))
        return original(store, pointer, expected_manifest=expected_manifest, fresh_download=fresh_download)

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", verify)
    first = _held_hz_call(pair)
    proof_path = Path(first["localProof"])
    before_bytes, before_stat = proof_path.read_bytes(), proof_path.stat()
    proof = json.loads(before_bytes)
    assert first["state"] == "verified-forensic-copy"
    assert proof["scope"] == pair.scope
    assert proof["authorizesRegistration"] is False and proof["authorizesCleanup"] is False
    assert proof["verification"] == {
        "freshGenerationPinnedDownload": True, "exactSidecarBytes": True,
        "closedMemberCount": pair.scope["manifest"]["closedMemberCount"],
        "closedMemberSetSha256": pair.scope["manifest"]["closedMemberSetSha256"],
    }
    archive_key = (proof["archive"]["bucket"], proof["archive"]["objectKey"])
    assert pair.client.objects[archive_key].data == pair.archive_bytes
    cloud_proof = pair.module._json_bytes({key: value for key, value in proof.items() if key != "proofObject"})
    assert proof["proofObject"] == first["proof"]
    for field, payload in (("manifest", pair.manifest_bytes), ("scopeObject", pair.raw), (None, cloud_proof)):
        ref = proof[field] if field else first["proof"]
        obj = pair.client.objects[(ref["bucket"], ref["objectKey"])]
        assert obj.data == payload
        assert obj.generation == int(ref["generation"])
        assert obj.crc32c == ref["crc32c"]
        assert ref["byteSize"] == len(payload) and ref["sha256"] == _sha(payload)
    generations = {key: obj.generation for key, obj in pair.client.objects.items()}
    assert len(generations) == 4 and pair.client.downloads == 4
    replay = _held_hz_call(pair)
    assert replay["proof"] == first["proof"]
    assert proof_path.read_bytes() == before_bytes
    assert proof_path.stat().st_ino == before_stat.st_ino
    assert {key: obj.generation for key, obj in pair.client.objects.items()} == generations
    assert pair.client.downloads == 8 and pair.client.upload_attempts == 8
    assert verifications == [(int(proof["archive"]["generation"]), pair.manifest_bytes, True)] * 2
    assert not list((pair.root / "work").iterdir())
    _assert_held_hz_sources(pair)
    # A forensic pointer cannot be used through the ordinary native prefix.
    canonical = EvidenceObjectStore("test-bucket", tmp_path / "canonical-cache", client=pair.client)
    pointer = RemoteEvidencePointer.from_dict({**proof["archive"], "createdAt": "2026-12-15T00:00:00+00:00"})
    with pytest.raises(EvidenceHydrationError, match="configured content-addressed evidence prefix"):
        canonical.verify_remote_pointer(pointer)


def test_held_hz_identical_bytes_retain_distinct_cases_and_sibling_report_provenance(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    first = _held_hz_call(pair)
    other = deepcopy(pair.scope)
    other["source"].update(unitId="99999999-1111-4111-8111-111111111111", evidencePath="cases/c23_u18/a0/evidence")
    other["report"]["simJobId"] = "88888888-1111-4111-8111-111111111111"
    _stage_held_hz_scope(pair, other)
    second = _held_hz_call(pair)
    assert first["proof"]["objectKey"] != second["proof"]["objectKey"]
    assert len(pair.client.objects) == 7  # one archive, two scope/sidecar/proof associations
    one, two = (json.loads(Path(result["localProof"]).read_bytes()) for result in (first, second))
    assert one["archive"] == two["archive"]
    assert one["scope"]["source"] != two["scope"]["source"]
    assert two["scope"]["report"] == other["report"]
    assert two["scope"]["stop"]["stoppedEngineJobId"] == pair.expected[2]
    assert len(list((pair.root / "proofs").iterdir())) == 2
    _assert_held_hz_sources(pair)


@pytest.mark.parametrize("field,value,message", [
    ("source.instanceId", "99999999-1111-4111-8111-111111111111", "expected registered identity"),
    ("source.instanceId", "https://untrusted.example", "source instance pin"),
    ("source.solverId", "99999999-1111-4111-8111-111111111111", "expected registered identity"),
    ("source.engineJobId", "99999999-1111-4111-8111-111111111111", "expected registered identity"),
    ("source.unitId", "not-a-uuid", "UUID pin"),
    ("source.token", "not-a-uuid", "UUID pin"),
    ("source.evidencePath", "cases/c23_u17/../a0/evidence", "unsafe original evidence path"),
    ("source.evidencePath", "/cases/c23_u17/a0/evidence", "unsafe original evidence path"),
    ("source.evidencePath", "cases/c23_u17/a0/evidence\n", "unsafe original evidence path"),
    ("source.alpha", True, "alpha pin"),
    ("archive.byteSize", True, "integer pin"),
    ("archive.tarByteSize", -1, "integer pin"),
    ("manifest.sha256", "A" * 64, "SHA-256 pin"),
    ("manifest.closedMemberCount", 1, "closed manifest membership differs"),
    ("manifest.closedMemberSetSha256", "0" * 64, "closed manifest membership differs"),
    ("report.assignmentSignature", "bad", "SHA-256 pin"),
    ("report.contentSignature", "bad", "SHA-256 pin"),
    ("report.sequence", 0, "integer pin"),
    ("stop.stoppedEngineJobId", "99999999-1111-4111-8111-111111111111", "another engine job"),
    ("stop.sequence", 3, "inconsistent stopped report"),
    ("stop.assignmentSignature", "d" * 64, "inconsistent stopped report"),
])
def test_held_hz_rejects_changed_or_invalid_exact_scope_before_upload(tmp_path, monkeypatch, field, value, message):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    scope = deepcopy(pair.scope)
    owner, key = field.split(".")
    scope[owner][key] = value
    _stage_held_hz_scope(pair, scope)
    with pytest.raises(ValueError, match=message):
        _held_hz_call(pair)
    assert not pair.client.objects and pair.client.upload_attempts == 0
    assert not list((pair.root / "proofs").iterdir())
    _assert_held_hz_sources(pair)


@pytest.mark.parametrize("failure", ["digest", "duplicate", "extra-field", "schema", "nan", "scope-limit"])
def test_held_hz_scope_json_is_digest_pinned_strict_and_bounded(tmp_path, monkeypatch, failure):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    raw = pair.raw
    if failure == "digest":
        raw += b" "
    elif failure == "duplicate":
        raw = b'{"schemaVersion":1,' + raw[1:]
    elif failure == "extra-field":
        raw = b'{"bucket":"different-bucket",' + raw[1:]
    elif failure == "schema":
        raw = raw.replace(b'"schemaVersion":1', b'"schemaVersion":true')
    elif failure == "nan":
        raw = raw.replace(b'"alpha":-2.5', b'"alpha":NaN')
    else:
        raw = b" " * (pair.module.MAX_SCOPE_BYTES + 1)
    digest = pair.digest if failure == "digest" else _sha(raw)
    with pytest.raises(ValueError):
        pair.module.validate_scope(raw, digest, *pair.expected)
    assert pair.client.upload_attempts == 0


@pytest.mark.parametrize("name", ["engine_evidence.tar.zst", "evidence_manifest.json"])
def test_held_hz_rejects_staged_digest_drift_without_rewriting_source(tmp_path, monkeypatch, name):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    path = pair.stage / name
    before = path.read_bytes()
    changed = bytes([before[0] ^ 1]) + before[1:]
    path.chmod(0o600)
    path.write_bytes(changed)
    path.chmod(0o400)
    with pytest.raises(ValueError, match="digest mismatch"):
        _held_hz_call(pair)
    assert path.read_bytes() == changed
    assert pair.client.upload_attempts == 0 and not pair.client.objects
    assert not list((pair.root / "proofs").iterdir())


@pytest.mark.parametrize("failure", ["extra-file", "extra-directory", "symlink", "hardlink", "fifo", "writable", "scope-symlink", "parent-symlink"])
def test_held_hz_refuses_unsafe_or_nonexclusive_staging_without_any_cloud_copy(tmp_path, monkeypatch, failure):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    archive = pair.stage / pair.module.ARCHIVE
    outside = tmp_path / "outside-original"
    outside.write_bytes(pair.archive_bytes)
    outside.chmod(0o400)
    if failure == "extra-file":
        (pair.stage / "engine_evidence.remote.json").write_text("{}")
    elif failure == "extra-directory":
        (pair.stage / "another-case").mkdir()
    elif failure == "symlink":
        archive.unlink()
        archive.symlink_to(outside)
    elif failure == "hardlink":
        archive.unlink()
        os.link(outside, archive)
    elif failure == "fifo":
        archive.unlink()
        os.mkfifo(archive, 0o400)
    elif failure == "writable":
        archive.chmod(0o600)
    elif failure == "scope-symlink":
        copy = tmp_path / "scope-copy.json"
        copy.write_bytes(pair.raw)
        copy.chmod(0o400)
        pair.scope_path.unlink()
        pair.scope_path.symlink_to(copy)
    else:
        moved = tmp_path / "moved-operator"
        pair.root.rename(moved)
        pair.root.symlink_to(moved, target_is_directory=True)
    with pytest.raises((ValueError, OSError)):
        _held_hz_call(pair)
    assert outside.read_bytes() == pair.archive_bytes
    assert pair.client.upload_attempts == 0 and not pair.client.objects
    assert not list((pair.root / "proofs").iterdir())


@pytest.mark.parametrize("kind", ["stored", "tar", "manifest"])
def test_held_hz_honors_native_limits_before_archive_verification(tmp_path, monkeypatch, kind):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    limit = {"stored": "_MAX_REMOTE_EVIDENCE_STORED_BYTES", "tar": "_MAX_LOCAL_EVIDENCE_TAR_BYTES",
             "manifest": "MAX_EVIDENCE_MANIFEST_BYTES"}[kind]
    monkeypatch.setattr(evidence_store, limit, 1)

    def forbidden(*args, **kwargs):
        pytest.fail("native limits must be checked before decompressing")

    monkeypatch.setattr(evidence_store, "_verify_archive_manifest_members", forbidden)
    with pytest.raises((ValueError, evidence_store.EvidenceIntegrityError), match="limit"):
        _held_hz_call(pair)
    assert not pair.client.objects
    _assert_held_hz_sources(pair)


@pytest.mark.parametrize("failure", ["wrong-log", "missing-log", "unlisted", "symlink", "traversal", "duplicate", "sidecar", "tar-digest", "trailing-frame"])
def test_held_hz_authenticates_all_members_exact_sidecar_and_tar_before_copy(tmp_path, monkeypatch, failure):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    tree = tmp_path / "original"
    files = {str(p.relative_to(tree)): p.read_bytes() for p in tree.rglob("*") if p.is_file()}
    members = [(tarfile.TarInfo(name), payload) for name, payload in sorted(files.items())]
    log = "openfoam/logs/log.simpleFoam"
    if failure == "wrong-log":
        members = [(info, b"corrupt log" if info.name == log else payload) for info, payload in members]
    elif failure == "missing-log":
        members = [(info, payload) for info, payload in members if info.name != log]
    elif failure == "unlisted":
        members.append((tarfile.TarInfo("outside-manifest.txt"), b"unexpected"))
    elif failure == "symlink":
        link = tarfile.TarInfo("other/link")
        link.type, link.linkname = tarfile.SYMTYPE, "/outside"
        members.append((link, None))
    elif failure == "traversal":
        members.append((tarfile.TarInfo("../escape"), b"escape"))
    elif failure == "duplicate":
        members.append((tarfile.TarInfo(log), files[log]))
    elif failure == "sidecar":
        members = [(info, payload + b"\n" if info.name == pair.module.MANIFEST else payload) for info, payload in members]
    tar_bytes = _tar_with_members(members)
    record = _record_from_tar_bytes(tmp_path / "candidate.tar.zst", tar_bytes)
    pair.archive_bytes = record.path.read_bytes()
    scope = deepcopy(pair.scope)
    scope["archive"] = {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                        "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size}
    if failure == "tar-digest":
        scope["archive"]["tarSha256"] = "0" * 64
    elif failure == "trailing-frame":
        pair.archive_bytes += zstandard.ZstdCompressor().compress(b"unapproved trailing bytes")
        scope["archive"].update(sha256=_sha(pair.archive_bytes), byteSize=len(pair.archive_bytes))
    _stage_held_hz_scope(pair, scope)
    with pytest.raises(EvidenceHydrationError):
        _held_hz_call(pair)
    assert pair.client.upload_attempts == 0 and not pair.client.objects
    assert not list((pair.root / "proofs").iterdir())
    _assert_held_hz_sources(pair)


@pytest.mark.parametrize("failure", ["archive-bytes", "archive-crc", "archive-generation", "manifest-bytes", "scope-metadata", "proof-bytes", "proof-generation"])
def test_held_hz_replay_rejects_changed_remote_custody_and_preserves_old_proof(tmp_path, monkeypatch, failure):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    result = _held_hz_call(pair)
    proof_path = Path(result["localProof"])
    original = proof_path.read_bytes()
    proof = json.loads(original)
    field, change = failure.split("-")
    ref = {"archive": proof["archive"], "manifest": proof["manifest"],
           "scope": proof["scopeObject"], "proof": result["proof"]}[field]
    obj = pair.client.objects[(ref["bucket"], ref["objectKey"])]
    if change == "bytes":
        obj.data = bytes([obj.data[0] ^ 1]) + obj.data[1:]
    elif change == "crc":
        obj.crc32c = "AAAAAA=="
    elif change == "generation":
        obj.generation += 100
    else:
        obj.metadata["scope-sha256"] = "0" * 64
    with pytest.raises((ValueError, EvidenceStoreError)):
        _held_hz_call(pair)
    assert proof_path.read_bytes() == original
    assert not list((pair.root / "work").iterdir())
    _assert_held_hz_sources(pair)


def test_held_hz_generation_race_during_download_cannot_publish_proof(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    download = _FakeBlob.download_to_filename

    def race(blob, filename, **kwargs):
        pair.client.objects[blob._identity].generation += 100
        return download(blob, filename, **kwargs)

    monkeypatch.setattr(_FakeBlob, "download_to_filename", race)
    with pytest.raises(EvidenceHydrationError, match="materialize"):
        _held_hz_call(pair)
    assert not list((pair.root / "proofs").iterdir())
    assert all("/associations/" not in key for _, key in pair.client.objects)
    _assert_held_hz_sources(pair)


def test_held_hz_staging_change_during_fresh_verification_prevents_success_proof(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    original = EvidenceObjectStore.verify_all_manifest_members

    def change(store, pointer, **kwargs):
        count = original(store, pointer, **kwargs)
        (pair.stage / "new-unapproved-file").write_bytes(b"retained")
        return count

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", change)
    with pytest.raises(ValueError, match="staging entries changed"):
        _held_hz_call(pair)
    assert not list((pair.root / "proofs").iterdir())
    assert all("/associations/" not in key for _, key in pair.client.objects)
    assert (pair.stage / pair.module.ARCHIVE).read_bytes() == pair.archive_bytes
    assert (pair.stage / "new-unapproved-file").read_bytes() == b"retained"


def test_held_hz_interrupted_proof_upload_recovers_only_after_fresh_reverification(tmp_path, monkeypatch):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    original = pair.module._put_json

    def interrupt(store, digest, name, payload, work):
        if name == "proof.json":
            raise EvidenceUploadError("simulated interruption")
        return original(store, digest, name, payload, work)

    monkeypatch.setattr(pair.module, "_put_json", interrupt)
    with pytest.raises(EvidenceUploadError, match="interruption"):
        _held_hz_call(pair)
    assert len(pair.client.objects) == 3 and pair.client.downloads == 3
    assert not list((pair.root / "proofs").iterdir())
    monkeypatch.setattr(pair.module, "_put_json", original)
    result = _held_hz_call(pair)
    assert result["state"] == "verified-forensic-copy"
    assert pair.client.downloads == 7
    _assert_held_hz_sources(pair)


def test_held_hz_local_proof_is_never_overwritten_and_cli_hides_provider_details(tmp_path, monkeypatch, capsys):
    pair = _held_hz_pair(tmp_path, monkeypatch)
    proof = pair.root / "proofs" / (pair.digest + ".json")
    proof.write_bytes(b"retain unrelated proof")
    proof.chmod(0o400)
    with pytest.raises(ValueError, match="pinned size"):
        _held_hz_call(pair)
    assert proof.read_bytes() == b"retain unrelated proof"

    def fail(work):
        raise RuntimeError("provider-private-details-must-not-be-printed")

    monkeypatch.setattr(pair.module, "_configured_store", fail)
    assert pair.module.main([
        "--scope-sha256", pair.digest, "--expected-instance-id", pair.expected[0],
        "--expected-solver-id", pair.expected[1], "--expected-engine-job-id", pair.expected[2], "--apply",
    ]) == 1
    captured = capsys.readouterr()
    assert not captured.out and "source remains held" in captured.err
    assert "provider-private-details" not in captured.err
    _assert_held_hz_sources(pair)
