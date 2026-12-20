from __future__ import annotations

import base64
import ast
from copy import deepcopy
from contextlib import contextmanager, ExitStack
import errno
import fcntl
import gzip
import hashlib
import hmac
import importlib.util
import io
import json
import os
import re
import shutil
import shlex
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import threading
import time
import venv
from dataclasses import dataclass, replace
from datetime import datetime, timezone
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
    verify_local_archive_manifest_members,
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
    etag: str = '"immutable-test-object"'
    content_encoding: str | None = None


class _FakeBlob:
    def __init__(self, client: "_FakeStorageClient", bucket: str, name: str, *, generation: int | None = None):
        self.client = client
        self.bucket_name = bucket
        self.name = name
        self.metadata: dict[str, str] | None = None
        self.content_type: str | None = None
        self.crc32c: str | None = None
        self.generation: int | None = generation
        self._pinned_generation = generation
        self.size: int | None = None
        self.etag: str | None = None
        self.content_encoding: str | None = None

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

    def reload(self, *, timeout: float, if_generation_match: int | None = None,
               if_etag_match: str | None = None) -> None:
        assert timeout > 0
        stored = self.client.objects[self._identity]
        self._check_pins(stored, if_generation_match, if_etag_match)
        self._load(stored)

    def _check_pins(self, stored, generation, etag=None):
        if ((self._pinned_generation is not None and stored.generation != self._pinned_generation)
                or (generation is not None and stored.generation != generation)
                or (etag is not None and stored.etag != etag)):
            raise FakePreconditionFailed("generation or ETag changed")

    def download_to_file(self, file, *, if_generation_match: int, if_etag_match: str,
                         checksum: str, raw_download: bool, retry, timeout: float) -> None:
        assert checksum == "crc32c" and raw_download is True and retry is None and timeout > 0
        stored = self.client.objects[self._identity]
        self._check_pins(stored, if_generation_match, if_etag_match)
        self.client.downloads += 1
        file.write(stored.data)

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
        self._check_pins(stored, if_generation_match)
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
        self.etag = stored.etag
        self.content_encoding = stored.content_encoding


class _FakeBucket:
    def __init__(self, client: "_FakeStorageClient", name: str):
        self.client = client
        self.name = name

    def blob(self, name: str, *, generation: int | None = None) -> _FakeBlob:
        return _FakeBlob(self.client, self.name, name, generation=generation)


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


def test_threaded_tar_zst_preserves_manifest_and_tar_bytes(tmp_path: Path) -> None:
    """The bounded writer changes only the zstd framing, never tar content."""
    source = tmp_path / "source"
    source.mkdir()
    _write_source_tree(source)
    expected_manifest = (source / "evidence_manifest.json").read_bytes()

    serial = create_tar_zst(source, tmp_path / "serial.tar.zst", level=10)
    threaded = create_tar_zst(
        source,
        tmp_path / "threaded.tar.zst",
        level=10,
        zstd_threads=3,
    )
    threaded_again = create_tar_zst(
        source,
        tmp_path / "threaded-again.tar.zst",
        level=10,
        zstd_threads=3,
    )

    assert threaded.zstd_level == 10
    assert threaded.tar_sha256 == serial.tar_sha256
    assert threaded.tar_size == serial.tar_size
    assert threaded.stored_sha256 == threaded_again.stored_sha256
    assert threaded.stored_size == threaded_again.stored_size
    verified, member_count = verify_local_archive_manifest_members(
        threaded.path,
        expected_manifest=expected_manifest,
        level=10,
    )
    assert verified.tar_sha256 == threaded.tar_sha256
    assert member_count == len(json.loads(expected_manifest)["files"])

    with threaded.path.open("rb") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(
            compressed, read_across_frames=True
        ) as raw_tar:
            with tarfile.open(fileobj=raw_tar, mode="r|") as archive:
                manifest_payload = None
                for member in archive:
                    if member.name == "evidence_manifest.json":
                        manifest_file = archive.extractfile(member)
                        assert manifest_file is not None
                        manifest_payload = manifest_file.read()
                        break
                assert manifest_payload == expected_manifest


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


def _raw_forensic(tmp_path, monkeypatch, *, partial=False, large=False, real_links=False):
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/raw_interrupted_forensic.py"
    spec = importlib.util.spec_from_file_location("raw_forensic_operator", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    job = "10000000-2222-4222-8222-222222222222"
    source = tmp_path / job
    source.mkdir(mode=0o700)
    ordinal = 3 if partial else 0
    transient = f"cases/c12_u34/transient_a{ordinal}"
    mesh = "meshes/c12/recipe-" + "6" * 64 + "/constant/polyMesh" if real_links else "meshes/shared/polyMesh"
    link = "/data/airfoilfoam/jobs/" + job + "/" + mesh if real_links else "../../../../meshes/shared/polyMesh"
    files = {
        transient + "/postProcessing/forceCoeffs/0/coefficient.dat": b"# Time Cd Cl\n0.25 0.02 0.1\n",
        transient + "/log.solver": b"original interrupted solver log\n",
        transient + "/0.25/U": b"original field bytes\n",
        mesh + "/faces": b"original mesh faces\n",
    }
    for name, raw in files.items():
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
    if large:
        # Deliberately exceeds the attempt-original lane's 32-MiB limit.
        target = source / (transient + "/0.25/p")
        with target.open("wb") as output:
            for _ in range(33):
                output.write(b"field\n" * 174763)
        files[target.relative_to(source).as_posix()] = None
    (source / transient / "empty").mkdir()
    (source / transient / "constant").mkdir()
    (source / transient / "constant/polyMesh").symlink_to(link)
    if partial:
        # Published siblings are excluded, byte-for-byte, from this scope.
        for n in range(3):
            prior = source / f"cases/c12_u34/a{n}/evidence"
            prior.mkdir(parents=True)
            (prior / "engine_evidence.tar.zst").write_bytes(b"existing attempt must remain outside copy")
    else:
        (source / "cases/c12_u34/constant").mkdir()
        (source / "cases/c12_u34/constant/polyMesh").symlink_to(link if real_links else "../../../meshes/shared/polyMesh")
    units = [{"unitId": f"{n:08d}-3333-4333-8333-333333333333", "token": f"{n:08d}-4444-4444-8444-444444444444", "alpha": n - 2}
             for n in range(1, 5)]
    binding = {"sourceInstanceId": "80000000-2222-4222-8222-222222222222" if real_links else "synthetic-worker", "registeredSolverId": "20000000-2222-4222-8222-222222222222",
               "engineJobId": job, "engineSourceSha256": "d" * 64, "assignmentSignature": "a" * 64,
               "epochId": "30000000-2222-4222-8222-222222222222", "generationId": "40000000-2222-4222-8222-222222222222",
               "promiseId": "50000000-2222-4222-8222-222222222222", "units": units, "completedCases": ordinal,
               "stop": {"simJobId": job, "assignmentSignature": "a" * 64, "sequence": 9,
                        "contentSignature": "b" * 64, "stoppedEngineJobId": job}}
    selection = {"kind": "next-unreported-angle", "roots": [transient, mesh if real_links else "meshes/shared"], "unitId": units[ordinal]["unitId"]} if partial else {
        "kind": "whole-unreported-job", "roots": ["cases", "meshes"], "unitId": None}
    scope = {"schemaVersion": 1, "purpose": module.PURPOSE, "binding": binding, "selection": selection}
    raw = module.canonical(scope)
    pins = {"scopeSha256": module.sha(raw), "bindingSha256": module.sha(module.canonical(binding))}
    authority_calls = []
    @contextmanager
    def authority(selected):
        assert selected == scope  # Independent trusted-driver fixture, not a JSON trust flag.
        authority_calls.append("lock")
        yield lambda: True
        authority_calls.append("unlock")
    client = _FakeStorageClient()
    store = EvidenceObjectStore("test-bucket", tmp_path / "unused-cache", client=client, object_prefix=module.base.FORENSIC_PREFIX)
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "test-bucket")
    @contextmanager
    def cloud(selected):
        assert selected == scope
        yield store  # Existing SDK; no new credential loader or live contact.
    return SimpleNamespace(module=module, source=source, scope=scope, raw=raw, pins=pins, authority=authority,
                           cloud=cloud, client=client, files=files, authority_calls=authority_calls)


def _raw_encode(p, tmp_path):
    inventory = p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)
    digest = p.module.sha(inventory)
    archive = tmp_path / "snapshot.raw-forensic.tar.gz"
    proof = p.module.encode(p.source, p.raw, inventory, archive, pins=p.pins, inventory_sha256=digest, authority=p.authority)
    p.inventory, p.inventory_sha256, p.archive, p.proof = inventory, digest, archive, proof
    return p


def _raw_copy(p):
    return p.module.copy_to_google(p.archive, p.raw, p.inventory, pins=p.pins, inventory_sha256=p.inventory_sha256,
        envelope_sha256=p.proof["envelopeSha256"], envelope_bytes=p.proof["envelopeBytes"], stream_sha256=p.proof["streamSha256"], stream_bytes=p.proof["streamBytes"], authority=p.authority, cloud=p.cloud)


def _raw_plain_stream(p):
    with p.archive.open("rb") as source, tempfile.TemporaryFile(dir=p.archive.parent) as output:
        p.module._inflate_verified(source.fileno(), output,
            stream_sha256=p.proof["streamSha256"], stream_bytes=p.proof["streamBytes"])
        output.seek(0)
        return output.read(p.proof["streamBytes"] + 1)


def _raw_gzip_bytes(body):
    output = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=output, compresslevel=9, mtime=0) as compressed:
        compressed.write(body)
    return output.getvalue()


def _raw_fake_cloud_envelope(p, path, proof):
    """Independent fake-provider bytes, not a successful custody receipt.

    The adversarial object has consistent outer hashes/metadata/generations;
    only the real restore path can establish that its contents are safe.
    """
    metadata = p.module.cloud_metadata(p.pins, p.inventory_sha256, proof)
    with p.cloud(p.scope) as store:
        remote = p.module._remote(store, path,
            f'{p.module.PREFIX}/{p.pins["scopeSha256"]}/{proof["envelopeSha256"]}.tar.gz', metadata)
        verification = {**proof, "restoredFiles": len(p.files),
                        "verifiedLinks": sum(row["kind"] == "symlink" for row in json.loads(p.inventory)["entries"])}
        receipt = {"schemaVersion": 2, "purpose": p.module.PURPOSE, "pins": p.pins,
                   "inventorySha256": p.inventory_sha256, "object": remote, "verification": verification,
                   "authorizesRegistration": False, "authorizesCleanup": False}
        body = p.module.canonical(receipt)
        receipt_file = path.with_suffix(".json")
        receipt_file.write_bytes(body)
        receipt_file.chmod(0o400)
        ref = p.module._remote(store, receipt_file,
            f'{p.module.PREFIX}/{p.pins["scopeSha256"]}/{p.module.sha(body)}.json', metadata)
        return p.module.canonical({**receipt, "proofObject": ref})


def _raw_watchdog_files(p, terminal):
    case = "cases/c12_u34"
    path = "/data/airfoilfoam/jobs/" + p.source.name + "/" + case
    evidence = case + "/a0/evidence/"
    members = {"time_directories/0.25/U": b"original field bytes\n",
               "openfoam/postProcessing/forceCoeffs/0/coefficient.dat": b"# Time Cd Cl\n0.25 0.02 0.1\n",
               "frames/T/f0000.png": b"separately preserved frame"}
    manifest = {"schemaVersion": 2, "casePath": path, "postPath": path + "/transient_a0",
                "engine": terminal["status"]["engine"], "methodKey": "openfoam.urans", "unsteady": True,
                "chordM": 12, "speedMps": 34, "aoaDeg": p.scope["binding"]["units"][0]["alpha"],
                "bundleExcludes": ["frames"], "files": [
                    {"path": name, "role": role, "byteSize": len(body), "sha256": _sha(body)}
                    for (name, body), role in zip(members.items(), ("time_directory", "coefficient", "frame_image"))]}
    # Truncate an actual Zstandard frame. Restore must preserve the damaged
    # bytes verbatim, including the temporary filename.
    members[".engine_evidence.tar.zst.0123456789ab4def8123456789abcdef.tmp"] = zstandard.ZstdCompressor().compress(
        b"interrupted original compression" * 10000)[:-5]
    members["evidence_manifest.json"] = json.dumps(manifest).encode()
    for name, body in members.items():
        target = p.source / evidence / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
        p.files[evidence + name] = body


def _raw_driver_fixture(tmp_path, monkeypatch, *, partial=False, database=False, acknowledgement=False, persistent=False,
                        engine_hashes_override=None, watchdog=False):
    p = _raw_forensic(tmp_path, monkeypatch, partial=partial, real_links=database)
    failure = None
    if watchdog:
        assert not partial
        p.scope["binding"]["units"] = p.scope["binding"]["units"][:1]
        failure = {"state": "failed", "phase": "failed", "message": "stalled in postprocessing — no progress for 20m",
                   "active_pids": [], "started_at": "2026-01-01T00:01:00Z", "phase_started_at": "2026-01-01T09:40:00Z",
                   "last_progress_at": "2026-01-01T10:00:04Z", "updated_at": "2026-01-01T10:00:04Z"}
    spec = importlib.util.spec_from_file_location("raw_driver", Path(__file__).parents[1] / "scripts/deploy/raw_interrupted_operator.py")
    driver = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, driver)
    spec.loader.exec_module(driver)
    monkeypatch.setattr(driver, "raw", p.module)
    engine_hashes = engine_hashes_override or {"synthetic-native-source": "0" * 64}
    p.scope["binding"]["engineSourceSha256"] = p.module.sha(p.module.canonical(engine_hashes))
    coordinates = (Path(__file__).parent / "fixtures/naca0012/n0012points_superbig_clust_fix.dat").read_text()
    request = {"execution_id": p.scope["binding"]["engineJobId"], "airfoil": {"name": "existing-naca0012-test-fixture", "coordinates": coordinates},
               "chord_lengths": [12], "speeds": [34], "aoa": {"angles": [u["alpha"] for u in p.scope["binding"]["units"]]}}
    stop = {"job_id": p.scope["binding"]["engineJobId"], "ownership_basis": "recorded_execution_namespace",
            "execution_stopped": True, "producer_stopped": True, "namespace_verified": True,
            "remaining": [], "error": None, "fence": "cancel_marker"}
    terminal = {"synthetic": "only local native-guard fixture"}
    owners = None
    hub = "60000000-2222-4222-8222-222222222222"
    if database:
        # This is the closest existing governed integration graph's ephemeral
        # PostgreSQL, never a developer/production database or a second run.
        assert os.environ.get("DEVCOORDINATOR_RUN_ID") and os.environ.get("DATABASE_URL")
        result = subprocess.run([shutil.which("node"), "--import", "tsx", "tests/fixtures/raw-interrupted-owner.mjs"],
                cwd=Path(__file__).parents[1], input=json.dumps({"scope": p.scope, "scopeSha256": "0" * 64,
                    "acknowledgement": acknowledgement, "persistent": persistent, "watchdog": failure}),
            text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stderr
        verified = json.loads(result.stdout)
        p.scope.clear()
        p.scope.update(verified["scope"])
        request, terminal, hub, owners = (verified[k] for k in ("engineRequest", "terminal", "hub", "owners"))
        stop = terminal["stopProof"]
    elif watchdog:
        stop.update(version=1, fence="terminal_result", observed_at="2026-01-01T10:01:00Z")
        runtime_id = {"build_id": "test", "application_source_sha256": "9" * 64}
        job = p.scope["binding"]["engineJobId"]
        terminal = {"status": {**failure, "job_id": job, "total_cases": 1, "completed_cases": 0, "engine": runtime_id},
                    "result": {"job_id": job, "state": "failed", "message": failure["message"], "polars": [], "engine": runtime_id},
                    "stopProof": stop}
    p.raw = p.module.canonical(p.scope)
    p.pins = {"scopeSha256": p.module.sha(p.raw), "bindingSha256": p.module.sha(p.module.canonical(p.scope["binding"]))}
    b = p.scope["binding"]
    if owners is None:
        common = {"scopeSha256": p.pins["scopeSha256"], "workerInstanceId": b["sourceInstanceId"],
                  "authorizationSha256": "5" * 64,
                  "assignmentOwner": {"executionId": b["engineJobId"], "solverId": b["registeredSolverId"], "promiseId": b["promiseId"],
                                      "generationId": b["generationId"], "epochId": b["epochId"]},
                  "hubInstanceId": hub, "envelopeSha256": "1" * 64, "reportsSha256": "2" * 64,
                  "points": [], "engineRequest": request, "stopProof": stop}
        owners = [{**common, "role": role, "ownerSha256": ("3" if role == "hz" else "4") * 64} for role in ("hz", "hub")]
        owners[0].update(localCampaignId=None, campaignOwner=None)
        owners[1].update(localCampaignId="70000000-2222-4222-8222-222222222222", campaignOwner={
            "campaignId": "70000000-2222-4222-8222-222222222222", "generationId": b["generationId"], "epochId": b["epochId"]})
    for owner in owners:
        owner["scopeSha256"] = p.pins["scopeSha256"]
    from airfoilfoam.models import PolarRequest
    from airfoilfoam.storage import JobStore
    from airfoilfoam.execution_stop import _namespace_identity
    data = tmp_path / "native-data"
    (data / "jobs").mkdir(parents=True)
    source = data / "jobs" / p.source.name
    p.source.rename(source)
    p.source = source
    settings = Settings(_env_file=None, data_dir=data)
    store = JobStore(settings)
    process_ids = []
    monkeypatch.setattr(store, "job_processes", lambda job_id, strict: list(process_ids))
    namespace = _namespace_identity()
    request_model = PolarRequest.model_validate(request)
    records = {"request.json": request_model.model_dump(mode="json"), ".execution-owner.json": namespace,
               "status.json": {"job_id": b["engineJobId"], "state": "cancelled", "completed_cases": b["completedCases"], "active_pids": []},
               "runtime.json": {"job_id": b["engineJobId"], "phase": "cancelled", "process_count": 0, "processes": []}}
    if watchdog:
        records.update({"status.json": terminal["status"], "result.json": terminal["result"]})
        records["runtime.json"].update(phase="postprocessing", worker_pid=2**31 - 1,
            heartbeat_at="2026-01-01T10:00:03+00:00", last_progress_at="2026-01-01T09:40:00+00:00")
        _raw_watchdog_files(p, terminal)
    else:
        (source / "cancelled").write_text("synthetic closed source")
    for name, value in records.items():
        (source / name).write_text(json.dumps(value))
    for name in (".execute.lock", ".publication.lock"):
        (source / name).touch()
    submission = data / "submissions" / b["engineJobId"]
    submission.mkdir(parents=True)
    (submission / ".submission.lock").touch()
    for state, extra in (("dispatching", {"request_sha256": hashlib.sha256(request_model.model_dump_json().encode()).hexdigest()}), ("accepted", {}),
                         ("cancelled", {"requested_engine": request_model.model_dump(mode="json")["expected_engine"]})):
        if watchdog and state == "cancelled":
            continue
        (submission / f".submission-{state}.json").write_text(json.dumps({"version": 1, "state": state, "job_id": b["engineJobId"], **extra}))
    runtime = lambda: (settings, store, PolarRequest, lambda: dict(namespace))
    servers = {"schemaVersion": 1, "hz": {"alias": "hz-solver2", "project": "hz-solver2", "instanceId": b["sourceInstanceId"],
               "databaseName": "synthetic", "deploymentRevision": "1" * 40, "engineRevision": "2" * 40},
               "hub": {"alias": "airfoils.pro", "project": "app", "instanceId": hub, "databaseName": "synthetic",
                       "deploymentRevision": "3" * 40, "engineRevision": "4" * 40, "bucket": "test-bucket",
                       "account": "fixture@synthetic-project.iam.gserviceaccount.com"}}
    package = {"synthetic": "reviewed transport fixture"}
    events, locked = [], set()

    class Owner:
        def __init__(self, value):
            self.value, self.changed = value, False
        def ask(self, message):
            if message["op"] == "inspect":
                return deepcopy(self.value)
            if message["op"] == "lock":
                events.append("row-lock:" + self.value["role"])
                assert not self.changed, "owner identity changed before handoff"
                assert message["expected"] == self.value
                locked.add(self.value["role"])
                return deepcopy(self.value)
            assert message["op"] == "release"
            locked.remove(self.value["role"])
            events.append("row-release:" + self.value["role"])
            return {"released": True}

    class Source:
        historical_native = None
        def __init__(self):
            self.guard = None
            self.held = False
        def ask(self, message):
            assert not locked  # No file/process scan under target-row locks.
            op = message["op"]
            events.append("source:" + op)
            if op == "open":
                assert message["scope"] == base64.b64encode(p.raw).decode() and message["pins"] == p.pins
                assert message["engineRequest"] == request and message["stopProof"] == stop
                if self.historical_native is not None:
                    self.guard = self.historical_native.source_guard(p.module, p.raw, p.pins, request, stop, runtime=runtime)
                    self.root, native_identity, self.recheck = self.guard.__enter__()
                    self.inspect_inventory = lambda authority: p.module.inspect_source(self.root, p.raw, pins=p.pins, authority=authority)
                else:
                    self.guard = driver.native.source_guard(p.module, p.raw, p.pins, request, stop, runtime=runtime,
                                                           signed_pin=message.get("watchdogSha256"))
                    self.root, native_identity, self.recheck, self.inspect_inventory = self.guard.__enter__()
                self.held = True
                self.identity = {"native": native_identity, "runtime": {"sourceSha256": b["engineSourceSha256"]}}
                return deepcopy(self.identity)
            self.recheck()
            if op == "inventory":
                self.inventory = self.inspect_inventory(self.authority)
                return {"inventory": base64.b64encode(self.inventory).decode(), "inventorySha256": p.module.sha(self.inventory)}
            if op == "finish":
                assert p.module.inspect_source(self.root, p.raw, pins=p.pins, authority=self.authority) == self.inventory
                self.guard.__exit__(None, None, None)
                self.held = False
                return {"released": True, "source": deepcopy(self.identity)}
            assert op == "check"
            return deepcopy(self.identity)
        @contextmanager
        def authority(self, scope):
            assert self.held and scope == p.scope
            self.recheck()
            yield self.recheck
            self.recheck()
        def capture(self, inventory, pin, output, *, stream_bytes):
            assert not locked and self.held
            events.append("source:stream")
            assert stream_bytes == p.module.stream_size(p.raw, base64.b64decode(inventory))
            return p.module.stream_capture(self.root, p.raw, base64.b64decode(inventory), output,
                                           pins=p.pins, inventory_sha256=pin, authority=self.authority)
        def close(self):
            if self.held:
                self.guard.__exit__(None, None, None)
                self.held = False
    Source.engine_hashes = engine_hashes
    source_peer = Source()
    owner_peers = [Owner(owner) for owner in owners]
    @contextmanager
    def endpoints(role, selected_package, selected_servers, deadline):
        assert selected_package == package and selected_servers == servers
        peer = source_peer if role == "source" else owner_peers[0 if role == "owner-hz" else 1]
        try:
            yield peer
        finally:
            if role == "source":
                peer.close()
    monkeypatch.setattr(driver, "endpoint", endpoints)
    operation = tmp_path / "operation"
    operation.mkdir(mode=0o700)
    return SimpleNamespace(**vars(p), driver=driver, servers=servers, package=package, terminal=p.module.canonical(terminal),
        events=events, locked=locked, source_peer=source_peer, owner_peers=owner_peers, runtime=runtime,
        namespace=namespace, process_ids=process_ids, request=request, stop=stop, submission=submission, operation=operation,
        fixture_schemas=verified.get("fixtureSchemas") if database else None)


def _raw_boot_package(driver, *, old=False, fault=None):
    root = Path(__file__).parents[1]
    def source(path):
        if not old:
            return (root / path).read_bytes()
        return subprocess.run(["git", "show", "14f7c8f9:" + path], cwd=root, check=True,
                              capture_output=True, timeout=10).stdout
    files = driver.FILES
    if old:
        prior = ast.parse(source(driver.FILES["driver"]))
        files = ast.literal_eval(next(node.value for node in prior.body if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "FILES" for target in node.targets)))
    sources = {key: source(path) for key, path in files.items()}
    tree = ast.parse(sources["driver"])
    boot = ast.literal_eval(next(node.value for node in tree.body if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "BOOT" for target in node.targets)))
    # These are test-only, hash-bound transport peers. Real module imports and
    # BOOT bytes are untouched; Docker, SSH, DB, GCS and source jobs are unused.
    shim = b'''
@contextmanager
def owner_channel(boot, side):
    def ask(value):
        return {"closed": True} if value["op"] == "close" else {"fixtureOwner": "verified"}
    yield ask
def source_engine(boot):
    native.native_runtime()
    engine_runtime(boot["package"], "hz")
    deadline = host.Deadline(boot["deadlineAt"])
    if "ready" in globals(): frame_send(sys.stdout.buffer, ready("engine-source", "runtime"), deadline)
    require(frame_read(sys.stdin.buffer, deadline) == {"op": "inspect"})
    frame_send(sys.stdout.buffer, {"fixtureRuntime": "imports-ready"}, deadline)
'''
    if fault == "runtime":
        shim += b'\ndef owner_host(role, boot):\n    raise RuntimeError("synthetic-private-exception-token")\n'
    elif fault == "owner-code":
        shim += b'\ndef owner_host(role, boot):\n    raise OperatorFailure("owner-runtime", "owner-job-finish")\n'
    sources["driver"] += shim
    engine = {name: _sha(Path(importlib.util.find_spec("airfoilfoam." + name).origin).read_bytes()) for name in driver.ENGINE}
    package = {"sources": {key: base64.b64encode(body).decode() for key, body in sources.items()},
               "hashes": {key: _sha(body) for key, body in sources.items()},
               "runtimes": {role: {"engineHashes": engine} for role in ("hz", "hub")}}
    if fault == "integrity":
        package["hashes"]["driver"] = "0" * 64
    return boot, package


def _raw_boot_run(driver, package, boot, tmp_path, *, role="owner-hz", minimal=True, block_zlib=False, python=None):
    packet = driver.host.canonical({"package": package, "servers": {}, "deadlineAt": driver.host.Deadline().end_at}) + b"\n"
    frames = [{"op": "inspect"}, {"op": "close"}] if role == "owner-hz" else [{"op": "inspect"}]
    payload = len(packet).to_bytes(4, "big") + packet + b"".join(driver.host.canonical(value) + b"\n" for value in frames)
    prefix = "import sys;sys.modules['zlib']=None;" if block_zlib else ""
    return subprocess.run([python or sys.executable, "-IBS" if minimal else "-IB", "-c", prefix + boot, _sha(packet), role],
        input=payload, cwd=tmp_path, env={"PATH": os.defpath, "AIRFOILFOAM_DATA_DIR": str(tmp_path / "unused-native")},
        capture_output=True, timeout=30)


def test_raw_pinned_bootstrap_reproduces_host_import_risk_and_preserves_newline_semantics(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    old_boot, old_package = _raw_boot_package(p.driver, old=True)
    guards = [ast.literal_eval(node.args[0]) for node in ast.walk(ast.parse(old_boot))
              if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "endswith"]
    assert guards == [b"\n"]  # The shipped newline guard was correct.
    normal = _raw_boot_run(p.driver, old_package, old_boot, tmp_path)
    assert normal.returncode == 0 and normal.stderr == b""
    assert [json.loads(line) for line in normal.stdout.splitlines()] == [{"fixtureOwner": "verified"}, {"closed": True}]
    minimal = _raw_boot_run(p.driver, old_package, old_boot, tmp_path, block_zlib=True)
    assert minimal.returncode == 1 and minimal.stdout == minimal.stderr == b""
    boot, package = _raw_boot_package(p.driver)
    fixed = _raw_boot_run(p.driver, package, boot, tmp_path, block_zlib=True)
    assert fixed.returncode == 0 and fixed.stderr == b""
    assert [json.loads(line) for line in fixed.stdout.splitlines()] == [p.driver.ready("owner-hz", "bootstrap"),
        p.driver.ready("owner-hz", "runtime"), {"fixtureOwner": "verified"}, {"closed": True}]


def test_raw_bootstrap_uses_isolated_real_engine_imports_and_reports_missing_sdk_safely(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    boot, package = _raw_boot_package(p.driver)
    # Production installs airfoilfoam; pytest instead supplies src/ with
    # PYTHONPATH, which -I correctly ignores. Model the installed layout without
    # relaxing isolation, fetching dependencies or writing into the source tree.
    installed = tmp_path / "installed-engine"
    venv.EnvBuilder(with_pip=False, symlinks=True).create(installed)
    site = installed / "lib" / ("python" + sysconfig.get_python_version()) / "site-packages"
    assert site.is_dir()
    shutil.copytree(Path(importlib.util.find_spec("airfoilfoam").origin).parent, site / "airfoilfoam",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    (site / "fixture-dependencies.pth").write_text(sysconfig.get_paths()["purelib"] + "\n")
    good = _raw_boot_run(p.driver, package, boot, tmp_path, role="engine-source", minimal=False,
                         python=str(installed / "bin/python"))
    assert good.returncode == 0, good.stderr
    assert good.stderr == b""
    assert [json.loads(line) for line in good.stdout.splitlines()] == [p.driver.ready("engine-source", "bootstrap"),
        p.driver.ready("engine-source", "runtime"), {"fixtureRuntime": "imports-ready"}]
    bad = _raw_boot_run(p.driver, package, boot, tmp_path, role="engine-source")
    assert bad.returncode == 1 and bad.stderr == b""
    assert json.loads(bad.stdout) == {"error": p.driver.ERROR_KIND, "phase": "engine-bootstrap", "reason": "dependency-missing"}
    assert not (tmp_path / "unused-native").exists()


@pytest.mark.parametrize("fault,expected", [("runtime", "runtime-unavailable"), ("integrity", "integrity"),
                                            ("owner-code", "owner-job-finish")])
def test_raw_bootstrap_reports_only_whitelisted_failure_codes(tmp_path, monkeypatch, fault, expected):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    boot, package = _raw_boot_package(p.driver, fault=fault)
    result = _raw_boot_run(p.driver, package, boot, tmp_path)
    assert result.returncode == 1 and result.stderr == b""
    values = [json.loads(line) for line in result.stdout.splitlines()]
    assert values[-1] == {"error": p.driver.ERROR_KIND,
        "phase": {"runtime": "host-runtime", "integrity": "host-bootstrap", "owner-code": "owner-runtime"}[fault],
        "reason": expected}
    assert b"synthetic-private-exception-token" not in result.stdout


def test_raw_node_preload_resolves_only_in_deployed_workspace_and_driver_pins_cwd(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    root = Path(__file__).parents[1]
    argv = [shutil.which("node"), "--import", "tsx", "--input-type=module", "-e", 'process.stdout.write("ready")']
    environment = {"PATH": os.defpath, "TSX_DISABLE_CACHE": "1", "NODE_DISABLE_COMPILE_CACHE": "1"}
    empty = subprocess.run(argv, cwd=tmp_path, env=environment, capture_output=True, timeout=15)
    assert empty.returncode != 0 and b"ERR_MODULE_NOT_FOUND" in empty.stderr and empty.stdout == b""
    deployed = subprocess.run(argv, cwd=root / "apps/sweeper", env=environment, capture_output=True, timeout=15)
    assert deployed.returncode == 0 and deployed.stdout == b"ready" and deployed.stderr == b""
    seen = []
    @contextmanager
    def child(command):
        seen.append(command)
        yield SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO())
    monkeypatch.setattr(p.driver.host, "child", child)
    monkeypatch.setattr(p.driver.host, "containers", lambda *a: {"sweeper": {"id": "e" * 64}})
    monkeypatch.setattr(p.driver, "marker", lambda *a: "d" * 64)
    monkeypatch.setattr(p.driver.host, "write_bytes", lambda *a: None)
    monkeypatch.setattr(p.driver.host, "finish", lambda *a: None)
    responses = iter([{"ready": True}, {"closed": True}])
    monkeypatch.setattr(p.driver, "frame_read", lambda *a: next(responses))
    _, package = _raw_boot_package(p.driver)
    package["runtimes"]["hz"]["nodeHashes"] = {}
    with p.driver.owner_channel({"servers": p.servers, "package": package, "deadlineAt": p.driver.host.Deadline().end_at}, "hz"):
        pass
    assert seen[0][seen[0].index("-w") + 1] == p.driver.NODE_CWD == "/app/apps/sweeper"
    assert "--import" in seen[0] and "tsx" in seen[0]
    assert "process.cwd()==='/app/apps/sweeper'" in p.driver.NODE_BOOT
    assert "entries.tsxVersion=loaderVersion" in p.driver.NODE_BOOT


@pytest.mark.parametrize("fault", [None, "source", "role", "database"])
def test_raw_actual_node_owner_bootstrap_uses_pinned_installed_imports_and_private_frames(tmp_path, monkeypatch, fault):
    assert os.environ.get("DEVCOORDINATOR_RUN_ID") and os.environ.get("DATABASE_URL")
    from urllib.parse import unquote, urlsplit
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    driver = p.driver
    root = Path(__file__).resolve().parents[1]
    paths = {path.relative_to(root).as_posix() for package in ("db", "core", "engine-client")
             for path in (root / "packages" / package / "src").rglob("*.ts")}
    paths.update(("pnpm-lock.yaml", "package.json", "apps/sweeper/package.json", "tsconfig.base.json",
                  "apps/sweeper/tsconfig.json", "packages/db/package.json", "packages/core/package.json",
                  "packages/engine-client/package.json"))
    sources = {key: (root / driver.FILES[key]).read_bytes() for key in ("frames", "owner")}
    pins = {path: _sha((root / path).read_bytes()) for path in sorted(paths)}
    if fault == "source":
        pins["apps/sweeper/tsconfig.json"] = "0" * 64
    deadline = driver.host.Deadline(int((time.time() + 30) * 1000))
    boot = {"sources": {key: base64.b64encode(body).decode() for key, body in sources.items()},
            "hashes": {key: _sha(body) for key, body in sources.items()}, "nodeHashes": pins,
            "role": "hz", "databaseName": unquote(urlsplit(os.environ["DATABASE_URL"]).path[1:]),
            "deadlineAt": deadline.end_at, "maxFrame": driver.MAX_FRAME}
    packet = driver.host.canonical(boot) + b"\n"
    if fault == "database":
        boot["databaseName"] = "synthetic_wrong_database"
        packet = driver.host.canonical(boot) + b"\n"
    assert 65536 < len(packet) <= driver.BOOT_LIMIT
    # Relocate only the fixed image root to this governed checkout. Execute the
    # actual program, installed tsx, verifiers and protocol against disposable
    # PostgreSQL; no Docker, remote endpoint or owner tables are needed to close.
    code = driver.NODE_BOOT.replace("'/app/", "'" + root.as_posix() + "/")
    command = [shutil.which("env"), "--chdir=" + str(root / "apps/sweeper"),
        "AIRFOILFOAM_DEPLOYMENT_ROLE=" + ("hub" if fault == "role" else "remote-solver"),
        "TSX_DISABLE_CACHE=1", "NODE_DISABLE_COMPILE_CACHE=1",
        "TSX_TSCONFIG_PATH=" + str(root / "apps/sweeper/tsconfig.json"),
        shutil.which("node"), "--import", "tsx", "--input-type=module", "-e", code, _sha(packet)]
    with driver.host.child(command) as process:
        assert process.stderr is None
        driver.host.write_bytes(process.stdin, len(packet).to_bytes(4, "big") + packet, deadline)
        if fault:
            with pytest.raises(driver.OperatorFailure) as refused:
                driver.frame_read(process.stdout, deadline)
            assert refused.value.frame() == {"error": driver.ERROR_KIND, "phase": "owner-runtime",
                "reason": {"source": "source-mismatch", "role": "deployment-role-mismatch", "database": "database-mismatch"}[fault]}
            process.stdin.close()
            assert process.wait(timeout=deadline.remaining()) == 1
        else:
            assert driver.frame_read(process.stdout, deadline) == {"ready": True}
            driver.frame_send(process.stdin, {"op": "close"}, deadline)
            assert driver.frame_read(process.stdout, deadline) == {"closed": True}
            driver.host.finish(process, deadline)
        assert not driver.READ_AHEAD.get(process.stdout)
        assert os.read(process.stdout.fileno(), 1) == b""


@pytest.mark.parametrize("fault,reason", [("containers", "container-mismatch"), ("deployment", "deployment-mismatch"),
    ("launch", "child-start"), ("readiness", "protocol"), ("node", "owner-job-finish")])
def test_raw_actual_owner_wrapper_keeps_specific_safe_bootstrap_failures(tmp_path, monkeypatch, fault, reason):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    driver = p.driver
    _, package = _raw_boot_package(driver)
    package["runtimes"]["hz"]["nodeHashes"] = {}
    def refuse():
        raise ValueError("synthetic-private-exception-token")
    monkeypatch.setattr(driver.host, "containers", lambda *a: refuse() if fault == "containers" else {"sweeper": {"id": "e" * 64}})
    monkeypatch.setattr(driver, "marker", lambda *a: refuse() if fault == "deployment" else "d" * 64)
    @contextmanager
    def child(command):
        if fault == "launch":
            raise RuntimeError("synthetic-private-exception-token")
        yield SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO())
    monkeypatch.setattr(driver.host, "child", child)
    monkeypatch.setattr(driver.host, "write_bytes", lambda *a: None)
    def read(*a):
        if fault == "node":
            return driver.check_error({"error": driver.ERROR_KIND, "phase": "owner-runtime", "reason": "owner-job-finish"})
        return {"unexpected": True}
    monkeypatch.setattr(driver, "frame_read", read)
    with pytest.raises(driver.OperatorFailure) as refused:
        driver.owner_host("owner-hz", {"servers": p.servers, "package": package, "deadlineAt": driver.host.Deadline().end_at})
    assert refused.value.frame() == {"error": driver.ERROR_KIND, "phase": "owner-runtime", "reason": reason}
    assert str(refused.value) == driver.REFUSED


def _raw_release_fixture(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    install = tmp_path.resolve() / "deployment"
    revision, tree = "1" * 40, "2" * 64
    name = revision + "-" + tree[:16]
    release = install / "releases" / name
    release.mkdir(parents=True)
    marker = release / ".deployment-source.json"
    body = p.driver.host.canonical({"schemaVersion": 1, "sourceRevision": revision, "sourceTreeSha256": tree, "fileCount": 3}) + b"\n"
    marker.write_bytes(body)
    marker.chmod(0o644)
    app = install / "app"
    app.symlink_to(release, target_is_directory=True)
    monkeypatch.setattr(p.driver.host, "DEPLOY_MARKER", app / marker.name)
    servers = deepcopy(p.servers)
    for role in ("hz", "hub"):
        servers[role]["deploymentRevision"] = revision
    return SimpleNamespace(**{**vars(p), "servers": servers}, install=install, app=app, release=release,
                           marker=marker, marker_body=body, release_name=name)


@pytest.mark.parametrize("relative", [False, True])
def test_raw_deployment_marker_pins_exact_release_symlink_without_relaxing_file_reader(tmp_path, monkeypatch, relative):
    p = _raw_release_fixture(tmp_path, monkeypatch)
    if relative:
        p.app.unlink()
        p.app.symlink_to("releases/" + p.release_name, target_is_directory=True)
    # The shared helper must continue refusing a path through ANY symlink.
    with pytest.raises(ValueError):
        p.driver.host.read_regular(p.app / p.marker.name, 65536)
    before = p.driver.marker(p.servers["hz"])
    assert re.fullmatch(r"[a-f0-9]{64}", before)
    assert p.driver.marker(p.servers["hz"]) == before
    assert p.marker.read_bytes() == p.marker_body and p.marker.stat().st_nlink == 1


@pytest.mark.parametrize("fault", ["escape", "dot-segment", "revision", "suffix", "release-link", "releases-link",
                                  "marker-link", "marker-hardlink", "manifest-revision", "unknown-field", "regular-app"])
def test_raw_deployment_marker_refuses_unbound_namespaces_and_unsafe_regular_files(tmp_path, monkeypatch, fault):
    p = _raw_release_fixture(tmp_path, monkeypatch)
    if fault in {"escape", "dot-segment", "revision", "suffix"}:
        p.app.unlink()
        target = {"escape": str(tmp_path / p.release_name),
                  "dot-segment": "releases/../releases/" + p.release_name,
                  "revision": str(p.release.parent / ("3" * 40 + "-" + "2" * 16)),
                  "suffix": str(p.release.parent / ("1" * 40 + "-" + "3" * 16))}[fault]
        p.app.symlink_to(target, target_is_directory=True)
    elif fault in {"release-link", "releases-link"}:
        path = p.release if fault == "release-link" else p.release.parent
        moved = path.with_name(path.name + "-moved")
        path.rename(moved)
        path.symlink_to(moved, target_is_directory=True)
    elif fault == "marker-link":
        moved = p.marker.with_name("other-marker.json")
        p.marker.rename(moved)
        p.marker.symlink_to(moved)
    elif fault == "marker-hardlink":
        os.link(p.marker, p.install / "other-marker.json")
    elif fault in {"manifest-revision", "unknown-field"}:
        value = json.loads(p.marker_body)
        value["sourceRevision" if fault == "manifest-revision" else "unknown"] = "3" * 40
        p.marker.write_bytes(p.driver.host.canonical(value))
    else:
        p.app.unlink()
        p.app.mkdir()
        (p.app / p.marker.name).write_bytes(p.marker_body)
    with pytest.raises((ValueError, OSError)):
        p.driver.marker(p.servers["hz"])


@pytest.mark.parametrize("fault", ["pointer", "marker", "release"])
def test_raw_deployment_marker_refuses_identity_changes_during_read(tmp_path, monkeypatch, fault):
    p = _raw_release_fixture(tmp_path, monkeypatch)
    original = p.driver.host.read_regular
    def raced(path, limit):
        body = original(path, limit)
        if fault == "pointer":
            p.app.unlink()
            p.app.symlink_to("releases/" + p.release_name, target_is_directory=True)
        elif fault == "marker":
            replacement = p.marker.with_name("replacement.json")
            replacement.write_bytes(body)
            os.replace(replacement, p.marker)
        else:
            p.release.rename(p.release.with_name(p.release.name + "-old"))
            p.release.mkdir()
            p.marker.write_bytes(body)
        return body
    monkeypatch.setattr(p.driver.host, "read_regular", raced)
    with pytest.raises((ValueError, OSError)):
        p.driver.marker(p.servers["hz"])


@pytest.mark.parametrize("changed", [False, True])
def test_raw_actual_owner_channel_pins_release_before_and_after_private_response(tmp_path, monkeypatch, changed):
    p = _raw_release_fixture(tmp_path, monkeypatch)
    driver = p.driver
    _, package = _raw_boot_package(driver)
    package["runtimes"]["hz"]["nodeHashes"] = {}
    @contextmanager
    def child(command):
        yield SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO())
    monkeypatch.setattr(driver.host, "child", child)
    inspect_calls = []
    def inspect(command, **kwargs):
        assert command[:3] == ["docker", "inspect", "--format"]
        assert command[-1] == p.servers["hz"]["project"] + "-sweeper-1"
        row = _held_container_row(p.servers["hz"]["project"], "sweeper")
        if inspect_calls:
            row["mounts"].reverse()
        inspect_calls.append(row)
        return driver.host.canonical(row)
    monkeypatch.setattr(driver.host, "command", inspect)
    monkeypatch.setattr(driver.host, "write_bytes", lambda *a: None)
    monkeypatch.setattr(driver.host, "finish", lambda *a: None)
    responses = iter(({"ready": True}, {"closed": True}))
    def read(*a):
        response = next(responses)
        if changed and "closed" in response:
            p.app.unlink()
            p.app.symlink_to("releases/" + p.release_name, target_is_directory=True)
        return response
    monkeypatch.setattr(driver, "frame_read", read)
    def operation():
        with driver.owner_channel({"servers": p.servers, "package": package, "deadlineAt": driver.host.Deadline().end_at}, "hz") as ask:
            assert ask({"op": "close"}) == {"closed": True}
    if changed:
        with pytest.raises(driver.OperatorFailure) as refused:
            operation()
        assert refused.value.frame() == {"error": driver.ERROR_KIND, "phase": "owner-runtime", "reason": "deployment-mismatch"}
    else:
        operation()
        assert len(inspect_calls) == 2 and inspect_calls[0]["mounts"] != inspect_calls[1]["mounts"]


def test_raw_driver_cli_diagnostics_never_include_caller_paths_or_exception_details(tmp_path, monkeypatch, capsys):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    owner_source = (Path(__file__).parents[1] / p.driver.FILES["owner"]).read_text()
    enum = re.search(r"OWNER_FAILURE_REASONS = Object.freeze\((\[[\s\S]*?\])\);", owner_source)
    assert enum is not None
    reasons = re.findall(r'"([a-z-]+)"', enum.group(1))
    assert reasons and set(reasons) <= p.driver.REASONS
    for reason in reasons:
        safe = {"error": p.driver.ERROR_KIND, "phase": "owner-check", "reason": reason}
        with pytest.raises(p.driver.OperatorFailure) as refused:
            p.driver.check_error(safe)
        assert refused.value.frame() == safe and len(json.dumps(safe).encode()) <= 192
    assert p.driver.main(["--synthetic-private-caller-path"]) == 1
    result = capsys.readouterr()
    assert result.out == ""
    assert json.loads(result.err) == {"error": p.driver.ERROR_KIND, "phase": "local-input", "reason": "input-invalid"}
    for frame in ({"error": p.driver.ERROR_KIND, "phase": "secret-path", "reason": "secret-token"},
                  {"error": p.driver.ERROR_KIND, "phase": "host-runtime", "reason": "protocol", "detail": "private"}):
        with pytest.raises(p.driver.OperatorFailure) as refused:
            p.driver.check_error(frame)
        assert refused.value.frame() == {"error": p.driver.ERROR_KIND, "phase": "host-runtime", "reason": "protocol"}


def test_raw_remote_waits_for_real_local_bootstrap_before_first_owner_frame(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    _, package = _raw_boot_package(p.driver)
    original_child = p.driver.host.child
    @contextmanager
    def local_child(command):
        # Replace SSH transport only; run the exact pinned BOOT and real host
        # modules with no site packages and no zlib. No server is contacted.
        script, pin, role = shlex.split(command[-1])[-3:]
        assert script == p.driver.BOOT and role == "owner-hz"
        with original_child([sys.executable, "-IBS", "-c", "import sys;sys.modules['zlib']=None;" + script, pin, role]) as process:
            assert process.stderr is None  # The existing child supervisor discards it.
            yield process
    monkeypatch.setattr(p.driver.host, "child", local_child)
    peer = p.driver.Remote("owner-hz", package, p.servers)
    try:
        assert peer.ask({"op": "inspect"}) == {"fixtureOwner": "verified"}
        assert peer.ask({"op": "close"}) == {"closed": True}
        assert peer.completed
    finally:
        peer.close()


def test_raw_remote_child_failure_and_stderr_never_escape_cli(tmp_path, monkeypatch, capsys):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    _, package = _raw_boot_package(p.driver)
    original_child = p.driver.host.child
    @contextmanager
    def failed_child(command):
        script = 'import sys;print("synthetic-private-stderr-token",file=sys.stderr);raise RuntimeError("synthetic-private-exception-token")'
        with original_child([sys.executable, "-IBS", "-c", script]) as process:
            assert process.stderr is None
            yield process
    monkeypatch.setattr(p.driver.host, "child", failed_child)
    def collect(*args, **kwargs):
        return p.driver.Remote("owner-hz", package, p.servers)
    monkeypatch.setattr(p.driver, "collect", collect)
    monkeypatch.setattr(p.driver, "source_package", lambda *a: package)
    inputs = {}
    for name, body in (("servers", p.module.canonical(p.servers)), ("scope", p.raw), ("terminal-report", p.terminal)):
        path = tmp_path / (name + ".json")
        path.write_bytes(body)
        path.chmod(0o400)
        inputs[name] = path
    result = p.driver.main(["review", "--repository", str(Path(__file__).parents[1]), "--tool-revision", "1" * 40,
        "--servers", str(inputs["servers"]), "--servers-sha256", _sha(inputs["servers"].read_bytes()),
        "--operation-dir", str(tmp_path / "private-review"), "--scope", str(inputs["scope"]),
        "--scope-sha256", p.pins["scopeSha256"], "--binding-sha256", p.pins["bindingSha256"],
        "--terminal-report", str(inputs["terminal-report"]), "--terminal-sha256", _sha(p.terminal)])
    output = capsys.readouterr()
    assert result == 1 and output.out == ""
    safe = json.loads(output.err)
    assert safe["error"] == p.driver.ERROR_KIND and safe["phase"] == "host-bootstrap"
    assert safe["reason"] in {"transport-closed", "child-exited"}
    assert len(output.err.encode()) <= 192
    for secret in ("synthetic-private-stderr-token", "synthetic-private-exception-token", str(tmp_path), str(inputs["scope"])):
        assert secret not in output.err


@pytest.mark.parametrize("partial,watchdog", [(False, False), (True, False), (False, True)])
def test_raw_manual_driver_actual_registered_owner_and_native_capture_journey(tmp_path, monkeypatch, partial, watchdog):
    p = _raw_driver_fixture(tmp_path, monkeypatch, partial=partial, database=True, acknowledgement=True, watchdog=watchdog)
    if watchdog:
        # Exercise the multi-block writer inside the registered-owner journey,
        # including the signed failure, partial Zstandard frame and cloud restore.
        monkeypatch.setattr(p.module, "PARALLEL_GZIP_MIN_BYTES", 1)
        name = "cases/c12_u34/transient_a0/0.25/pressure"
        p.files[name] = b"field bytes\n" * 200_000
        (p.source / name).write_bytes(p.files[name])
    before = {path.relative_to(p.source).as_posix(): (path.lstat(), os.readlink(path) if path.is_symlink() else None)
              for path in p.source.rglob("*")}
    review = p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
    assert not p.source_peer.held and not p.locked
    if watchdog:
        rows = json.loads(base64.b64decode(review["inventory"]))["entries"]
        assert {row["path"]: row["sha256"] for row in rows if row["kind"] == "file"} == {
            name: _sha(body) for name, body in p.files.items()}
    review_sha = p.driver.write_private(p.operation / "review.json", p.module.canonical(review))
    capture = p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation, reviewed=review)
    capture_sha = p.driver.write_private(p.operation / "capture.json", p.module.canonical(capture))
    package_sha = p.module.sha(p.module.canonical(p.package))
    sealed, _, scope, inventory, authority = p.driver.snapshot_authority(p.operation, capture_sha, review_sha, package_sha)
    assert sealed == capture and scope == p.raw
    if watchdog:
        # A separate native acknowledgement read must still see the signed
        # failed lifecycle and the exact reviewed manifest and partial frame.
        context = {"capture": sealed, "review": review}
        request = p.driver.ack.owner_request(p.driver, context, p.terminal, p.servers["hub"]["instanceId"])
        opening = p.driver.source_request(request, p.pins, review["owners"], p.terminal)
        assert "terminal" not in opening and len(opening["watchdogSha256"]) == 64
        with p.driver.ack.native_review(p.driver, p.package, p.servers, context, opening) as opened:
            assert opened == sealed["source"] and p.source_peer.held
        for pin in (None, "0" * 64):
            with pytest.raises(ValueError):
                with p.driver.ack.native_review(p.driver, p.package, p.servers, context, {**opening, "watchdogSha256": pin}):
                    pytest.fail("unbound signed failure reached acknowledgement")
    assert p.events.index("source:stream") < p.events.index("row-lock:hz", p.events.index("source:stream"))
    assert not p.source_peer.held and not p.locked
    proof = capture["envelope"]
    hub_private = tmp_path / "hub-private"
    monkeypatch.setattr(p.driver, "HUB_PRIVATE", hub_private)
    monkeypatch.setattr(p.driver, "engine_runtime", lambda *a: {"synthetic-installed-hub": "1" * 64})
    @contextmanager
    def private_sdk(server, work):
        assert not p.source_peer.held and not p.locked
        assert server == p.servers["hub"]
        yield p.client_store
    # Keep the existing fake native SDK; run the ACTUAL cloud adapter and its
    # receipt association, create-only readback, and fresh-restore caller path.
    with p.cloud(p.scope) as store:
        p.client_store = store
    monkeypatch.setattr(p.driver, "cloud_binding", private_sdk)
    class Cloud:
        def execute(self, message, archive=None):
            assert not p.source_peer.held and not p.locked
            responses = []
            original_transfer = p.driver.transfer
            def receive(source, destination, size, deadline):
                assert archive is not None
                with Path(archive).open("rb") as incoming:
                    return original_transfer(incoming, destination, size, deadline)
            with monkeypatch.context() as adapter:
                adapter.chdir("/")
                adapter.setattr(p.driver, "frame_read", lambda *a: message)
                adapter.setattr(p.driver, "frame_send", lambda pipe, value, deadline: responses.append(value))
                adapter.setattr(p.driver, "transfer", receive)
                p.driver.cloud_engine({"package": p.package, "servers": p.servers,
                                       "deadlineAt": p.driver.host.Deadline().end_at})
            assert responses.pop(0) == p.driver.ready("engine-cloud", "runtime")
            assert len(responses) == (2 if archive else 1)
            if archive:
                assert responses[0] == {"ready": True}
            return responses[-1]
        def send_archive(self, message, path, size):
            assert size == proof["envelopeBytes"]
            return self.execute(message, path)
        def ask(self, message):
            return self.execute(message)
    @contextmanager
    def cloud_endpoint(role, package, servers, deadline):
        assert role == "cloud" and package == p.package and servers == p.servers
        yield Cloud()
    monkeypatch.setattr(p.driver, "endpoint", cloud_endpoint)
    cloud_result = p.driver.cloud_operation("copy", p.operation, capture_sha, review_sha, p.package, p.servers)
    cloud_sha = p.driver.write_private(p.operation / "cloud.json", p.module.canonical(cloud_result))
    assert len(p.client.objects) == 3  # Envelope, full-restore proof, capture seal.
    cloud_reads = p.client.downloads
    (p.operation / "snapshot.raw-forensic.tar.gz").unlink()
    (hub_private / capture_sha / "snapshot.raw-forensic.tar.gz").unlink()
    with pytest.raises(p.driver.OperatorFailure) as missing:
        p.driver.snapshot_authority(p.operation, capture_sha, review_sha, package_sha)
    assert missing.value.phase == "capture-verify" and missing.value.reason == "io-failed"
    restored = p.driver.cloud_operation("restore", p.operation, capture_sha, review_sha, p.package, p.servers, cloud_sha=cloud_sha)
    verified = restored["verified"]
    assert p.client.downloads > cloud_reads
    assert Path(restored["restoreDirectory"]).is_dir()
    assert verified["restoredFiles"] == len(p.files) and verified["verifiedLinks"] == (1 if partial else 2)
    assert verified["authorizesRegistration"] is verified["authorizesCleanup"] is False
    if watchdog:
        for name, body in p.files.items():
            assert (Path(restored["restoreDirectory"]) / "files" / name).read_bytes() == body
    after = {path.relative_to(p.source).as_posix(): (path.lstat(), os.readlink(path) if path.is_symlink() else None)
             for path in p.source.rglob("*")}
    assert before.keys() == after.keys()
    for name, (st, target) in before.items():
        assert p.module.base._identity(st) == p.module.base._identity(after[name][0])
        assert target == after[name][1]


@pytest.mark.parametrize("partial,watchdog,capture_ref", [
    (False, False, "1493090a"), (True, False, "1493090a"), (False, True, "HEAD"),
    (False, True, "76a712e42980d9292c8862fcfcbd9a006c9d8f18"),
])
def test_raw_ack_legacy_capture_real_pg_private_protocol_and_registered_restore_without_source(tmp_path, monkeypatch, partial, watchdog, capture_ref):
    assert os.environ.get("DEVCOORDINATOR_RUN_ID") and os.environ.get("DATABASE_URL")
    root = Path(__file__).resolve().parents[1]
    def git(*args):
        return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, timeout=30).stdout
    historical_revision = git("rev-parse", capture_ref).decode().strip()
    engine_revision = git("rev-parse", "279c8357").decode().strip()
    current_revision = git("rev-parse", "HEAD").decode().strip()
    tree = ast.parse((root / "scripts/deploy/raw_interrupted_operator.py").read_bytes())
    names = ast.literal_eval(next(node.value for node in tree.body if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "ENGINE" for target in node.targets)))
    engine_hashes = {name: _sha(git("show", engine_revision + ":src/airfoilfoam/" + name.replace(".", "/") + ".py")) for name in names}
    p = _raw_driver_fixture(tmp_path, monkeypatch, partial=partial, database=True, persistent=True,
                            engine_hashes_override=engine_hashes, watchdog=watchdog)
    d = p.driver
    try:
        for role in ("hz", "hub"):
            p.servers[role].update(deploymentRevision=engine_revision, engineRevision=engine_revision)
        old_servers = deepcopy(p.servers)
        history, _ = d.ack.historical_package(d, root, historical_revision, old_servers)
        p.package.clear(); p.package.update(history)
        # Generate receipts with the exact pinned driver and native guard.
        # Exercise both original seven-file and catalogue-aware v2 packages.
        assert set(history["sources"]) == set(d.FILES if watchdog else d.ack.HISTORICAL_FILES)
        for key in ("host", "base"):
            assert _sha((root / d.ack.HISTORICAL_FILES[key]).read_bytes()) == history["hashes"][key]
        assert _sha(git("show", historical_revision + ":" + d.ack.HISTORICAL_FILES["raw"])) == history["hashes"]["raw"]
        historical_raw = d.ack.history_codec(d, history)
        if capture_ref == "HEAD":
            assert history == d.source_package(root, historical_revision, old_servers)
        else:
            source = base64.b64decode(history["sources"]["source"], validate=True)
            assert _sha(source) == history["hashes"]["source"]
            historical_native = type(sys)("raw_native_historical_fixture")
            exec(compile(source, "<original-native-guard>", "exec"), vars(historical_native))
            if not watchdog:
                p.source_peer.historical_native = historical_native  # Original three-value guard.
        legacy = type(sys)("raw_ack_historical_fixture")
        legacy.__file__ = str(root / d.ack.HISTORICAL_FILES["driver"])
        monkeypatch.setitem(sys.modules, legacy.__name__, legacy)
        exec(compile(git("show", historical_revision + ":" + d.ack.HISTORICAL_FILES["driver"]), legacy.__file__, "exec"), vars(legacy))
        monkeypatch.setattr(legacy, "raw", historical_raw)
        original_endpoint = d.endpoint
        monkeypatch.setattr(legacy, "endpoint", original_endpoint)
        # The source peer also needs the exact writer from the original release.
        with monkeypatch.context() as original:
            original.setattr(p, "module", historical_raw)
            if watchdog and capture_ref != "HEAD":
                original.setattr(d, "native", historical_native)
            review = legacy.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
            review_sha = legacy.write_private(p.operation / "review.json", p.module.canonical(review))
            capture = legacy.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation, reviewed=review)
        p.source_peer.historical_native = None
        capture_sha = legacy.write_private(p.operation / "capture.json", p.module.canonical(capture))
        old_hub = tmp_path / "legacy-hub"
        monkeypatch.setattr(legacy, "HUB_PRIVATE", old_hub)
        monkeypatch.setattr(legacy, "engine_runtime", lambda *a: {"synthetic-installed-hub": "1" * 64})
        with p.cloud(p.scope) as store:
            p.client_store = store
        @contextmanager
        def sdk(server, work):
            assert not p.source_peer.held  # No native lock spans Google IO.
            assert server["bucket"] == p.servers["hub"]["bucket"]
            yield p.client_store
        monkeypatch.setattr(legacy, "cloud_binding", sdk)
        def old_cloud(message, archive=None):
            responses = []
            transfer = legacy.transfer
            def receive(source, destination, size, deadline):
                with Path(archive).open("rb") as incoming:
                    return transfer(incoming, destination, size, deadline)
            with monkeypatch.context() as adapter:
                adapter.chdir("/")
                adapter.setattr(legacy, "frame_read", lambda *a: message)
                adapter.setattr(legacy, "frame_send", lambda pipe, value, deadline: responses.append(value))
                if archive is not None: adapter.setattr(legacy, "transfer", receive)
                legacy.cloud_engine({"package": history, "servers": old_servers, "deadlineAt": d.host.Deadline().end_at})
            return responses[-1]
        common = {"capture": base64.b64encode(p.module.canonical(capture)).decode(), "captureSha256": capture_sha,
            "review": base64.b64encode(p.module.canonical(review)).decode(), "reviewSha256": review_sha}
        cloud = old_cloud({"op": "copy", **common}, p.operation / ("snapshot" + legacy.SUFFIX))
        cloud_sha = legacy.write_private(p.operation / "cloud.json", p.module.canonical(cloud))
        manual = old_cloud({"op": "restore", **common, "cloud": base64.b64encode(p.module.canonical(cloud)).decode(), "cloudSha256": cloud_sha})
        manual_name = "restore-" + "a" * 32 + ".json"
        manual_sha = legacy.write_private(p.operation / manual_name, p.module.canonical(manual))
        assert len(p.client.objects) == 3
        provenance_pins = {"reviewSha256": review_sha, "captureSha256": capture_sha, "cloudSha256": cloud_sha,
            "manualRestoreFile": manual_name, "manualRestoreSha256": manual_sha}
        with pytest.raises(ValueError):
            d.ack.context_from_operation(d, p.operation, {**provenance_pins, "manualRestoreSha256": "0" * 64}, history)
        wrong_reader = deepcopy(history)
        wrong_reader["revision"] = engine_revision if watchdog else current_revision
        with pytest.raises(ValueError):
            d.ack.context_from_operation(d, p.operation, provenance_pins, wrong_reader)
        corrupt_reader = deepcopy(history)
        corrupt_reader["sources"]["raw"] = base64.b64encode(b"untrusted historical bytes").decode()
        with pytest.raises(ValueError):
            d.ack.history_codec(d, corrupt_reader)
        metadata_work = tmp_path / "metadata-identity-race"
        metadata_work.mkdir(mode=0o700)
        inflate = d.raw._inflate_verified
        def substitute_metadata_file(fd, output, **pins):
            inflate(fd, output, **pins)
            output.flush()
            original = Path(output.name)
            target = tmp_path / "substituted-metadata"
            target.write_bytes(original.read_bytes())
            target.chmod(0o400)
            original.unlink()
            original.symlink_to(target)
        with monkeypatch.context() as race:
            race.setattr(d.raw, "_inflate_verified", substitute_metadata_file)
            with pytest.raises(OSError) as refusal:
                d.ack.bootstrap_inventory(d, p.operation / ("snapshot" + legacy.SUFFIX), p.raw,
                    p.pins, review["inventorySha256"], manual["verified"], metadata_work)
            assert refusal.value.errno == errno.ELOOP

        p.servers["hz"]["deploymentRevision"] = current_revision
        p.servers["hub"]["deploymentRevision"] = current_revision
        # The current Hub runs engine_runtime against the installed checkout.
        # The captured HZ source and both historical engines stay pinned.
        p.servers["hub"]["engineRevision"] = current_revision
        monkeypatch.setattr(d, "HUB_PRIVATE", tmp_path / "registered-hub")
        monkeypatch.setattr(d, "cloud_binding", sdk)
        if watchdog and capture_ref != "HEAD":
            # Use the catalogue-aware R5 capture, including its original ack
            # helper, with the current verifier. Reject changed review bytes
            # even if they would yield exactly the same USTAR record count.
            package = {**d.source_package(root, current_revision, p.servers), "history": history, "custody": True}
            context = d.ack.context_from_operation(d, p.operation, provenance_pins, history)
            request = {"op": "ack-verify", "context": context}
            changed = deepcopy(request)
            inventory = json.loads(base64.b64decode(review["inventory"]))
            file = next(row for row in inventory["entries"] if row["kind"] == "file")
            file["sha256"] = ("1" if file["sha256"][0] == "0" else "0") + file["sha256"][1:]
            changed["context"]["review"]["inventory"] = base64.b64encode(d.raw.canonical(inventory)).decode()
            downloads = p.client.downloads
            with pytest.raises(ValueError):
                d.ack.verify_objects(d, changed, package, p.servers["hub"], tmp_path)
            assert p.client.downloads == downloads
            # Replace a metadata file after the real reader's disk check.
            # The final comparison must use the exact restored file safely.
            restore = d.raw.restore
            for name in (d.raw.SCOPE, d.raw.INVENTORY):
                work = tmp_path / ("tamper-" + name)
                work.mkdir(mode=0o700)
                def tamper(archive, scope, inventory, destination, **kwargs):
                    result = restore(archive, scope, inventory, destination, **kwargs)
                    path = destination / name
                    body = path.read_bytes()
                    path.unlink()
                    path.write_bytes(b"!" + body[1:])
                    path.chmod(0o400)
                    return result
                with monkeypatch.context() as fault:
                    fault.setattr(d.raw, "restore", tamper)
                    with pytest.raises(ValueError):
                        d.ack.verify_objects(d, request, package, p.servers["hub"], work)
                assert (work / "current-restore" / name).read_bytes().startswith(b"!")
        from urllib.parse import unquote, urlsplit
        database = unquote(urlsplit(os.environ["DATABASE_URL"]).path[1:])
        transport = SimpleNamespace(locked=False, stages=set(), registered=0, rolled_back=0, paired=0, pauses=0)
        class NodePeer:
            def __init__(self, process, deadline):
                self.process, self.deadline, self.completed = process, deadline, False
            def ask(self, message):
                op = message["op"]
                if op == "inspect-both":
                    assert not transport.locked and not p.source_peer.held
                    transport.paired += 1
                if op == "owner-bridge":
                    assert not transport.locked and not p.source_peer.held
                    if partial and "acknowledgementSha256" in message and not transport.stages:
                        assert len(p.terminal) >= 7418073 and len(message["terminal"]) > 9 * 1024**2
                        time.sleep(5.15)  # Only the pre-lock leg may exceed the real five-second idle budget.
                if op == "ack-register":
                    assert transport.locked and p.source_peer.held
                    assert set(message) == {"op", "anchors", "acknowledgementSha256", "terminalStage"}
                    assert len(d.host.canonical(message)) < 262144
                    assert _sha(message["terminalStage"].encode()) in transport.stages
                    transport.registered += 1
                d.frame_send(self.process.stdin, message, self.deadline)
                try:
                    value = d.frame_read(self.process.stdout, self.deadline)
                except d.OperatorFailure as error:
                    self.process.wait(timeout=10)
                    # The synthetic test child emits only exception class and
                    # fixed code locations, never exception/request/SQL text.
                    diagnostic = self.process.stderr.read(8192).decode()
                    error.add_note(diagnostic)
                    raise
                if op == "lock":
                    assert not transport.locked and p.source_peer.held
                    transport.locked = True
                elif op == "release":
                    assert transport.locked and value == {"released": True}
                    transport.locked = False
                elif op == "owner-bridge" and "acknowledgementSha256" in message:
                    stage = _sha(value["terminalStage"].encode())
                    assert stage not in transport.stages
                    transport.stages.add(stage)
                elif op == "ack-register" and value.get("kind") == "raw-ack-nowait-rolled-back-v1":
                    assert value == {"kind": "raw-ack-nowait-rolled-back-v1",
                        "acknowledgementSha256": message["acknowledgementSha256"],
                        "terminalStageSha256": _sha(message["terminalStage"].encode())}
                    transport.rolled_back += 1
                if op == "close":
                    d.host.finish(self.process, self.deadline); self.completed = True
                return value
        @contextmanager
        def current_endpoint(role, package, servers, deadline):
            if role == "source":
                with original_endpoint(role, p.package, p.servers, deadline) as source:
                    yield source
                return
            if role == "cloud":
                class Cloud:
                    completed = False
                    def ask(self, request):
                        runtime = d.engine_runtime(package, "hub")
                        downloads, inflations = p.client.downloads, []
                        load_history = d.ack.history_codec
                        with monkeypatch.context() as observe:
                            def track(codec, reader):
                                inflate = codec._inflate_verified
                                def observed(fd, output, **pins):
                                    inflate(fd, output, **pins)
                                    inflations.append((reader, Path(output.name).name))
                                observe.setattr(codec, "_inflate_verified", observed)
                                return codec
                            track(d.raw, "current")
                            observe.setattr(d.ack, "history_codec", lambda *a: track(load_history(*a), "historical"))
                            value = d.ack.cloud_execute(d, {"package": package, "servers": servers}, request, runtime)
                        assert p.client.downloads == downloads + 3
                        bootstrap = [("current", "verified-metadata.tar")] if request["op"] == "ack-restore" else []
                        assert inflations == bootstrap + [("historical", "verified.tar"), ("current", "verified.tar")]
                        self.completed = True
                        return value
                peer = Cloud()
                yield peer
                assert peer.completed
                return
            side = role.removeprefix("owner-")
            assert side in {"hz", "hub"} and servers == p.servers
            schema = p.fixture_schemas[side]
            assert re.fullmatch(r"raw_owner_[a-f0-9]{32}", schema)
            custody = {"source": package["sources"]["ack_node"], "sha256": package["hashes"]["ack_node"]}
            if package.get("history"):
                custody.update(historyOwner=package["history"]["sources"]["owner"], historyOwnerSha256=package["history"]["hashes"]["owner"],
                    historyNodeHashes=package["history"]["runtimes"][side]["nodeHashes"])
            boot = {"sources": {key: package["sources"][key] for key in ("frames", "owner")},
                "hashes": {key: package["hashes"][key] for key in ("frames", "owner")},
                "nodeHashes": package["runtimes"][side]["nodeHashes"], "role": side,
                "databaseName": database, "deadlineAt": deadline.end_at, "maxFrame": d.MAX_FRAME, "custody": custody}
            packet = d.host.canonical(boot) + b"\n"
            # Same production program; relocate only image root and the owned
            # disposable SQL namespace, retaining the exact schema gate.
            code = d.NODE_BOOT.replace("'/app/", "'" + root.as_posix() + "/")
            code = code.replace("connection:{application_name:", "connection:{search_path:'" + schema + "',application_name:")
            code = code.replace("database.schema==='public'", "database.schema==='" + schema + "'")
            code = code.replace("} catch(error) {\n if(catalogue", r'''} catch(error) {
 process.stderr.write(JSON.stringify({kind:['Error','TypeError','ReferenceError','SyntaxError','HistoricalReaderRefusal','OwnerRefusal'].includes(error?.name)?error.name:'other',
 locations:[...String(error?.stack??'').matchAll(/<pinned-history>\/(packages\/[A-Za-z0-9_./-]+\.ts):(\d+):(\d+)/g)].slice(0,8).map(x=>x.slice(1)),
 calls:[...String(error?.stack??'').matchAll(/at (?:async )?([A-Za-z0-9_$.]+)/g)].map(x=>x[1]).filter(x=>['canonical','visit','string','take','send','PrivateFrames.send','historyRuntime','historicalProof','requireProof','need','hash','inspectOwner'].includes(x)).slice(0,8)})+'\n');
 if(catalogue''')
            command = [shutil.which("env"), "--chdir=" + str(root / "apps/sweeper"),
                "AIRFOILFOAM_DEPLOYMENT_ROLE=" + ("remote-solver" if side == "hz" else "hub"), "TSX_DISABLE_CACHE=1", "NODE_DISABLE_COMPILE_CACHE=1",
                "TSX_TSCONFIG_PATH=" + str(root / "apps/sweeper/tsconfig.json"), shutil.which("node"), "--import", "tsx", "--input-type=module", "-e", code, _sha(packet)]
            process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, bufsize=0, start_new_session=True)
            os.set_blocking(process.stdin.fileno(), False)
            os.set_blocking(process.stdout.fileno(), False)
            try:
                d.host.write_bytes(process.stdin, len(packet).to_bytes(4, "big") + packet, deadline)
                assert d.frame_read(process.stdout, deadline) == {"ready": True}
                peer = NodePeer(process, deadline)
                yield peer
                if not peer.completed: assert peer.ask({"op": "close"}) == {"closed": True}
            finally:
                for stream in (process.stdin, process.stdout, process.stderr):
                    stream.close()
                d.host._stop(process)
        monkeypatch.setattr(d, "endpoint", current_endpoint)
        inputs = {}
        for name, body in (("servers", p.module.canonical(p.servers)), ("historical-servers", p.module.canonical(old_servers)), ("terminal-report", p.terminal)):
            path = tmp_path / (name + ".json"); path.write_bytes(body); path.chmod(0o400); inputs[name] = path
        operation = tmp_path / "ack-operation"
        args = ["--repository", str(root), "--tool-revision", current_revision, "--servers", str(inputs["servers"]),
            "--servers-sha256", _sha(inputs["servers"].read_bytes()), "--operation-dir", str(operation)]
        legacy_args = ["--historical-tool-revision", historical_revision, "--historical-servers", str(inputs["historical-servers"]),
            "--historical-servers-sha256", _sha(inputs["historical-servers"].read_bytes()), "--capture-operation-dir", str(p.operation),
            "--review-sha256", review_sha, "--capture-sha256", capture_sha, "--cloud-sha256", cloud_sha,
            "--manual-restore-file", manual_name, "--manual-restore-sha256", manual_sha,
            "--terminal-report", str(inputs["terminal-report"]), "--terminal-sha256", _sha(p.terminal),
            "--operation-id", "73000000-2222-4222-8222-222222222222", "--actor", "governed-fixture", "--reason", "exact raw preservation"]
        assert d.ack.main(d, ["ack-review", *args, *legacy_args]) == 0
        preview_bytes = (operation / "ack-review.json").read_bytes()
        preview = json.loads(preview_bytes)
        assert preview["anchors"]["readers"]["historical"]["revision"] == historical_revision
        assert preview["anchors"]["readers"]["current"]["revision"] == current_revision
        assert preview["anchors"]["readers"]["historical"]["rawSha256"] == history["hashes"]["raw"]
        assert preview["anchors"]["readers"]["current"]["rawSha256"] == _sha((root / d.FILES["raw"]).read_bytes())
        readers = preview["anchors"]["readers"]
        for role in ("hz", "hub"):
            assert readers["historical"][role + "EngineRevision"] == engine_revision
            assert readers["current"][role + "NodeRevision"] == current_revision
        assert readers["current"]["hzEngineRevision"] == engine_revision
        assert readers["current"]["hubEngineRevision"] == current_revision
        assert preview["anchors"]["owners"]["captured"] != preview["anchors"]["owners"]["current"]
        register_args = ["acknowledge", *args, *legacy_args, "--ack-review-sha256", _sha(preview_bytes),
            "--acknowledgement-sha256", preview["acknowledgementSha256"]]
        # A separate actual PG session holds the campaign row read by 0267's
        # FOR SHARE NOWAIT. Before releasing, independently reacquire both job
        # rows and prove there was no insertion after the rollback(s).
        holder_code = r'''
import { createRequire } from "node:module";
import { once } from "node:events";
const postgres=createRequire(process.argv[1])("postgres"), [hz,hub]=process.argv.slice(2);
if (![hz,hub].every(name=>/^raw_owner_[a-f0-9]{32}$/.test(name))) throw Error();
const db=postgres(process.env.DATABASE_URL,{max:1,onnotice:()=>{},connection:{statement_timeout:"5s"}});
try {
 await db.begin(async tx=>{
  await tx.unsafe('SELECT id FROM "' + hub + '".sim_campaigns FOR UPDATE');
  const release=once(process.stdin,"data");
  process.stdout.write('{"locked":true}\n');
  await release;
  for (const name of [hz,hub]) await tx.unsafe('SELECT id FROM "' + name + '".sim_jobs FOR UPDATE NOWAIT');
  if ((await tx.unsafe('SELECT id FROM "' + hub + '".raw_interrupted_custody_acknowledgements')).length) throw Error();
 });
 process.stdout.write('{"released":true}\n');
} finally { await db.end({timeout:2}); process.stdin.destroy(); }
'''
        command = [shutil.which("node"), "--input-type=module", "-e", holder_code, str(root / "packages/db/package.json"),
            p.fixture_schemas["hz"], p.fixture_schemas["hub"]]
        pause = d.ack.retry_pause
        with d.host.child(command) as holder, monkeypatch.context() as adapter:
            def bound():
                return d.host.Deadline(int((time.time() + 15) * 1000))
            assert d.host.read_frame(holder.stdout, bound()) == {"locked": True}
            def release_campaign():
                assert not transport.locked and not p.source_peer.held and p.events[-1] == "source:finish"
                d.host.write_bytes(holder.stdin, b"release\n", bound())
                assert d.host.read_frame(holder.stdout, bound()) == {"released": True}
                d.host.finish(holder, bound())
            def checked_pause(deadline):
                assert not transport.locked and not p.source_peer.held and p.events[-1] == "source:finish"
                transport.pauses += 1
                assert transport.rolled_back == transport.pauses == transport.registered
                if partial or watchdog:
                    release_campaign()
                pause(deadline)
            adapter.setattr(d.ack, "retry_pause", checked_pause)
            transport.paired = 0
            if not partial and not watchdog:
                # Exercise the controller's failure paths against real, already
                # rolled-back registrations. Corrupt only the final reply on
                # one leg at a time. No ambiguous response may start a retry.
                flow, node_ask, source_ask = d.ack.acknowledgement_flow, NodePeer.ask, p.source_peer.ask
                def check_refusals(*inputs):
                    for fault in ("wrong-certificate", "hz-release", "native-release", "busy"):
                        with monkeypatch.context() as inject:
                            def peer_reply(peer, request):
                                reply = node_ask(peer, request)
                                if request["op"] == "ack-register":
                                    if fault == "wrong-certificate":
                                        return {**reply, "terminalStageSha256": "0" * 64}
                                    if fault == "busy":
                                        raise d.OperatorFailure("hub-ack", "busy")
                                if fault == "hz-release" and request["op"] == "release":
                                    return {"released": False}
                                return reply
                            def source_reply(request):
                                reply = source_ask(request)
                                if fault == "native-release" and request["op"] == "finish" and transport.registered:
                                    return {**reply, "released": False}
                                return reply
                            inject.setattr(NodePeer, "ask", peer_reply)
                            inject.setattr(p.source_peer, "ask", source_reply)
                            inject.setattr(d.ack, "retry_pause", lambda _: pytest.fail("retried uncertain response"))
                            with pytest.raises(d.OperatorFailure) as refused:
                                flow(*inputs)
                            assert transport.registered == transport.rolled_back == 1
                            assert not transport.locked and not p.source_peer.held
                            assert refused.value.reason == {"wrong-certificate": "not-eligible", "busy": "busy"}.get(
                                fault, "ack-release-unconfirmed")
                            transport.paired = transport.registered = transport.rolled_back = 0
                            transport.stages.clear()
                    return flow(*inputs)
                adapter.setattr(d.ack, "acknowledgement_flow", check_refusals)
                with pytest.raises(d.OperatorFailure) as exhausted:
                    d.ack.main(d, register_args)
                adapter.setattr(d.ack, "acknowledgement_flow", flow)
                assert exhausted.value.frame() == {"error": d.ERROR_KIND, "phase": "hub-ack", "reason": "ack-nowait-exhausted"}
                assert transport.rolled_back == transport.registered == len(transport.stages) == 5
                assert transport.pauses == 4 and transport.paired == 12
                assert not (operation / "acknowledgement.json").exists()
                release_campaign()
            assert d.ack.main(d, register_args) == 0
            assert transport.registered == len(transport.stages) == (2 if partial or watchdog else 6)
            assert transport.paired == (6 if partial or watchdog else 16)
            assert transport.rolled_back == (1 if partial or watchdog else 5)
        acknowledgement_bytes = (operation / "acknowledgement.json").read_bytes()
        assert b"terminalStage" not in preview_bytes + acknowledgement_bytes
        assert b"raw-fixture-private-" not in preview_bytes + acknowledgement_bytes
        acknowledgement = json.loads(acknowledgement_bytes)
        assert d.ack.main(d, register_args) == 0
        assert (operation / "acknowledgement.json").read_bytes() == acknowledgement_bytes
        p.operation.rename(tmp_path / "old-controller-files-unavailable")
        p.source.rename(p.source.with_name(p.source.name + "-unavailable"))
        downloads = p.client.downloads
        restore_operation = tmp_path / "registered-restore-operation"
        restore_args = ["restore-acknowledgement", *args]
        restore_args[restore_args.index(str(operation))] = str(restore_operation)
        restore_args += ["--acknowledgement-id", acknowledgement["id"], "--acknowledgement-sha256", acknowledgement["acknowledgementSha256"]]
        assert d.ack.main(d, restore_args) == 0
        result = json.loads(next(restore_operation.glob("registered-restore-*.json")).read_bytes())
        assert p.client.downloads > downloads and len(p.client.objects) == 3
        assert result["verification"]["restoredFiles"] == len(p.files)
        assert result["verification"]["verifiedLinks"] == (1 if partial else 2)
        restored = Path(result["restoreDirectory"])
        assert restored.is_dir() and not any(path.is_symlink() for path in restored.rglob("*"))
        if watchdog:
            assert any(name.endswith(".tmp") for name in p.files)
            for name, body in p.files.items():
                assert (restored / "files" / name).read_bytes() == body
        assert result["authorizesCleanup"] is result["authorizesPublication"] is result["authorizesReplay"] is False
        # A local prior success cannot cover changed Google bytes: repeat the
        # SAME registered generation while old workspaces remain unavailable.
        archive_ref = acknowledgement["anchors"]["objects"]["archive"]
        identity = (archive_ref["bucket"], archive_ref["key"])
        original_object = p.client.objects[identity]
        p.client.objects[identity] = replace(original_object, data=original_object.data[:-1] + bytes([original_object.data[-1] ^ 1]))
        corrupt_args = list(restore_args)
        corrupt_args[corrupt_args.index(str(restore_operation))] = str(tmp_path / "corrupt-registered-restore")
        with pytest.raises(ValueError):
            d.ack.main(d, corrupt_args)
        assert len(p.client.objects) == 3
        p.client.objects[identity] = original_object
        wrong_ack = list(restore_args)
        wrong_ack[wrong_ack.index(str(restore_operation))] = str(tmp_path / "wrong-registered-anchor")
        wrong_ack[-1] = "f" * 64
        with pytest.raises(d.OperatorFailure):
            d.ack.main(d, wrong_ack)
    finally:
        # Only the two random schemas created by this governed fixture. The
        # disposable server belongs to Coordinator; no shared fixture rows.
        if p.fixture_schemas:
            cleanup = 'import {createRequire} from "node:module";const require=createRequire(process.cwd()+"/packages/db/package.json"),postgres=require("postgres");const names=JSON.parse(await new Promise(r=>{let s="";process.stdin.on("data",x=>s+=x);process.stdin.on("end",()=>r(s))}));const db=postgres(process.env.DATABASE_URL,{onnotice:()=>{}});try{for(const n of names){if(!/^raw_owner_[a-f0-9]{32}$/.test(n))throw Error();await db.unsafe(`DROP SCHEMA "${n}" CASCADE`)}}finally{await db.end()}'
            subprocess.run([shutil.which("node"), "--input-type=module", "-e", cleanup], cwd=root,
                input=json.dumps(list(p.fixture_schemas.values())), text=True, capture_output=True, check=True, timeout=30)


@pytest.mark.parametrize("fault", ["active", "missing lock", "missing submission", "wrong dispatch", "wrong namespace", "wrong request", "mounted", "authorization mismatch", "worker campaign mismatch", "hub campaign missing", "hub generation mismatch", "signed owner mismatch", "owner race", "producer race", "identity race", "record inode race"])
def test_raw_manual_driver_refuses_closed_owner_and_source_drift_without_seal(tmp_path, monkeypatch, fault):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    review = p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
    if fault == "active":
        p.process_ids.append(1234)
    elif fault == "missing lock":
        (p.source / ".execute.lock").unlink()
    elif fault == "missing submission":
        (p.submission / ".submission-accepted.json").unlink()
    elif fault == "wrong dispatch":
        (p.submission / ".submission-dispatching.json").write_text(json.dumps({"version": 1, "state": "dispatching", "job_id": p.source.name, "request_sha256": "0" * 64}))
    elif fault == "wrong namespace":
        p.namespace["boot_id"] = "different-producer"
    elif fault == "wrong request":
        value = json.loads((p.source / "request.json").read_text())
        value["chord_lengths"] = [13]
        (p.source / "request.json").write_text(json.dumps(value))
    elif fault == "mounted":
        monkeypatch.setattr(p.driver.native, "reject_mounts", lambda *a: (_ for _ in ()).throw(ValueError("same-device bind mount")))
    elif fault == "owner race":
        p.owner_peers[1].changed = True
    elif fault == "authorization mismatch":
        p.owner_peers[1].value["authorizationSha256"] = "0" * 64
    elif fault == "worker campaign mismatch":
        p.owner_peers[0].value["localCampaignId"] = "90000000-2222-4222-8222-222222222222"
    elif fault == "hub campaign missing":
        p.owner_peers[1].value["campaignOwner"] = None
    elif fault == "hub generation mismatch":
        p.owner_peers[1].value["campaignOwner"]["generationId"] = "90000000-2222-4222-8222-222222222222"
    elif fault == "signed owner mismatch":
        p.owner_peers[1].value["assignmentOwner"] = {**p.owner_peers[1].value["assignmentOwner"], "epochId": "90000000-2222-4222-8222-222222222222"}
    else:
        capture = p.source_peer.capture
        def race(*args, **kwargs):
            result = capture(*args, **kwargs)
            if fault == "producer race":
                p.process_ids.append(1234)
            elif fault == "record inode race":
                path = p.source / "runtime.json"
                original = path.read_bytes()
                path.unlink()
                path.write_bytes(original)
            else:
                (p.source / ".publication.lock").unlink()
                (p.source / ".publication.lock").touch()
            return result
        monkeypatch.setattr(p.source_peer, "capture", race)
    with pytest.raises((ValueError, AssertionError, FileNotFoundError)):
        p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation, reviewed=review)
    assert not (p.operation / "capture.json").exists()
    assert p.client.objects == {} and not p.locked


@pytest.mark.parametrize("fault", [
    "live pid", "process", "missing process list", "wrong phase", "fresh progress", "late heartbeat",
    "stop before failure", "cancel fence", "unpaired stop", "changed signed result", "wrong message",
    "not failed", "polar", "wrong case", "wrong angle", "wrong engine", "missing time field", "changed frame",
    "duplicate entry", "unlisted file", "extra angle", "final archive", "two partials", "foreign blob",
    "complete temporary", "trailing temporary", "empty prefix",
])
def test_raw_watchdog_review_fails_closed(tmp_path, monkeypatch, fault):
    p = _raw_driver_fixture(tmp_path, monkeypatch, watchdog=True)
    evidence = p.source / "cases/c12_u34/a0/evidence"
    manifest = evidence / "evidence_manifest.json"
    blob = next(evidence.glob(".engine_evidence.*.tmp"))
    def update(path, **values):
        path.write_text(json.dumps({**json.loads(path.read_bytes()), **values}))
    heartbeat = p.source / "runtime.json"
    terminal = json.loads(p.terminal)
    if fault == "live pid":
        update(heartbeat, worker_pid=os.getpid())
    elif fault == "process":
        p.process_ids.append(10001)
    elif fault == "missing process list":
        value = json.loads(heartbeat.read_bytes())
        del value["processes"]
        heartbeat.write_text(json.dumps(value))
    elif fault == "wrong phase":
        update(heartbeat, phase="solving_urans")
    elif fault == "fresh progress":
        update(heartbeat, last_progress_at="2026-01-01T10:00:02Z")
    elif fault == "late heartbeat":
        update(heartbeat, heartbeat_at="2026-01-01T10:00:05Z")
    elif fault in ("stop before failure", "cancel fence", "unpaired stop"):
        if fault == "stop before failure":
            p.stop["observed_at"] = "2026-01-01T10:00:02Z"
        elif fault == "cancel fence":
            (p.source / "cancelled").write_text("cancelled")
            p.stop["fence"] = "cancel_marker"
        else:
            p.owner_peers[1].value["stopProof"] = {**p.stop, "execution_stopped": False}
        terminal["stopProof"] = p.stop
    elif fault == "changed signed result":
        terminal["result"]["message"] = "different terminal"
    elif fault == "wrong message":
        for key in ("status", "result"):
            terminal[key]["message"] = "stalled in postprocessing — no progress for 21m"
            update(p.source / (key + ".json"), message=terminal[key]["message"])
    elif fault in ("not failed", "polar"):
        terminal["result"].update({"state": "completed"} if fault == "not failed" else {"polars": [{"points": []}]})
        update(p.source / "result.json", **terminal["result"])
    elif fault == "wrong case":
        update(manifest, postPath="/data/airfoilfoam/jobs/another-job/cases/c12_u34/transient_a0")
    elif fault == "wrong angle":
        update(manifest, aoaDeg=3)
    elif fault == "wrong engine":
        update(manifest, engine={"build_id": "different"})
    elif fault == "missing time field":
        (evidence / "time_directories/0.25/U").unlink()
    elif fault == "changed frame":
        frame = evidence / "frames/T/f0000.png"
        frame.write_bytes(b"x" * frame.stat().st_size)
    elif fault == "duplicate entry":
        rows = json.loads(manifest.read_bytes())["files"]
        update(manifest, files=[rows[0], rows[0], rows[2]])
    elif fault == "unlisted file":
        (evidence / "openfoam/unknown").write_bytes(b"unexpected")
    elif fault == "extra angle":
        (evidence.parent.parent / "transient_a1").mkdir()
    elif fault == "final archive":
        (evidence / "engine_evidence.tar.zst").write_bytes(blob.read_bytes())
    elif fault == "two partials":
        blob.with_name(blob.name.replace("01234567", "11234567")).write_bytes(blob.read_bytes())
    elif fault in ("complete temporary", "trailing temporary"):
        complete = zstandard.ZstdCompressor().compress(b"already complete")
        blob.write_bytes(complete + (b"tail" if fault == "trailing temporary" else b""))
    elif fault == "empty prefix":
        blob.write_bytes(blob.read_bytes()[:8])
    else:
        blob.write_bytes(b"foreign bytes")
    with pytest.raises(p.driver.OperatorFailure):
        p.driver.collect(p.package, p.servers, p.raw, p.pins, p.module.canonical(terminal), p.operation)
    assert not p.source_peer.held and not p.locked and not p.client.objects
    assert not list(p.operation.iterdir()) and "source:stream" not in p.events


def test_raw_manual_driver_refuses_same_device_bind_mount_and_unknown_mesh_closure(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch, partial=True)
    original = Path.read_text
    def mounts(path, *args, **kwargs):
        if str(path) == "/proc/self/mountinfo":
            return f"123 1 0:40 / {p.source}/cases rw - ext4 /dev/fixture rw\n"
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", mounts)
    with pytest.raises(ValueError, match="mounted native source"):
        p.driver.native.reject_mounts(p.source.parent.parent, p.source)
    monkeypatch.setattr(Path, "read_text", original)
    inventory = p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)
    changed = deepcopy(p.scope)
    changed["selection"]["roots"].append("meshes/unrelated")
    with pytest.raises(ValueError):
        p.driver.review_inventory(changed, inventory)


def test_raw_manual_stream_protocol_keeps_coalesced_tar_and_next_frame(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb", buffering=0) as source, os.fdopen(write_fd, "wb", buffering=0) as output:
        output.write(b'{"envelopeBytes":10}\n0123456789{"done":true}\n')
        deadline = p.driver.host.Deadline()
        assert p.driver.frame_read(source, deadline) == {"envelopeBytes": 10}
        destination = io.BytesIO()
        got = p.driver.transfer(source, destination, 10, deadline)
        assert destination.getvalue() == b"0123456789" and got["envelopeBytes"] == 10
        assert p.driver.frame_read(source, deadline) == {"done": True}


def test_raw_compressed_capture_uses_actual_controller_and_host_relay_without_source_files(tmp_path, monkeypatch):
    import random
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(p.module, "PARALLEL_GZIP_MIN_BYTES", 1)
    extra = p.source / "cases/c12_u34/transient_a0/0.25/binary-field"
    body = random.Random(123).randbytes(2 * 1024**2 + 180_000)
    extra.write_bytes(body)
    p.files[extra.relative_to(p.source).as_posix()] = body
    p = _raw_encode(p, tmp_path)
    before = {path.relative_to(p.source).as_posix(): p.module.base._identity(path.lstat()) for path in p.source.rglob("*")}
    deadline = p.driver.host.Deadline()
    errors = []
    with ExitStack() as stack:
        def pipe():
            a, b = os.pipe()
            return (stack.enter_context(os.fdopen(a, "rb", buffering=0)), stack.enter_context(os.fdopen(b, "wb", buffering=0)))
        request_read, request_write = pipe()
        engine_read, engine_write = pipe()
        controller_read, controller_write = pipe()
        def engine():
            try:
                message = p.driver.frame_read(request_read, deadline)
                assert message["op"] == "stream" and message["inventorySha256"] == p.inventory_sha256
                p.driver.frame_send(engine_write, p.driver.capture_header(p.proof["streamBytes"]), deadline)
                proof = p.module.stream_capture(p.source, p.raw, p.inventory,
                    p.driver.CaptureOutput(engine_write, deadline), pins=p.pins,
                    inventory_sha256=p.inventory_sha256, authority=p.authority)
                p.driver.frame_send(engine_write, {"complete": proof}, deadline)
            except BaseException as error:
                errors.append(error)
            finally:
                engine_write.close()
        def relay():
            try:
                proof = p.driver.receive_capture(engine_read, p.driver.CaptureOutput(controller_write, deadline),
                    p.proof["streamBytes"], deadline, relay=controller_write)
                p.driver.frame_send(controller_write, {"complete": proof}, deadline)
            except BaseException as error:
                errors.append(error)
            finally:
                controller_write.close()
        threads = [threading.Thread(target=engine), threading.Thread(target=relay)]
        for thread in threads:
            thread.start()
        peer = object.__new__(p.driver.Remote)
        peer.process = SimpleNamespace(stdin=request_write, stdout=controller_read)
        peer.deadline = deadline
        output = io.BytesIO()
        result = peer.capture(base64.b64encode(p.inventory).decode(), p.inventory_sha256, output,
                              stream_bytes=p.proof["streamBytes"])
        for thread in threads:
            thread.join(timeout=5)
            assert not thread.is_alive()
        assert not errors
    assert result == p.proof and output.getvalue() == p.archive.read_bytes()
    assert len(output.getvalue()) > p.driver.CHUNK_BYTES  # Crosses multiple compressed-frame boundaries.
    assert before == {path.relative_to(p.source).as_posix(): p.module.base._identity(path.lstat()) for path in p.source.rglob("*")}


@pytest.mark.parametrize("fault", ["header", "chunk zero", "chunk big", "proof digest", "proof size", "proof format", "truncated", "missing complete"])
def test_raw_compressed_capture_frames_refuse_drift_without_a_seal(tmp_path, monkeypatch, fault):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    p = _raw_encode(p, tmp_path)
    header = p.driver.capture_header(p.proof["streamBytes"])
    payload, proof = p.archive.read_bytes(), dict(p.proof)
    chunk = {"chunkBytes": len(payload)}
    if fault == "header":
        header["streamBytes"] += 1
    elif fault == "chunk zero":
        chunk["chunkBytes"] = 0
    elif fault == "chunk big":
        chunk["chunkBytes"] = p.driver.CHUNK_BYTES + 1
    elif fault == "proof digest":
        proof["envelopeSha256"] = "0" * 64
    elif fault == "proof size":
        proof["envelopeBytes"] += 1
    elif fault == "proof format":
        proof["envelopeFormat"] = "raw-interrupted-ustar-v1"
    wire = p.driver.host.canonical(header) + b"\n" + p.driver.host.canonical(chunk) + b"\n" + payload
    if fault == "truncated":
        wire = wire[:-1]
    elif fault != "missing complete":
        wire += p.driver.host.canonical({"complete": proof}) + b"\n"
    path = tmp_path / "private-wire"
    path.write_bytes(wire)
    with path.open("rb") as source, pytest.raises(ValueError):
        p.driver.receive_capture(source, io.BytesIO(), p.proof["streamBytes"], p.driver.host.Deadline())
    assert not p.client.objects and not (p.operation / "capture.json").exists()


def test_raw_manual_driver_will_not_wait_for_busy_native_execution_or_create_missing_fences(tmp_path, monkeypatch):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    with (p.source / ".execute.lock").open("rb") as producer:
        fcntl.flock(producer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(p.driver.OperatorFailure) as busy:
            p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
        assert busy.value.reason == "busy"
    (p.source / "cancelled").unlink()
    (p.submission / ".submission-cancelled.json").unlink()
    with pytest.raises(ValueError):
        p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
    assert not (p.source / "cancelled").exists()
    assert not (p.submission / ".submission-cancelled.json").exists()


@pytest.mark.parametrize("fault", ["other job", "sibling case", "dot escape", "missing mesh", "other absolute", "wrong target suffix", "wrong source suffix", "special", "uppercase recipe"])
def test_raw_absolute_mesh_metadata_refuses_foreign_or_missing_links_at_every_boundary(tmp_path, monkeypatch, fault):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch, partial=True, real_links=True), tmp_path)
    inventory = json.loads(p.inventory)
    row = next(r for r in inventory["entries"] if r["kind"] == "symlink")
    original_path, original_target = row["path"], row["target"]
    prefix = "/data/airfoilfoam/jobs/" + p.source.name + "/"
    if fault == "other job":
        row["target"] = row["target"].replace(p.source.name, "90000000-2222-4222-8222-222222222222")
    elif fault == "sibling case":
        row["target"] = prefix + "cases/c12_u34/transient_a2/constant/polyMesh"
    elif fault == "dot escape":
        row["target"] = row["target"].replace("/constant/", "/constant/../constant/")
    elif fault == "missing mesh":
        row["target"] = row["target"].replace("6" * 64, "7" * 64)
    elif fault == "other absolute":
        row["target"] = "/etc/hosts"
    elif fault == "wrong target suffix":
        row["target"] += "/faces"
    elif fault == "wrong source suffix":
        row["path"] += "Wrong"
    elif fault == "special":
        row["target"] = row["target"].replace("/meshes/", "//meshes/")
    else:
        row["target"] = row["target"].replace("6" * 64, "A" * 64)
    bad = p.module.canonical(inventory)
    pin = p.module.sha(bad)
    source_link = p.source / original_path
    source_link.unlink()
    (p.source / row["path"]).symlink_to(row["target"])
    with pytest.raises(ValueError):
        p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)
    (p.source / row["path"]).unlink()
    source_link.symlink_to(original_target)
    with pytest.raises(ValueError):
        p.module.encode(p.source, p.raw, bad, tmp_path / "must-not-encode", pins=p.pins,
                        inventory_sha256=pin, authority=p.authority)
    with pytest.raises(ValueError):
        p.module.restore(p.archive, p.raw, bad, tmp_path / "must-not-restore", pins=p.pins,
            inventory_sha256=pin, envelope_sha256=p.proof["envelopeSha256"], envelope_bytes=p.proof["envelopeBytes"], stream_sha256=p.proof["streamSha256"], stream_bytes=p.proof["streamBytes"], authority=p.authority)
    with pytest.raises(ValueError):
        p.module.copy_to_google(p.archive, p.raw, bad, pins=p.pins, inventory_sha256=pin,
            envelope_sha256=p.proof["envelopeSha256"], envelope_bytes=p.proof["envelopeBytes"], stream_sha256=p.proof["streamSha256"], stream_bytes=p.proof["streamBytes"], authority=p.authority, cloud=p.cloud)
    assert not p.client.objects

    # Even an internally checksummed, independently pinned private cloud object
    # may contain unsafe link metadata. Rebuild only this synthetic outer tar;
    # original source bytes are unchanged and no canonical evidence is made.
    forged = tmp_path / "forged.raw-forensic.tar.gz"
    stream = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(_raw_plain_stream(p)), mode="r:") as source, tarfile.open(fileobj=stream, mode="w", format=tarfile.USTAR_FORMAT) as destination:
        for member in source:
            body = bad if member.name == p.module.INVENTORY else source.extractfile(member).read()
            member.size = len(body)
            destination.addfile(member, io.BytesIO(body))
    forged.write_bytes(_raw_gzip_bytes(stream.getvalue()))
    forged.chmod(0o400)
    forged_proof = {**p.proof, "inventorySha256": pin,
                    "streamSha256": p.module.sha(stream.getvalue()), "streamBytes": len(stream.getvalue()),
                    "envelopeSha256": p.module.sha(forged.read_bytes()), "envelopeBytes": forged.stat().st_size}
    metadata = p.module.cloud_metadata(p.pins, pin, forged_proof)
    with p.cloud(p.scope) as store:
        key = f'{p.module.PREFIX}/{p.pins["scopeSha256"]}/{forged_proof["envelopeSha256"]}.tar.gz'
        remote = p.module._remote(store, forged, key, metadata)
        verification = {**forged_proof, "restoredFiles": len(p.files), "verifiedLinks": 1}
        receipt = {"schemaVersion": 2, "purpose": p.module.PURPOSE, "pins": p.pins,
                   "inventorySha256": pin, "object": remote, "verification": verification,
                   "authorizesRegistration": False, "authorizesCleanup": False}
        proof_bytes = p.module.canonical(receipt)
        proof_file = tmp_path / "forged-proof.json"
        proof_file.write_bytes(proof_bytes)
        proof_file.chmod(0o400)
        ref = p.module._remote(store, proof_file,
            f'{p.module.PREFIX}/{p.pins["scopeSha256"]}/{p.module.sha(proof_bytes)}.json', metadata)
        receipt_bytes = p.module.canonical({**receipt, "proofObject": ref})
    with pytest.raises(ValueError):
        p.module.restore_from_google(receipt_bytes, receipt_sha256=p.module.sha(receipt_bytes), scope_bytes=p.raw,
            inventory_bytes=bad, pins=p.pins, inventory_sha256=pin, destination=tmp_path / "must-not-cloud-restore",
            authority=p.authority, cloud=p.cloud)
    assert not (tmp_path / "must-not-cloud-restore").exists()


@pytest.mark.parametrize("fault", [None, "metadata account", "sdk account", "key credentials", "configured bucket", "credential override"])
def test_raw_manual_cloud_checks_actual_sdk_workload_account_and_deployment_bucket(tmp_path, monkeypatch, fault):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    from google.auth.compute_engine.credentials import Credentials
    import urllib.request
    account = p.servers["hub"]["account"]
    credentials = Credentials(service_account_email=account if fault != "sdk account" else "other@synthetic-project.iam.gserviceaccount.com")
    monkeypatch.setattr(Credentials, "refresh", lambda *a, **k: None)
    p.client._credentials = object() if fault == "key credentials" else credentials
    with p.cloud(p.scope) as store:
        monkeypatch.setattr(p.module.base, "_configured_store", lambda work: store)
    class Response:
        status = 200
        headers = {"Metadata-Flavor": "Google"}
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def read(self, size):
            return (account if fault != "metadata account" else "other@synthetic-project.iam.gserviceaccount.com").encode()
    class Metadata:
        def open(self, request, timeout):
            assert request.full_url == "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email"
            assert request.get_header("Metadata-flavor") == "Google" and timeout == 5
            return Response()
    monkeypatch.setattr(urllib.request, "build_opener", lambda *a: Metadata())
    for key in ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT", "CLOUDSDK_AUTH_ACCESS_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    if fault == "configured bucket":
        monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "unapproved-bucket")
    if fault == "credential override":
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/synthetic/never-read-key.json")
    if fault is None:
        with p.driver.cloud_binding(p.servers["hub"], tmp_path) as bound:
            assert bound is store
    else:
        with pytest.raises(ValueError):
            with p.driver.cloud_binding(p.servers["hub"], tmp_path):
                pytest.fail("unapproved cloud identity was admitted")
    assert p.client.objects == {}


def test_raw_forensic_stream_matches_offline_envelope_without_source_writes(tmp_path, monkeypatch):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch, partial=True), tmp_path)
    original = p.archive.read_bytes()
    assert original == _raw_gzip_bytes(_raw_plain_stream(p))  # Keep the serial path for small captures.
    def forbidden(*args, **kwargs):
        pytest.fail("stream capture must create no scratch files")
    monkeypatch.setattr(p.module.tempfile, "TemporaryDirectory", forbidden)
    output = io.BytesIO()
    proof = p.module.stream_capture(p.source, p.raw, p.inventory, output, pins=p.pins,
        inventory_sha256=p.inventory_sha256, authority=p.authority)
    assert output.getvalue() == original
    assert proof == p.proof
    # The private bootstrap uses these SAME reviewed bytes/dependencies in
    # memory, without installing helper files on a source server.
    namespace = {"__name__": "_in_memory_capture", "_pinned_raw_contract": p.module.base}
    path = Path(__file__).parents[1] / "scripts/deploy/raw_interrupted_forensic.py"
    exec(compile(path.read_bytes(), str(path), "exec"), namespace)
    second = io.BytesIO()
    assert namespace["stream_capture"](p.source, p.raw, p.inventory, second, pins=p.pins,
        inventory_sha256=p.inventory_sha256, authority=p.authority) == proof
    assert second.getvalue() == original


def test_raw_forensic_compression_has_independent_deterministic_pins_and_preserves_every_original(tmp_path, monkeypatch):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch, large=True, real_links=True), tmp_path)
    original = p.archive.read_bytes()
    assert original[:10] == p.module.GZIP_HEADER
    assert p.proof["envelopeFormat"] == p.module.FORMAT
    assert p.proof["envelopeSha256"] == _sha(original)
    plain = _raw_plain_stream(p)
    assert p.proof["streamSha256"] == _sha(plain)
    assert p.proof["streamBytes"] == len(plain) == p.module.stream_size(p.raw, p.inventory)
    assert p.proof["envelopeBytes"] < p.proof["streamBytes"] // 10  # Deliberately repetitive fixture, no real-data ratio gate.
    assert p.module.PREFIX.endswith("/raw-interrupted/v2")
    for path in p.source.rglob("*"):
        if not path.is_symlink():
            os.utime(path, (123456789, 123456789))
    output = io.BytesIO()
    assert p.module.stream_capture(p.source, p.raw, p.inventory, output, pins=p.pins,
        inventory_sha256=p.inventory_sha256, authority=p.authority) == p.proof
    assert output.getvalue() == original
    with tarfile.open(fileobj=io.BytesIO(plain), mode="r:") as tar:
        assert tar.extractfile(p.module.INVENTORY).read() == p.inventory
        for name in p.files:
            assert tar.extractfile("files/" + name).read() == (p.source / name).read_bytes()


@pytest.mark.parametrize("residual", [0, 1])
def test_raw_parallel_deflate_is_bounded_and_independent_of_writes_and_completion_order(tmp_path, monkeypatch, residual):
    import random
    import zlib

    raw = _raw_forensic(tmp_path, monkeypatch).module
    monkeypatch.setattr(raw, "PARALLEL_GZIP_MIN_BYTES", 1)
    block_size = raw.DEFLATE_BLOCK_BYTES
    assert (block_size, raw.DEFLATE_WORKERS, raw.DEFLATE_IN_FLIGHT) == (1024**2, 4, 8)
    # A match straddling a boundary requires the actual previous window.
    history = random.Random(123).randbytes(32768)
    match = history[-16384:]
    assert len(raw._deflate_block(match, history, True)) < len(raw._deflate_block(match, b"", True)) // 10
    data = b"".join(bytes([n]) + match + bytes(block_size - 49153) + history for n in range(10)) + b"!" * residual
    reference = io.BytesIO()
    with raw._gzip_writer(reference, len(data)) as write:
        assert write(data) == len(data)

    # Hold the first result until a later block has finished and the queue
    # is full. Count outstanding futures, including completed but unspent ones.
    full, later = threading.Event(), threading.Event()
    submitted, emitted = [], []
    compress = raw._deflate_block
    def reorder(block, previous, final):
        if block[0] == 0:
            assert later.wait(10) and full.wait(10)
        result = compress(block, previous, final)
        if block[0] == 1:
            later.set()
        return result
    class Pool(raw.ThreadPoolExecutor):
        def submit(self, fn, *args):
            future = super().submit(fn, *args)
            submitted.append(future)
            assert len(submitted) - len(emitted) <= 8
            if len(submitted) == 8:
                full.set()
            return future
    class Sink(io.BytesIO):
        def write(self, block):
            if self.tell() and len(emitted) < len(submitted):
                emitted.append(len(block))
            return super().write(block)
    monkeypatch.setattr(raw, "ThreadPoolExecutor", Pool)
    monkeypatch.setattr(raw, "_deflate_block", reorder)
    sink = Sink()
    with raw._gzip_writer(sink, len(data)) as write:
        for offset in range(0, len(data), 65537):
            part = data[offset:offset + 65537]
            assert write(part) == len(part)
    assert len(emitted) == len(submitted) == 10 + residual
    assert full.is_set() and later.is_set() and all(f.done() for f in submitted)
    assert sink.getvalue() == reference.getvalue()
    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
    assert decoder.decompress(sink.getvalue()) == data
    assert decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail


def test_raw_parallel_gzip_verifies_one_trailer_across_four_gibibytes(tmp_path, monkeypatch):
    """Cross the incident's first ISIZE wrap without a multi-GiB file or buffer."""
    import zlib
    raw = _raw_forensic(tmp_path, monkeypatch).module
    chunk = bytes(raw.DEFLATE_BLOCK_BYTES)
    remainder = b"final USTAR record".ljust(10240, b"\0")
    total = 2**32 + len(remainder)
    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
    class Sink:
        decoded = 0
        trailer = None
        def write(self, block):
            output = decoder.decompress(block, len(chunk) + 1)
            assert not decoder.unconsumed_tail and not decoder.unused_data
            assert not output or output == (chunk if self.decoded < 2**32 else remainder)
            self.decoded += len(output)
            self.trailer = block
            return len(block)
    sink = Sink()
    with raw._gzip_writer(sink, total) as write:
        for _ in range(2**32 // len(chunk)):
            write(chunk)
        write(remainder)
    assert decoder.eof and sink.decoded == total
    assert len(sink.trailer) == 8 and int.from_bytes(sink.trailer[4:], "little") == len(remainder)


@pytest.mark.parametrize("fault", ["worker", "deadline", "broken-pipe", "short-write"])
def test_raw_parallel_capture_joins_workers_before_releasing_source_on_failure(tmp_path, monkeypatch, fault):
    p = _raw_driver_fixture(tmp_path, monkeypatch)
    raw = p.module
    monkeypatch.setattr(raw, "PARALLEL_GZIP_MIN_BYTES", 1)
    (p.source / "cases/c12_u34/transient_a0/0.25/pressure").write_bytes(b"p" * (10 * 1024**2))
    review = p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation)
    submitted, workers, at_close = [], set(), []
    class Pool(raw.ThreadPoolExecutor):
        def submit(self, fn, *args):
            future = super().submit(fn, *args)
            submitted.append(future)
            return future
    compress = raw._deflate_block
    def fail(block, history, final):
        workers.add(threading.current_thread())
        if fault == "worker" and not history:
            raise RuntimeError("private worker detail")
        return compress(block, history, final)
    class Sink:
        def write(self, data):
            if data == raw.GZIP_HEADER:
                return len(data)
            if fault == "deadline":
                raise TimeoutError()
            if fault == "broken-pipe":
                raise BrokenPipeError()
            return len(data) - 1
    @contextmanager
    def output(path):
        try:
            yield Sink()
        finally:
            at_close.append((p.source_peer.held, bool(p.locked), any(t.is_alive() for t in workers),
                             all(f.done() for f in submitted)))
    monkeypatch.setattr(raw, "ThreadPoolExecutor", Pool)
    monkeypatch.setattr(raw, "_deflate_block", fail)
    monkeypatch.setattr(p.driver, "private_output", output)
    with pytest.raises(p.driver.OperatorFailure) as refused:
        p.driver.collect(p.package, p.servers, p.raw, p.pins, p.terminal, p.operation, reviewed=review)
    assert refused.value.reason == {"deadline": "deadline", "broken-pipe": "transport-closed"}.get(fault, "integrity")
    assert 0 < len(workers) <= 4 and len(submitted) == 8
    assert at_close == [(True, False, False, True)]
    if fault == "worker":
        assert isinstance(submitted[0].exception(), RuntimeError)
    assert not p.source_peer.held and not p.locked and not p.client.objects
    assert not (p.operation / "capture.json").exists()


def test_raw_large_capture_replays_v2_in_both_directions(tmp_path, monkeypatch, capsys):
    """Compare real source snapshots and compression in independent processes.

    Numerical text plus opaque binary content approximates the incident mix.
    Throughput is evidence, never a pass/fail threshold on a shared host.
    """
    import random
    p = _raw_forensic(tmp_path, monkeypatch, real_links=True)
    random_bytes = random.Random(123)
    field = b"".join(b"%.9f\n" % random_bytes.random() for _ in range(78_643))
    for i in range(64):
        path = p.source / f"cases/c12_u34/transient_a0/0.25/field-{i}"
        path.write_bytes(field + random_bytes.randbytes(1024**2 - len(field)))
    inventory = p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)
    approved = p.module.stream_size(p.raw, inventory)
    assert approved >= p.module.PARALLEL_GZIP_MIN_BYTES == 64 * 1024**2
    root = Path(__file__).parents[1]
    script = "scripts/deploy/raw_interrupted_forensic.py"
    old = subprocess.check_output(["git", "show", "4b8c2d29:" + script], cwd=root, timeout=30)
    legacy = type(sys)("legacy_raw_v2")
    legacy._pinned_raw_contract = p.module.base
    exec(compile(old, "<pre-parallel v2>", "exec"), vars(legacy))
    measure = r'''
from contextlib import contextmanager
import importlib.util, json, os, sys, time
from pathlib import Path
job, destination, path = map(Path, sys.argv[1:])
# A fresh interpreter does not inherit tests/conftest.py's candidate path.
# Both codecs load backup-held-hz-evidence.py, which imports evidence_store.
found_before_pin = importlib.util.find_spec("airfoilfoam") is not None
src = path.resolve().parents[2] / "src"
sys.path.insert(0, str(src))
args = json.load(sys.stdin)
raw = {"__file__": str(path), "__name__": "local_snapshot_codec"}
exec(compile(args["writer"], str(path), "exec"), raw)
assert Path(raw["base"].native.__file__).resolve() == src / "airfoilfoam" / "evidence_store.py"
@contextmanager
def fixture(selected):
    assert selected == json.loads(args["scope"])
    yield lambda: True
inventory = args["inventory"].encode()
wall, cpu = time.monotonic(), time.process_time()
with destination.open("xb") as out:
    os.fchmod(out.fileno(), 0o400)
    proof = raw["stream_capture"](job, args["scope"].encode(), inventory, out, pins=args["pins"],
        inventory_sha256=raw["sha"](inventory), authority=fixture)
    out.flush()
    os.fsync(out.fileno())
elapsed, cpu = time.monotonic() - wall, time.process_time() - cpu
rss = next(int(line.split()[1]) for line in Path("/proc/self/status").read_text().splitlines() if line.startswith("VmHWM:"))
print(json.dumps([proof, dict(found_before_pin=found_before_pin, wall_s=elapsed, cpu_s=cpu, peak_kib=rss, stored_bytes=proof["envelopeBytes"],
                              stream_bytes=proof["streamBytes"], mb_s=proof["streamBytes"] / 1e6 / elapsed)]))
'''
    streams = []
    for name, writer, reader in (("serial", old, p.module), ("parallel", (root / script).read_bytes(), legacy)):
        archive = tmp_path / (name + p.module.SUFFIX)
        try:
            run = subprocess.run([sys.executable, "-B", "-c", measure, p.source, archive, root / script],
                input=json.dumps(dict(writer=writer.decode(), scope=p.raw.decode(), inventory=inventory.decode(), pins=p.pins)),
                text=True, capture_output=True, check=True, timeout=120)
        except subprocess.CalledProcessError as error:
            # Only known exception types and frame locations may escape stderr.
            # Never include paths, source lines, arguments or exception text.
            tail = (error.stderr or "")[-4096:]
            kinds = re.findall(r"^(?:[\w.]+\.)?(AssertionError|ForensicCopyRefused|ModuleNotFoundError|ImportError|"
                               r"FileNotFoundError|OSError|PermissionError|RuntimeError|SyntaxError|TypeError|ValueError|"
                               r"AttributeError|KeyError|MemoryError|zlib\.error)(?::|$)", tail, re.MULTILINE)
            frames = re.findall(r'File "(?:[^"\n]*/)?(<string>|raw_interrupted_forensic\.py|'
                                r'backup-held-hz-evidence\.py|evidence_store\.py)", line ([0-9]{1,6})\b', tail)
            pytest.fail(f"{name} capture exited {error.returncode}, stderr kinds={kinds[-2:]} frames={frames[-5:]}",
                        pytrace=False)
        proof, metrics = json.loads(run.stdout)
        with capsys.disabled():
            print("Raw v2 capture", name, json.dumps(metrics, sort_keys=True), flush=True)
        assert proof["streamBytes"] == approved
        streams.append(proof["streamSha256"])
        restored = reader.restore(archive, p.raw, inventory, tmp_path / (name + "-restore"), pins=p.pins,
            inventory_sha256=p.module.sha(inventory), envelope_sha256=proof["envelopeSha256"],
            envelope_bytes=proof["envelopeBytes"], stream_sha256=proof["streamSha256"], stream_bytes=approved,
            authority=p.authority)
        assert restored["restoredFiles"] == 64 + len(p.files) and restored["verifiedLinks"] == 2
        assert restored["authorizesRegistration"] is restored["authorizesCleanup"] is False
    assert streams[0] == streams[1]


@pytest.mark.parametrize("fault", ["concatenated", "trailing", "zero trailer", "truncated", "checksum", "isize", "deflate", "plain TAR",
                                   "mtime", "filename", "stream digest", "stream short", "stream long", "expansion"])
def test_raw_compressed_envelope_refuses_corruption_before_cloud_and_on_fresh_readback(tmp_path, monkeypatch, fault):
    p = _raw_forensic(tmp_path, monkeypatch, partial=True, real_links=True)
    if fault in {"concatenated", "truncated", "checksum", "isize", "deflate"}:
        monkeypatch.setattr(p.module, "PARALLEL_GZIP_MIN_BYTES", 1)
        name = "cases/c12_u34/transient_a3/0.25/p"
        p.files[name] = b"field\n" * 200_000
        (p.source / name).write_bytes(p.files[name])
    p = _raw_encode(p, tmp_path)
    payload = p.archive.read_bytes()
    proof = dict(p.proof)
    if fault == "concatenated":
        payload += _raw_gzip_bytes(b"")
    elif fault == "trailing":
        payload += b"trailing private bytes"
    elif fault == "zero trailer":
        payload += b"\0"
    elif fault == "truncated":
        payload = payload[:-1]
    elif fault == "checksum":
        payload = payload[:-8] + bytes([payload[-8] ^ 1]) + payload[-7:]
    elif fault == "isize":
        payload = payload[:-1] + bytes([payload[-1] ^ 1])
    elif fault == "deflate":
        index = len(payload) // 2
        payload = payload[:index] + bytes([payload[index] ^ 255]) + payload[index + 1:]
    elif fault == "plain TAR":
        payload = _raw_plain_stream(p)
    elif fault == "mtime":
        payload = payload[:4] + b"\1" + payload[5:]
    elif fault == "filename":
        payload = payload[:3] + b"\x08" + payload[4:]
    elif fault == "stream digest":
        proof["streamSha256"] = "0" * 64
    elif fault == "stream short":
        proof["streamBytes"] -= 1
    elif fault == "stream long":
        proof["streamBytes"] += 1
    else:
        expanded = _raw_plain_stream(p) + b"x" * (2 * 1024**2)
        payload = _raw_gzip_bytes(expanded)
        proof["streamSha256"] = _sha(expanded)  # Cannot authorize a larger inventory-derived stream length.
    proof.update(envelopeSha256=_sha(payload), envelopeBytes=len(payload))
    bad = tmp_path / "bad.raw-forensic.tar.gz"
    bad.write_bytes(payload)
    bad.chmod(0o400)
    arguments = dict(pins=p.pins, inventory_sha256=p.inventory_sha256,
        envelope_sha256=proof["envelopeSha256"], envelope_bytes=proof["envelopeBytes"],
        stream_sha256=proof["streamSha256"], stream_bytes=proof["streamBytes"], authority=p.authority)
    with pytest.raises(ValueError):
        p.module.restore(bad, p.raw, p.inventory, tmp_path / "bad-local-restore", **arguments)
    assert not (tmp_path / "bad-local-restore").exists()
    cloud_calls = []
    @contextmanager
    def cloud(scope):
        cloud_calls.append("opened")
        with p.cloud(scope) as store:
            yield store
    with pytest.raises(ValueError):
        p.module.copy_to_google(bad, p.raw, p.inventory, cloud=cloud, **arguments)
    assert not cloud_calls and not p.client.objects
    receipt = _raw_fake_cloud_envelope(p, bad, proof)
    before = p.client.downloads
    with pytest.raises(ValueError):
        _raw_restore(p, receipt, tmp_path / "bad-cloud-restore")
    if fault not in {"stream short", "stream long"}:
        assert p.client.downloads == before + 2  # Reached the proof and corrupt envelope, past metadata checks.
    assert not (tmp_path / "bad-cloud-restore").exists()


def test_raw_forensic_stream_refuses_producer_change_without_sealing(tmp_path, monkeypatch):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch), tmp_path)
    class Changed(io.BytesIO):
        changed = False
        def write(self, data):
            if not self.changed:
                self.changed = True
                (p.source / "meshes/shared/polyMesh/faces").write_bytes(b"new producer bytes")
            return super().write(data)
    with pytest.raises(ValueError):
        p.module.stream_capture(p.source, p.raw, p.inventory, Changed(), pins=p.pins,
            inventory_sha256=p.inventory_sha256, authority=p.authority)


def _raw_restore(p, receipt, destination, **overrides):
    kwargs = dict(receipt_sha256=p.module.sha(receipt), scope_bytes=p.raw, inventory_bytes=p.inventory,
                  pins=p.pins, inventory_sha256=p.inventory_sha256, destination=destination, authority=p.authority, cloud=p.cloud)
    kwargs.update(overrides)
    return p.module.restore_from_google(receipt, **kwargs)


@pytest.mark.parametrize("partial", [False, True])
def test_raw_forensic_complete_operator_journey_keeps_unpublished_bytes_and_link_metadata_only(tmp_path, monkeypatch, partial):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch, partial=partial, large=not partial), tmp_path)
    receipt = _raw_copy(p)
    before = p.client.downloads
    assert _raw_copy(p) == receipt  # Create-only replay still reads ALL remote bytes.
    assert p.client.downloads > before
    assert len(p.client.objects) == 2
    p.archive.unlink()  # Fresh restore cannot use the upload file or local cache.
    restored = _raw_restore(p, receipt, tmp_path / "restored")
    assert restored["authorizesRegistration"] is restored["authorizesCleanup"] is False
    assert restored["restoredFiles"] == len(p.files)
    assert restored["verifiedLinks"] == (1 if partial else 2)
    assert (tmp_path / "restored/forensic_inventory.json").read_bytes() == p.inventory
    assert (tmp_path / "restored/forensic_scope.json").read_bytes() == p.raw
    for name, raw in p.files.items():
        copy = tmp_path / "restored/files" / name
        assert copy.read_bytes() == (p.source / name).read_bytes()
        if raw is not None:
            assert copy.read_bytes() == raw
    for entry in (tmp_path / "restored").rglob("*"):
        assert not entry.is_symlink()
        assert entry.stat().st_mode & 0o777 == (0o700 if entry.is_dir() else 0o400)
    assert any(r["kind"] == "directory" and r["path"].endswith("/empty") for r in json.loads(p.inventory)["entries"])
    assert list((tmp_path / "restored/files").rglob("empty"))
    assert p.authority_calls.count("lock") == p.authority_calls.count("unlock")
    if partial:
        assert b"existing attempt" not in p.inventory
        assert not (tmp_path / "restored/files/cases/c12_u34/a0").exists()
        assert all((p.source / f"cases/c12_u34/a{n}/evidence/engine_evidence.tar.zst").read_bytes().startswith(b"existing attempt") for n in range(3))


@pytest.mark.parametrize("fault", ["scope pin", "binding pin", "unauthenticated", "wrong purpose", "wrong stop", "arbitrary root", "credentials", "external link", "dangling link", "link cycle", "hardlink"])
def test_raw_forensic_refuses_unsafe_or_unauthenticated_source_without_copy(tmp_path, monkeypatch, fault):
    p = _raw_forensic(tmp_path, monkeypatch)
    if fault == "scope pin":
        p.pins["scopeSha256"] = "0" * 64
    elif fault == "binding pin":
        p.pins["bindingSha256"] = "0" * 64
    elif fault == "unauthenticated":
        p.authority = None
    elif fault in {"wrong purpose", "wrong stop", "arbitrary root"}:
        if fault == "wrong purpose":
            p.scope["purpose"] = "complete-evidence"
        elif fault == "wrong stop":
            p.scope["binding"]["stop"]["stoppedEngineJobId"] = "60000000-2222-4222-8222-222222222222"
        else:
            p.scope["selection"]["roots"] = ["settings"]
        p.raw = p.module.canonical(p.scope)
        p.pins["scopeSha256"] = p.module.sha(p.raw)
    elif fault == "credentials":
        (p.source / "cases/.env").write_bytes(b"must never be copied")
    elif fault in {"external link", "dangling link", "link cycle"}:
        target = "/outside/private" if fault == "external link" else "missing" if fault == "dangling link" else "loop"
        (p.source / "cases/loop").symlink_to(target)
    else:
        os.link(p.source / "meshes/shared/polyMesh/faces", p.source / "meshes/shared/polyMesh/copy")
    with pytest.raises((ValueError, OSError)):
        _raw_encode(p, tmp_path)
    assert not p.client.objects
    assert not (tmp_path / "snapshot.raw-forensic.tar.gz").exists()


def test_raw_forensic_rejects_inventory_and_directory_identity_drift(tmp_path, monkeypatch):
    p = _raw_forensic(tmp_path, monkeypatch)
    inventory = p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)
    (p.source / "meshes/shared/polyMesh/faces").write_bytes(b"changed after independent review")
    with pytest.raises(ValueError):
        p.module.encode(p.source, p.raw, inventory, tmp_path / "drift.raw-forensic.tar.gz", pins=p.pins,
                        inventory_sha256=p.module.sha(inventory), authority=p.authority)
    original = p.module.snapshot
    def replaced(root, scope):
        result = original(root, scope)
        if not (tmp_path / "old-job").exists():
            p.source.rename(tmp_path / "old-job")
            p.source.mkdir(mode=0o700)
        return result
    monkeypatch.setattr(p.module, "snapshot", replaced)
    with pytest.raises(ValueError):
        p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)


def test_raw_forensic_checks_byte_budget_before_reading_any_source_file(tmp_path, monkeypatch):
    p = _raw_forensic(tmp_path, monkeypatch)
    monkeypatch.setattr(p.module, "MAX_BYTES", 0)
    def forbidden(*args):
        pytest.fail("over-budget source must not be read")
    monkeypatch.setattr(p.module.base, "_file_digests", forbidden)
    with pytest.raises(ValueError, match="raw bytes exceed bounds"):
        p.module.inspect_source(p.source, p.raw, pins=p.pins, authority=p.authority)


@pytest.mark.parametrize("fault", ["data", "generation", "metadata", "etag", "receipt pin", "source pin", "existing destination", "destination link"])
def test_raw_forensic_cloud_restore_refuses_corruption_wrong_provenance_and_pin_drift(tmp_path, monkeypatch, fault):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch, partial=True), tmp_path)
    receipt = _raw_copy(p)
    ref = json.loads(receipt)["object"]
    stored = p.client.objects[(ref["bucket"], ref["key"])]
    destination = tmp_path / "restore"
    overrides = {}
    if fault == "data":
        stored.data = stored.data[:-1] + bytes([stored.data[-1] ^ 1])
    elif fault == "generation":
        stored.generation += 1
    elif fault == "metadata":
        stored.metadata["purpose"] = "wrong-owner"
    elif fault == "etag":
        download = _FakeBlob.download_to_file
        def changed(blob, file, **kwargs):
            download(blob, file, **kwargs)
            p.client.objects[blob._identity].etag = '"changed-after-download"'
        monkeypatch.setattr(_FakeBlob, "download_to_file", changed)
    elif fault == "receipt pin":
        overrides["receipt_sha256"] = "0" * 64
    elif fault == "source pin":
        overrides["pins"] = {**p.pins, "bindingSha256": "0" * 64}
    elif fault == "existing destination":
        destination.mkdir(mode=0o700)
    else:
        destination.symlink_to(p.source, target_is_directory=True)
    with pytest.raises(ValueError, match="Raw forensic operation refused"):
        _raw_restore(p, receipt, destination, **overrides)
    assert p.archive.exists()
    assert (p.source / "meshes/shared/polyMesh/faces").read_bytes() == p.files["meshes/shared/polyMesh/faces"]


@pytest.mark.parametrize("fault", ["traversal", "symlink", "extra member", "EOF"])
def test_raw_forensic_local_restore_never_follows_archive_links_or_ignores_extra_bytes(tmp_path, monkeypatch, fault):
    p = _raw_encode(_raw_forensic(tmp_path, monkeypatch), tmp_path)
    if fault == "EOF":
        stream = _raw_plain_stream(p) + b"unread trailer"
    else:
        output = io.BytesIO()
        with tarfile.open(fileobj=io.BytesIO(_raw_plain_stream(p)), mode="r:") as source, tarfile.open(fileobj=output, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for index, member in enumerate(source):
                if index == 2 and fault != "extra member":
                    member.name = "../../outside" if fault == "traversal" else member.name
                    if fault == "symlink":
                        member.type, member.linkname, member.size = tarfile.SYMTYPE, "../../outside", 0
                tar.addfile(member, source.extractfile(member) if member.isfile() else None)
            if fault == "extra member":
                tar.addfile(tarfile.TarInfo("unscoped"), io.BytesIO())
        stream = output.getvalue()
    payload = _raw_gzip_bytes(stream)
    bad = tmp_path / "bad.raw-forensic.tar.gz"
    bad.write_bytes(payload)
    bad.chmod(0o400)
    with pytest.raises(ValueError):
        p.module.restore(bad, p.raw, p.inventory, tmp_path / "bad-restore", pins=p.pins,
            inventory_sha256=p.inventory_sha256, envelope_sha256=_sha(payload), envelope_bytes=len(payload),
            stream_sha256=_sha(stream), stream_bytes=len(stream), authority=p.authority)
    assert not (tmp_path / "outside").exists()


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


def _held_unpacked_pair(tmp_path, monkeypatch, *, same_stop=False):
    # Extend the nearest complete held-HZ fixture. The real native all-member
    # reader verifies VTK too, although only expanded OpenFOAM/time files are
    # present locally. No transport/database/lock/credential stand-ins confer
    # deletion authority: each apply still needs its exact plan and callback.
    pair = _held_hz_pair(tmp_path, monkeypatch)
    source = tmp_path / "original"
    manifest = json.loads(pair.manifest_bytes)
    additions = {
        "openfoam/system/controlDict": b"application simpleFoam;\n",
        "time_directories/141/U": b"real stored field fixture\x00\xff\n" * 97,
        "time_directories/141/p": b"",
    }
    for relative, payload in additions.items():
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        manifest["files"].append({"path": relative, "byteSize": len(payload), "sha256": _sha(payload)})
    pair.manifest_bytes = json.dumps(manifest, sort_keys=True).encode()
    (source / pair.module.MANIFEST).write_bytes(pair.manifest_bytes)
    record = create_tar_zst(source, tmp_path / "expanded-source.tar.zst")
    pair.archive_bytes = record.path.read_bytes()
    scope = deepcopy(pair.scope)
    scope["archive"] = {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                        "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size}
    count, digest = manifest_bundle_member_set_sha256(pair.manifest_bytes)
    scope["manifest"] = {"sha256": _sha(pair.manifest_bytes), "byteSize": len(pair.manifest_bytes),
                         "closedMemberCount": count, "closedMemberSetSha256": digest}
    if same_stop:
        scope["stop"] = {**scope["report"], "stoppedEngineJobId": pair.expected[2]}
    _stage_held_hz_scope(pair, scope)
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/hz_held_unpacked.py"
    spec = importlib.util.spec_from_file_location("held_hz_unpacked_test", path)
    pair.unpacked = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pair.unpacked)
    pair.job_root = tmp_path / "jobs" / pair.expected[2]
    pair.evidence = pair.job_root / scope["source"]["evidencePath"]
    pair.evidence.mkdir(parents=True)
    for name, payload in ((pair.module.ARCHIVE, pair.archive_bytes), (pair.module.MANIFEST, pair.manifest_bytes)):
        local = pair.evidence / name
        local.write_bytes(payload)
        local.chmod(0o400)
    pair.payloads = {row["path"]: (source / row["path"]).read_bytes() for row in manifest["files"]
                     if row["path"].split("/", 1)[0] in {"openfoam", "time_directories"}}
    for relative, payload in pair.payloads.items():
        local = pair.evidence / relative
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(payload)
    pair.protected = {
        pair.job_root / "mesh" / "points": b"shared mesh",
        pair.job_root / "restart" / "state": b"restart state",
        pair.job_root / "media" / "field.png": b"stored media",
        pair.job_root / "cases" / "c23_u17" / "a1" / "evidence" / "original": b"other angle",
        tmp_path / "jobs" / "other-job" / "original": b"other job",
    }
    for path, payload in pair.protected.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    pair.original_identities = {name: (pair.evidence / name).stat() for name in (pair.module.ARCHIVE, pair.module.MANIFEST)}
    return pair


def _held_unpacked_call(pair, **kwargs):
    return pair.unpacked.held_unpacked(
        pair.job_root, pair.raw, scope_sha256=pair.digest,
        expected_instance_id=pair.expected[0], expected_solver_id=pair.expected[1],
        expected_engine_job_id=pair.expected[2], **kwargs,
    )


def _assert_unpacked_survivors(pair):
    for name, payload in ((pair.module.ARCHIVE, pair.archive_bytes), (pair.module.MANIFEST, pair.manifest_bytes)):
        path = pair.evidence / name
        assert path.read_bytes() == payload
        before, after = pair.original_identities[name], path.stat()
        assert (after.st_dev, after.st_ino, after.st_mode, after.st_uid, after.st_gid,
                after.st_nlink, after.st_size, after.st_mtime_ns, after.st_ctime_ns) == (
            before.st_dev, before.st_ino, before.st_mode, before.st_uid, before.st_gid,
            before.st_nlink, before.st_size, before.st_mtime_ns, before.st_ctime_ns,
        )
    assert all(path.read_bytes() == payload for path, payload in pair.protected.items())
    assert pair.client.upload_attempts == 0 and not pair.client.objects


def test_held_unpacked_plan_apply_and_verify_authenticate_surviving_pair(tmp_path, monkeypatch):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    native_verify = evidence_store._verify_archive_manifest_members
    verified = []

    def verify(path, pointer, *, expected_manifest):
        assert str(path).startswith("/proc/self/fd/")
        assert (pointer.stored_sha256, pointer.stored_size, pointer.tar_sha256, pointer.tar_size) == (
            pair.scope["archive"]["sha256"], pair.scope["archive"]["byteSize"],
            pair.scope["archive"]["tarSha256"], pair.scope["archive"]["tarByteSize"],
        )
        assert expected_manifest == pair.manifest_bytes
        verified.append(path)
        return native_verify(path, pointer, expected_manifest=expected_manifest)

    monkeypatch.setattr(evidence_store, "_verify_archive_manifest_members", verify)
    planned = _held_unpacked_call(pair)
    assert planned == _held_unpacked_call(pair)
    assert set(planned) == {"planSha256", "removedBytes", "duplicateBytes", "duplicateCount", "scopeSha256", "state"}
    assert planned["state"] == "planned" and planned["removedBytes"] == 0
    assert planned["duplicateCount"] == len(pair.payloads)
    assert planned["duplicateBytes"] == sum(map(len, pair.payloads.values()))
    assert planned["scopeSha256"] == pair.digest
    assert all((pair.evidence / path).read_bytes() == payload for path, payload in pair.payloads.items())
    authorized = []

    def authorize(document):
        assert _sha(pair.module._json_bytes(document)) == planned["planSha256"]
        assert {row["path"] for row in document["files"]} == set(pair.payloads)
        assert document["source"] == pair.scope["source"]
        authorized.append(document)
        return True

    applied = _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=authorize)
    assert applied == {**planned, "removedBytes": planned["duplicateBytes"], "state": "removed"}
    assert len(authorized) == 1 and len(verified) == 4  # two plans, apply before AND after deletion
    assert all(not (pair.evidence / path).exists() for path in pair.payloads)
    _assert_unpacked_survivors(pair)
    empty = _held_unpacked_call(pair, verify_only=True)
    assert empty["state"] == "verified"
    assert empty["duplicateCount"] == empty["duplicateBytes"] == empty["removedBytes"] == 0
    assert len(verified) == 5
    with pytest.raises(ValueError, match="incomplete"):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=authorize)
    assert len(authorized) == 1
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("authorization", [None, False, 1, "yes"])
def test_held_unpacked_requires_literal_authorization_for_exact_plan(tmp_path, monkeypatch, authorization):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    plan = _held_unpacked_call(pair)
    callback = None if authorization is None else lambda document: authorization
    with pytest.raises(ValueError, match="authorization"):
        _held_unpacked_call(pair, expected_plan=plan["planSha256"], authorize=callback)
    assert all((pair.evidence / path).read_bytes() == payload for path, payload in pair.payloads.items())
    _assert_unpacked_survivors(pair)


def test_held_unpacked_default_never_authorizes_and_wrong_plan_never_calls_callback(tmp_path, monkeypatch):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)

    def forbidden(document):
        pytest.fail("a default proof or mismatched plan must never request authorization")

    assert _held_unpacked_call(pair, authorize=forbidden)["removedBytes"] == 0
    with pytest.raises(ValueError, match="plan digest mismatch"):
        _held_unpacked_call(pair, expected_plan="0" * 64, authorize=forbidden)
    with pytest.raises(ValueError, match="unexpected evidence entry"):
        _held_unpacked_call(pair, verify_only=True)
    assert all((pair.evidence / path).read_bytes() == payload for path, payload in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("failure", ["member-digest", "member-size", "missing", "extra-file", "extra-directory",
                                      "media", "symlink", "directory-symlink", "hardlink", "fifo"])
def test_held_unpacked_refuses_entire_invalid_expanded_set_before_unlink(tmp_path, monkeypatch, failure):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    planned = _held_unpacked_call(pair)
    target = pair.evidence / "time_directories/141/U"
    outside = tmp_path / "outside-original"
    original = target.read_bytes()
    outside.write_bytes(original)
    if failure == "member-digest":
        target.write_bytes(b"!" + original[1:])
    elif failure == "member-size":
        target.write_bytes(original[:-1])
    elif failure == "missing":
        target.unlink()
    elif failure == "extra-file":
        (target.parent / "unmanifested").write_bytes(b"extra")
    elif failure == "extra-directory":
        (target.parent / "empty-unmanifested").mkdir()
    elif failure == "media":
        (pair.evidence / "VTK").mkdir()
        (pair.evidence / "VTK/a.vtu").write_bytes(b"media stays")
    elif failure == "symlink":
        target.unlink()
        target.symlink_to(outside)
    elif failure == "directory-symlink":
        moved = tmp_path / "outside-times"
        target.parent.rename(moved)
        target.parent.symlink_to(moved, target_is_directory=True)
    elif failure == "hardlink":
        os.link(target, tmp_path / "member-hardlink")
    else:
        target.unlink()
        os.mkfifo(target)

    def forbidden(*args, **kwargs):
        pytest.fail("invalid inventory must refuse before any unlink")

    monkeypatch.setattr(pair.unpacked.os, "unlink", forbidden)
    with pytest.raises((ValueError, OSError)):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=lambda document: True)
    assert (pair.evidence / "openfoam/logs/log.simpleFoam").read_bytes() == pair.payloads["openfoam/logs/log.simpleFoam"]
    assert outside.read_bytes() == original
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("change", ["content", "links", "permissions", "directory", "extra", "pair", "plan-document"])
def test_held_unpacked_rechecks_all_metadata_after_authorization_before_first_unlink(tmp_path, monkeypatch, change):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    planned = _held_unpacked_call(pair)
    target = pair.evidence / "time_directories/141/U"

    def authorize(document):
        if change == "content":
            original = target.read_bytes()
            info = target.stat()
            target.write_bytes(b"!" + original[1:])
            os.utime(target, ns=(info.st_atime_ns, info.st_mtime_ns))
        elif change == "links":
            os.link(target, tmp_path / "late-hardlink")
        elif change == "permissions":
            target.chmod(0o400)
        elif change == "directory":
            moved = tmp_path / "renamed-times"
            target.parent.rename(moved)
            target.parent.mkdir()
            for path in moved.iterdir():
                shutil.copyfile(path, target.parent / path.name)
        elif change == "extra":
            (target.parent / "late-extra").write_bytes(b"not in the plan")
        elif change == "pair":
            archive = pair.evidence / pair.module.ARCHIVE
            replacement = tmp_path / "replacement-archive"
            replacement.write_bytes(pair.archive_bytes)
            replacement.chmod(0o400)
            os.replace(replacement, archive)
        else:
            document["files"] = []
        return True

    native_unlink = pair.unpacked.os.unlink
    unlinked = []

    def unlink(*args, **kwargs):
        unlinked.append(args)
        return native_unlink(*args, **kwargs)

    monkeypatch.setattr(pair.unpacked.os, "unlink", unlink)
    with pytest.raises((ValueError, OSError)):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=authorize)
    assert not unlinked
    assert (pair.evidence / "openfoam/logs/log.simpleFoam").read_bytes() == pair.payloads["openfoam/logs/log.simpleFoam"]
    assert all(path.read_bytes() == payload for path, payload in pair.protected.items())


def test_held_unpacked_refuses_changed_remaining_set_and_never_replays_partial_cleanup(tmp_path, monkeypatch):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    planned = _held_unpacked_call(pair)
    native_unlink = pair.unpacked.os.unlink
    removed = []
    late = pair.evidence / "time_directories/141/U"

    def concurrent_unlink(name, *, dir_fd):
        native_unlink(name, dir_fd=dir_fd)
        removed.append(name)
        os.link(late, tmp_path / "concurrent-hardlink")

    monkeypatch.setattr(pair.unpacked.os, "unlink", concurrent_unlink)
    with pytest.raises(ValueError, match="linked"):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=lambda document: True)
    assert removed == ["log.simpleFoam"]
    assert (pair.evidence / "openfoam/system/controlDict").read_bytes() == pair.payloads["openfoam/system/controlDict"]
    with pytest.raises(ValueError):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=lambda document: True)
    assert removed == ["log.simpleFoam"]
    with pytest.raises(ValueError):
        _held_unpacked_call(pair, verify_only=True)
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("failure", ["stored-digest", "sidecar-digest", "tar-digest", "member-count", "member-set",
                                      "partial-payload", "non-target-member", "bundled-sidecar", "trailing-frame"])
@pytest.mark.parametrize("boundary", ["unpacked", "guard"])
def test_held_unpacked_requires_full_native_archive_and_exact_scope_pins_before_authorization(tmp_path, monkeypatch, failure, boundary):
    pair = _held_guard_pair(tmp_path, monkeypatch) if boundary == "guard" else _held_unpacked_pair(tmp_path, monkeypatch)
    scope = deepcopy(pair.scope)
    archive_path, manifest_path = (pair.evidence / name for name in (pair.module.ARCHIVE, pair.module.MANIFEST))
    archive_bytes, manifest_bytes = pair.archive_bytes, pair.manifest_bytes
    if failure == "stored-digest":
        archive_bytes = b"!" + archive_bytes[1:]
    elif failure == "sidecar-digest":
        manifest_bytes = b"!" + manifest_bytes[1:]
    elif failure == "tar-digest":
        scope["archive"]["tarSha256"] = "0" * 64
    elif failure == "member-count":
        scope["manifest"]["closedMemberCount"] += 1
    elif failure == "member-set":
        scope["manifest"]["closedMemberSetSha256"] = "0" * 64
    elif failure == "trailing-frame":
        archive_bytes += zstandard.ZstdCompressor().compress(b"unapproved trailing bytes")
        scope["archive"].update(sha256=_sha(archive_bytes), byteSize=len(archive_bytes))
    else:
        source = tmp_path / "original"
        payloads = {str(path.relative_to(source)): path.read_bytes() for path in source.rglob("*") if path.is_file()}
        if failure == "partial-payload":
            del payloads["time_directories/141/U"]
        elif failure == "non-target-member":
            payloads["VTK/a.vtu"] = b"!" + payloads["VTK/a.vtu"][1:]
        else:
            payloads[pair.module.MANIFEST] += b"\n"
        record = _record_from_tar_bytes(tmp_path / "bad-held.tar.zst", _tar_with_members([
            (tarfile.TarInfo(name), payload) for name, payload in sorted(payloads.items())
        ]))
        archive_bytes = record.path.read_bytes()
        scope["archive"] = {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                            "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size}
    for path, payload in ((archive_path, archive_bytes), (manifest_path, manifest_bytes)):
        path.chmod(0o600)
        path.write_bytes(payload)
        path.chmod(0o400)
    pair.raw = pair.module._json_bytes(scope)
    pair.digest = _sha(pair.raw)

    def forbidden(*args, **kwargs):
        pytest.fail("a broken archive/scope must never authorize or remove anything")

    monkeypatch.setattr(pair.unpacked.os, "unlink", forbidden)
    if boundary == "guard":
        # An invalid complete bundle must yield neither a usable plan nor a
        # caller's intent/authorization, even if expanded targets are intact.
        with pytest.raises((ValueError, EvidenceStoreError)):
            _held_guard_call(pair)
        with pytest.raises((ValueError, EvidenceStoreError)):
            _held_guard_call(pair, mode="apply", expected_plan="0" * 64,
                             control_token=pair.control_token, authorize=forbidden, probe=forbidden)
        assert not pair.marker.exists() and not pair.authorizations and not pair.probes
    else:
        with pytest.raises((ValueError, EvidenceStoreError)):
            _held_unpacked_call(pair, expected_plan="0" * 64, authorize=forbidden)
    assert archive_path.read_bytes() == archive_bytes
    assert manifest_path.read_bytes() == manifest_bytes
    assert all((pair.evidence / path).read_bytes() == payload for path, payload in pair.payloads.items())
    assert all(path.read_bytes() == payload for path, payload in pair.protected.items())
    assert pair.client.upload_attempts == 0 and not pair.client.objects


@pytest.mark.parametrize("name", ["engine_evidence.tar.zst", "evidence_manifest.json"])
@pytest.mark.parametrize("failure", ["symlink", "hardlink"])
def test_held_unpacked_pair_must_remain_independent_regular_files(tmp_path, monkeypatch, name, failure):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    planned = _held_unpacked_call(pair)
    path = pair.evidence / name
    before = path.read_bytes()
    outside = tmp_path / "outside-pair"
    if failure == "hardlink":
        os.link(path, outside)
    else:
        path.rename(outside)
        path.symlink_to(outside)
    with pytest.raises((ValueError, OSError)):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=lambda document: True)
    assert outside.read_bytes() == before
    assert all((pair.evidence / relative).read_bytes() == payload for relative, payload in pair.payloads.items())


@pytest.mark.parametrize("component", ["job", "case", "evidence"])
def test_held_unpacked_never_follows_redirected_source_components(tmp_path, monkeypatch, component):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    path = {"job": pair.job_root, "case": pair.job_root / "cases/c23_u17", "evidence": pair.evidence}[component]
    outside = tmp_path / "redirected-source"
    path.rename(outside)
    path.symlink_to(outside, target_is_directory=True)
    with pytest.raises((ValueError, OSError)):
        _held_unpacked_call(pair)
    assert all((pair.evidence / relative).read_bytes() == payload for relative, payload in pair.payloads.items())


def test_held_unpacked_never_lists_job_root_or_siblings(tmp_path, monkeypatch):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    scandir = os.scandir
    allowed = {os.stat(pair.evidence).st_ino}
    allowed.update(path.stat().st_ino for path in pair.evidence.rglob("*") if path.is_dir())
    listed = []

    def exact_tree_only(descriptor):
        assert type(descriptor) is int
        info = os.fstat(descriptor)
        assert info.st_ino in allowed, "never enumerate a job, mesh, media or sibling tree"
        listed.append(info.st_ino)
        return scandir(descriptor)

    monkeypatch.setattr(pair.unpacked.os, "scandir", exact_tree_only)
    planned = _held_unpacked_call(pair)
    _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=lambda document: True)
    _held_unpacked_call(pair, verify_only=True)
    assert listed
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("failure", ["scope-bytes", "identity", "relative-root", "wrong-root", "traversal"])
def test_held_unpacked_requires_exact_scope_identity_and_job_root(tmp_path, monkeypatch, failure):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    if failure == "scope-bytes":
        pair.raw += b" "
    elif failure == "identity":
        pair.expected = ("other-instance", *pair.expected[1:])
    elif failure == "relative-root":
        pair.job_root = Path("jobs") / pair.expected[2]
    elif failure == "wrong-root":
        pair.job_root = pair.job_root.parent / "other-job"
    else:
        scope = deepcopy(pair.scope)
        scope["source"]["evidencePath"] = "cases/c23_u17/a0/../evidence"
        pair.raw = pair.module._json_bytes(scope)
        pair.digest = _sha(pair.raw)
    with pytest.raises(ValueError):
        _held_unpacked_call(pair)
    assert all((pair.evidence / relative).read_bytes() == payload for relative, payload in pair.payloads.items())


def test_held_unpacked_authorization_exception_preserves_full_set(tmp_path, monkeypatch):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    planned = _held_unpacked_call(pair)

    def unavailable(document):
        raise RuntimeError("caller custody check unavailable")

    with pytest.raises(RuntimeError, match="custody check unavailable"):
        _held_unpacked_call(pair, expected_plan=planned["planSha256"], authorize=unavailable)
    assert all((pair.evidence / relative).read_bytes() == payload for relative, payload in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("name", ["141", "U"])
def test_held_unpacked_refuses_device_boundary_without_removing_any_file(tmp_path, monkeypatch, name):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    original_stat = os.stat

    def changed_device(path, *, dir_fd=None, follow_symlinks=True):
        info = original_stat(path, dir_fd=dir_fd, follow_symlinks=follow_symlinks)
        if dir_fd is not None and path == name:
            # Model a mount/device boundary at the descriptor-relative lookup;
            # an actual privileged mount would exceed this fixture's boundary.
            return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev + 1,
                                   st_nlink=info.st_nlink, st_size=info.st_size)
        return info

    monkeypatch.setattr(pair.unpacked.os, "stat", changed_device)
    with pytest.raises(ValueError, match="device"):
        _held_unpacked_call(pair)
    assert all((pair.evidence / relative).read_bytes() == payload for relative, payload in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("kind", ["stored", "tar", "manifest"])
def test_held_unpacked_preserves_native_limits_before_reading_any_archive(tmp_path, monkeypatch, kind):
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    scope = deepcopy(pair.scope)
    if kind == "stored":
        scope["archive"]["byteSize"] = evidence_store._MAX_REMOTE_EVIDENCE_STORED_BYTES + 1
    elif kind == "tar":
        scope["archive"]["tarByteSize"] = evidence_store._MAX_LOCAL_EVIDENCE_TAR_BYTES + 1
    else:
        scope["manifest"]["byteSize"] = evidence_store.MAX_EVIDENCE_MANIFEST_BYTES + 1
    pair.raw = pair.module._json_bytes(scope)
    pair.digest = _sha(pair.raw)

    def forbidden(*args, **kwargs):
        pytest.fail("a pointer beyond native bounds must refuse before opening the tree")

    monkeypatch.setattr(pair.unpacked.os, "open", forbidden)
    with pytest.raises((ValueError, evidence_store.EvidenceIntegrityError), match="limit"):
        _held_unpacked_call(pair)
    _assert_unpacked_survivors(pair)


def _held_guard_pair(tmp_path, monkeypatch):
    # Extend the real complete-archive integration fixture. The guard owns no
    # DB/cloud client: these caller callbacks prove their local test boundary,
    # not production DB acknowledgement or real remote custody.
    pair = _held_unpacked_pair(tmp_path, monkeypatch)
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/hz_held_guard.py"
    spec = importlib.util.spec_from_file_location("held_hz_guard_test", path)
    pair.guard = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pair.guard)
    for name in (".execute.lock", ".publication.lock"):
        (pair.job_root / name).write_bytes(b"")
    records = {
        "status.json": {"job_id": pair.expected[2], "state": "cancelled", "active_pids": []},
        "result.json": {"job_id": pair.expected[2], "state": "cancelled", "polars": []},
        "runtime.json": {"job_id": pair.expected[2], "phase": "cancelled", "processes": [], "process_count": 0},
    }
    for name, value in records.items():
        (pair.job_root / name).write_bytes(json.dumps(value).encode())
    pair.marker = pair.job_root / pair.guard.MARKER
    pair.control_token = "fixture-held-control-token-\u00e9"
    pair.restored_archive = tmp_path / "independent-restored.tar.zst"
    pair.restored_archive.write_bytes(pair.archive_bytes)
    pair.authorizations, pair.probes, pair.reads = [], [], []
    pair.intent = None

    def assert_locks():
        for name in (".execute.lock", ".publication.lock"):
            with (pair.job_root / name).open("rb") as lock:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    def read_route(route, witness):
        archive = pair.evidence / pair.module.ARCHIVE if route == "original" else pair.restored_archive
        destination = tmp_path / f"guard-read-{len(pair.reads)}"
        pair.reads.append(route)
        count = extract_verified_evidence_archive(
            archive, destination, compression="zstd",
            pointer=pair.module._expected_pointer(pair.scope), expected_manifest=pair.manifest_bytes,
        )
        assert count + 1 == pair.scope["manifest"]["closedMemberCount"]
        for row in witness:
            relative = Path(row["path"]).relative_to(pair.scope["source"]["evidencePath"])
            payload = (destination / relative).read_bytes()
            assert len(payload) == row["byteSize"] and _sha(payload) == row["sha256"]

    def authorize(summary):
        assert_locks()
        assert pair.intent is not None
        if summary["state"] == "planned":
            assert summary == pair.intent and not pair.marker.exists()
        else:
            assert summary["originalPlanSha256"] == pair.intent["planSha256"]
            assert summary["witness"] == pair.intent["witness"]
        # A fresh independent restore is required BEFORE marker creation.
        read_route("restored", summary["witness"])
        pair.authorizations.append(deepcopy(summary))
        return True

    def probe(phase, witness):
        assert_locks()
        assert pair.marker.is_file() and witness == pair.intent["witness"]
        if phase == "before":
            assert all((pair.evidence / path).read_bytes() == payload for path, payload in pair.payloads.items())
        else:
            assert phase == "after" and all(not (pair.evidence / path).exists() for path in pair.payloads)
        read_route("original", witness)
        read_route("restored", witness)
        pair.probes.append(phase)
        return True

    pair.authorize, pair.probe = authorize, probe
    return pair


def _held_guard_call(pair, *, mode="proof", **kwargs):
    return pair.guard.run_guard(
        pair.job_root, pair.raw, scope_sha256=pair.digest,
        expected_instance_id=pair.expected[0], expected_solver_id=pair.expected[1],
        expected_engine_job_id=pair.expected[2], mode=mode, **kwargs,
    )


def _held_guard_proof(pair):
    pair.intent = _held_guard_call(pair)
    return pair.intent


def _held_guard_release(pair, *, mode="apply", **kwargs):
    arguments = dict(expected_plan=pair.intent["planSha256"], control_token=pair.control_token,
                     authorize=pair.authorize, probe=pair.probe)
    arguments.update(kwargs)
    return _held_guard_call(pair, mode=mode, **arguments)


def test_held_guard_proof_is_native_read_only_with_one_smallest_positive_witness_per_root(tmp_path, monkeypatch):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    snapshot = {path: pair.unpacked._identity(path.lstat()) for path in [pair.job_root, *pair.job_root.rglob("*")]}
    proof = _held_guard_proof(pair)
    assert {key: value for key, value in proof.items() if key != "witness"} == _held_unpacked_call(pair)
    assert proof == _held_guard_call(pair)
    assert proof["witness"] == [
        {"path": pair.scope["source"]["evidencePath"] + "/" + name,
         "byteSize": len(pair.payloads[name]), "sha256": _sha(pair.payloads[name])}
        for name in ("openfoam/logs/log.simpleFoam", "time_directories/141/U")
    ]  # the zero-length p member must never be selected
    assert snapshot == {path: pair.unpacked._identity(path.lstat()) for path in snapshot}
    assert not pair.marker.exists() and not pair.authorizations and not pair.probes
    _assert_unpacked_survivors(pair)


def test_held_guard_releases_exact_native_plan_and_verifies_both_original_and_independent_restore(tmp_path, monkeypatch, capsys):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    proof = _held_guard_proof(pair)
    native = pair.guard.held.held_unpacked
    delegated = []

    def inspect_plan(*args, **kwargs):
        callback = kwargs.get("authorize")
        if callback is not None:
            def authorize(plan):
                delegated.append(deepcopy(plan))
                return callback(plan)
            kwargs["authorize"] = authorize
        return native(*args, **kwargs)

    monkeypatch.setattr(pair.guard.held, "held_unpacked", inspect_plan)
    result = _held_guard_release(pair)
    assert result == {**proof, "state": "removed", "removedBytes": proof["duplicateBytes"]}
    assert pair.probes == ["before", "after"] and len(pair.authorizations) == 1
    assert pair.reads == ["restored", "original", "restored", "original", "restored"]
    assert all(not (pair.evidence / name).exists() for name in pair.payloads)
    # The marker is the only permitted change between the two native plans.
    assert len(delegated) == 2
    index = len(pair.job_root.parts) - 1
    assert delegated[0]["pinnedEntries"][index]["name"] == pair.expected[2]
    assert delegated[0]["pinnedEntries"][index]["identity"][:6] == delegated[1]["pinnedEntries"][index]["identity"][:6]
    assert delegated[1]["pinnedEntries"][index]["identity"] == list(pair.guard.held._identity(pair.job_root.stat()))
    delegated[0]["pinnedEntries"][index] = delegated[1]["pinnedEntries"][index]
    assert delegated[0] == delegated[1]
    raw, info = pair.marker.read_bytes(), pair.marker.stat()
    marker = json.loads(raw)
    signature = marker.pop("signature")
    assert marker == {
        "schemaVersion": 1, "jobId": pair.expected[2], "evidencePath": pair.scope["source"]["evidencePath"],
        "scopeSha256": pair.digest, "planSha256": proof["planSha256"],
        "archiveSha256": pair.scope["archive"]["sha256"], "archiveBytes": len(pair.archive_bytes),
        "tarSha256": pair.scope["archive"]["tarSha256"], "tarBytes": pair.scope["archive"]["tarByteSize"],
        "manifestSha256": _sha(pair.manifest_bytes), "manifestBytes": len(pair.manifest_bytes),
    }
    payload = json.dumps(marker, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    assert signature == hmac.new(pair.control_token.encode("utf-8"), b"held-raw-v1\n" + payload, hashlib.sha256).hexdigest()
    for mode in ("verify", "apply"):
        verified = _held_guard_release(pair, mode=mode)
        assert verified["state"] == "verified" and verified["originalPlanSha256"] == proof["planSha256"]
        assert verified["duplicateBytes"] == verified["duplicateCount"] == verified["removedBytes"] == 0
        assert verified["witness"] == proof["witness"]
        assert pair.marker.read_bytes() == raw and pair.guard.held._identity(pair.marker.stat()) == pair.guard.held._identity(info)
    assert pair.probes == ["before", "after", "after", "after"]
    assert pair.control_token not in json.dumps(result) and signature not in json.dumps(result)
    output = capsys.readouterr()
    assert not output.out and not output.err
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("name", [".execute.lock", ".publication.lock"])
def test_held_guard_refuses_existing_busy_lock_without_any_mutation(tmp_path, monkeypatch, name):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    with (pair.job_root / name).open("rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ValueError, match="lock"):
            _held_guard_call(pair)
    assert not pair.marker.exists()
    assert all((pair.evidence / name).read_bytes() == value for name, value in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize(("name", "field", "value"), [
    ("status.json", "state", "completed"), ("result.json", "state", "running"),
    ("status.json", "active_pids", [123]), ("result.json", "active_pids", [123]),
    ("status.json", "active_pids", False), ("runtime.json", "processes", {}),
    ("runtime.json", "phase", "running"), ("runtime.json", "processes", [{"pid": 123}]),
    ("runtime.json", "process_count", 1), ("runtime.json", "process_count", False),
    ("runtime.json", "process_count", "0"), ("runtime.json", "process_count", None),
    ("status.json", "job_id", "wrong"), ("result.json", "job_id", "wrong"),
    ("runtime.json", "job_id", "wrong"),
])
def test_held_guard_requires_exact_cancelled_records(tmp_path, monkeypatch, name, field, value):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    record = pair.job_root / name
    document = json.loads(record.read_bytes())
    document[field] = value
    record.write_text(json.dumps(document))
    with pytest.raises(ValueError):
        _held_guard_call(pair)
    assert not pair.marker.exists()
    assert all((pair.evidence / path).read_bytes() == data for path, data in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("name", [".execute.lock", ".publication.lock", "status.json", "result.json", "runtime.json"])
@pytest.mark.parametrize("kind", ["missing", "symlink", "hardlink"])
def test_held_guard_requires_original_regular_single_link_records_and_locks(tmp_path, monkeypatch, name, kind):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    path = pair.job_root / name
    other = tmp_path / "separate-original"
    other.write_bytes(path.read_bytes())
    if kind == "hardlink":
        other.unlink()
        os.link(path, other)
    else:
        path.unlink()
        if kind == "symlink":
            path.symlink_to(other)
    with pytest.raises((ValueError, OSError)):
        _held_guard_call(pair)
    assert not pair.marker.exists()
    assert all((pair.evidence / path).read_bytes() == data for path, data in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize(("field", "value"), [
    ("expected_plan", None), ("expected_plan", "0" * 64), ("expected_plan", 1),
    ("control_token", None), ("control_token", b"bytes-are-not-settings-text"), ("control_token", ""),
    ("authorize", None), ("probe", None),
])
@pytest.mark.parametrize("mode", ["apply", "verify"])
def test_held_guard_requires_explicit_pins_token_and_callbacks(tmp_path, monkeypatch, field, value, mode):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    with pytest.raises(ValueError):
        _held_guard_release(pair, mode=mode, **{field: value})
    assert not pair.marker.exists() and not pair.authorizations and not pair.probes
    assert all((pair.evidence / name).exists() for name in pair.payloads)
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("stage", ["authorize", "before", "after"])
@pytest.mark.parametrize("answer", [False, None, 1, "yes", "raise", "mutate"])
def test_held_guard_literal_callbacks_preserve_preflight_or_hold_post_unlink_marker(tmp_path, monkeypatch, stage, answer):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)

    def fail(*args):
        if answer == "raise":
            raise RuntimeError(pair.control_token)
        if answer == "mutate":
            if stage == "authorize":
                args[0]["planSha256"] = "0" * 64
            else:
                args[1].clear()
            return True
        return answer

    def probe(phase, witness):
        return fail(phase, witness) if phase == stage else pair.probe(phase, witness)

    with pytest.raises(ValueError) as error:
        _held_guard_release(pair, authorize=fail if stage == "authorize" else pair.authorize, probe=probe)
    assert pair.control_token not in str(error.value)
    assert pair.marker.exists() == (stage == "after")
    assert all((pair.evidence / name).exists() == (stage != "after") for name in pair.payloads)
    if stage == "after":
        assert _held_guard_release(pair, mode="verify")["state"] == "verified"
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("stage", ["authorize", "before"])
@pytest.mark.parametrize("change", [
    "status", "runtime", "result", "execution-lock", "publication-lock", "duplicate", "linked-duplicate",
    "retimed-duplicate", "duplicate-directory", "extra-duplicate",
])
def test_held_guard_rechecks_frozen_identity_after_callbacks_before_any_unlink(tmp_path, monkeypatch, stage, change):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    native_open, native_unlink = os.open, os.unlink
    marker_creations, duplicate_unlinks = [], []

    def open_entry(name, flags, *args, **kwargs):
        if name == pair.guard.MARKER and flags & os.O_CREAT:
            marker_creations.append(name)
        return native_open(name, flags, *args, **kwargs)

    def unlink(name, *, dir_fd=None):
        if name != pair.guard.MARKER:
            duplicate_unlinks.append(name)
        return native_unlink(name, dir_fd=dir_fd)

    monkeypatch.setattr(pair.guard.os, "open", open_entry)
    monkeypatch.setattr(pair.guard.os, "unlink", unlink)

    def drift():
        assert pair.marker.exists() == (stage == "before")
        for name in (".execute.lock", ".publication.lock"):
            with (pair.job_root / name).open("rb") as lock:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if change.endswith("lock"):
            path = pair.job_root / (".execute.lock" if change == "execution-lock" else ".publication.lock")
            path.rename(tmp_path / "held-original-lock")
            path.write_bytes(b"")
        elif change in {"status", "runtime", "result"}:
            path = pair.job_root / (change + ".json")
            path.write_bytes(path.read_bytes() + b"\n")
        else:
            path = pair.evidence / sorted(pair.payloads)[0]
            if change == "linked-duplicate":
                os.link(path, tmp_path / "linked-original")
            elif change == "retimed-duplicate":
                before, payload = path.stat(), path.read_bytes()
                path.write_bytes(bytes([payload[0] ^ 1]) + payload[1:])
                os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
            elif change == "duplicate-directory":
                moved = tmp_path / "held-original-directory"
                path.parent.rename(moved)
                path.parent.mkdir()
                for member in moved.iterdir():
                    shutil.copyfile(member, path.parent / member.name)
            elif change == "extra-duplicate":
                (path.parent / "unexpected").write_bytes(b"not in the frozen plan")
            else:
                path.write_bytes(b"changed same-sized bytes"[:path.stat().st_size])

    def authorize(summary):
        drift()
        return True

    def probe(phase, witness):
        drift()
        return True

    with pytest.raises(ValueError):
        _held_guard_release(pair, authorize=authorize if stage == "authorize" else pair.authorize,
                            probe=probe if stage == "before" else pair.probe)
    assert not duplicate_unlinks
    assert marker_creations == ([pair.guard.MARKER] if stage == "before" else [])
    assert all((pair.evidence / name).exists() for name in pair.payloads)
    if stage == "authorize" or not change.endswith("lock"):
        assert not pair.marker.exists()
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("after_unlink", [False, True])
def test_held_guard_interrupted_unlink_never_replays_a_partial_set(tmp_path, monkeypatch, after_unlink):
    from airfoilfoam import held_raw_restore

    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    unlink = os.unlink
    first = Path(sorted(pair.payloads)[0]).name

    def interrupt(name, *, dir_fd=None):
        if name == first:
            for lock_name in (".execute.lock", ".publication.lock"):
                with (pair.job_root / lock_name).open("rb") as lock:
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            if after_unlink:
                unlink(name, dir_fd=dir_fd)
            raise OSError("injected unlink interruption")
        return unlink(name, dir_fd=dir_fd)

    monkeypatch.setattr(pair.guard.held.os, "unlink", interrupt)
    with pytest.raises(OSError, match="interruption"):
        _held_guard_release(pair)
    monkeypatch.setattr(pair.guard.held.os, "unlink", unlink)
    missing = [name for name in pair.payloads if not (pair.evidence / name).exists()]
    assert len(missing) == int(after_unlink) and pair.marker.exists() == after_unlink
    if after_unlink:
        marker_bytes = pair.marker.read_bytes()
        temporary_directory = held_raw_restore.tempfile.TemporaryDirectory
        monkeypatch.setattr(held_raw_restore, "tempfile", SimpleNamespace(
            TemporaryDirectory=lambda **kwargs: temporary_directory(dir=tmp_path, **kwargs),
        ))
        # A partial application remains readable from its original archive;
        # it must neither lose that binding nor authorize another deletion.
        for witness in pair.intent["witness"]:
            member = held_raw_restore.read_held_raw_member(
                job_root=pair.job_root, job_id=pair.expected[2], requested_path=witness["path"],
                target=pair.job_root / witness["path"],
                settings=SimpleNamespace(control_plane_token=pair.control_token),
            )
            assert member is not None
            try:
                payload = b"".join(member.iter_bytes())
                assert len(payload) == witness["byteSize"] and _sha(payload) == witness["sha256"]
                assert member.plan_sha256 == pair.intent["planSha256"]
            finally:
                member.close()
        for mode in ("apply", "verify", "proof"):
            with pytest.raises(ValueError):
                _held_guard_call(pair) if mode == "proof" else _held_guard_release(pair, mode=mode)
        assert missing == [name for name in pair.payloads if not (pair.evidence / name).exists()]
        assert pair.marker.read_bytes() == marker_bytes
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("route", ["original", "restored"])
@pytest.mark.parametrize("phase", ["before", "after"])
def test_held_guard_requires_real_archive_reads_on_both_routes_before_and_after(tmp_path, monkeypatch, route, phase):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)

    def probe(current, witness):
        if current == phase:
            path = pair.evidence / pair.module.ARCHIVE if route == "original" else pair.restored_archive
            payload = path.read_bytes()
            path.chmod(0o600)
            path.write_bytes(bytes([payload[0] ^ 1]) + payload[1:])
        return pair.probe(current, witness)

    with pytest.raises(ValueError):
        _held_guard_release(pair, probe=probe)
    assert all((pair.evidence / name).exists() == (phase == "before") for name in pair.payloads)
    assert pair.marker.exists() == (phase == "after")
    assert (pair.evidence / pair.module.MANIFEST).read_bytes() == pair.manifest_bytes
    assert all(path.read_bytes() == value for path, value in pair.protected.items())


@pytest.mark.parametrize("mode", ["apply", "verify"])
def test_held_guard_after_probe_cannot_reintroduce_duplicate_members(tmp_path, monkeypatch, mode):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    if mode == "verify":
        _held_guard_release(pair)

    def probe(phase, witness):
        answer = pair.probe(phase, witness)
        if phase == "after":
            name = sorted(pair.payloads)[0]
            (pair.evidence / name).write_bytes(pair.payloads[name])
        return answer

    with pytest.raises(ValueError):
        _held_guard_release(pair, mode=mode, probe=probe)
    assert pair.marker.exists()
    with pytest.raises(ValueError):
        _held_guard_release(pair, mode="verify")
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("change", ["bytes", "signature", "extra-field", "token", "plan", "symlink", "hardlink"])
def test_held_guard_exact_marker_required_on_verify_and_idempotent_apply(tmp_path, monkeypatch, change):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    _held_guard_release(pair)
    extra = {}
    if change == "token":
        extra["control_token"] = pair.control_token + "-changed"
    elif change == "plan":
        extra["expected_plan"] = "0" * 64
    elif change in {"symlink", "hardlink"}:
        other = tmp_path / "retained-reader-marker"
        if change == "symlink":
            pair.marker.rename(other)
            pair.marker.symlink_to(other)
        else:
            os.link(pair.marker, other)
    else:
        payload = pair.marker.read_bytes()
        if change == "bytes":
            payload += b"\n"
        else:
            document = json.loads(payload)
            document["signature" if change == "signature" else "unexpected"] = "0" * 64
            payload = json.dumps(document).encode()
        pair.marker.chmod(0o600)
        pair.marker.write_bytes(payload)
    preserved = pair.marker.read_bytes()
    for mode in ("verify", "apply", "proof"):
        with pytest.raises((ValueError, OSError)):
            _held_guard_call(pair) if mode == "proof" else _held_guard_release(pair, mode=mode, **extra)
    assert pair.marker.read_bytes() == preserved
    _assert_unpacked_survivors(pair)


def test_held_guard_marker_integrates_with_original_and_independently_restored_reader_routes(tmp_path, monkeypatch):
    from airfoilfoam import held_raw_restore

    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    restored_root = tmp_path / "restored-jobs" / pair.expected[2]
    restored_evidence = restored_root / pair.scope["source"]["evidencePath"]
    restored_evidence.mkdir(parents=True)
    (restored_evidence / pair.module.ARCHIVE).write_bytes(pair.restored_archive.read_bytes())
    (restored_evidence / pair.module.MANIFEST).write_bytes(pair.manifest_bytes)
    for path in pair.payloads:
        (restored_evidence / path).parent.mkdir(parents=True, exist_ok=True)
    temporary_directory = held_raw_restore.tempfile.TemporaryDirectory
    monkeypatch.setattr(held_raw_restore, "tempfile", SimpleNamespace(
        TemporaryDirectory=lambda **kwargs: temporary_directory(dir=tmp_path, **kwargs),
    ))
    checks = []

    def probe(phase, witness):
        assert pair.probe(phase, witness) is True
        restored_marker = restored_root / pair.guard.MARKER
        if not restored_marker.exists():
            with restored_marker.open("xb") as marker:
                marker.write(pair.marker.read_bytes())
        for root in (pair.job_root, restored_root):
            for preflight in (True, False):
                for row in witness:
                    member = held_raw_restore.read_held_raw_member(
                        job_root=root, job_id=pair.expected[2], requested_path=row["path"],
                        target=root / row["path"], settings=SimpleNamespace(control_plane_token=pair.control_token),
                        preflight=preflight,
                    )
                    assert member is not None
                    try:
                        payload = b"".join(member.iter_bytes())
                        assert len(payload) == row["byteSize"] and _sha(payload) == row["sha256"]
                        assert member.plan_sha256 == pair.intent["planSha256"]
                        checks.append((phase, root, preflight, row["path"]))
                    finally:
                        member.close()
        return True

    assert _held_guard_release(pair, probe=probe)["state"] == "removed"
    assert _held_guard_release(pair, mode="verify", probe=probe)["state"] == "verified"
    assert len(checks) == 3 * 2 * 2 * len(pair.intent["witness"])
    _assert_unpacked_survivors(pair)


def test_held_guard_preexisting_matching_marker_never_authorizes_a_full_or_partial_retry(tmp_path, monkeypatch):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    raw = pair.guard._marker(pair.scope, pair.digest, pair.intent["planSha256"], pair.control_token)
    pair.marker.write_bytes(raw)
    for mode in ("apply", "verify", "proof"):
        with pytest.raises(ValueError):
            _held_guard_call(pair) if mode == "proof" else _held_guard_release(pair, mode=mode)
    assert not pair.authorizations and not pair.probes
    assert pair.marker.read_bytes() == raw
    assert all((pair.evidence / path).read_bytes() == data for path, data in pair.payloads.items())
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("kind", ["stored", "tar", "manifest"])
def test_held_guard_keeps_native_archive_limits_before_opening_the_job(tmp_path, monkeypatch, kind):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    scope = deepcopy(pair.scope)
    if kind == "stored":
        scope["archive"]["byteSize"] = evidence_store._MAX_REMOTE_EVIDENCE_STORED_BYTES + 1
    elif kind == "tar":
        scope["archive"]["tarByteSize"] = evidence_store._MAX_LOCAL_EVIDENCE_TAR_BYTES + 1
    else:
        scope["manifest"]["byteSize"] = evidence_store.MAX_EVIDENCE_MANIFEST_BYTES + 1
    pair.raw = pair.module._json_bytes(scope)
    pair.digest = _sha(pair.raw)

    def forbidden(*args, **kwargs):
        pytest.fail("out-of-bounds scope must refuse before opening the job")

    monkeypatch.setattr(pair.guard.held.os, "open", forbidden)
    with pytest.raises((ValueError, evidence_store.EvidenceIntegrityError), match="limit"):
        _held_guard_call(pair)
    assert not pair.marker.exists()
    _assert_unpacked_survivors(pair)


def test_held_guard_witness_size_ties_use_lexicographically_first_declared_member(tmp_path, monkeypatch):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    source = tmp_path / "original"
    manifest = json.loads(pair.manifest_bytes)
    additions = {"openfoam/a": b"x", "openfoam/z": b"x",
                 "time_directories/141/A": b"y", "time_directories/141/Z": b"y"}
    for path, data in additions.items():
        (source / path).write_bytes(data)
        (pair.evidence / path).write_bytes(data)
        manifest["files"].append({"path": path, "byteSize": len(data), "sha256": _sha(data)})
    pair.payloads.update(additions)
    pair.manifest_bytes = json.dumps(manifest, sort_keys=True).encode()
    (source / pair.module.MANIFEST).write_bytes(pair.manifest_bytes)
    record = create_tar_zst(source, tmp_path / "tied-witnesses.tar.zst")
    pair.archive_bytes = record.path.read_bytes()
    scope = deepcopy(pair.scope)
    scope["archive"] = {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                        "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size}
    count, digest = manifest_bundle_member_set_sha256(pair.manifest_bytes)
    scope["manifest"] = {"sha256": _sha(pair.manifest_bytes), "byteSize": len(pair.manifest_bytes),
                         "closedMemberCount": count, "closedMemberSetSha256": digest}
    _stage_held_hz_scope(pair, scope)
    for name, data in ((pair.module.ARCHIVE, pair.archive_bytes), (pair.module.MANIFEST, pair.manifest_bytes)):
        path = pair.evidence / name
        path.chmod(0o600)
        path.write_bytes(data)
        path.chmod(0o400)
        pair.original_identities[name] = path.stat()
    proof = _held_guard_proof(pair)
    assert [row["path"] for row in proof["witness"]] == [
        pair.scope["source"]["evidencePath"] + "/" + name
        for name in ("openfoam/a", "time_directories/141/A")
    ]
    assert all(row["byteSize"] == 1 for row in proof["witness"])
    _assert_unpacked_survivors(pair)


@pytest.mark.parametrize("failure", ["write", "fsync", "competing-marker"])
def test_held_guard_marker_install_failure_removes_only_its_own_new_marker(tmp_path, monkeypatch, failure):
    pair = _held_guard_pair(tmp_path, monkeypatch)
    _held_guard_proof(pair)
    if failure == "competing-marker":
        original_open = os.open

        def create(name, flags, *args, **kwargs):
            if name == pair.guard.MARKER and flags & os.O_CREAT:
                pair.marker.write_bytes(b"retain competing marker")
            return original_open(name, flags, *args, **kwargs)

        monkeypatch.setattr(pair.guard.os, "open", create)
    else:
        original = getattr(os, failure)

        def fail(descriptor, *args):
            if pair.marker.exists() and os.fstat(descriptor).st_ino == pair.marker.stat().st_ino:
                if failure == "write":
                    original(descriptor, args[0][:7])
                raise OSError("marker installation interrupted")
            return original(descriptor, *args)

        monkeypatch.setattr(pair.guard.os, failure, fail)
    with pytest.raises(OSError):
        _held_guard_release(pair)
    if failure == "competing-marker":
        assert pair.marker.read_bytes() == b"retain competing marker"
    else:
        assert not pair.marker.exists()
    assert all((pair.evidence / path).read_bytes() == data for path, data in pair.payloads.items())
    _assert_unpacked_survivors(pair)


def _held_restore_pair(tmp_path, monkeypatch, *, same_stop=False):
    # Extend the real held-HZ backup journey, including OpenFOAM, time fields,
    # logs and VTK. Only GCS transport is fake; packing and every read are native.
    pair = _held_unpacked_pair(tmp_path, monkeypatch, same_stop=same_stop)
    for name, payload in (("job.json", b'{"status":"cancelled"}\n'), ("result.json", b'{"status":"cancelled"}\n')):
        path = pair.job_root / name
        path.write_bytes(payload)
        pair.protected[path] = payload
    pair.client.next_generation = 2**53 + 101
    result = _held_hz_call(pair)
    pair.local_receipt = Path(result["localProof"])
    receipt_raw = pair.local_receipt.read_bytes()
    pair.proof = json.loads(receipt_raw)
    path = Path(__file__).resolve().parents[1] / "scripts/deploy/hz_held_restore.py"
    spec = importlib.util.spec_from_file_location("held_hz_restoration_test", path)
    pair.restorer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pair.restorer)
    monkeypatch.setattr(pair.restorer._contract, "_configured_store", lambda work: EvidenceObjectStore(
        "test-bucket", work / "cache", client=pair.client, object_prefix=pair.module.FORENSIC_PREFIX,
    ))
    temporary_directory = pair.restorer.tempfile.TemporaryDirectory
    monkeypatch.setattr(pair.restorer, "tempfile", SimpleNamespace(
        TemporaryDirectory=lambda **kwargs: temporary_directory(dir=pair.root / "work", **kwargs),
    ))
    pair.restore_scope = pair.raw
    pair.restore_pins = {
        "scope_sha256": pair.digest, "expected_instance_id": pair.expected[0],
        "expected_solver_id": pair.expected[1], "expected_engine_job_id": pair.expected[2],
        "generation": pair.proof["archive"]["generation"],
        "proof_generation": pair.proof["proofObject"]["generation"], "receipt_sha256": _sha(receipt_raw),
    }
    pair.upload_attempts = pair.client.upload_attempts
    paths = [pair.scope_path, pair.local_receipt,
             *(pair.stage / name for name in (pair.module.ARCHIVE, pair.module.MANIFEST)),
             *(pair.evidence / name for name in (pair.module.ARCHIVE, pair.module.MANIFEST)),
             *(pair.evidence / name for name in pair.payloads), *pair.protected]
    pair.retained = {path: (path.read_bytes(), pair.unpacked._identity(path.stat())) for path in paths}
    pair.write_attempts = []

    def forbidden(*args, **kwargs):
        pair.write_attempts.append(True)
        pytest.fail("restoration must never attempt a cloud write, backup or proof publication, including hits")

    monkeypatch.setattr(EvidenceObjectStore, "upload_archive", forbidden)
    for name in ("upload_from_filename", "upload_from_file", "upload_from_string", "patch", "update", "delete", "compose", "rewrite"):
        monkeypatch.setattr(_FakeBlob, name, forbidden, raising=False)
    for contract in (pair.module, pair.restorer._contract):
        for name in ("_put_json", "_publish_proof", "backup_pair"):
            monkeypatch.setattr(contract, name, forbidden)
    return pair


def _held_restore_call(pair, **overrides):
    raw = overrides.pop("scope_bytes", pair.restore_scope)
    return pair.restorer.restore(raw, **{**pair.restore_pins, **overrides})


def _assert_held_restore_retained(pair, objects):
    assert pair.client.objects == objects
    assert pair.client.upload_attempts == pair.upload_attempts and not pair.write_attempts
    for path, (raw, identity) in pair.retained.items():
        assert path.read_bytes() == raw
        assert pair.unpacked._identity(path.stat()) == identity
    assert not list((pair.root / "work").iterdir())


def _held_restore_object(pair, name):
    ref = {"proof": pair.proof["proofObject"], "scope": pair.proof["scopeObject"],
           "manifest": pair.proof["manifest"], "archive": pair.proof["archive"]}[name]
    return pair.client.objects[(ref["bucket"], ref["objectKey"])]


def _replace_held_restore_proof(pair, proof):
    # Deliberately repin a test-owned malformed proof so refusal must come from
    # the structural/content contract, rather than only the outer receipt SHA.
    obj = _held_restore_object(pair, "proof")
    obj.data = pair.module._json_bytes(proof)
    obj.metadata = {"purpose": pair.module.PURPOSE, "scope-sha256": pair.restore_pins["scope_sha256"],
                    "sha256": _sha(obj.data), "byte-size": str(len(obj.data))}
    obj.crc32c = base64.b64encode(google_crc32c.Checksum(obj.data).digest()).decode("ascii")
    ref = {**pair.proof["proofObject"], "sha256": _sha(obj.data), "byteSize": len(obj.data), "crc32c": obj.crc32c}
    pair.restore_pins["receipt_sha256"] = _sha(pair.module._json_bytes({**proof, "proofObject": ref}))


def test_held_restore_returns_exact_fresh_receipt_and_replays_without_any_write(tmp_path, monkeypatch):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    objects = deepcopy(pair.client.objects)
    downloads = pair.client.downloads
    native_verify = EvidenceObjectStore.verify_all_manifest_members
    native_pointer = EvidenceObjectStore.verify_remote_pointer
    verifications, pointers, json_reads = [], [], []
    download = _FakeBlob.download_to_file

    def verify(store, pointer, *, expected_manifest=None, fresh_download=False):
        verifications.append((pointer, expected_manifest, fresh_download))
        return native_verify(store, pointer, expected_manifest=expected_manifest, fresh_download=fresh_download)

    def verify_pointer(store, pointer):
        pointers.append(pointer)
        return native_pointer(store, pointer)

    def read(blob, file, **kwargs):
        json_reads.append((blob.name, blob._pinned_generation, kwargs["if_generation_match"], kwargs["if_etag_match"]))
        return download(blob, file, **kwargs)

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", verify)
    monkeypatch.setattr(EvidenceObjectStore, "verify_remote_pointer", verify_pointer)
    monkeypatch.setattr(_FakeBlob, "download_to_file", read)
    before = datetime.now(timezone.utc)
    for _ in range(2):
        receipt = _held_restore_call(pair)
        after = datetime.now(timezone.utc)
        assert receipt == {
            "scopeSha256": pair.digest, "archiveSha256": pair.scope["archive"]["sha256"],
            "archiveBytes": pair.scope["archive"]["byteSize"], "manifestSha256": pair.scope["manifest"]["sha256"],
            "manifestBytes": pair.scope["manifest"]["byteSize"], "generation": pair.restore_pins["generation"],
            "proofGeneration": pair.restore_pins["proof_generation"], "receiptSha256": pair.restore_pins["receipt_sha256"],
            "restoredAt": receipt["restoredAt"],
        }
        timestamp = receipt["restoredAt"]
        assert len(timestamp) == 24 and timestamp.endswith("Z") and len(timestamp.split(".")[1]) == 4
        observed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        assert before.replace(microsecond=before.microsecond // 1000 * 1000) <= observed <= after
    assert pair.client.downloads - downloads == 8  # proof, exact scope, exact sidecar, full archive, twice
    assert len(verifications) == len(pointers) == 2
    assert all(raw == pair.manifest_bytes and fresh is True for _, raw, fresh in verifications)
    assert all(before <= datetime.fromisoformat(pointer.created_at) <= after for pointer in pointers)
    assert all(bound == requested and bound > 2**53 and etag for _, bound, requested, etag in json_reads)
    assert [name.rsplit("/", 1)[1] for name, *_ in json_reads] == ["proof.json", "scope.json", pair.module.MANIFEST] * 2
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("fault", [
    "scope-type", "scope-digest", "scope-empty", "scope-too-large", "scope-duplicate", "scope-typed-size",
    "scope-unsafe-path", "scope-unknown-field", "instance", "solver", "engine-job", "receipt-type",
    "receipt-format", "generation-type", "generation-zero", "generation-leading-zero", "generation-overflow",
    "proof-generation-type", "proof-generation-overflow", "stored-cap", "tar-cap", "manifest-cap",
])
def test_held_restore_requires_strict_scope_identity_and_pins_before_storage(tmp_path, monkeypatch, fault):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    objects = deepcopy(pair.client.objects)
    overrides = {}
    if fault == "scope-type":
        overrides["scope_bytes"] = bytearray(pair.raw)
    elif fault == "scope-digest":
        overrides["scope_sha256"] = "0" * 64
    elif fault in {"scope-empty", "scope-too-large", "scope-duplicate"}:
        raw = {"scope-empty": b"", "scope-too-large": b" " * (pair.module.MAX_SCOPE_BYTES + 1),
               "scope-duplicate": pair.raw.replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1')}[fault]
        overrides.update(scope_bytes=raw, scope_sha256=_sha(raw))
    elif fault in {"scope-typed-size", "scope-unsafe-path", "scope-unknown-field"}:
        scope = deepcopy(pair.scope)
        if fault == "scope-typed-size":
            scope["archive"]["byteSize"] = True
        elif fault == "scope-unsafe-path":
            scope["source"]["evidencePath"] = "cases/c23_u17/../a0/evidence"
        else:
            scope["unexpected"] = "private-untrusted-input"
        raw = pair.module._json_bytes(scope)
        overrides.update(scope_bytes=raw, scope_sha256=_sha(raw))
    elif fault in {"instance", "solver", "engine-job"}:
        key = {"instance": "expected_instance_id", "solver": "expected_solver_id", "engine-job": "expected_engine_job_id"}[fault]
        overrides[key] = "different-instance" if fault == "instance" else "99999999-1111-4111-8111-111111111111"
    elif fault.startswith("receipt"):
        overrides["receipt_sha256"] = True if fault == "receipt-type" else "A" * 64
    elif fault.endswith("-cap"):
        limit = {"stored-cap": "_MAX_REMOTE_EVIDENCE_STORED_BYTES", "tar-cap": "_MAX_LOCAL_EVIDENCE_TAR_BYTES",
                 "manifest-cap": "MAX_EVIDENCE_MANIFEST_BYTES"}[fault]
        monkeypatch.setattr(evidence_store, limit, 1)
    else:
        key = "proof_generation" if fault.startswith("proof-") else "generation"
        overrides[key] = True if fault.endswith("type") else ("0" if fault.endswith("zero") and "leading" not in fault
                                                             else "01" if "leading" in fault else str(2**64))

    def forbidden(*args, **kwargs):
        pytest.fail("invalid pins/native limits must be refused before ADC or GCS")

    monkeypatch.setattr(pair.restorer._contract, "_configured_store", forbidden)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair, **overrides)
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("target", ["proof", "scope", "manifest", "archive"])
@pytest.mark.parametrize("fault", ["bytes", "size", "crc", "generation", "metadata", "content-type", "etag", "encoding"])
def test_held_restore_refuses_tampered_remote_objects_without_repair_writes(tmp_path, monkeypatch, target, fault):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    obj = _held_restore_object(pair, target)
    if fault == "bytes":
        obj.data = bytes([obj.data[0] ^ 1]) + obj.data[1:]
    elif fault == "size":
        obj.data += b"unapproved bytes"
    elif fault == "crc":
        obj.crc32c = "AAAAAA=="
    elif fault == "generation":
        obj.generation += 1
    elif fault == "metadata":
        obj.metadata["unexpected-private-metadata"] = "must-not-escape"
    elif fault == "content-type":
        obj.content_type = "application/octet-stream"
    elif fault == "etag":
        obj.etag = ""
    else:
        obj.content_encoding = "gzip"
    objects = deepcopy(pair.client.objects)
    with pytest.raises(pair.restorer.HeldRestorationRefused) as refused:
        _held_restore_call(pair)
    assert str(refused.value) == "held evidence restoration refused; source remains held"
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("fault", [
    "schema-bool", "unknown-field", "cleanup", "registration", "foreign-scope", "scope-digest",
    "archive-bucket", "archive-prefix", "archive-generation", "archive-created-at", "archive-size-type",
    "archive-zstd", "manifest-bucket", "manifest-association", "manifest-generation-type", "manifest-crc",
    "scope-association", "scope-digest-pin", "count", "member-set", "verification-type", "self-reference",
])
def test_held_restore_refuses_wrong_proof_contract_even_with_matching_receipt_hash(tmp_path, monkeypatch, fault):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    proof = {key: deepcopy(value) for key, value in pair.proof.items() if key != "proofObject"}
    if fault == "schema-bool":
        proof["schemaVersion"] = True
    elif fault == "unknown-field":
        proof["unexpected"] = "untrusted-private-value"
    elif fault in {"cleanup", "registration"}:
        proof["authorizesCleanup" if fault == "cleanup" else "authorizesRegistration"] = True
    elif fault == "foreign-scope":
        proof["scope"]["source"]["evidencePath"] = "cases/c23_u18/a0/evidence"
    elif fault == "scope-digest":
        proof["scopeSha256"] = "0" * 64
    elif fault.startswith("archive-"):
        field, value = {
            "archive-bucket": ("bucket", "different-bucket"), "archive-prefix": ("objectKey", "solver-evidence/v1/foreign.tar.zst"),
            "archive-generation": ("generation", str(int(pair.restore_pins["generation"]) + 1)),
            "archive-created-at": ("createdAt", "1970-01-01T00:00:00+00:00"),
            "archive-size-type": ("storedSize", str(proof["archive"]["storedSize"])), "archive-zstd": ("zstdLevel", 3),
        }[fault]
        proof["archive"][field] = value
    elif fault.startswith("manifest-"):
        field, value = {
            "manifest-bucket": ("bucket", "different-bucket"), "manifest-association": ("objectKey", proof["scopeObject"]["objectKey"]),
            "manifest-generation-type": ("generation", int(proof["manifest"]["generation"])), "manifest-crc": ("crc32c", "AAAAAB=="),
        }[fault]
        proof["manifest"][field] = value
    elif fault == "scope-association":
        proof["scopeObject"]["objectKey"] = proof["scopeObject"]["objectKey"].replace(pair.digest, "0" * 64)
    elif fault == "scope-digest-pin":
        proof["scopeObject"]["sha256"] = "0" * 64
    elif fault == "count":
        proof["verification"]["closedMemberCount"] += 1
    elif fault == "member-set":
        proof["verification"]["closedMemberSetSha256"] = "0" * 64
    elif fault == "verification-type":
        proof["verification"]["freshGenerationPinnedDownload"] = 1
    else:
        proof["proofObject"] = pair.proof["proofObject"]
    _replace_held_restore_proof(pair, proof)
    objects = deepcopy(pair.client.objects)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair)
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("pin", ["proof_generation", "generation", "receipt_sha256"])
def test_held_restore_never_discovers_or_falls_back_from_independent_receipt_pins(tmp_path, monkeypatch, pin):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    objects = deepcopy(pair.client.objects)
    downloads = pair.client.downloads
    requested = []
    get_blob = _FakeBucket.blob
    wrong = "0" * 64 if pin == "receipt_sha256" else str(int(pair.restore_pins[pin]) + 100)
    expected_proof_generation = int(wrong if pin == "proof_generation" else pair.restore_pins["proof_generation"])

    def blob(bucket, name, *, generation=None):
        requested.append((name, generation))
        return get_blob(bucket, name, generation=generation)

    monkeypatch.setattr(_FakeBucket, "blob", blob)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair, **{pin: wrong})
    assert requested == [(pair.proof["proofObject"]["objectKey"], expected_proof_generation)]
    assert pair.client.downloads - downloads == (0 if pin == "proof_generation" else 1)
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("target", ["proof", "scope", "manifest", "archive"])
@pytest.mark.parametrize("fault", ["generation", "etag", "metadata"])
def test_held_restore_rechecks_all_remote_identities_after_real_full_verification(tmp_path, monkeypatch, target, fault):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    original = EvidenceObjectStore.verify_all_manifest_members
    verified = []

    def drift(store, pointer, **kwargs):
        count = original(store, pointer, **kwargs)
        verified.append(count)
        obj = _held_restore_object(pair, target)
        if fault == "generation":
            obj.generation += 1
        elif fault == "etag":
            obj.etag = '"changed-after-full-download"'
        else:
            obj.metadata["unexpected"] = "private-untrusted-value"
        return count

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", drift)
    before = deepcopy(pair.client.objects)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair)
    assert verified == [pair.scope["manifest"]["closedMemberCount"] - 1]
    after = deepcopy(pair.client.objects)
    assert after != before
    _assert_held_restore_retained(pair, after)


@pytest.mark.parametrize("target", ["proof", "scope", "manifest"])
def test_held_restore_refuses_etag_change_between_pinned_read_and_recheck(tmp_path, monkeypatch, target):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    obj = _held_restore_object(pair, target)
    original = _FakeBlob.download_to_file
    reads = []

    def change(blob, file, **kwargs):
        original(blob, file, **kwargs)
        if pair.client.objects[blob._identity] is obj:
            reads.append(blob.name)
            obj.etag = '"changed-during-download"'

    monkeypatch.setattr(_FakeBlob, "download_to_file", change)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair)
    assert len(reads) == 1
    _assert_held_restore_retained(pair, deepcopy(pair.client.objects))


@pytest.mark.parametrize("wrong_count", [0, True, "8", None])
def test_held_restore_refuses_incomplete_or_untyped_native_member_count(tmp_path, monkeypatch, wrong_count):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    objects = deepcopy(pair.client.objects)
    original = EvidenceObjectStore.verify_all_manifest_members
    calls = []

    def incomplete(store, pointer, **kwargs):
        calls.append(original(store, pointer, **kwargs))
        return wrong_count

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", incomplete)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair)
    assert calls == [pair.scope["manifest"]["closedMemberCount"] - 1]
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("stage", ["configuration", "metadata", "download", "full-verification", "remote-pointer"])
def test_held_restore_suppresses_private_failure_details_and_never_returns_a_receipt(tmp_path, monkeypatch, capsys, stage):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    objects = deepcopy(pair.client.objects)
    secret = "private-provider-authentication-path-metadata\nINJECTED"

    def fail(*args, **kwargs):
        raise RuntimeError(secret)

    if stage == "configuration":
        monkeypatch.setattr(pair.restorer._contract, "_configured_store", fail)
    elif stage == "metadata":
        monkeypatch.setattr(_FakeBlob, "reload", fail)
    elif stage == "download":
        monkeypatch.setattr(_FakeBlob, "download_to_file", fail)
    else:
        monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members" if stage == "full-verification"
                            else "verify_remote_pointer", fail)
    with pytest.raises(pair.restorer.HeldRestorationRefused) as refused:
        _held_restore_call(pair)
    assert str(refused.value) == "held evidence restoration refused; source remains held"
    assert refused.value.__cause__ is None and refused.value.__suppress_context__ is True
    output = capsys.readouterr()
    assert not output.out and not output.err
    _assert_held_restore_retained(pair, objects)


@pytest.mark.parametrize("fault", ["member-hash", "missing-member", "inner-sidecar", "tar-digest", "trailing-frame"])
def test_held_restore_rejects_bad_native_archive_even_when_outer_custody_is_consistent(tmp_path, monkeypatch, fault):
    pair = _held_restore_pair(tmp_path, monkeypatch)
    files = {path.relative_to(tmp_path / "original").as_posix(): path.read_bytes()
             for path in (tmp_path / "original").rglob("*") if path.is_file()}
    log = "openfoam/logs/log.simpleFoam"
    if fault == "member-hash":
        files[log] = b"wrong immutable solver log\n"
    elif fault == "missing-member":
        del files[log]
    elif fault == "inner-sidecar":
        files[pair.module.MANIFEST] += b"\n"
    tar_bytes = _tar_with_members([(tarfile.TarInfo(name), raw) for name, raw in sorted(files.items())])
    stored = zstandard.ZstdCompressor(level=10).compress(tar_bytes)
    if fault == "trailing-frame":
        stored += zstandard.ZstdCompressor().compress(b"unapproved trailing bytes")
    scope = deepcopy(pair.scope)
    scope["archive"] = {"sha256": _sha(stored), "byteSize": len(stored),
                        "tarSha256": "0" * 64 if fault == "tar-digest" else _sha(tar_bytes),
                        "tarByteSize": len(tar_bytes)}
    scope_raw = pair.module._json_bytes(scope)
    digest = _sha(scope_raw)
    pair.restore_scope = scope_raw
    pair.restore_pins["scope_sha256"] = digest
    archive = deepcopy(pair.proof["archive"])
    archive.update(storedSha256=_sha(stored), storedSize=len(stored),
                   tarSha256=scope["archive"]["tarSha256"], tarSize=len(tar_bytes),
                   crc32c=base64.b64encode(google_crc32c.Checksum(stored).digest()).decode("ascii"),
                   objectKey=f"{pair.module.FORENSIC_PREFIX}/sha256/{_sha(stored)[:2]}/{_sha(stored)}.tar.zst")
    record = ArchiveRecord(Path("unused-fixture-path"), _sha(stored), len(stored), archive["tarSha256"], len(tar_bytes), 10)
    pair.client.objects[(archive["bucket"], archive["objectKey"])] = _StoredObject(
        stored, evidence_store._archive_metadata(record), evidence_store.ARCHIVE_MIME_TYPE,
        archive["crc32c"], int(archive["generation"]),
    )

    def association(name, raw, generation):
        key = f"{pair.module.FORENSIC_PREFIX}/associations/{digest}/{name}"
        crc = base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")
        pair.client.objects[("test-bucket", key)] = _StoredObject(
            raw, {"purpose": pair.module.PURPOSE, "scope-sha256": digest,
                  "sha256": _sha(raw), "byte-size": str(len(raw))}, "application/json", crc, int(generation),
        )
        return {"bucket": "test-bucket", "objectKey": key, "generation": generation,
                "sha256": _sha(raw), "byteSize": len(raw), "crc32c": crc}

    proof = {key: deepcopy(value) for key, value in pair.proof.items() if key != "proofObject"}
    proof.update(scopeSha256=digest, scope=scope, archive=archive,
                 scopeObject=association("scope.json", scope_raw, proof["scopeObject"]["generation"]),
                 manifest=association(pair.module.MANIFEST, pair.manifest_bytes, proof["manifest"]["generation"]))
    ref = association("proof.json", pair.module._json_bytes(proof), pair.restore_pins["proof_generation"])
    pair.restore_pins["receipt_sha256"] = _sha(pair.module._json_bytes({**proof, "proofObject": ref}))
    objects = deepcopy(pair.client.objects)
    original = EvidenceObjectStore.verify_all_manifest_members
    calls, native_failures = [], []

    def verify(store, pointer, **kwargs):
        calls.append((pointer, kwargs))
        try:
            return original(store, pointer, **kwargs)
        except EvidenceHydrationError as exc:
            native_failures.append(str(exc))
            raise

    monkeypatch.setattr(EvidenceObjectStore, "verify_all_manifest_members", verify)
    with pytest.raises(pair.restorer.HeldRestorationRefused):
        _held_restore_call(pair)
    assert len(calls) == 1
    assert calls[0][1] == {"expected_manifest": pair.manifest_bytes, "fresh_download": True}
    expected_error = {
        "member-hash": "archive member failed manifest verification",
        "missing-member": "manifest member missing from archive",
        "inner-sidecar": "restored evidence manifest does not match local manifest",
        "tar-digest": "uncompressed tar size or SHA-256 does not match pointer",
        "trailing-frame": "uncompressed tar exceeds the size recorded in its pointer",
    }[fault]
    assert len(native_failures) == 1 and expected_error in native_failures[0]
    _assert_held_restore_retained(pair, objects)


def _held_operator_module():
    spec = importlib.util.spec_from_file_location(
        "held_operator_store_test",
        Path(__file__).resolve().parents[1] / "scripts/deploy/hz-held-maintenance.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _held_container_row(project, service):
    return {"id": "e" * 64, "image": "sha256:" + "d" * 64, "running": True, "paused": False,
        "restarting": False, "startedAt": "2026-01-01T00:00:00Z", "restarts": 0,
        "project": project, "service": service, "mounts": [
            {"Type": "volume", "Name": project + "_results", "Driver": "local", "Mode": "z",
             "Source": "/var/lib/docker/volumes/" + project + "_results/_data", "Destination": "/data/airfoilfoam",
             "RW": service != "node-api", "Propagation": ""},
            {"Type": "bind", "Source": "/synthetic/pinned-release", "Destination": "/app", "Mode": "ro",
             "RW": False, "Propagation": "rprivate", "preserveExtra": {"value": "unchanged"}},
            {"Type": "tmpfs", "Source": "", "Destination": "/tmp/private-cache", "Mode": "", "RW": True, "Propagation": ""},
        ]}


def test_held_operator_container_snapshots_ignore_only_mount_order_and_keep_all_fields(monkeypatch):
    host = _held_operator_module()
    services = ("worker", "api", "sweeper", "node-api")
    calls = []
    def inspect(command, **kwargs):
        assert command[:3] == ["docker", "inspect", "--format"]
        assert kwargs["limit"] == 64 * 1024
        service = command[-1].removeprefix("fixture-").removesuffix("-1")
        row = _held_container_row("fixture", service)
        offset = len(calls) % 3
        row["mounts"] = row["mounts"][offset:] + row["mounts"][:offset]
        calls.append(deepcopy(row))
        return host.canonical(row)
    monkeypatch.setattr(host, "command", inspect)
    before = host.containers("fixture", services, host.Deadline())
    after = host.containers("fixture", services, host.Deadline())
    assert before == after
    assert calls[0]["mounts"] != calls[4]["mounts"]
    for service in services:
        expected = _held_container_row("fixture", service)
        expected["mounts"].sort(key=lambda row: row["Destination"])
        assert before[service] == expected  # Includes every original/unknown field.


@pytest.mark.parametrize("field,value", [("Source", "/different/source"), ("Name", "different-volume"),
    ("Type", "volume"), ("Destination", "/different-destination"),
    ("RW", True), ("Mode", "different-mode"), ("Propagation", "rshared"), ("Driver", "different-driver"),
    ("preserveExtra", {"value": "changed"})])
def test_held_operator_normalized_mounts_retain_every_identity_difference(monkeypatch, field, value):
    host = _held_operator_module()
    first = _held_container_row("fixture", "sweeper")
    second = deepcopy(first)
    second["mounts"][1][field] = value
    snapshots = iter((first, second))
    monkeypatch.setattr(host, "command", lambda *a, **k: host.canonical(next(snapshots)))
    assert host.containers("fixture", ("sweeper",), host.Deadline()) != host.containers("fixture", ("sweeper",), host.Deadline())


@pytest.mark.parametrize("fault", ["not-object", "missing", "not-string", "relative", "dot", "parent", "duplicate",
                                  "double-slash", "trailing-slash", "control", "type", "source", "rw", "mode"])
def test_held_operator_container_snapshot_refuses_malformed_or_duplicate_mounts(monkeypatch, fault):
    host = _held_operator_module()
    row = _held_container_row("fixture", "sweeper")
    mount = row["mounts"][1]
    if fault == "not-object":
        row["mounts"][1] = None
    elif fault == "missing":
        del mount["Destination"]
    elif fault == "duplicate":
        row["mounts"].append(deepcopy(mount))
    elif fault in {"type", "source", "rw", "mode"}:
        mount[{"type": "Type", "source": "Source", "rw": "RW", "mode": "Mode"}[fault]] = None
    else:
        mount["Destination"] = {"not-string": 7, "relative": "app", "dot": "/./app", "parent": "/x/../app",
            "double-slash": "//app", "trailing-slash": "/app/", "control": "/app\n"}[fault]
    monkeypatch.setattr(host, "command", lambda *a, **k: json.dumps(row).encode())
    with pytest.raises(host.HeldOperatorRefused):
        host.containers("fixture", ("sweeper",), host.Deadline())


@pytest.mark.parametrize("fault", ["after-link", "competing-link", "replaced-before-sync", "persistent-sync"])
def test_held_operator_receipt_rollback_removes_only_its_own_inode(tmp_path, monkeypatch, fault):
    # The API-reader journey covers the full phase. Isolate publication here to
    # inject OS failures and replacement names without changing solver custody.
    host = _held_operator_module()
    private = tmp_path / "private-receipts"
    private.mkdir(mode=0o700)
    output = private / "phase.json"
    saved = private / "previous.json"
    saved.write_bytes(b"retain previous receipt")
    competitor = b"retain competing receipt"
    native_link, native_fsync = host.os.link, host.os.fsync
    links, syncs = [], []

    def link(source, target, **kwargs):
        links.append((source, target))
        if fault == "competing-link":
            output.write_bytes(competitor)
        native_link(source, target, **kwargs)
        if fault == "after-link":
            raise KeyboardInterrupt("interrupted after exclusive receipt link")

    def fsync(fd):
        if host.stat.S_ISDIR(host.os.fstat(fd).st_mode):
            syncs.append(output.exists())
            if fault == "replaced-before-sync":
                output.unlink()
                output.write_bytes(competitor)
                raise OSError("private directory sync failed after replacement")
            if fault == "persistent-sync":
                raise OSError("private directory sync remains unavailable")
        return native_fsync(fd)

    monkeypatch.setattr(host, "os", SimpleNamespace(**{**vars(host.os), "link": link, "fsync": fsync}))
    with pytest.raises(KeyboardInterrupt if fault == "after-link" else OSError):
        host.write_phase(output, {"testFixture": "isolated publication ownership"})
    assert len(links) == 1
    if fault in ("competing-link", "replaced-before-sync"):
        assert output.read_bytes() == competitor
        assert syncs == ([] if fault == "competing-link" else [True])
    else:
        assert not output.exists()
        assert syncs == ([False] if fault == "after-link" else [True, False])
    assert saved.read_bytes() == b"retain previous receipt"
    assert not list(private.glob(".held-phase-*"))


def test_held_operator_accepts_only_the_real_generation_pinned_full_restore_receipt(tmp_path, monkeypatch):
    pair = _held_restore_pair(tmp_path, monkeypatch, same_stop=True)
    objects = deepcopy(pair.client.objects)
    host = _held_operator_module()
    selection = {
        "scopeSha256": pair.digest, "archiveGeneration": pair.restore_pins["generation"],
        "proofGeneration": pair.restore_pins["proof_generation"],
        "receiptSha256": pair.restore_pins["receipt_sha256"],
    }
    scope = host.validate_scope(pair.restore_scope, pair.digest, *pair.expected)
    # A backup can cover an earlier report. Removing a local copy requires
    # the exact stopped report, including an integer sequence on both sides.
    for report_change, stop_change in [
        ({}, {"sequence": scope["report"]["sequence"] + 1}),
        ({}, {"contentSignature": "c" * 64}),
        ({}, {"assignmentSignature": "d" * 64}),
        ({"sequence": 1}, {"sequence": True}),
        ({"sequence": True}, {"sequence": 1}),
    ]:
        invalid = deepcopy(scope)
        invalid["report"].update(report_change)
        invalid["stop"].update(stop_change)
        raw = host.canonical(invalid) + b"\n"
        with pytest.raises(host.HeldOperatorRefused):
            host.validate_scope(raw, _sha(raw), *pair.expected)
    receipt = _held_restore_call(pair)
    assert host.validate_restoration(receipt, selection, scope) == receipt
    assert int(receipt["generation"]) > 2**53 and type(receipt["generation"]) is str
    for key in ("generation", "proofGeneration", "receiptSha256", "archiveSha256", "manifestSha256"):
        changed = {**receipt, key: "2" if key.endswith("Generation") or key == "generation" else "f" * 64}
        with pytest.raises(host.HeldOperatorRefused):
            host.validate_restoration(changed, selection, scope)
    _assert_held_restore_retained(pair, objects)


_HELD_OPERATOR_BAD_FRAMES = [
    b"", b"\n", b"{}", b"{}\r\n", b"{}\n{}\n", b"{}\nprivate trailing data",
    b'{"a":1,"a":1}\n', b'{"b":1,"a":2}\n', b'{"a": 1}\n', b'{"a":1.0}\n',
    b'{"a":-0}\n', b'{"a":-0.0}\n', b'{"a":NaN}\n', b'{"a":Infinity}\n',
    b'{"a":9007199254740992}\n', b'{"a":1e999}\n', b'{"a":"\\u0061"}\n',
    b'{"a":"\\n"}\n', b'{"a":"\xc3\xa9"}\n', b'{"a":}\n',
    b"[" * 34 + b"0" + b"]" * 34 + b"\n", b'"' + b"x" * (128 * 1024) + b'"\n',
]


@pytest.mark.parametrize("raw", _HELD_OPERATOR_BAD_FRAMES, ids=lambda raw: _sha(raw)[:10])
def test_held_operator_parse_frame_refuses_ambiguous_unbounded_or_noncanonical_input(raw):
    host = _held_operator_module()
    with pytest.raises(ValueError):
        host.parse_frame(raw)


def _held_node_probe(tmp_path, program, payload, *, vm=False):
    """Import the actual adapter in a credential-free, socket-free subprocess.

    VM-only runtime tests replace fixed installed filesystem/module boundaries;
    they do not prove DB ownership, signatures or a deployed Node installation.
    """
    node = shutil.which("node")
    if node is None:
        pytest.skip("optional Node interop requires the node command")
    script = tmp_path / "held-node-probe.mjs"
    script.write_text(
        'import assert from "node:assert/strict";\n'
        'import { readFileSync } from "node:fs";\n'
        'import { pathToFileURL } from "node:url";\n'
        'import { PassThrough } from "node:stream";\n'
        'const adapterPath = process.argv[2];\n'
        'const adapter = await import(pathToFileURL(adapterPath).href);\n'
        'const request = JSON.parse(readFileSync(0, "utf8"));\n' + program,
        encoding="utf-8",
    )
    adapter = Path(__file__).resolve().parents[1] / "scripts/deploy/hz-held-node.mjs"
    result = subprocess.run(
        [node, "--no-warnings", *(["--experimental-vm-modules"] if vm else []), str(script), str(adapter)],
        input=json.dumps(payload).encode(), cwd=tmp_path,
        env={"PATH": os.defpath, "TZ": "UTC"}, capture_output=True, timeout=15, check=False,
    )
    assert result.returncode == 0, result.stderr.decode("utf-8", errors="replace")
    assert result.stderr == b""
    return json.loads(result.stdout)


def test_held_operator_python_and_node_parse_the_same_strict_canonical_frames(tmp_path):
    host = _held_operator_module()
    values = [{"alpha": alpha, "generation": "18446744073709551615", "nested": [True, None, {"a": "ASCII"}]}
              for alpha in (0, 1, 1.25, -0.5, 0.00001, -0.00001, 0.0001, 9007199254740991)]
    good = [host.canonical(value) + b"\n" for value in values]
    for raw, value in zip(good, values):
        assert host.parse_frame(raw) == value
    result = _held_node_probe(tmp_path, r"""
const good = request.good.map(encoded => {
  const raw = Buffer.from(encoded, "base64");
  const value = adapter.parseFrame(raw);
  assert.equal(adapter.canonical(value) + "\n", raw.toString("ascii"));
  return (adapter.canonical(value) + "\n");
});
for (const encoded of request.bad)
  assert.throws(() => adapter.parseFrame(Buffer.from(encoded, "base64")));
const boundary = Buffer.from('"' + 'x'.repeat(14) + '"\n');
assert.equal(adapter.parseFrame(boundary, 16), 'x'.repeat(14));
assert.throws(() => adapter.parseFrame(boundary, 15));
process.stdout.write(JSON.stringify(good));
""", {
        "good": [base64.b64encode(raw).decode() for raw in good],
        "bad": [base64.b64encode(raw).decode() for raw in _HELD_OPERATOR_BAD_FRAMES],
    })
    assert [raw.encode() for raw in result] == good
    for raw in result:
        assert host.parse_frame(raw.encode()) in values
    assert host.parse_frame(b'"' + b"x" * 14 + b'"\n', 16) == "x" * 14
    with pytest.raises(host.HeldOperatorRefused):
        host.parse_frame(b'"' + b"x" * 14 + b'"\n', 15)


@pytest.mark.parametrize("fault", ["split", "unsolicited", "double", "trailing", "oversized", "eof",
                                      "input-error", "output-error", "timeout", "expired", "reentrant", "replay"])
def test_held_operator_private_frames_bound_reads_and_never_queue_replays(tmp_path, fault):
    result = _held_node_probe(tmp_path, r"""
const input = new PassThrough(), output = new PassThrough();
const frames = new adapter.PrivateFrames(input, output, Date.now() + 2000);
const refusal = "Held operator peer refused; source custody remains required";
const secret = "synthetic private provider/raw bytes";
const raw = Buffer.from('{"ok":true}\n');
try {
  if (request === "unsolicited") {
    input.write(raw);
    assert.throws(() => frames.next(), { message: refusal });
  } else if (request === "expired") {
    frames.deadlineAt = Date.now() - 1;
    assert.throws(() => frames.next(), { message: refusal });
  } else if (["split", "reentrant", "replay"].includes(request)) {
    const pending = frames.next();
    if (request === "reentrant") assert.throws(() => frames.next(), { message: refusal });
    for (const byte of raw) input.write(Buffer.from([byte]));
    assert.deepEqual(await pending, { ok: true });
    if (request === "replay") {
      input.write(raw);
      assert.throws(() => frames.next(), { message: refusal });
      await assert.rejects(frames.send({ ok: true }), { message: refusal });
    } else {
      let written = "";
      output.on("data", chunk => { written += chunk.toString("ascii"); });
      await frames.send({ ok: true });
      assert.equal(written, raw.toString("ascii"));
    }
  } else {
    if (request === "timeout") frames.deadlineAt = Date.now() + 200;
    const rejected = assert.rejects(frames.next(request === "oversized" ? 16 : undefined), { message: refusal });
    if (request === "double") input.write(Buffer.concat([raw, raw]));
    if (request === "trailing") input.write(Buffer.concat([raw, Buffer.from(secret)]));
    if (request === "oversized") input.write(Buffer.alloc(18, 120));
    if (request === "eof") input.end('{"unfinished":');
    if (request === "input-error") input.emit("error", Error(secret));
    if (request === "output-error") output.emit("error", Error(secret));
    await rejected;
    assert.throws(() => frames.next(), { message: refusal });
    await assert.rejects(frames.send({ ok: true }), { message: refusal });
  }
} finally {
  frames.close();
  for (const event of ["data", "end", "error"]) assert.equal(input.listenerCount(event), 0);
  assert.equal(output.listenerCount("error"), 0);
  input.destroy(); output.destroy();
}
process.stdout.write(JSON.stringify({ checked: request }));
""", fault)
    assert result == {"checked": fault}


@pytest.mark.parametrize("raw", [b'{"secret":"synthetic-private-provider-response",}\n', b"{}\n", b"{}\n{}\n", b"partial private raw bytes"])
def test_held_operator_node_cli_suppresses_malformed_input_and_private_diagnostics(tmp_path, raw):
    node = shutil.which("node")
    if node is None:
        pytest.skip("optional Node interop requires the node command")
    result = subprocess.run(
        [node, str(Path(__file__).resolve().parents[1] / "scripts/deploy/hz-held-node.mjs")],
        input=raw, cwd=tmp_path, env={"PATH": os.defpath, "TZ": "UTC"},
        capture_output=True, timeout=15, check=False,
    )
    assert result.returncode == 1
    assert result.stdout == result.stderr == b""


_HELD_OPERATOR_NODE_RUNTIME_PROBE = r"""
import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { SourceTextModule, SyntheticModule, createContext, compileFunction, runInContext } from "node:vm";

// Run the unmodified adapter with virtual installed files and module transport.
// No /app, /data, database, network, installed packages or real env is consulted.
const state = { fault: request.fault, connections: [], exchanges: [], peerCalls: 0,
  volumeDrift: request.fault === "volume-before", privateText: "synthetic private SQL/raw/provider details" };
const context = createContext({ Buffer, setTimeout, clearTimeout, fixture: state });
runInContext(`globalThis.process = { env: { DATABASE_URL: "fixture-db",
  ENGINE_CONTROL_PLANE_TOKEN: "synthetic-unused-control-token-with-32-bytes" },
  execPath: "/fixture/node", versions: { node: "fixture-version" }, argv: [], exitCode: 0 };`, context);
context.process.exit = () => assert.fail("fixture must never exit the test process");
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const peer = "apps/sweeper/src/held-unpacked-peer.ts";
const custody = "apps/sweeper/src/held-unpacked-custody.ts";
const owner = "apps/sweeper/src/registered-retention-owner.ts";
const files = new Map([
  ["/app/" + owner, Buffer.from("exports.fixtureOwner = true;")],
  ["/app/pnpm-lock.yaml", Buffer.from("fixture-lock")],
  ["/fixture/node", Buffer.from("fixture executable identity")],
]);
const job = "/data/airfoilfoam/jobs/00000000-0000-4000-8000-000000000001";
const volume = {};
for (const [index, [name, path]] of Object.entries({ data: "/data/airfoilfoam", jobs: "/data/airfoilfoam/jobs",
  job, execute: job + "/.execute.lock", publication: job + "/.publication.lock" }).entries())
  volume[name] = { path, device: 17, inode: index + 10 };
const virtualFs = {
  readFileSync(path) {
    assert(files.has(path), "unexpected virtual file read"); return files.get(path);
  },
  realpathSync(path) {
    assert(files.has(path) || Object.values(volume).some(pin => pin.path === path), "unexpected realpath");
    return path;
  },
  lstatSync(path) {
    const entry = Object.entries(volume).find(([, pin]) => pin.path === path);
    assert(entry, "unexpected volume stat");
    const [name, pin] = entry;
    return { dev: pin.device, ino: pin.inode + (state.volumeDrift && name === "job" ? 1 : 0), nlink: 1,
      isFile: () => ["execute", "publication"].includes(name),
      isDirectory: () => !["execute", "publication"].includes(name) };
  },
};
// safeFile also stats the fixed installed source files.
const volumeStat = virtualFs.lstatSync;
virtualFs.lstatSync = path => files.has(path) ? { isFile: () => true } : volumeStat(path);
const postgres = (url, options) => {
  assert.equal(url, "fixture-db");
  const record = { options, queries: [], ends: [] }; state.connections.push(record);
  return {
    async unsafe(query) {
      record.queries.push(query);
      if (state.fault === "sql-error") throw Error(state.privateText);
      let mode = options.connection.default_transaction_read_only;
      if (state.fault === "read-only") mode = mode === "on" ? "off" : "on";
      return [{ transaction_read_only: mode }];
    },
    async end(options) { record.ends.push(options); },
  };
};
const modules = {
  typescript: { transpileModule: source => ({ outputText: source }), ScriptTarget: { ES2022: 1 }, ModuleKind: { CommonJS: 1 } },
  postgres, "drizzle-orm/postgres-js": { drizzle: () => ({ fixtureDb: true }) }, "./src/schema.ts": {},
  "@aerodb/db/registered-worker-archive-owner": { registeredWorkerArchiveOwner() {} },
  "@aerodb/db/progressive-evidence-custody": { verifyProgressiveEvidenceCustodyReceipt() {} },
};
const createRequire = path => {
  assert(["/app/package.json", "/app/apps/sweeper/package.json", "/app/packages/db/package.json",
    "/app/" + peer, "/app/" + custody].includes(path), "unexpected module root");
  const require = name => { assert(Object.hasOwn(modules, name), "unexpected module import"); return modules[name]; };
  require.resolve = name => {
    assert(["typescript", "tsx", "postgres", "drizzle-orm", "drizzle-orm/postgres-js"].includes(name));
    const path = "/fixture/modules/" + name; files.set(path, Buffer.from("fixture module " + name)); return path;
  };
  return require;
};
const builtins = {
  "node:crypto": { createHash }, "node:fs": virtualFs, "node:module": { createRequire },
  "node:path": { resolve }, "node:url": { pathToFileURL },
  "node:vm": { compileFunction: (source, parameters, options) =>
    compileFunction(source, parameters, { ...options, parsingContext: context }) },
};
const source = readFileSync(adapterPath, "utf8");
const wrapped = new SourceTextModule(source, { context, identifier: pathToFileURL(adapterPath).href,
  initializeImportMeta(meta) { meta.main = false; meta.url = pathToFileURL(adapterPath).href; } });
await wrapped.link(async name => {
  assert(Object.hasOwn(builtins, name), "unexpected builtin import");
  const values = builtins[name];
  return new SyntheticModule(Object.keys(values), function () {
    for (const [key, value] of Object.entries(values)) this.setExport(key, value);
  }, { context });
});
await wrapped.evaluate();
const operator = wrapped.namespace;
const helper = `exports.runHeldUnpackedPeer = async (db, input, exchange, token) => {
  fixture.peerCalls++;
  if (token !== process.env.ENGINE_CONTROL_PLANE_TOKEN) throw Error("fixture token not forwarded");
  if (fixture.fault === "peer-error") throw Error(fixture.privateText);
  const methods = ["proof", "intent"].includes(input.mode) ? ["plan"] : [input.mode, "authorized"];
  if (fixture.fault === "extra-request") methods.push("forbidden-replay");
  for (const method of methods) await exchange({ method });
  if (fixture.fault === "volume-after") fixture.volumeDrift = true;
  return { plan: { state: "planned" }, ownerSha256: "c".repeat(64),
    witness: [{ path: "openfoam/logs/fixture.log", byteSize: 1, sha256: "d".repeat(64) }],
    complete: fixture.fault === "complete" ? false : ["apply", "verify"].includes(input.mode) };
};`;
const helpers = { [peer]: Buffer.from(helper).toString("base64"), [custody]: Buffer.from("exports.fixture = true;").toString("base64") };
const helperHashes = Object.fromEntries(Object.entries(helpers).map(([path, raw]) => [path, sha(Buffer.from(raw, "base64"))]));
const nodeHashes = { [owner]: sha(files.get("/app/" + owner)), "pnpm-lock.yaml": sha(files.get("/app/pnpm-lock.yaml")) };
const now = Date.now();
const receipt = { scopeSha256: "1".repeat(64), archiveSha256: "2".repeat(64), archiveBytes: 123,
  manifestSha256: "3".repeat(64), manifestBytes: 456, generation: "18446744073709551615",
  proofGeneration: "9007199254741093", receiptSha256: "4".repeat(64), restoredAt: new Date(now - 1000).toISOString() };
const boot = { input: { mode: request.mode, scopeSha256: receipt.scopeSha256, receipt: { ...receipt },
  scope: { source: { engineJobId: job.split("/").at(-1) },
    archive: { sha256: receipt.archiveSha256, byteSize: receipt.archiveBytes },
    manifest: { sha256: receipt.manifestSha256, byteSize: receipt.manifestBytes } } },
  freshReceipt: { ...receipt }, helpers, helperHashes, nodeHashes, expectedNodeRuntimeSha256: null,
  volume, deadlineAt: now + 10000 };
if (request.mode === "verify") boot.input.receipt.restoredAt = new Date(now - 660000).toISOString();
if (request.fault === "node-pin") boot.expectedNodeRuntimeSha256 = "f".repeat(64);
if (request.fault === "source-drift") files.set("/app/" + owner, Buffer.from("changed installed source"));
if (request.fault === "helper-drift") boot.helperHashes[peer] = "f".repeat(64);
if (request.fault === "restoration") boot.freshReceipt.generation = "2";
if (request.fault === "stale") boot.freshReceipt.restoredAt = new Date(now - 601000).toISOString();
if (request.fault === "expired") boot.deadlineAt = now - 1;
context.bootText = JSON.stringify(boot);
const input = runInContext("JSON.parse(bootText)", context);
const exchange = async frame => { state.exchanges.push(frame.method); return {}; };
if (["sql-error", "peer-error"].includes(request.fault)) {
  const incoming = new PassThrough(), outgoing = new PassThrough(), output = [];
  outgoing.on("data", bytes => output.push(bytes));
  const running = operator.main(incoming, outgoing);
  incoming.write(operator.canonical(input, operator.BOOT_BYTES) + "\n");
  await running;
  assert.equal(context.process.exitCode, 1);
  assert.equal(Buffer.concat(output).length, 0);
  assert.equal(incoming.listenerCount("data"), 0);
  outgoing.destroy();
} else if (request.fault) {
  await assert.rejects(operator.runHeldOperator(input, exchange), {
    message: "Held operator peer refused; source custody remains required" });
} else {
  const result = await operator.runHeldOperator(input, exchange);
  assert.equal(result.complete, ["apply", "verify"].includes(request.mode));
  assert.equal(result.databaseReadOnly, ["proof", "verify"].includes(request.mode));
  assert.equal(result.readerWitnesses, 1);
  assert.equal(result.peerRequests, ["proof", "intent"].includes(request.mode) ? 1 : 2);
  assert.equal(result.witnessSha256, sha(operator.canonical(runInContext(
    '[{path:"openfoam/logs/fixture.log",byteSize:1,sha256:"d".repeat(64)}]', context))));
  assert(!JSON.stringify(result).includes(context.process.env.ENGINE_CONTROL_PLANE_TOKEN));
  assert(!JSON.stringify(result).includes(state.privateText));
  // A correct saved runtime pin must remain usable on the next invocation.
  boot.expectedNodeRuntimeSha256 = result.nodeRuntimeSha256;
  context.bootText = JSON.stringify(boot);
  const pinned = await operator.runHeldOperator(runInContext("JSON.parse(bootText)", context), exchange);
  assert.equal(pinned.nodeRuntimeSha256, result.nodeRuntimeSha256);
  assert.equal(pinned.peerRequests, result.peerRequests);
}
const beforeConnect = ["node-pin", "source-drift", "helper-drift", "restoration", "stale", "expired", "volume-before"];
assert.equal(state.connections.length, beforeConnect.includes(request.fault) ? 0 : request.fault ? 1 : 2);
for (const connection of state.connections) {
  assert.deepEqual(connection.queries, ["SHOW transaction_read_only"]);
  assert.deepEqual(JSON.parse(JSON.stringify(connection.ends)), [{ timeout: 2 }]);
  assert.equal(connection.options.max, 1);
  assert.equal(connection.options.connect_timeout, 10);
  assert.equal(connection.options.connection.statement_timeout, "30s");
  assert.equal(connection.options.connection.lock_timeout, "500ms");
  assert.equal(connection.options.connection.default_transaction_read_only, ["proof", "verify"].includes(request.mode) ? "on" : "off");
}
if (request.fault === "extra-request") assert.equal(state.exchanges.length, 2);
if (beforeConnect.includes(request.fault) || request.fault === "read-only") assert.equal(state.peerCalls, 0);
process.stdout.write(JSON.stringify({ checked: request.mode, fault: request.fault }));
"""


@pytest.mark.parametrize("mode", ["proof", "intent", "apply", "verify"])
def test_held_operator_node_runs_all_modes_with_bounded_database_policy_and_cleanup(tmp_path, mode):
    payload = {"mode": mode, "fault": None}
    result = _held_node_probe(tmp_path, _HELD_OPERATOR_NODE_RUNTIME_PROBE, payload, vm=True)
    assert result == {"checked": mode, "fault": None}


@pytest.mark.parametrize("fault", ["node-pin", "source-drift", "helper-drift", "restoration", "stale", "expired",
                                      "volume-before", "volume-after", "read-only", "extra-request", "complete",
                                      "sql-error", "peer-error"])
def test_held_operator_node_refuses_drift_and_interruption_without_replay_or_private_output(tmp_path, fault):
    payload = {"mode": "apply", "fault": fault}
    result = _held_node_probe(tmp_path, _HELD_OPERATOR_NODE_RUNTIME_PROBE, payload, vm=True)
    assert result == {"checked": "apply", "fault": fault}
