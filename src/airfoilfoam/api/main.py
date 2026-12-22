"""FastAPI application exposing airfoil polar CFD jobs."""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import io
import json
import mimetypes
import os
import uuid
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, asynccontextmanager, closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Callable, ContextManager, Iterator, Literal

import numpy as np
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field

from .. import historical_raw_restore, held_raw_restore, processor_file_read, working_file_restore
from .. import __version__, physics
from ..airfoil import load_airfoil
from ..archive_reduction import (
    ArchiveReductionError,
    reduce_remote_archive_clean_cycles,
)
from ..cache import EngineCache
from ..capabilities import FAST_WAKE_VERSION, LOCAL_TIME_STEP_VERSION, MESH_RECOVERY_VERSION, SOLVER_BUDGET_VERSION, URANS_INITIALIZATION_VERSION, URANS_RECOVERY_VERSION
from ..config import Settings, get_settings
from ..evidence_runtime import (
    ARCHIVE_MIME_TYPE,
    EVIDENCE_ARCHIVE_NAME,
    PACKAGED_RAW_DIRS,
    BrokeredRemoteEvidenceReclaim,
    EvidenceCleanupAuthorization,
    EvidenceCleanupError,
    EvidenceDatabaseAssociation,
    evidence_object_store,
    evidence_pointer_path,
    finalize_remote_evidence_cleanup,
    hydrated_pointer_render_source,
    hydrated_render_source,
    reclaim_brokered_remote_evidence,
    hydrated_volume_render_source,
    prepare_brokered_legacy_evidence_archive,
)
from ..evidence_store import (
    MAX_EVIDENCE_MANIFEST_BYTES,
    EvidenceStoreError,
    RemoteEvidencePointer,
    manifest_bundle_member_set_sha256,
    read_remote_pointer,
)
from ..evidence_upload_broker import (
    BrokeredEvidenceIdentity,
    BrokeredEvidenceSessionOwner,
    cancel_brokered_upload_session,
    cancel_brokered_upload_session_by_identity,
    create_brokered_upload_session,
    settle_brokered_upload_session_intent,
    verify_brokered_upload,
)
from ..fast_finite_d_admission import FAST_FINITE_D_VERSION, finite_d_available, validate_finite_d_request
from ..fast_rho_tail_admission import (
    FAST_GAS_PROJECTION_VERSION, FAST_RHO_TAIL_VERSION, FAST_RHO_TAIL_V2_VERSION,
    rho_tail_available, rho_tail_v2_available, validate_fast_rho_tail_request,
)
from ..fast_gas_selector_admission import (
    FAST_GAS_SELECTOR_VERSION, FAST_GAS_SELECTOR_V2_VERSION, gas_selector_available, gas_selector_v2_available,
    validate_fast_gas_selector_request,
)
from ..fast_wake_admission import validate_fast_wake_request
from ..meshing.base import list_meshers
from ..models import (
    AirfoilInput,
    EngineIdentity,
    ImageField,
    JobPhase,
    JobResult,
    JobState,
    JobStatus,
    PolarRequest,
    TurbulenceModel,
)
from ..openfoam.dialects import (
    OPENCFD_2606,
    OPENCFD_2606_IDENTITY,
    UnsupportedEngineIdentity,
    get_openfoam_dialect,
    supported_openfoam_identities,
)
from ..postprocess.images import compute_field_extents, render_animations, render_contours, render_custom_field, render_mean_contours
from ..retention import JobRetentionRefused, delete_job_dir, strip_job_dir
from ..storage import JobStore
from ..submission import SubmissionError, fence_stable_submission, register_stable_submission, submission_cancellation_engine


class StableCancellationRequest(BaseModel):
    expected_engine: EngineIdentity | None = None
    expected_execution_pool: str | None = Field(default=None, min_length=1, max_length=200)


class RuntimeRequest(BaseModel):
    job_ids: list[str] = Field(default_factory=list, max_length=250)


class RenderFieldRequest(BaseModel):
    case_slug: str
    evidence_base: str = "evidence"
    airfoil_points: list[tuple[float, float]]
    chord: float = Field(gt=0)
    speed: float = Field(ge=0)
    field: ImageField
    role: str = Field(default="instantaneous", pattern="^(instantaneous|mean)$")
    zoom_chords: float = Field(default=2.0, gt=0)
    colormap: str | None = None
    levels: int = Field(default=40, ge=3, le=200)
    vmin: float | None = None
    vmax: float | None = None
    frame_index: int | None = Field(default=None, ge=0)
    width_px: int = Field(default=990, ge=320, le=2400)
    height_px: int = Field(default=660, ge=240, le=1800)
    params_hash: str | None = None
    source_mode: Literal["auto", "archive"] = "auto"
    remote: dict[str, object] | None = None


class FieldScaleRequest(BaseModel):
    vmin: float
    vmax: float


class FieldExtentsRequest(BaseModel):
    case_slug: str
    evidence_base: str = "evidence"
    airfoil_points: list[tuple[float, float]]
    chord: float = Field(gt=0)
    speed: float = Field(ge=0)
    fields: list[ImageField] = Field(default_factory=list)
    zoom_chords: float = Field(default=2.0, gt=0)
    max_frames: int | None = Field(default=220, ge=1, le=500)
    source_mode: Literal["auto", "archive"] = "auto"
    remote: dict[str, object] | None = None


class RenderDefaultMediaRequest(BaseModel):
    case_slug: str
    evidence_base: str = "evidence"
    airfoil_points: list[tuple[float, float]]
    chord: float = Field(gt=0)
    speed: float = Field(ge=0)
    fields: list[ImageField] = Field(default_factory=list)
    scales: dict[ImageField, FieldScaleRequest]
    unsteady: bool = False
    zoom_chords: float = Field(default=2.0, gt=0)
    scale_version: int = Field(default=1, ge=1)
    render_profile_key: str = Field(default="default:v1:zoom2")
    source_mode: Literal["auto", "archive"] = "auto"
    remote: dict[str, object] | None = None


class StripJobRequest(BaseModel):
    keep_case_state: bool = False


class EvidenceDatabaseAssociationRequest(BaseModel):
    result_id: uuid.UUID
    result_attempt_id: uuid.UUID
    source_artifact_id: uuid.UUID
    archive_id: uuid.UUID
    member_association_count: int = Field(ge=1)
    member_associations_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    manifest_member_set_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class FinalizeRemoteEvidenceRequest(BaseModel):
    case_slug: str = Field(min_length=1, max_length=240)
    evidence_base: str = Field(min_length=1, max_length=800)
    remote: dict[str, object]
    database_associations: list[EvidenceDatabaseAssociationRequest] = Field(
        min_length=1, max_length=32
    )


class BrokeredEvidenceIdentityRequest(BaseModel):
    brokered_upload_id: uuid.UUID = Field(alias="brokeredUploadId")
    promise_id: uuid.UUID = Field(alias="promiseId")
    promise_point_id: uuid.UUID = Field(alias="promisePointId")
    solver_id: uuid.UUID = Field(alias="solverId")
    source_instance_id: str = Field(alias="sourceInstanceId", min_length=1, max_length=240)
    remote_result_id: uuid.UUID = Field(alias="remoteResultId")
    remote_result_attempt_id: uuid.UUID = Field(alias="remoteResultAttemptId")
    aoa_deg: float = Field(alias="aoaDeg", ge=-180, le=180)
    engine_job_id: str = Field(alias="engineJobId", min_length=1, max_length=240)
    engine_case_slug: str | None = Field(alias="engineCaseSlug", default=None, max_length=240)
    bucket: str = Field(min_length=1)
    object_key: str = Field(alias="objectKey", min_length=1)
    stored_sha256: str = Field(alias="storedSha256", pattern=r"^[0-9a-f]{64}$")
    stored_size: int = Field(alias="storedSize", gt=0)
    tar_sha256: str = Field(alias="tarSha256", pattern=r"^[0-9a-f]{64}$")
    tar_size: int = Field(alias="tarSize", gt=0)
    manifest_sha256: str = Field(alias="manifestSha256", pattern=r"^[0-9a-f]{64}$")
    manifest_size: int = Field(alias="manifestSize", gt=0)
    zstd_level: int = Field(alias="zstdLevel", ge=1, le=22)
    bundled_file_count: int = Field(alias="bundledFileCount", gt=0)

    def identity(self) -> BrokeredEvidenceIdentity:
        return BrokeredEvidenceIdentity(
            bucket=self.bucket,
            object_key=self.object_key,
            stored_sha256=self.stored_sha256,
            stored_size=self.stored_size,
            tar_sha256=self.tar_sha256,
            tar_size=self.tar_size,
            manifest_sha256=self.manifest_sha256,
            manifest_size=self.manifest_size,
            zstd_level=self.zstd_level,
            bundled_file_count=self.bundled_file_count,
        )

    def owner(self) -> BrokeredEvidenceSessionOwner:
        return BrokeredEvidenceSessionOwner(
            brokered_upload_id=str(self.brokered_upload_id),
            promise_id=str(self.promise_id),
            promise_point_id=str(self.promise_point_id),
            solver_id=str(self.solver_id),
            source_instance_id=self.source_instance_id,
            remote_result_id=str(self.remote_result_id),
            remote_result_attempt_id=str(self.remote_result_attempt_id),
            aoa_deg=self.aoa_deg,
            engine_job_id=self.engine_job_id,
            engine_case_slug=self.engine_case_slug,
        )


class BrokeredEvidenceVerifyRequest(BrokeredEvidenceIdentityRequest):
    generation: str = Field(pattern=r"^[1-9][0-9]{0,19}$")


class BrokeredEvidenceCancelRequest(BaseModel):
    upload_url: str = Field(alias="uploadUrl", min_length=1, max_length=8192)
    bucket: str = Field(min_length=1, max_length=222)
    object_key: str = Field(alias="objectKey", min_length=1, max_length=2048)


class BrokeredEvidenceCancelIdentityRequest(BrokeredEvidenceIdentityRequest):
    upload_url: str | None = Field(alias="uploadUrl", default=None, max_length=8192)


class BrokeredEvidenceSessionSettlementRequest(BrokeredEvidenceIdentityRequest):
    final: bool = False
    generation: str | None = Field(
        default=None,
        pattern=r"^[1-9][0-9]{0,19}$",
    )


class BrokeredEvidenceDownloadRequest(BrokeredEvidenceIdentityRequest):
    generation: str = Field(pattern=r"^[1-9][0-9]{0,19}$")
    crc32c: str = Field(pattern=r"^[A-Za-z0-9+/]{6}==$")
    created_at: str = Field(alias="createdAt", min_length=1, max_length=80)

    def pointer(self) -> RemoteEvidencePointer:
        return RemoteEvidencePointer(
            bucket=self.bucket,
            object_key=self.object_key,
            generation=int(self.generation),
            stored_sha256=self.stored_sha256,
            stored_size=self.stored_size,
            tar_sha256=self.tar_sha256,
            tar_size=self.tar_size,
            crc32c=self.crc32c,
            zstd_level=self.zstd_level,
            created_at=self.created_at,
        )


class BrokeredEvidenceReclaimRequest(BaseModel):
    job_id: str = Field(alias="jobId", min_length=1, max_length=240)
    case_slug: str = Field(alias="caseSlug", min_length=1, max_length=240)
    evidence_base: str = Field(alias="evidenceBase", min_length=1, max_length=800)
    receipt: dict[str, object]
    receipt_hmac: str = Field(
        alias="receiptHmac", pattern=r"^[0-9a-f]{64}$"
    )


class PrepareBrokeredLegacyEvidenceRequest(BaseModel):
    case_slug: str = Field(alias="caseSlug", min_length=1, max_length=240)
    evidence_base: str = Field(alias="evidenceBase", min_length=1, max_length=800)
    legacy_archive_name: Literal[
        "openfoam_evidence.tar.gz", "engine_evidence.tar.gz"
    ] = Field(alias="legacyArchiveName")
    legacy_archive_sha256: str = Field(
        alias="legacyArchiveSha256", pattern=r"^[0-9a-f]{64}$"
    )
    legacy_archive_byte_size: int = Field(alias="legacyArchiveByteSize", gt=0)
    manifest_sha256: str = Field(
        alias="manifestSha256", pattern=r"^[0-9a-f]{64}$"
    )
    manifest_byte_size: int = Field(alias="manifestByteSize", gt=0)


_MAX_EVIDENCE_MANIFEST_BASE64_BYTES = (
    4 * ((MAX_EVIDENCE_MANIFEST_BYTES + 2) // 3)
)


class VerifyRemoteEvidenceManifestRequest(BaseModel):
    """Exact immutable archive and manifest identity to authenticate in GCS."""

    remote: dict[str, object]
    manifest_base64: str = Field(
        alias="manifestBase64",
        min_length=4,
        max_length=_MAX_EVIDENCE_MANIFEST_BASE64_BYTES,
    )
    manifest_sha256: str = Field(
        alias="manifestSha256", pattern=r"^[0-9a-f]{64}$"
    )
    manifest_byte_size: int = Field(
        alias="manifestByteSize",
        gt=0,
        le=MAX_EVIDENCE_MANIFEST_BYTES,
    )
    manifest_member_set_sha256: str = Field(
        alias="manifestMemberSetSha256", pattern=r"^[0-9a-f]{64}$"
    )
    manifest_member_count: int = Field(
        alias="manifestMemberCount",
        gt=0,
        le=MAX_EVIDENCE_MANIFEST_BYTES,
    )

    def decoded_manifest(self) -> bytes:
        try:
            manifest = base64.b64decode(self.manifest_base64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError("manifestBase64 must be canonical base64") from exc
        if base64.b64encode(manifest).decode("ascii") != self.manifest_base64:
            raise ValueError("manifestBase64 must be canonical base64")
        if len(manifest) > MAX_EVIDENCE_MANIFEST_BYTES:
            raise ValueError(
                "evidence manifest exceeds the "
                f"{MAX_EVIDENCE_MANIFEST_BYTES}-byte limit"
            )
        if len(manifest) != self.manifest_byte_size:
            raise ValueError(
                "decoded manifest byte size does not match manifestByteSize"
            )
        if hashlib.sha256(manifest).hexdigest() != self.manifest_sha256:
            raise ValueError(
                "decoded manifest SHA-256 does not match manifestSha256"
            )
        member_count, member_set_sha256 = manifest_bundle_member_set_sha256(
            manifest
        )
        if member_count != self.manifest_member_count:
            raise ValueError(
                "manifest member count does not match manifestMemberCount"
            )
        if member_set_sha256 != self.manifest_member_set_sha256:
            raise ValueError(
                "manifest member-set SHA-256 does not match "
                "manifestMemberSetSha256"
            )
        return manifest


class ArchiveCleanCycleReductionRequest(BaseModel):
    """One authenticated, generation-pinned archive interpretation request.

    This deliberately names only an immutable evidence pointer and the
    fidelity policy.  Chord, speed, AoA, force history, and frame samples are
    read from the verified raw archive; callers cannot substitute a browser
    payload or a downsampled historical result.
    """

    remote: dict[str, object]
    fidelity: Literal["urans_precalc", "urans_full"]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _require_control_plane_bearer(
    expected_token: str | None,
    authorization: str | None,
) -> None:
    supplied_token = ""
    if authorization and authorization.startswith("Bearer "):
        supplied_token = authorization.removeprefix("Bearer ")
    if (
        not expected_token
        or not supplied_token
        or not hmac.compare_digest(supplied_token, expected_token)
    ):
        raise HTTPException(
            status_code=401,
            detail="Valid control-plane bearer token required",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _evidence_identity_headers(pointer: RemoteEvidencePointer) -> dict[str, str]:
    return {
        "x-content-sha256": pointer.stored_sha256,
        "x-gcs-generation": str(pointer.generation),
    }


def _evidence_dir_for_target(job_root: Path, target: Path) -> Path | None:
    current = target.parent
    while current != job_root and job_root in current.parents:
        if evidence_pointer_path(current).is_file():
            return current
        current = current.parent
    return None


def _expected_archive_pointer(
    evidence_dir: Path,
    *,
    expected_bucket: str | None,
    expected_object_key: str | None,
    expected_generation: int | None,
    expected_stored_sha256: str | None,
    expected_stored_size: int | None,
) -> RemoteEvidencePointer | None:
    values = (
        expected_bucket,
        expected_object_key,
        expected_generation,
        expected_stored_sha256,
        expected_stored_size,
    )
    if all(value is None for value in values):
        return None
    if any(value is None for value in values):
        raise HTTPException(
            status_code=400,
            detail="Expected evidence identity must include bucket, object, generation, SHA-256 and size",
        )
    if (
        not expected_bucket
        or not expected_object_key
        or expected_generation is None
        or expected_generation <= 0
        or expected_stored_sha256 is None
        or len(expected_stored_sha256) != 64
        or any(char not in "0123456789abcdef" for char in expected_stored_sha256)
        or expected_stored_size is None
        or expected_stored_size <= 0
    ):
        raise HTTPException(status_code=400, detail="Expected evidence identity is invalid")
    try:
        pointer = read_remote_pointer(evidence_pointer_path(evidence_dir))
    except (EvidenceStoreError, ValueError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Stored evidence pointer could not be verified: {exc}",
        ) from exc
    if (
        pointer.bucket != expected_bucket
        or pointer.object_key != expected_object_key
        or pointer.generation != expected_generation
        or pointer.stored_sha256 != expected_stored_sha256
        or pointer.stored_size != expected_stored_size
    ):
        raise HTTPException(
            status_code=409,
            detail="Stored evidence pointer does not match the expected immutable generation",
        )
    return pointer


def _stream_verified_local_archive(
    path: Path,
    pointer: RemoteEvidencePointer,
) -> StreamingResponse:
    if not path.is_file() or path.is_symlink():
        raise HTTPException(
            status_code=502,
            detail="Local evidence archive is not a regular file",
        )
    try:
        handle = path.open("rb")
        size = os.fstat(handle.fileno()).st_size
        digest = hashlib.sha256()
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
        if size != pointer.stored_size or digest.hexdigest() != pointer.stored_sha256:
            handle.close()
            raise HTTPException(
                status_code=502,
                detail="Local evidence archive size or SHA-256 does not match the immutable generation",
            )
        handle.seek(0)
    except HTTPException:
        raise
    except OSError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Local evidence archive is unavailable: {exc}",
        ) from exc

    def body() -> Iterator[bytes]:
        try:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                yield chunk
        finally:
            handle.close()

    return StreamingResponse(
        body(),
        media_type=ARCHIVE_MIME_TYPE,
        headers={
            "content-length": str(size),
            **_evidence_identity_headers(pointer),
        },
    )


def _render_hash(req: RenderFieldRequest) -> str:
    payload = req.model_dump(mode="json", exclude={"params_hash"})
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def _safe_component(value: str) -> str:
    cleaned = "".join(c if c.isalnum() or c in "._-" else "_" for c in value).strip("._-")
    return cleaned or "default"


def _evidence_window(evidence_dir: Path) -> tuple[float | None, float | None]:
    manifest = evidence_dir / "evidence_manifest.json"
    if not manifest.is_file():
        return None, None
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except Exception:
        return None, None
    start = data.get("windowStart")
    end = data.get("windowEnd")
    return (
        float(start) if isinstance(start, (int, float)) else None,
        float(end) if isinstance(end, (int, float)) else None,
    )


@contextmanager
def _render_source(
    case_dir: Path,
    evidence_dir: Path,
    settings,
    *,
    source_mode: Literal["auto", "archive"] = "auto",
    remote_pointer: RemoteEvidencePointer | None = None,
) -> Iterator[Path]:
    """Yield the best real VTK source, holding remote cache protection in use.

    Finalized remote-only evidence is hydrated only after both the immutable
    archive and its VTK manifest have passed the checks in ``EvidenceObjectStore``.
    Keeping this context open around the renderer prevents the bounded cache
    cleanup pass from evicting that evidence mid-render.
    """

    if remote_pointer is None and (evidence_dir / historical_raw_restore.MARKER).is_file():
        with ExitStack() as stack:
            try:
                root = next(p for p in evidence_dir.parents if p.parent == settings.data_dir / "jobs")
                scope = historical_raw_restore.original_scope(root, evidence_dir / EVIDENCE_ARCHIVE_NAME)
                if scope is None:
                    raise ValueError("missing historical render owner")
                source = stack.enter_context(historical_raw_restore.restored(scope, settings, render=True))
            except ConnectionError as exc:
                raise HTTPException(status_code=503, detail="Registered archive temporarily unavailable") from exc
            except (StopIteration, OSError, KeyError, TypeError, ValueError, EvidenceStoreError) as exc:
                raise HTTPException(status_code=409, detail="Verified historical render source unavailable") from exc
            yield source
        return
    if remote_pointer is not None:
        if source_mode != "archive":
            raise HTTPException(
                status_code=400,
                detail="An inline remote evidence pointer requires archive source mode",
            )
        try:
            with hydrated_pointer_render_source(remote_pointer, settings) as source_dir:
                if not (source_dir / "VTK").is_dir():
                    raise EvidenceStoreError(
                        "verified remote evidence has no VTK directory"
                    )
                yield source_dir
            return
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail=f"Retained remote evidence is unavailable: {exc}",
            ) from exc
        except (EvidenceStoreError, ValueError) as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Retained remote evidence could not be verified: {exc}",
            ) from exc

    if source_mode == "archive":
        pointer_path = evidence_pointer_path(evidence_dir)
        try:
            if pointer_path.is_file():
                with hydrated_render_source(evidence_dir, settings) as source_dir:
                    if not (source_dir / "VTK").is_dir():
                        raise EvidenceStoreError(
                            "verified remote evidence has no VTK directory"
                        )
                    yield source_dir
                return
            with hydrated_volume_render_source(evidence_dir, settings) as source_dir:
                yield source_dir
            return
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail=f"Retained evidence archive is unavailable: {exc}",
            ) from exc
        except (EvidenceStoreError, ValueError) as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Retained evidence archive could not be verified: {exc}",
            ) from exc

    if (evidence_dir / "VTK").is_dir():
        yield evidence_dir
        return

    pointer_path = evidence_pointer_path(evidence_dir)
    if pointer_path.is_file():
        try:
            with hydrated_render_source(evidence_dir, settings) as source_dir:
                if not (source_dir / "VTK").is_dir():
                    raise EvidenceStoreError("verified remote evidence has no VTK directory")
                yield source_dir
            return
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Remote VTK evidence is unavailable: {exc}",
            ) from exc
        except (EvidenceStoreError, ValueError) as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Remote VTK evidence could not be verified: {exc}",
            ) from exc
    # Legacy/local-only result with no immutable pointer.  Once a pointer is
    # present, never render from the mutable live case instead of its exact
    # archived generation.
    if (case_dir / "VTK").is_dir():
        yield case_dir
        return

    raise HTTPException(
        status_code=404,
        detail="Stored VTK evidence not found",
    )


def _inline_remote_pointer(
    remote: dict[str, object] | None,
) -> RemoteEvidencePointer | None:
    if remote is None:
        return None
    try:
        return RemoteEvidencePointer.from_dict(remote)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid remote evidence pointer: {exc}",
        ) from exc


def _manifest_lists_member(evidence_dir: Path, member_path: str) -> bool:
    """Return whether the retained evidence manifest owns an exact member."""

    manifest_path = evidence_dir / "evidence_manifest.json"
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - corrupt local evidence is explicit
        raise HTTPException(
            status_code=409,
            detail=f"Stored evidence manifest is unavailable: {exc}",
        ) from exc
    files = payload.get("files") if isinstance(payload, dict) else None
    if not isinstance(files, list):
        raise HTTPException(
            status_code=409,
            detail="Stored evidence manifest has no files list",
        )
    return any(
        isinstance(item, dict) and item.get("path") == member_path
        for item in files
    )


def _stream_remote_evidence(
    source: ContextManager[Path],
    *,
    media_type: str,
    identity: RemoteEvidencePointer | None = None,
) -> StreamingResponse:
    """Enter a verified cache lease before responding and hold it to EOF."""

    try:
        path = source.__enter__()
    except FileNotFoundError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Remote evidence is unavailable: {exc}",
        ) from exc
    except OSError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Remote evidence storage is unavailable: {exc}",
        ) from exc
    except (EvidenceStoreError, ValueError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Remote evidence could not be verified: {exc}",
        ) from exc

    if not path.is_file() or path.is_symlink():
        source.__exit__(None, None, None)
        raise HTTPException(
            status_code=502,
            detail="Verified remote evidence did not materialize a regular file",
        )
    try:
        content_length = path.stat().st_size
    except OSError as exc:
        source.__exit__(type(exc), exc, exc.__traceback__)
        raise HTTPException(
            status_code=503,
            detail=f"Verified remote evidence became unavailable: {exc}",
        ) from exc

    def body() -> Iterator[bytes]:
        try:
            with path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    yield chunk
        finally:
            source.__exit__(None, None, None)

    headers = {"content-length": str(content_length)}
    if identity is not None:
        if (
            content_length != identity.stored_size
            or _sha256_file(path) != identity.stored_sha256
        ):
            source.__exit__(None, None, None)
            raise HTTPException(
                status_code=502,
                detail="Verified remote evidence does not match the expected immutable generation",
            )
        headers.update(_evidence_identity_headers(identity))
    return StreamingResponse(
        body(),
        media_type=media_type,
        headers=headers,
    )


def _field_scales(scales: dict[ImageField, FieldScaleRequest]) -> dict[ImageField, tuple[float, float]]:
    return {field: (spec.vmin, spec.vmax) for field, spec in scales.items()}


def _media_file_payload(job_id: str, case_slug: str, case_dir: Path, path: Path, field: ImageField, role: str, kind: str) -> dict:
    rel = path.relative_to(case_dir)
    return {
        "kind": kind,
        "field": field.value,
        "role": role,
        "path": str(rel),
        "url": f"/jobs/{job_id}/files/cases/{case_slug}/{rel}",
        "mime_type": "video/mp4" if kind == "video" else "image/png",
        "sha256": _sha256_file(path),
        "byte_size": path.stat().st_size,
    }


def _task_job_id(task: dict) -> str | None:
    args = task.get("args")
    if isinstance(args, list) and args:
        return str(args[0])
    if isinstance(args, str):
        stripped = args.strip()
        if stripped.startswith("["):
            try:
                import json

                parsed = json.loads(stripped)
                if parsed:
                    return str(parsed[0])
            except Exception:  # noqa: BLE001
                return None
        if stripped:
            return stripped.split(",", 1)[0].strip("('\" ")
    return None


def _summarize_tasks(tasks_by_worker: dict | None) -> list[dict]:
    rows: list[dict] = []
    for worker, tasks in (tasks_by_worker or {}).items():
        for task in tasks or []:
            rows.append(
                {
                    "worker": worker,
                    "task_id": task.get("id"),
                    "name": task.get("name"),
                    "job_id": _task_job_id(task),
                    "redelivered": bool((task.get("delivery_info") or {}).get("redelivered")),
                    "time_start": task.get("time_start"),
                }
            )
    return rows


class _QueuePolls:
    """Run one broker survey at a time, combining only callers waiting to start."""

    def __init__(self) -> None:
        self._running = Lock()
        self._lock = Lock()
        self._waiting: Future[dict] | None = None

    def read(self, observe: Callable[[], dict]) -> dict:
        with self._lock:
            batch = self._waiting
            leader = batch is None
            if batch is None:
                self._waiting = batch = Future()
        if not leader:
            return batch.result()

        with self._running:
            # A later reconciliation or drain check must never inherit a
            # negative observation made before its request. Close enrollment
            # before the first broadcast. Arrivals now share the next survey.
            with self._lock:
                self._waiting = None
            try:
                result = observe()
            except BaseException as exc:
                batch.set_exception(exc)
                raise
            batch.set_result(result)
            return result


def run_evidence_hydration_cache_maintenance_once(settings: Settings):
    """Reclaim expired/LRU hydration entries without requiring a media read."""

    remote_store = evidence_object_store(settings)
    if remote_store is None:
        return None
    return remote_store.cleanup_cache()


def _evidence_hydration_cache_maintenance_loop(
    settings: Settings, stop: Event
) -> None:
    while not stop.is_set():
        try:
            report = run_evidence_hydration_cache_maintenance_once(settings)
            if report is not None and report.entries_removed:
                print(
                    "[api] EVIDENCE CACHE: removed "
                    f"{report.entries_removed} entr{'y' if report.entries_removed == 1 else 'ies'}, "
                    f"freed {report.bytes_removed / 1024**3:.1f} GiB, "
                    f"{report.bytes_remaining / 1024**3:.1f} GiB remains",
                    flush=True,
                )
        except Exception as exc:  # noqa: BLE001
            # Hydration is a disposable cache. A failed pass must not prevent
            # the engine gateway from serving health or retrying later.
            print(f"[api] EVIDENCE CACHE: cleanup failed: {exc}", flush=True)
        if stop.wait(settings.evidence_hydration_cache_cleanup_interval_seconds):
            break


def create_app() -> FastAPI:
    from .predictions import prediction_router
    from ..processor_file_source import processor_source_router

    settings = get_settings()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        cache_maintenance_stop = Event()
        cache_maintenance_thread = Thread(
            target=_evidence_hydration_cache_maintenance_loop,
            args=(settings, cache_maintenance_stop),
            name="evidence-hydration-cache-maintenance",
            daemon=True,
        )
        cache_maintenance_thread.start()
        try:
            yield
        finally:
            cache_maintenance_stop.set()
            cache_maintenance_thread.join(timeout=5)

    app = FastAPI(
        title="XFoilFOAM",
        version=__version__,
        description="Compute airfoil angle-of-attack polars with 2D RANS CFD in OpenFOAM.",
        lifespan=lifespan,
    )
    store = JobStore(settings)
    app.include_router(prediction_router(settings.control_plane_token, _require_control_plane_bearer))
    app.include_router(processor_source_router(settings, _require_control_plane_bearer))
    # Worker runtime identity is immutable for the lifetime of one exact
    # worker/queue binding. Celery's `inspect.conf()` handler creates a Kombu
    # transport on the worker; polling it on every /queue request leaked
    # eventpoll descriptors until the worker reached RLIMIT_NOFILE. Cache only
    # a complete exact-binding snapshot and invalidate as soon as a worker or
    # queue name changes. Queue surveys also serialize this cache's publication.
    queue_polls = _QueuePolls()
    worker_runtime_cache_key: tuple[tuple[str, tuple[str, ...]], ...] | None = None
    worker_runtime_cache_value: dict[str, dict] | None = None

    def registered_dialects():
        return [
            get_openfoam_dialect(identity)
            for identity in supported_openfoam_identities()
        ]

    def enabled_dialects():
        enabled = settings.enabled_engine_key_set()
        return [
            dialect
            for dialect in registered_dialects()
            if dialect.identity.handshake_key in enabled
        ]

    def safe_job_root(job_id: str) -> Path:
        jobs_root = (settings.data_dir / "jobs").resolve()
        job_root = store.job_dir(job_id).resolve()
        if job_root.parent != jobs_root:
            raise HTTPException(status_code=400, detail="Invalid job id")
        return job_root

    # ------------------------------------------------------------------ #
    @app.get("/health")
    def health() -> dict:
        enabled = enabled_dialects()
        disabled = [
            dialect
            for dialect in registered_dialects()
            if dialect not in enabled
        ]
        return {
            "status": "ok",
            "role": "solver_gateway",
            "version": __version__,
            "build_id": settings.build_id,
            "mesh_recovery_version": MESH_RECOVERY_VERSION,
            "fast_wake_version": FAST_WAKE_VERSION if OPENCFD_2606 in enabled else None,
            "fast_gas_projection_version": FAST_GAS_PROJECTION_VERSION if OPENCFD_2606 in enabled else None,
            "fast_finite_d_version": FAST_FINITE_D_VERSION if OPENCFD_2606 in enabled and finite_d_available(settings) else None,
            "fast_rho_tail_version": FAST_RHO_TAIL_VERSION if OPENCFD_2606 in enabled and rho_tail_available() else None,
            "fast_rho_tail_v2_version": FAST_RHO_TAIL_V2_VERSION if OPENCFD_2606 in enabled and rho_tail_v2_available() else None,
            "fast_gas_selector_version": FAST_GAS_SELECTOR_VERSION if OPENCFD_2606 in enabled and gas_selector_available() else None,
            "fast_gas_selector_v2_version": FAST_GAS_SELECTOR_V2_VERSION if OPENCFD_2606 in enabled and gas_selector_v2_available() else None,
            "urans_recovery_version": URANS_RECOVERY_VERSION,
            "checkpoint_archive_version": 1,
            "urans_initialization_version": URANS_INITIALIZATION_VERSION,
            "solver_budget_version": SOLVER_BUDGET_VERSION,
            "local_time_step_version": LOCAL_TIME_STEP_VERSION,
            "neuralfoil_geometry_fit_version": 2,
            "package_file": __file__,
            # A gateway advertises logical routing targets only. Exact runtime
            # provenance appears solely on worker-acknowledged status/results.
            "default_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json"),
            "supported_engines": [
                dialect.identity.model_dump(mode="json") for dialect in enabled
            ],
            "registered_disabled_engines": [
                dialect.identity.model_dump(mode="json") for dialect in disabled
            ],
            # Bucket names and codec policy are non-secret operational
            # identity. Exposing this exact contract lets a guarded cutover
            # prove that the live gateway did not start with storage settings
            # different from the durable canary receipt.
            "evidence_storage": {
                "backend": "gcs" if settings.evidence_bucket else "volume",
                # Pydantic preserves an explicitly empty environment value as
                # ``""`` even though it has the same operational meaning as
                # an unset bucket.  Keep the public storage identity canonical
                # so a credentialless volume runtime reports JSON null and can
                # be compared exactly with its durable canary receipt.
                "bucket": settings.evidence_bucket or None,
                "object_prefix": settings.evidence_object_prefix,
                "archive_format": "tar+zstd",
                "compression": "zstd",
                "zstd_level": settings.evidence_zstd_level,
                "remote_only": settings.evidence_remote_only,
            },
        }

    @app.get("/capabilities")
    def capabilities() -> dict:
        dialects = enabled_dialects()
        disabled = [
            dialect
            for dialect in registered_dialects()
            if dialect not in dialects
        ]
        return {
            "meshers": list_meshers(),
            "fast_wake_version": FAST_WAKE_VERSION if OPENCFD_2606 in dialects else None,
            "fast_gas_projection_version": FAST_GAS_PROJECTION_VERSION if OPENCFD_2606 in dialects else None,
            "fast_finite_d_version": FAST_FINITE_D_VERSION if OPENCFD_2606 in dialects and finite_d_available(settings) else None,
            "fast_rho_tail_version": FAST_RHO_TAIL_VERSION if OPENCFD_2606 in dialects and rho_tail_available() else None,
            "fast_rho_tail_v2_version": FAST_RHO_TAIL_V2_VERSION if OPENCFD_2606 in dialects and rho_tail_v2_available() else None,
            "fast_gas_selector_version": FAST_GAS_SELECTOR_VERSION if OPENCFD_2606 in dialects and gas_selector_available() else None,
            "fast_gas_selector_v2_version": FAST_GAS_SELECTOR_V2_VERSION if OPENCFD_2606 in dialects and gas_selector_v2_available() else None,
            "local_time_step_version": LOCAL_TIME_STEP_VERSION,
            "solver_budget_version": SOLVER_BUDGET_VERSION,
            "turbulence_models": [m.value for m in TurbulenceModel],
            "openfoam_image": settings.openfoam_image,
            "runner": settings.openfoam_runner,
            "default_engine": OPENCFD_2606_IDENTITY.model_dump(mode="json"),
            "supported_engines": [
                dialect.identity.model_dump(mode="json") for dialect in dialects
            ],
            "engines": [dialect.capabilities().model_dump(mode="json") for dialect in dialects],
            "registered_disabled_engines": [
                dialect.identity.model_dump(mode="json") for dialect in disabled
            ],
        }

    @app.get("/capabilities/fast-wake-workers", include_in_schema=False)
    def fast_wake_workers(response: Response, authorization: str | None = Header(default=None)) -> dict:
        """Explicit controller probe only. Ordinary inventory reads never inspect Celery."""
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        response.headers["Cache-Control"] = "no-store"
        from ..worker_control import require_fast_wake_workers

        try:
            if OPENCFD_2606 not in enabled_dialects():
                raise RuntimeError("FAST wake pool disabled")
            require_fast_wake_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity)
        except Exception as error:
            raise HTTPException(
                status_code=503, detail={"code": "fast_wake_version_mismatch"},
                headers={"Cache-Control": "no-store"},
            ) from error
        return {
            "engine": OPENCFD_2606.identity.model_dump(mode="json"),
            "execution_pool": OPENCFD_2606.queue_name,
            "fast_wake_version": FAST_WAKE_VERSION,
        }

    @app.get("/capabilities/fast-rho-tail-workers", include_in_schema=False)
    def fast_rho_tail_workers(response: Response, authorization: str | None = Header(default=None),
                              version: Literal["1", "2"] = "1") -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        response.headers["Cache-Control"] = "no-store"
        from ..worker_control import require_fast_rho_tail_workers

        try:
            if (OPENCFD_2606 not in enabled_dialects() or not rho_tail_available()
                    or (version == "2" and not rho_tail_v2_available())):
                raise RuntimeError("FAST rho tail unavailable")
            require_fast_rho_tail_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity, int(version))
        except Exception as error:
            raise HTTPException(
                status_code=503, detail={"code": "fast_rho_tail_version_mismatch"},
                headers={"Cache-Control": "no-store"},
            ) from error
        return {
            "engine": OPENCFD_2606.identity.model_dump(mode="json"),
            "execution_pool": OPENCFD_2606.queue_name,
            "fast_rho_tail_version": FAST_RHO_TAIL_VERSION,
            **({"fast_rho_tail_v2_version": FAST_RHO_TAIL_V2_VERSION} if version == "2" else {}),
            "fast_gas_projection_version": FAST_GAS_PROJECTION_VERSION,
        }

    @app.get("/capabilities/fast-finite-d-workers", include_in_schema=False)
    def fast_finite_d_workers(response: Response, authorization: str | None = Header(default=None),
                              version: Literal["1"] = "1") -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        response.headers["Cache-Control"] = "no-store"
        from ..worker_control import require_fast_finite_d_workers

        try:
            if OPENCFD_2606 not in enabled_dialects() or not finite_d_available(settings):
                raise RuntimeError("FAST finite D unavailable")
            require_fast_finite_d_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity)
        except Exception as error:
            raise HTTPException(
                status_code=503, detail={"code": "fast_finite_d_version_mismatch"},
                headers={"Cache-Control": "no-store"},
            ) from error
        return {
            "engine": OPENCFD_2606.identity.model_dump(mode="json"),
            "execution_pool": OPENCFD_2606.queue_name,
            "fast_finite_d_version": FAST_FINITE_D_VERSION,
        }

    @app.get("/capabilities/fast-gas-selector-workers", include_in_schema=False)
    def fast_gas_selector_workers(response: Response, authorization: str | None = Header(default=None),
                                  version: Literal["1", "2"] = "1") -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        response.headers["Cache-Control"] = "no-store"
        from ..worker_control import require_fast_gas_selector_workers

        try:
            if (OPENCFD_2606 not in enabled_dialects() or not gas_selector_available()
                    or (version == "2" and not gas_selector_v2_available())):
                raise RuntimeError("FAST gas selector unavailable")
            require_fast_gas_selector_workers(OPENCFD_2606.queue_name, OPENCFD_2606.identity, int(version))
        except Exception as error:
            raise HTTPException(
                status_code=503, detail={"code": "fast_gas_selector_version_mismatch"},
                headers={"Cache-Control": "no-store"},
            ) from error
        return {
            "engine": OPENCFD_2606.identity.model_dump(mode="json"),
            "execution_pool": OPENCFD_2606.queue_name,
            "fast_gas_selector_version": FAST_GAS_SELECTOR_VERSION,
            **({"fast_gas_selector_v2_version": FAST_GAS_SELECTOR_V2_VERSION} if version == "2" else {}),
            "fast_gas_projection_version": FAST_GAS_PROJECTION_VERSION,
        }

    @app.get("/cache/stats")
    def cache_stats() -> dict:
        """Disk truth about the mesh/seed cache: entry counts, bytes, cap and
        the oldest last-used manifest. Missing/empty cache dir → zeros."""
        return EngineCache.from_settings(settings).stats()

    @app.post("/airfoils/parse")
    def parse_airfoil(airfoil: AirfoilInput) -> dict:
        try:
            af = load_airfoil(airfoil.name, airfoil.coordinates, airfoil.points, airfoil.format)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Could not parse airfoil: {exc}")
        return {
            "name": af.name,
            "n_points": int(af.contour.shape[0]),
            "leading_edge_index": af.le_index,
            "trailing_edge_gap_original": af.te_gap_original,
            "max_thickness_fraction": af.max_thickness_fraction,
        }

    @app.post("/polars", response_model=JobStatus, status_code=202)
    def submit_polar(request: PolarRequest, http: Request) -> JobStatus:
        if request.solver.fast_finite_d_version is not None:
            _require_control_plane_bearer(settings.control_plane_token, http.headers.get("authorization"))
        requested_engine = request.expected_engine or OPENCFD_2606_IDENTITY
        try:
            dialect = get_openfoam_dialect(requested_engine)
        except UnsupportedEngineIdentity as exc:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "unsupported_engine_identity",
                    "requested_engine": requested_engine.model_dump(mode="json"),
                    "message": str(exc),
                },
            ) from exc
        if dialect.identity.handshake_key not in settings.enabled_engine_key_set():
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "engine_not_enabled",
                    "requested_engine": requested_engine.model_dump(mode="json"),
                    "message": (
                        "The solver adapter is registered but no gateway execution pool "
                        "is enabled for this exact engine identity."
                    ),
                },
            )
        if (
            request.expected_execution_pool is not None
            and request.expected_execution_pool != dialect.queue_name
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "execution_pool_mismatch",
                    "requested_execution_pool": request.expected_execution_pool,
                    "actual_execution_pool": dialect.queue_name,
                    "requested_engine": requested_engine.model_dump(mode="json"),
                    "message": (
                        "The requested execution pool does not match the registered "
                        "routing key for this exact solver engine."
                    ),
                },
            )
        if (
            request.expected_mesh_recovery_version is not None
            and request.expected_mesh_recovery_version != MESH_RECOVERY_VERSION
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "mesh_recovery_version_mismatch",
                    "requested_version": request.expected_mesh_recovery_version,
                    "actual_version": MESH_RECOVERY_VERSION,
                    "message": (
                        "Engine mesh-recovery capability changed before submission: "
                        f"requested v{request.expected_mesh_recovery_version}, "
                        f"API is v{MESH_RECOVERY_VERSION}. Refresh capability and retry."
                    ),
                },
            )
        if request.expected_local_time_step_version is not None and request.expected_local_time_step_version != LOCAL_TIME_STEP_VERSION:
            raise HTTPException(status_code=409, detail={
                "code": "local_time_step_version_mismatch",
                "requested_version": request.expected_local_time_step_version,
                "actual_version": LOCAL_TIME_STEP_VERSION,
            })
        if request.expected_solver_budget_version is not None and request.expected_solver_budget_version != SOLVER_BUDGET_VERSION:
            raise HTTPException(status_code=409, detail={
                "code": "solver_budget_version_mismatch",
                "requested_version": request.expected_solver_budget_version,
                "actual_version": SOLVER_BUDGET_VERSION,
            })
        if (
            request.expected_urans_initialization_version is not None
            and request.expected_urans_initialization_version != URANS_INITIALIZATION_VERSION
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "urans_initialization_version_mismatch",
                    "requested_version": request.expected_urans_initialization_version,
                    "actual_version": URANS_INITIALIZATION_VERSION,
                },
            )
        if (
            request.expected_urans_recovery_version is not None
            and request.expected_urans_recovery_version != URANS_RECOVERY_VERSION
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "urans_recovery_version_mismatch",
                    "requested_version": request.expected_urans_recovery_version,
                    "actual_version": URANS_RECOVERY_VERSION,
                    "message": (
                        "Engine URANS-recovery capability changed before submission: "
                        f"requested v{request.expected_urans_recovery_version}, "
                        f"API is v{URANS_RECOVERY_VERSION}. Refresh capability and retry."
                    ),
                },
            )
        # validate airfoil up-front so bad geometry fails fast with 422
        try:
            airfoil = load_airfoil(
                request.airfoil.name, request.airfoil.coordinates,
                request.airfoil.points, request.airfoil.format,
            )
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Invalid airfoil: {exc}")

        try:
            fast_wake = validate_fast_wake_request(request, airfoil)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "invalid_fast_wake_request", "message": str(exc)}) from exc

        try:
            rho_tail = validate_fast_rho_tail_request(request, airfoil)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "invalid_fast_rho_tail_request", "message": str(exc)}) from exc

        try:
            gas_selector = validate_fast_gas_selector_request(request, airfoil)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "invalid_fast_gas_selector_request", "message": str(exc)}) from exc

        try:
            finite_d = validate_finite_d_request(request, airfoil)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "invalid_fast_finite_d_request", "message": str(exc)}) from exc

        def worker_preflight() -> None:
            if finite_d:
                from ..worker_control import require_fast_finite_d_workers
                try:
                    if not finite_d_available(settings):
                        raise RuntimeError("FAST finite D unavailable")
                    require_fast_finite_d_workers(dialect.queue_name, requested_engine)
                except Exception as error:
                    raise SubmissionError("fast_finite_d_version_mismatch",
                                          "FAST finite D requires a confirmed gateway and serving pool") from error
            if gas_selector:
                from ..worker_control import require_fast_gas_selector_workers
                try:
                    require_fast_gas_selector_workers(dialect.queue_name, requested_engine,
                                                      request.solver.fast_gas_selector_version)
                except Exception as error:
                    raise SubmissionError("fast_gas_selector_version_mismatch",
                                          "The serving worker pool has not confirmed FAST gas selector support") from error
            if rho_tail:
                from ..worker_control import require_fast_rho_tail_workers
                try:
                    require_fast_rho_tail_workers(dialect.queue_name, requested_engine,
                                                  request.solver.fast_rho_tail_version)
                except Exception as error:
                    raise SubmissionError("fast_rho_tail_version_mismatch",
                                          "The serving worker pool has not confirmed FAST rho tail support") from error
            if fast_wake:
                from ..worker_control import require_fast_wake_workers
                try:
                    require_fast_wake_workers(dialect.queue_name, requested_engine)
                except Exception as error:
                    raise SubmissionError("fast_wake_version_mismatch",
                                          "The serving worker pool has not confirmed FAST wake support") from error
            if request.solver.local_time_step_smoothing is not None:
                from ..worker_control import require_local_time_step_workers
                try:
                    require_local_time_step_workers(dialect.queue_name, requested_engine)
                except Exception as error:
                    raise SubmissionError("local_time_step_version_mismatch",
                                          "The serving worker pool has not confirmed explicit local time-step support") from error

        if request.execution_id is not None:
            from ..celery_app import task_hard_time_limit_s
            from ..tasks import run_polar

            def enqueue_registered(job_id: str, registered: PolarRequest) -> str:
                task = run_polar.apply_async(
                    args=[job_id, registered.model_dump_json()], task_id=job_id, queue=dialect.queue_name,
                    time_limit=task_hard_time_limit_s(
                        get_settings(), max(1, len(registered.cases())), budget_override_s=registered.budget_override_s,
                    ),
                )
                return task.id

            try:
                return register_stable_submission(store, request, enqueue_registered, preflight=worker_preflight)
            except SubmissionError as error:
                raise HTTPException(status_code=error.status_code, detail={
                    "code": error.code, "job_id": str(request.execution_id), "message": str(error),
                }) from error

        try:
            worker_preflight()
        except SubmissionError as error:
            raise HTTPException(status_code=error.status_code, detail={"code": error.code, "message": str(error)}) from error
        job_id = uuid.uuid4().hex
        store.create(job_id, request)
        # import here so the API can start even if the broker is unavailable at import time
        from ..celery_app import task_hard_time_limit_s
        from ..tasks import run_polar

        # Hard celery backstop scaled by THIS job's case count (one task runs
        # the whole polar job; the app-level default only covers one case) and
        # by a continuation's per-job budget override when present.
        total_cases = max(1, len(request.cases()))
        async_result = run_polar.apply_async(
            args=[job_id, request.model_dump_json()],
            task_id=job_id,
            queue=dialect.queue_name,
            time_limit=task_hard_time_limit_s(
                get_settings(), total_cases, budget_override_s=request.budget_override_s
            ),
        )
        status = store.read_status(job_id)
        assert status is not None
        status.task_id = async_result.id
        store.write_status(status)
        return status

    @app.get("/queue")
    def queue_state() -> dict:
        return queue_polls.read(observe_queue)

    def observe_queue() -> dict:
        nonlocal worker_runtime_cache_key, worker_runtime_cache_value
        from ..celery_app import celery_app

        inspection_errors: dict[str, str] = {}
        inspection_workers: dict[str, list[str]] = {}
        control = celery_app.control

        def scan(kind: str):
            # Each thread owns its Inspector and borrows one connection via
            # SingleConnectionControl. No destination or reply limit: collect
            # the full worker set independently for each command.
            return getattr(control.inspect(timeout=1.0), kind)()

        kinds = ("active", "reserved", "scheduled", "active_queues")
        with ThreadPoolExecutor(max_workers=len(kinds), thread_name_prefix="queue-inspect") as pool:
            replies = {kind: pool.submit(scan, kind) for kind in kinds}

        def inspect_tasks(kind: str) -> list[dict]:
            try:
                snapshot = replies[kind].result()
                if snapshot is None:
                    inspection_errors[kind] = (
                        f"Celery inspector returned no {kind} task snapshot"
                    )
                    return []
                if not isinstance(snapshot, dict):
                    inspection_errors[kind] = (
                        f"Celery inspector returned an invalid {kind} task snapshot"
                    )
                    return []
                inspection_workers[kind] = sorted(str(worker) for worker in snapshot)
                return _summarize_tasks(snapshot)
            except Exception as exc:  # noqa: BLE001 - queue observability stays available
                inspection_errors[kind] = f"{type(exc).__name__}: {exc}"
                return []

        active = inspect_tasks("active")
        reserved = inspect_tasks("reserved")
        scheduled = inspect_tasks("scheduled")
        worker_queues: list[dict] | None = None
        worker_queues_error: str | None = None
        worker_runtime_error: str | None = None
        try:
            active_queue_replies = replies["active_queues"].result()
            if active_queue_replies is None:
                worker_queues_error = "Celery inspector returned no active-queue snapshot"
            elif not isinstance(active_queue_replies, dict):
                worker_queues_error = "Celery inspector returned an invalid active-queue snapshot"
            else:
                expected_workers = {str(worker) for worker in active_queue_replies}
                binding_key = tuple(
                    (
                        str(worker),
                        tuple(
                            sorted(
                                {
                                    str(queue.get("name"))
                                    for queue in queues or []
                                    if isinstance(queue, dict) and queue.get("name")
                                }
                            )
                        ),
                    )
                    for worker, queues in sorted(active_queue_replies.items())
                )
                for kind in ("active", "reserved", "scheduled"):
                    observed_workers = set(inspection_workers.get(kind, []))
                    if kind not in inspection_errors and observed_workers != expected_workers:
                        inspection_errors[kind] = (
                            f"Celery inspector {kind} worker coverage is incomplete: "
                            f"expected={sorted(expected_workers)!r}, "
                            f"observed={sorted(observed_workers)!r}"
                        )
                if (
                    worker_runtime_cache_key == binding_key
                    and worker_runtime_cache_value is not None
                ):
                    config_replies = worker_runtime_cache_value
                else:
                    try:
                        config_replies = scan("conf")
                        if config_replies is None:
                            worker_runtime_error = (
                                "Celery inspector returned no worker-runtime snapshot"
                            )
                            config_replies = {}
                        elif not isinstance(config_replies, dict):
                            worker_runtime_error = (
                                "Celery inspector returned an invalid worker-runtime snapshot"
                            )
                            config_replies = {}
                        elif (
                            set(str(worker) for worker in config_replies)
                            != expected_workers
                        ):
                            worker_runtime_error = (
                                "Celery inspector worker-runtime coverage is incomplete: "
                                f"expected={sorted(expected_workers)!r}, "
                                "observed="
                                f"{sorted(str(worker) for worker in config_replies)!r}"
                            )
                        else:
                            worker_runtime_cache_key = binding_key
                            worker_runtime_cache_value = config_replies
                    except Exception as exc:  # noqa: BLE001 - fail closed
                        worker_runtime_error = f"{type(exc).__name__}: {exc}"
                        config_replies = {}
                worker_queues = [
                    {
                        "worker": worker,
                        "queues": sorted(
                            {
                                str(queue.get("name"))
                                for queue in queues or []
                                if isinstance(queue, dict) and queue.get("name")
                            }
                        ),
                        "execution_pool": (
                            config_replies.get(worker, {})
                            .get("airfoilfoam_worker_runtime", {})
                            .get("execution_pool")
                        ),
                        "engine": (
                            config_replies.get(worker, {})
                            .get("airfoilfoam_worker_runtime", {})
                            .get("engine")
                        ),
                    }
                    for worker, queues in sorted(active_queue_replies.items())
                ]
        except Exception as exc:  # noqa: BLE001 - report unknown, never invent workers
            worker_queues_error = f"{type(exc).__name__}: {exc}"
        job_ids = [row["job_id"] for row in active + reserved + scheduled if row.get("job_id")]
        duplicates = {job_id: n for job_id, n in Counter(job_ids).items() if n > 1}
        queue_depth = None
        default_queue_depth = None
        registered = registered_dialects()
        enabled_keys = settings.enabled_engine_key_set()
        queue_depths: dict[str, int | None] = {
            dialect.queue_name: None for dialect in registered
        }
        queue_enabled = {
            dialect.queue_name: dialect.identity.handshake_key in enabled_keys
            for dialect in registered
        }
        try:
            from redis import Redis

            with closing(Redis.from_url(settings.broker_url)) as redis:
                for queue_name in queue_depths:
                    queue_depths[queue_name] = int(redis.llen(queue_name))
            default_queue_depth = queue_depths.get(
                get_openfoam_dialect(OPENCFD_2606_IDENTITY).queue_name
            )
            # The top-level field is the aggregate across every registered
            # execution pool, including disabled pools that may still be
            # draining. Callers that need the historical queue use the
            # explicit default_queue_depth field.
            queue_depth = sum(int(depth) for depth in queue_depths.values())
        except Exception:  # noqa: BLE001
            queue_depth = None
            default_queue_depth = None
        return {
            "queue_depth": queue_depth,
            "default_queue_depth": default_queue_depth,
            "queue_depths": queue_depths,
            "queue_enabled": queue_enabled,
            "queues": [
                {
                    "routing_key": dialect.queue_name,
                    "enabled": queue_enabled[dialect.queue_name],
                    "depth": queue_depths[dialect.queue_name],
                    "engine": dialect.identity.model_dump(mode="json"),
                }
                for dialect in registered
            ],
            "active": active,
            "reserved": reserved,
            "scheduled": scheduled,
            "active_count": len(active),
            "reserved_count": len(reserved),
            "scheduled_count": len(scheduled),
            "job_ids": sorted(set(job_ids)),
            "duplicates": duplicates,
            "redelivered": [row for row in active + reserved + scheduled if row.get("redelivered")],
            "worker_queues": worker_queues,
            "worker_queues_error": worker_queues_error,
            "worker_runtime_error": worker_runtime_error,
            "inspection_errors": inspection_errors,
            "inspection_workers": inspection_workers,
        }

    @app.get("/maintenance/jobs")
    def maintenance_jobs() -> dict:
        jobs_root = settings.data_dir / "jobs"
        rows = []
        if jobs_root.is_dir():
            for path in sorted(p for p in jobs_root.iterdir() if p.is_dir()):
                rows.append({"job_id": path.name, "mtime_epoch": path.stat().st_mtime, "bytes": None})
        # Cross-runtime contract (node engine-client maintenanceJobs): the
        # payload is wrapped — {"items": [...]} — never a bare list.
        return {"items": rows}

    @app.get("/maintenance/disk")
    def maintenance_disk() -> dict:
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        stat = os.statvfs(settings.data_dir)
        total = int(stat.f_blocks * stat.f_frsize)
        free = int(stat.f_bavail * stat.f_frsize)
        used_pct = 0.0 if total <= 0 else 100.0 * (1.0 - (free / total))
        return {"total_bytes": total, "free_bytes": free, "used_pct": used_pct}

    @app.post("/jobs/runtime")
    def jobs_runtime(request: RuntimeRequest) -> dict:
        rows: list[dict] = []
        for job_id in request.job_ids:
            status, status_error = store.read_status_info(job_id)
            result, result_error = store.read_result_info(job_id)
            runtime, runtime_error = store.read_runtime_info(job_id)
            direct_processes = store.job_process_details(job_id)
            direct_process_count = len(direct_processes)
            heartbeat_at = runtime.get("heartbeat_at") if runtime else None
            heartbeat_age_sec = _age_seconds(heartbeat_at)
            heartbeat_process_count = int(runtime.get("process_count") or 0) if runtime else 0
            heartbeat_fresh = heartbeat_age_sec is not None and heartbeat_age_sec <= 120
            heartbeat_processes = runtime.get("processes") if runtime and isinstance(runtime.get("processes"), list) else []
            processes = heartbeat_processes if heartbeat_fresh and heartbeat_processes else direct_processes
            process_count = max(direct_process_count, heartbeat_process_count if heartbeat_fresh else 0)
            rows.append(
                {
                    "job_id": job_id,
                    "exists": store.exists(job_id),
                    "cancelled": store.is_cancelled(job_id),
                    "process_count": process_count,
                    "direct_process_count": direct_process_count,
                    "heartbeat_process_count": heartbeat_process_count,
                    "processes": processes,
                    "active_pids": [int(proc["pid"]) for proc in processes if proc.get("pid") is not None],
                    "runtime_heartbeat_at": heartbeat_at,
                    "runtime_heartbeat_age_sec": heartbeat_age_sec,
                    "runtime_error": runtime_error,
                    "worker_pid": runtime.get("worker_pid") if runtime else None,
                    "runtime_phase": runtime.get("phase") if runtime else None,
                    "runtime_active_solver": runtime.get("active_solver") if runtime else None,
                    "runtime_active_case_slug": runtime.get("active_case_slug") if runtime else None,
                    "runtime_active_aoa_deg": runtime.get("active_aoa_deg") if runtime else None,
                    "runtime_cpu_tokens_waiting": runtime.get("cpu_tokens_waiting") if runtime else None,
                    "runtime_cpu_tokens_held": runtime.get("cpu_tokens_held") if runtime else None,
                    "runtime_current_case": runtime.get("current_case") if runtime else None,
                    "runtime_last_progress_at": runtime.get("last_progress_at") if runtime else None,
                    "status_readable": status is not None,
                    "status_error": status_error,
                    "status_state": status.state.value if status else None,
                    "status_phase": status.phase.value if status else None,
                    "status_message": status.message if status else None,
                    "status_total_cases": status.total_cases if status else None,
                    "status_completed_cases": status.completed_cases if status else None,
                    "status_task_id": status.task_id if status else None,
                    "status_queued_at": status.queued_at.isoformat() if status and status.queued_at else None,
                    "status_started_at": status.started_at.isoformat() if status and status.started_at else None,
                    "status_updated_at": status.updated_at.isoformat() if status and status.updated_at else None,
                    "status_phase_started_at": status.phase_started_at.isoformat() if status and status.phase_started_at else None,
                    "status_last_progress_at": status.last_progress_at.isoformat() if status and status.last_progress_at else None,
                    "status_active_solver": status.active_solver if status else None,
                    "status_active_case_slug": status.active_case_slug if status else None,
                    "status_active_aoa_deg": status.active_aoa_deg if status else None,
                    "status_cpu_tokens_waiting": status.cpu_tokens_waiting if status else None,
                    "status_cpu_tokens_held": status.cpu_tokens_held if status else None,
                    "status_failure_disposition": (
                        status.failure_disposition.value
                        if status and status.failure_disposition
                        else None
                    ),
                    "status_continuation_failure_kind": (
                        status.continuation_failure_kind.value
                        if status and status.continuation_failure_kind
                        else None
                    ),
                    "result_readable": result is not None,
                    "result_error": result_error,
                    "has_result": result is not None,
                    "result_state": result.state.value if result else None,
                    "result_message": result.message if result else None,
                    "result_failure_disposition": (
                        result.failure_disposition.value
                        if result and result.failure_disposition
                        else None
                    ),
                    "result_continuation_failure_kind": (
                        result.continuation_failure_kind.value
                        if result and result.continuation_failure_kind
                        else None
                    ),
                }
            )
        return {"jobs": rows}

    @app.get("/jobs/{job_id}", response_model=JobStatus)
    def job_status(job_id: str) -> JobStatus:
        status, error = store.read_status_info(job_id)
        if status is None and error:
            raise HTTPException(status_code=409, detail=f"Job status unreadable: {error}")
        if status is None:
            raise HTTPException(status_code=404, detail="Job not found")
        status.solver_budget_progress, status.solver_budget_error = store.read_solver_budget_progress(job_id)
        return status

    @app.post("/jobs/{job_id}/execution-stop-proof")
    def job_execution_stop_proof(job_id: str) -> dict:
        if not store.exists(job_id) and not store.has_submission_cancellation(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        from ..worker_control import request_worker_control

        status = store.read_status(job_id)
        request = store.read_request(job_id)
        try:
            submission_engine = submission_cancellation_engine(store, job_id)
        except SubmissionError as error:
            raise HTTPException(status_code=error.status_code, detail=str(error)) from error
        if not store.exists(job_id) and submission_engine is None:
            raise HTTPException(status_code=503, detail="Cancellation stop proof is unavailable")
        requested_engine = (
            status.requested_engine if status is not None and status.requested_engine is not None
            else request.expected_engine if request is not None and request.expected_engine is not None
            else submission_engine
            if submission_engine is not None
            else OPENCFD_2606_IDENTITY
        )
        try:
            queue_name = get_openfoam_dialect(requested_engine).queue_name
        except UnsupportedEngineIdentity as error:
            raise HTTPException(status_code=409, detail="Execution-stop inspection engine route is unknown") from error
        try:
            proof = request_worker_control("inspect", job_id, queue_name, requested_engine)
        except Exception as error:
            raise HTTPException(status_code=503, detail="Worker execution-stop inspection is unavailable") from error
        if not isinstance(proof, dict) or proof.get("job_id") != job_id or proof.get("version") != 1:
            raise HTTPException(status_code=503, detail="Worker execution-stop inspection returned no exact proof")
        if proof.get("execution_stopped") is True and not (
            proof.get("producer_stopped") is True and proof.get("namespace_verified") is True
            and proof.get("remaining") == [] and proof.get("error") is None
            and proof.get("fence") in {"cancel_marker", "terminal_result"}
            and isinstance(proof.get("observed_at"), str) and proof["observed_at"]
        ):
            raise HTTPException(status_code=503, detail="Worker execution-stop inspection is incomplete")
        return proof

    @app.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: str, cancellation: StableCancellationRequest | None = None) -> dict:
        fenced = False
        fenced_engine: EngineIdentity | None = None
        if cancellation is not None and cancellation.expected_execution_pool is not None and cancellation.expected_engine is None:
            raise HTTPException(status_code=422, detail="Stable cancellation requires its exact engine identity")
        if cancellation is not None and cancellation.expected_engine is not None:
            try:
                route = get_openfoam_dialect(cancellation.expected_engine)
                if route.identity.handshake_key not in settings.enabled_engine_key_set():
                    raise SubmissionError("engine_not_enabled", "The cancellation engine route is not enabled")
                if cancellation.expected_execution_pool is not None and cancellation.expected_execution_pool != route.queue_name:
                    raise SubmissionError("execution_pool_mismatch", "Cancellation execution pool does not match its exact engine route")
                fenced_engine = fence_stable_submission(store, job_id, cancellation.expected_engine)
                fenced = True
            except (SubmissionError, ValueError, UnsupportedEngineIdentity) as error:
                raise HTTPException(status_code=error.status_code if isinstance(error, SubmissionError) else 422,
                                    detail={"code": error.code if isinstance(error, SubmissionError) else "invalid_execution_identity",
                                            "job_id": job_id, "message": str(error)}) from error
        status_before_cancel = store.read_status(job_id)
        request_before_cancel = store.read_request(job_id)
        if not fenced and ((request_before_cancel is not None and request_before_cancel.execution_id is not None)
                or store.has_stable_submission(job_id)):
            try:
                fenced_engine = fence_stable_submission(store, job_id)
                fenced = True
            except (SubmissionError, ValueError) as error:
                raise HTTPException(status_code=error.status_code if isinstance(error, SubmissionError) else 422,
                                    detail={"code": error.code if isinstance(error, SubmissionError) else "invalid_execution_identity",
                                            "job_id": job_id, "message": str(error)}) from error
        if not store.exists(job_id) and not fenced:
            raise HTTPException(status_code=404, detail="Job not found")
        from ..celery_app import celery_app
        from ..worker_control import request_worker_control

        if fenced_engine is not None:
            requested_engine = fenced_engine
        elif status_before_cancel is not None and status_before_cancel.requested_engine is not None:
            requested_engine = status_before_cancel.requested_engine
        elif request_before_cancel is not None and request_before_cancel.expected_engine is not None:
            requested_engine = request_before_cancel.expected_engine
        else:
            requested_engine = OPENCFD_2606_IDENTITY
        try:
            reaper_queue = get_openfoam_dialect(requested_engine).queue_name
        except UnsupportedEngineIdentity as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "cancel_engine_route_unknown",
                    "requested_engine": requested_engine.model_dump(mode="json"),
                    "message": str(exc),
                },
            ) from exc
        if store.exists(job_id):
            store.mark_cancelled(job_id)
        reaper_results: list[dict] = []
        for _ in range(2):
            try:
                receipt = request_worker_control("reap", job_id, reaper_queue, requested_engine)
                reaper_results.append(receipt if isinstance(receipt, dict) else {"error": str(receipt)})
            except Exception as exc:  # noqa: BLE001 - cancellation should still revoke
                reaper_results.append({"error": f"reaper failed: {exc}"})
        try:
            celery_app.control.revoke(job_id, terminate=True, signal="SIGTERM")
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=500, detail=f"Could not cancel task: {exc}")
        try:
            receipt = request_worker_control("reap", job_id, reaper_queue, requested_engine)
            reaper_results.append(receipt if isinstance(receipt, dict) else {"error": str(receipt)})
        except Exception as exc:  # noqa: BLE001
            reaper_results.append({"error": f"post-revoke reaper failed: {exc}"})
        if store.exists(job_id):
            status = store.read_status(job_id) or JobStatus(job_id=job_id, state=JobState.cancelled)
            status.state = JobState.cancelled
            status.phase = JobPhase.cancelled
            status.message = "cancelled"
            store.write_status(status)
            store.terminalize_cancelled_result(job_id)
        final_reaper = reaper_results[-1] if reaper_results else None
        stop_proof = final_reaper.get("stop_proof") if isinstance(final_reaper, dict) else None
        execution_stopped = (
            isinstance(stop_proof, dict) and stop_proof.get("version") == 1
            and stop_proof.get("job_id") == job_id and stop_proof.get("execution_stopped") is True
            and stop_proof.get("producer_stopped") is True and stop_proof.get("namespace_verified") is True
            and stop_proof.get("remaining") == [] and stop_proof.get("error") is None
        )
        return {"job_id": job_id, "cancelled": True, "execution_stopped": execution_stopped,
                "stop_proof": stop_proof, "reaper": reaper_results}

    @app.post("/jobs/{job_id}/strip")
    @app.post("/jobs/{job_id}/strip-covered-v1")
    def strip_job(job_id: str, request: StripJobRequest) -> dict:
        job_root = safe_job_root(job_id)
        if not job_root.is_dir():
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            # Both routes share the retention lock and exact archive preflight.
            # The versioned URL is deliberately absent on older, unsafe engines.
            return {
                **strip_job_dir(job_root, keep_case_state=request.keep_case_state).to_dict(),
                "covered_strip_version": 1,
            }
        except JobRetentionRefused as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/jobs/{job_id}/evidence/finalize-remote")
    def finalize_remote_evidence(
        job_id: str,
        request: FinalizeRemoteEvidenceRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        job_root = safe_job_root(job_id)
        if not job_root.is_dir() or job_root.is_symlink():
            raise HTTPException(status_code=404, detail="Job not found")
        status = store.read_status(job_id)
        result = store.read_result(job_id)
        terminal = {JobState.completed, JobState.failed, JobState.cancelled}
        if status is None or status.state not in terminal:
            raise HTTPException(
                status_code=409,
                detail="Evidence cleanup requires a terminal engine job",
            )
        if result is None or result.state not in terminal:
            raise HTTPException(
                status_code=409,
                detail="Evidence cleanup requires a terminal result payload",
            )
        try:
            evidence_dir = store.file_path(
                job_id,
                f"cases/{request.case_slug}/{request.evidence_base}",
            )
            pointer = RemoteEvidencePointer.from_dict(request.remote)
            association_identities = [
                (
                    row.result_id,
                    row.result_attempt_id,
                    row.source_artifact_id,
                    row.archive_id,
                )
                for row in request.database_associations
            ]
            if len(set(association_identities)) != len(association_identities):
                raise ValueError("duplicate database evidence association")
            cleanup_authorization = EvidenceCleanupAuthorization(
                job_id=job_id,
                case_slug=request.case_slug,
                evidence_base=request.evidence_base,
                pointer=pointer,
                associations=tuple(
                    EvidenceDatabaseAssociation(
                        result_id=str(row.result_id),
                        result_attempt_id=str(row.result_attempt_id),
                        source_artifact_id=str(row.source_artifact_id),
                        archive_id=str(row.archive_id),
                        member_association_count=row.member_association_count,
                        member_associations_sha256=row.member_associations_sha256,
                        manifest_member_set_sha256=row.manifest_member_set_sha256,
                    )
                    for row in request.database_associations
                ),
            )
            return finalize_remote_evidence_cleanup(
                job_root,
                evidence_dir,
                cleanup_authorization,
                settings,
            ).to_dict()
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail=f"Invalid evidence cleanup request: {exc}",
            ) from exc
        except EvidenceCleanupError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/session")
    def create_evidence_upload_session(
        request: BrokeredEvidenceIdentityRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            remote_store = evidence_object_store(settings)
            if remote_store is None:
                raise EvidenceStoreError("GCS evidence storage is not configured")
            session = create_brokered_upload_session(
                remote_store,
                request.identity(),
                owner=request.owner(),
                ledger_dir=settings.data_dir / "brokered-upload-sessions",
            )
            if session.verified_pointer is not None:
                return {
                    "state": "verified",
                    "remote": session.verified_pointer.to_dict(),
                }
            return {
                "state": "issued",
                # This URL is a bearer capability. The API is internal and the
                # Node hub must return it only to the exact owning solver.
                "uploadUrl": session.upload_url,
                "expiresAt": session.expires_at,
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-archives/verify-manifest")
    def verify_remote_evidence_manifest(
        request: VerifyRemoteEvidenceManifestRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        """Authenticate every member of one exact generation-pinned archive.

        This endpoint is intentionally read-only and internal.  It exists for
        control-plane reconciliation when a manifest-declared member no longer
        has unpacked local bytes, and returns only the immutable identities it
        proved.  Verification always performs a fresh GCS download rather than
        trusting the render cache.
        """

        _require_control_plane_bearer(
            settings.control_plane_token, authorization
        )
        try:
            manifest = request.decoded_manifest()
            pointer = RemoteEvidencePointer.from_dict(request.remote)
            if pointer.to_dict() != request.remote:
                raise ValueError(
                    "remote must be the exact canonical complete evidence pointer"
                )
            remote_store = evidence_object_store(settings)
            if remote_store is None:
                raise EvidenceStoreError("GCS evidence storage is not configured")
            bundled_file_count = remote_store.verify_all_manifest_members(
                pointer,
                expected_manifest=manifest,
                fresh_download=True,
            )
            if bundled_file_count + 1 != request.manifest_member_count:
                raise EvidenceStoreError(
                    "verified archive member count does not match the exact "
                    "manifest member-set identity"
                )
            return {
                "state": "verified",
                "remote": pointer.to_dict(),
                "manifestSha256": request.manifest_sha256,
                "manifestByteSize": request.manifest_byte_size,
                "manifestMemberSetSha256": (
                    request.manifest_member_set_sha256
                ),
                "manifestMemberCount": request.manifest_member_count,
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-archives/reduce-clean-cycles")
    def reduce_remote_evidence_clean_cycles(
        request: ArchiveCleanCycleReductionRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        """Create a read-only clean-cycle interpretation from raw GCS evidence.

        This is intentionally a control-plane operation rather than a result
        mutation: the sweeper persists the returned reduction as an append-only
        interpretation and separately decides whether an accepted result may
        become canonical.  The endpoint always reads the exact GCS generation
        and never accepts force-history/frame data from the caller.
        """

        _require_control_plane_bearer(
            settings.control_plane_token, authorization
        )
        try:
            pointer = RemoteEvidencePointer.from_dict(request.remote)
            if pointer.to_dict() != request.remote:
                raise ValueError(
                    "remote must be the exact canonical complete evidence pointer"
                )
            remote_store = evidence_object_store(settings)
            if remote_store is None:
                raise EvidenceStoreError("GCS evidence storage is not configured")
            reduction = reduce_remote_archive_clean_cycles(
                remote_store,
                pointer,
                fidelity=request.fidelity,
            )
            return reduction.to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except ArchiveReductionError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/session-settled")
    def settle_evidence_upload_session(
        request: BrokeredEvidenceSessionSettlementRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            settle_brokered_upload_session_intent(
                settings.data_dir / "brokered-upload-sessions",
                request.owner(),
                request.identity(),
                final=request.final,
                verified_generation=(
                    int(request.generation) if request.generation is not None else None
                ),
            )
            return {"state": "settled" if request.final else "registered"}
        except (ValueError, EvidenceStoreError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/verify")
    def verify_evidence_upload(
        request: BrokeredEvidenceVerifyRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            remote_store = evidence_object_store(settings)
            if remote_store is None:
                raise EvidenceStoreError("GCS evidence storage is not configured")
            verified = verify_brokered_upload(
                remote_store,
                request.identity(),
                int(request.generation),
            )
            return {
                "state": "verified",
                "remote": verified.pointer.to_dict(),
                "manifestSha256": verified.manifest_sha256,
                "manifestSize": verified.manifest_size,
                "bundledFileCount": verified.bundled_file_count,
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/cancel")
    def cancel_evidence_upload(
        request: BrokeredEvidenceCancelRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            cancelled = cancel_brokered_upload_session(
                request.upload_url,
                request.bucket,
                request.object_key,
                timeout_seconds=min(15, settings.evidence_gcs_timeout_seconds),
            )
            return {
                "state": cancelled.state,
                "statusCode": cancelled.status_code,
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/cancel-identity")
    def cancel_evidence_upload_by_identity(
        request: BrokeredEvidenceCancelIdentityRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            cancelled = cancel_brokered_upload_session_by_identity(
                settings.data_dir / "brokered-upload-sessions",
                request.owner(),
                request.identity(),
                supplied_upload_url=request.upload_url,
                timeout_seconds=min(15, settings.evidence_gcs_timeout_seconds),
            )
            return {
                "state": cancelled.state,
                "statusCode": cancelled.status_code,
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/download")
    def download_brokered_evidence(
        request: BrokeredEvidenceDownloadRequest,
        authorization: str | None = Header(default=None),
    ):
        """Stream one generation-pinned brokered archive after verification.

        Node exposes this only through the exact owning solver or the normal
        local artifact route.  The GCS bearer credential never crosses this
        internal control-plane boundary.
        """

        _require_control_plane_bearer(settings.control_plane_token, authorization)
        try:
            remote_store = evidence_object_store(settings)
            if remote_store is None:
                raise EvidenceStoreError("GCS evidence storage is not configured")
            pointer = request.pointer()
            return _stream_remote_evidence(
                remote_store.archive_source(pointer),
                media_type=ARCHIVE_MIME_TYPE,
                identity=pointer,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except EvidenceStoreError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/internal/evidence-uploads/reclaim")
    def reclaim_remote_solver_evidence(
        request: BrokeredEvidenceReclaimRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        _require_control_plane_bearer(settings.control_plane_token, authorization)
        job_root = safe_job_root(request.job_id)
        if not job_root.is_dir() or job_root.is_symlink():
            raise HTTPException(status_code=404, detail="Job not found")
        status = store.read_status(request.job_id)
        result = store.read_result(request.job_id)
        terminal = {JobState.completed, JobState.failed, JobState.cancelled}
        terminal_job = status is not None and status.state in terminal
        terminal_result = result is not None and result.state in terminal
        if request.receipt.get("kind") == "hub-progressive-evidence-custody" and not (
            terminal_job and terminal_result
        ):
            raise HTTPException(
                status_code=409,
                detail="Progressive evidence reclaim requires a stopped terminal job",
            )
        if not (terminal_job and terminal_result):
            # Partial running results are published after each completed case.
            # Once the hub has returned an exact signed binding receipt, that
            # case's packaged evidence is reproducible remote-solver working
            # data. Requiring the whole multi-angle job to finish retained
            # every accepted case for hours and filled hz-solver2 even though
            # later cases no longer read those evidence paths.
            receipt_aoa = request.receipt.get("aoaDeg")
            completed_case = (
                result is not None
                and isinstance(receipt_aoa, (int, float))
                and not isinstance(receipt_aoa, bool)
                and any(
                    point.case_slug == request.case_slug
                    and abs(point.aoa_deg - float(receipt_aoa)) <= 1e-9
                    for polar in result.polars
                    for point in (*polar.points, *polar.attempts)
                )
            )
            evidence_dir = store.file_path(
                request.job_id,
                f"cases/{request.case_slug}/{request.evidence_base}",
            )
            execution_case_dir = evidence_dir.parent
            active_process_in_case = False
            try:
                resolved_execution_case = execution_case_dir.resolve(strict=True)
                for process in store.job_process_details(request.job_id):
                    cwd = process.get("cwd")
                    if not isinstance(cwd, str) or not cwd:
                        continue
                    if Path(cwd).resolve().is_relative_to(resolved_execution_case):
                        active_process_in_case = True
                        break
            except (OSError, ValueError):
                active_process_in_case = True
            evidence_parent = Path(request.evidence_base).parent
            execution_case_slug = (
                Path(request.case_slug)
                if evidence_parent == Path(".")
                else Path(request.case_slug) / evidence_parent
            ).as_posix()
            if (
                status is None
                or result is None
                or not completed_case
                or status.active_case_slug == execution_case_slug
                or active_process_in_case
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Brokered evidence reclaim requires a completed inactive "
                        "case in the current result payload"
                    ),
                )
        try:
            evidence_dir = store.file_path(
                request.job_id,
                f"cases/{request.case_slug}/{request.evidence_base}",
            )
            authorization_record = BrokeredRemoteEvidenceReclaim(
                job_id=request.job_id,
                case_slug=request.case_slug,
                evidence_base=request.evidence_base,
                receipt=dict(request.receipt),
                receipt_hmac=request.receipt_hmac,
            )
            return reclaim_brokered_remote_evidence(
                job_root,
                evidence_dir,
                authorization_record,
                acquire_job_lock=terminal_job and terminal_result,
            ).to_dict()
        except EvidenceCleanupError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/jobs/{job_id}/evidence/prepare-brokered-legacy")
    def prepare_brokered_legacy_evidence(
        job_id: str,
        request: PrepareBrokeredLegacyEvidenceRequest,
        authorization: str | None = Header(default=None),
    ) -> dict:
        """Verify and transcode one retained legacy gzip for hub brokering.

        The operation is deliberately additive: neither the gzip nor unpacked
        evidence is removed until the hub later returns its signed exact-owner
        binding receipt through the normal brokered reclaim endpoint.
        """

        _require_control_plane_bearer(settings.control_plane_token, authorization)
        job_root = safe_job_root(job_id)
        if not job_root.is_dir() or job_root.is_symlink():
            raise HTTPException(status_code=404, detail="Job not found")
        status = store.read_status(job_id)
        result = store.read_result(job_id)
        terminal = {JobState.completed, JobState.failed, JobState.cancelled}
        if status is None or status.state not in terminal:
            raise HTTPException(
                status_code=409,
                detail="Legacy evidence preparation requires a terminal engine job",
            )
        if result is None or result.state not in terminal:
            raise HTTPException(
                status_code=409,
                detail="Legacy evidence preparation requires a terminal result payload",
            )
        try:
            evidence_dir = store.file_path(
                job_id,
                f"cases/{request.case_slug}/{request.evidence_base}",
            )
            prepared = prepare_brokered_legacy_evidence_archive(
                job_root,
                evidence_dir,
                evidence_base=request.evidence_base,
                legacy_archive_name=request.legacy_archive_name,
                expected_legacy_sha256=request.legacy_archive_sha256,
                expected_legacy_byte_size=request.legacy_archive_byte_size,
                expected_manifest_sha256=request.manifest_sha256,
                expected_manifest_byte_size=request.manifest_byte_size,
                zstd_level=settings.evidence_zstd_level,
            )
            return {
                "state": "prepared",
                "artifact": prepared.artifact(job_id, request.case_slug),
            }
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except (EvidenceCleanupError, EvidenceStoreError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.delete("/jobs/{job_id}")
    def delete_job(job_id: str) -> dict:
        job_root = safe_job_root(job_id)
        if not job_root.is_dir():
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            return delete_job_dir(job_root).to_dict()
        except JobRetentionRefused as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.get(
        "/jobs/{job_id}/result",
        response_model=JobResult,
        response_model_exclude_unset=True,
    )
    def job_result(job_id: str) -> JobResult:
        if not store.exists(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        result = store.read_result(job_id)
        if result is None:
            status = store.read_status(job_id)
            state = status.state if status else JobState.pending
            raise HTTPException(status_code=409, detail=f"Result not ready (state={state.value})")
        return result

    @app.get("/jobs/{job_id}/polar.csv")
    def job_polar_csv(job_id: str) -> PlainTextResponse:
        result = store.read_result(job_id)
        if result is None:
            raise HTTPException(status_code=404, detail="Result not found")
        buf = io.StringIO()
        buf.write("chord,speed,reynolds,aoa_deg,cl,cd,cm,cl_cd,converged,y_plus_avg,error\n")
        for pol in result.polars:
            for p in pol.points:
                buf.write(
                    f"{pol.chord},{pol.speed},{pol.reynolds:.6g},{p.aoa_deg},"
                    f"{_csv(p.cl)},{_csv(p.cd)},{_csv(p.cm)},{_csv(p.cl_cd)},"
                    f"{p.converged},{_csv(p.y_plus_avg)},{p.error or ''}\n"
                )
        return PlainTextResponse(buf.getvalue(), media_type="text/csv")

    @app.get("/jobs/{job_id}/files/{path:path}")
    def job_file(
        job_id: str,
        path: str,
        request: Request,
        expected_bucket: str | None = None,
        expected_object_key: str | None = None,
        expected_generation: int | None = None,
        expected_stored_sha256: str | None = None,
        expected_stored_size: int | None = None,
        historical_preflight: str | None = Header(default=None, alias="x-historical-raw-preflight"),
        held_raw_preflight: str | None = Header(default=None, alias="x-held-raw-preflight"),
        authorization: str | None = Header(default=None),
    ):
        if any(name.lower().startswith(b"x-processor-working-file-") for name, _ in request.scope["headers"]):
            _require_control_plane_bearer(settings.control_plane_token, authorization)
            preflight = processor_file_read.validate_preflight_request(
                request.scope, job_id, path, settings.control_plane_token)
            # Keep the literal path: the reader checks every original component
            # without following aliases and never falls back to local bytes.
            job_root = store.job_dir(job_id)
            response = processor_file_read.original_processor_file(
                job_root, path, job_root / path, settings, preflight=preflight)
            if response is None:
                raise HTTPException(409, "Registered processor working-file source unavailable")
            return response
        if not store.exists(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            target = store.file_path(job_id, path)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid path")
        job_root = safe_job_root(job_id)
        held_preflight = held_raw_preflight is not None
        if held_preflight and held_raw_preflight != "1":
            raise HTTPException(status_code=400, detail="Invalid held raw preflight")
        if held_preflight and historical_preflight is not None:
            raise HTTPException(status_code=400, detail="Conflicting file preflight")
        if held_raw_restore.marker_request(job_root, path, target):
            raise HTTPException(status_code=404, detail="File not found")
        target_is_direct_file = target.is_file() and held_raw_restore.local_target_is_safe(
            job_root, path, target
        )
        if held_preflight:
            _require_control_plane_bearer(settings.control_plane_token, authorization)
        if historical_preflight is not None:
            _require_control_plane_bearer(settings.control_plane_token, authorization)
        if not held_preflight and (
            historical_preflight is not None
            or not target_is_direct_file
            or expected_generation is not None
        ):
            try:
                historic = historical_raw_restore.original_scope(job_root, target, historical_preflight)
            except (KeyError, TypeError, OSError, ValueError, EvidenceStoreError) as exc:
                raise HTTPException(status_code=409, detail="Historical source identity is unavailable") from exc
            if historical_preflight is not None and historic is None:
                raise HTTPException(status_code=409, detail="Historical source directory is unavailable")
            if historic is not None:
                _, _, historical_manifest, pin, member = historic
                if member != EVIDENCE_ARCHIVE_NAME and (member.split("/",1)[0] not in PACKAGED_RAW_DIRS or
                        not any(m.get("path")==member for m in json.loads(historical_manifest)["files"])):
                    raise HTTPException(status_code=404,detail="Evidence artifact not found")
                expected = (expected_bucket, expected_object_key, expected_generation, expected_stored_sha256, expected_stored_size)
                if any(v is not None for v in expected) and expected != (pin.bucket, pin.object_key, pin.generation, pin.stored_sha256, pin.stored_size):
                    raise HTTPException(status_code=409, detail="Historical source pin differs")
                response = _stream_remote_evidence(historical_raw_restore.restored(historic, settings),
                    media_type=ARCHIVE_MIME_TYPE if member == EVIDENCE_ARCHIVE_NAME else (mimetypes.guess_type(target.name)[0] or "application/octet-stream"),
                    identity=pin if member == EVIDENCE_ARCHIVE_NAME else None)
                if member != EVIDENCE_ARCHIVE_NAME:
                    response.headers["x-content-sha256"] = next(m["sha256"] for m in json.loads(historical_manifest)["files"] if m["path"] == member)
                response.headers["x-historical-raw-source"] = "registered-hub"
                response.headers["x-gcs-generation"] = str(pin.generation)
                return response

        has_expected_remote_identity = any(
            value is not None
            for value in (
                expected_bucket,
                expected_object_key,
                expected_generation,
                expected_stored_sha256,
                expected_stored_size,
            )
        )
        if (held_preflight or not target_is_direct_file) and not has_expected_remote_identity:
            try:
                held_member = held_raw_restore.read_held_raw_member(
                    job_root=job_root,
                    job_id=job_id,
                    requested_path=path,
                    target=target,
                    settings=settings,
                    preflight=held_preflight,
                )
            except Exception:  # noqa: BLE001 - held reads fail closed
                raise HTTPException(status_code=404, detail="File not found") from None
            if held_member is not None:
                return StreamingResponse(
                    held_member.iter_bytes(),
                    media_type=mimetypes.guess_type(target.name)[0]
                    or "application/octet-stream",
                    headers={
                        "content-length": str(held_member.byte_size),
                        "x-content-sha256": held_member.sha256,
                        "x-held-source": held_raw_restore.HELD_RAW_SOURCE,
                        "x-held-plan": held_member.plan_sha256,
                    },
                )
            if held_preflight:
                raise HTTPException(status_code=404, detail="File not found")
        evidence_dir = _evidence_dir_for_target(job_root, target)
        expected_pointer: RemoteEvidencePointer | None = None
        if any(
            value is not None
            for value in (
                expected_bucket,
                expected_object_key,
                expected_generation,
                expected_stored_sha256,
                expected_stored_size,
            )
        ):
            if target.name != EVIDENCE_ARCHIVE_NAME or evidence_dir is None:
                raise HTTPException(
                    status_code=409,
                    detail="Expected immutable evidence identity does not match an archive path",
                )
            expected_pointer = _expected_archive_pointer(
                evidence_dir,
                expected_bucket=expected_bucket,
                expected_object_key=expected_object_key,
                expected_generation=expected_generation,
                expected_stored_sha256=expected_stored_sha256,
                expected_stored_size=expected_stored_size,
            )
        if target_is_direct_file:
            if expected_pointer is not None:
                return _stream_verified_local_archive(target, expected_pointer)
            return FileResponse(target)

        # Finalized evidence retains only its manifest, separately stored frame
        # PNGs, and a verified remote pointer.  Resolve a missing packaged path
        # against that exact case-evidence directory; never rediscover an
        # archive by rounded solver values or a different job.
        if evidence_dir is None:
            if job_root.name == job_id and store.job_dir(job_id) == job_root:
                restored_file = working_file_restore.original_file(job_root, path, target, settings)
                if restored_file is not None:
                    return restored_file
            raise HTTPException(status_code=404, detail="File not found")

        try:
            member = target.relative_to(evidence_dir).as_posix()
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid evidence path")

        try:
            remote_store = evidence_object_store(settings)
        except (EvidenceStoreError, OSError, ValueError) as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Remote evidence storage is unavailable: {exc}",
            ) from exc
        if remote_store is None:
            raise HTTPException(
                status_code=503,
                detail="Remote evidence storage is not configured",
            )
        pointer_path = evidence_pointer_path(evidence_dir)
        if member == EVIDENCE_ARCHIVE_NAME:
            return _stream_remote_evidence(
                remote_store.archive_source(expected_pointer or pointer_path),
                media_type=ARCHIVE_MIME_TYPE,
                identity=expected_pointer,
            )

        top_level = member.split("/", 1)[0]
        if top_level not in PACKAGED_RAW_DIRS:
            # evidence_manifest.json and frames are deliberately retained and
            # served as ordinary local files.  Custom/scaled renders are also
            # never invented from the immutable bundle on a file GET.
            raise HTTPException(status_code=404, detail="File not found")
        if not _manifest_lists_member(evidence_dir, member):
            raise HTTPException(status_code=404, detail="Evidence artifact not found")
        media_type = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        return _stream_remote_evidence(
            remote_store.member_source(pointer_path, member),
            media_type=media_type,
        )

    @app.post("/jobs/{job_id}/render-field")
    def render_field(job_id: str, request: RenderFieldRequest) -> dict:
        remote_pointer = _inline_remote_pointer(request.remote)
        if remote_pointer is None and not store.exists(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            case_dir = store.file_path(job_id, f"cases/{request.case_slug}")
            evidence_dir = store.file_path(job_id, f"cases/{request.case_slug}/{request.evidence_base}")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid case or evidence path")
        if remote_pointer is None and not case_dir.is_dir():
            raise HTTPException(status_code=404, detail="Case directory not found")
        params_hash = request.params_hash or _render_hash(request)
        out_dir = evidence_dir / "custom_renders" / params_hash
        contour = np.asarray(request.airfoil_points, dtype=float)
        try:
            with _render_source(
                case_dir,
                evidence_dir,
                settings,
                source_mode=request.source_mode,
                remote_pointer=remote_pointer,
            ) as source_dir:
                filename = render_custom_field(
                    source_dir,
                    out_dir,
                    contour,
                    request.chord,
                    request.field,
                    role=request.role,
                    freestream_speed=request.speed,
                    zoom_chords=request.zoom_chords,
                    colormap=request.colormap,
                    levels=request.levels,
                    vmin=request.vmin,
                    vmax=request.vmax,
                    frame_index=request.frame_index,
                    width_px=request.width_px,
                    height_px=request.height_px,
                    filename_prefix=params_hash,
                )
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Could not render field: {exc}")
        path = out_dir / filename
        rel = path.relative_to(case_dir)
        return {
            "kind": "image",
            "field": request.field.value,
            "role": request.role,
            "path": str(rel),
            "url": f"/jobs/{job_id}/files/cases/{request.case_slug}/{rel}",
            "mime_type": "image/png",
            "sha256": _sha256_file(path),
            "byte_size": path.stat().st_size,
            "params_hash": params_hash,
        }

    @app.post("/jobs/{job_id}/field-extents")
    def field_extents(job_id: str, request: FieldExtentsRequest) -> dict:
        remote_pointer = _inline_remote_pointer(request.remote)
        if remote_pointer is None and not store.exists(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            case_dir = store.file_path(job_id, f"cases/{request.case_slug}")
            evidence_dir = store.file_path(job_id, f"cases/{request.case_slug}/{request.evidence_base}")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid case or evidence path")
        if remote_pointer is None and not case_dir.is_dir():
            raise HTTPException(status_code=404, detail="Case directory not found")
        contour = np.asarray(request.airfoil_points, dtype=float)
        fields = request.fields or list(ImageField)
        try:
            with _render_source(
                case_dir,
                evidence_dir,
                settings,
                source_mode=request.source_mode,
                remote_pointer=remote_pointer,
            ) as source_dir:
                start_time, end_time = _evidence_window(evidence_dir)
                if start_time is None and end_time is None:
                    start_time, end_time = _evidence_window(source_dir)
                extents = compute_field_extents(
                    source_dir,
                    contour,
                    request.chord,
                    fields,
                    freestream_speed=request.speed,
                    zoom_chords=request.zoom_chords,
                    max_frames=request.max_frames,
                    start_time=start_time,
                    end_time=end_time,
                )
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Could not compute field extents: {exc}")
        return {
            "fields": extents,
            "window_start": start_time,
            "window_end": end_time,
        }

    @app.post("/jobs/{job_id}/render-default-media")
    def render_default_media(job_id: str, request: RenderDefaultMediaRequest) -> dict:
        remote_pointer = _inline_remote_pointer(request.remote)
        if remote_pointer is None and not store.exists(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        try:
            case_dir = store.file_path(job_id, f"cases/{request.case_slug}")
            evidence_dir = store.file_path(job_id, f"cases/{request.case_slug}/{request.evidence_base}")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid case or evidence path")
        if remote_pointer is None and not case_dir.is_dir():
            raise HTTPException(status_code=404, detail="Case directory not found")
        fields = request.fields or list(request.scales.keys())
        missing_scale = [field.value for field in fields if field not in request.scales]
        if missing_scale:
            raise HTTPException(status_code=422, detail=f"Missing field scale for: {', '.join(missing_scale)}")
        contour = np.asarray(request.airfoil_points, dtype=float)
        profile = _safe_component(request.render_profile_key)
        out_dir = evidence_dir / "scaled_media" / profile / f"v{request.scale_version}"
        scales = _field_scales(request.scales)
        title_suffix = f"track scale v{request.scale_version}"
        try:
            with _render_source(
                case_dir,
                evidence_dir,
                settings,
                source_mode=request.source_mode,
                remote_pointer=remote_pointer,
            ) as source_dir:
                start_time, end_time = _evidence_window(evidence_dir)
                if start_time is None and end_time is None:
                    start_time, end_time = _evidence_window(source_dir)
                images = render_contours(
                    source_dir,
                    out_dir,
                    contour,
                    request.chord,
                    fields,
                    zoom_chords=request.zoom_chords,
                    title_suffix=title_suffix,
                    freestream_speed=request.speed,
                    field_scales=scales,
                )
                mean_images: dict[str, str] = {}
                videos: dict[str, str] = {}
                if request.unsteady:
                    mean_images = render_mean_contours(
                        source_dir,
                        out_dir,
                        contour,
                        request.chord,
                        fields,
                        zoom_chords=request.zoom_chords,
                        title_suffix=title_suffix,
                        freestream_speed=request.speed,
                        start_time=start_time,
                        end_time=end_time,
                        field_scales=scales,
                    )
                    # One pass: every VTU is read ONCE for all fields (the per-field
                    # loop re-read the whole series per field and burned the API
                    # container at ~390% CPU in the 2026-07-07 incident).
                    batch = render_animations(
                        source_dir,
                        out_dir,
                        contour,
                        request.chord,
                        fields,
                        freestream_speed=request.speed,
                        zoom_chords=request.zoom_chords,
                        start_time=start_time,
                        end_time=end_time,
                        title_suffix=title_suffix,
                        field_scales=scales,
                    )
                    if batch.errors:
                        detail = "; ".join(f"{k}: {v}" for k, v in sorted(batch.errors.items()))
                        raise RuntimeError(f"animation encode failed: {detail}")
                    videos = dict(batch.videos)
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=422, detail=f"Could not render default media: {exc}")

        def payloads(mapping: dict[str, str], role: str, kind: str) -> list[dict]:
            rows = []
            for field_name, filename in mapping.items():
                field = ImageField(field_name)
                rows.append(_media_file_payload(job_id, request.case_slug, case_dir, out_dir / filename, field, role, kind))
            return rows

        return {
            "images": payloads(images, "instantaneous", "image"),
            "mean_images": payloads(mean_images, "mean", "image"),
            "videos": payloads(videos, "instantaneous", "video"),
            "window_start": start_time,
            "window_end": end_time,
            "scale_version": request.scale_version,
            "render_profile_key": request.render_profile_key,
        }

    return app


def _csv(v) -> str:
    return "" if v is None else f"{v:.6g}"


def _age_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - parsed).total_seconds())
    except Exception:  # noqa: BLE001
        return None


app = create_app()
